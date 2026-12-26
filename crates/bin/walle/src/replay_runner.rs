//! The replay runner: one task in every process with the worker role. It finds the replays of the
//! pipelines this process has, runs them ([`run_replay`]) and records how they ended.
//!
//! **Looking.** Once a second, and when [`ReplayWaker::wake`] is called, it lists the replays that
//! have not ended: one read, whatever there is to do. A replay it runs that is not among them any
//! more was cancelled or failed by somebody else, so its run is cancelled.
//!
//! **Which one, and how many.** Replays left Running go first, then the Pending ones, each oldest
//! first. Who may run a replay is decided by its lease `replay:<id>` (`cluster.mode:
//! distributed`), whose epoch is the epoch of everything the run writes; a single process uses its
//! own epoch. How many of a pipeline run at once (`log.replay.max_running`) is decided by the
//! store when a Pending one is claimed ([`ReplayStore::claim_running`]): claims of one pipeline
//! take turns there, so members that look at the same moment, or have different limits, never
//! start too many together. What the runner counts before only saves futile claims. A Running
//! replay counts whether or not anybody runs it, so a dead member's is resumed before another
//! starts.
//!
//! **Targets.** Each member says in its membership of [`REPLAYS_SCOPE`] what it can deliver to. A
//! replay whose target this process lacks is left to a live member that has it. If no live member
//! has had it for [`NO_TARGET_GRACE`], the replay fails: it could only hold the log, and, if it is
//! Running, its pipeline's other replays. The wait covers a rolling deploy that brings the target.
//! A single process fails it at once.
//!
//! **Ends.** Completed and Failed are recorded with the fenced [`ReplayStore::finish`], retried
//! while the system DB is away for as long as the lease holds. A refusal means that somebody else
//! ended the replay or runs it now; that is no error. A failure is recorded even if another
//! partition still waits for its sink. After a shutdown, a revoke or a lost lease nothing is
//! recorded: the replay stays Running and is resumed at its committed cursors.
//!
//! **Counts.** The store is told the replay's counters as they are, about once a second and when the
//! run ends ([`ReplayStore::progress`]). A replay that was cancelled, or failed by the janitor,
//! still takes the last ones of the run it had. Until it has them its record says less than was
//! delivered ([`Replay::counts_final`]).
//!
//! **Losses.** What an `at_most_once` run committed and did not deliver is stored whatever ended
//! the run and whoever has the replay by then ([`ReplayStore::record_losses`]): with the progress,
//! before a failure is recorded, and, for what is only known after the end, afterwards. It is
//! stored before the lease goes back, so that the next run starts from a record that has it, and
//! tried again after that until this process stops, as the last counts are. A process that dies
//! takes with it what it has not stored, and nobody can count the batches it was sending.
//!
//! **Waits.** What a run waits for is stored with its progress, when it changes
//! ([`ReplayStore::set_waiting`]), and cleared when the run ends while its replay does not. A
//! pause, a full `max_running` and a target nobody has are not stored: whoever shows a replay reads
//! them where they are decided, so they need no runner that lives and are never out of date.
//!
//! **Isolation.** A run has its own sink, Python step, enrichment connections and metrics, and
//! shares the pipeline's pause. Each run is a task of its own: one that panics fails its replay.
//! Nothing here ends the process or touches its readiness.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use futures::future::BoxFuture;
use tokio::sync::{Notify, watch};
use tokio::task::{JoinError, JoinSet};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use tokio_util::task::AbortOnDropHandle;
use walle_core::cluster::{ClusterView, CoordinatorHandle, LeaseGuard, LeaseName, MemberId};
use walle_core::log::ConsumerLease;
pub use walle_core::replay::REPLAYS_SCOPE;
use walle_core::replay::{
    LossReport, Replay, ReplayCounters, ReplayError, ReplayFailure, ReplayId, ReplayState,
    ReplayStore, WaitReason, Waiting, target_item,
};
use walle_telemetry::ReplayMetrics;
use walle_worker::{OnFailure, OnLoss, OnProgress, OnWaiting, ReplayEnd, ReplayResult, ReplayStop};

use crate::config::{Config, Interpolated};
use crate::heartbeat::unix_micros;

mod pipelines;

pub(crate) use pipelines::PipelineReplays;

/// How often the replays are listed, and progress is stored.
const POLL: Duration = Duration::from_secs(1);
/// How long no live member may have a replay's target before the replay fails.
const NO_TARGET_GRACE: Duration = Duration::from_secs(300);
/// How long a failed run may take to end by itself before its failure is recorded anyway: what its
/// other partitions finish until then is counted.
const FAILURE_GRACE: Duration = Duration::from_secs(2);
/// The waits before a replay that could not be run is tried again, and before a store call is.
const RETRY_MIN: Duration = Duration::from_millis(500);
const RETRY_MAX: Duration = Duration::from_secs(30);
/// How long a run that was told to end at once may take.
const ABORT_WAIT: Duration = Duration::from_secs(1);
/// Minimum time between two warnings about a store that cannot be read.
const WARN_EVERY: Duration = Duration::from_secs(60);

/// Everything `config` can deliver replays to, as this process tells the other members.
pub(crate) fn target_items(config: &Config) -> Vec<String> {
    let of = |p: &crate::config::PipelineConfig| {
        let own = target_item(&p.source, &p.id, None);
        let named = p.replay.targets.keys();
        let named: Vec<_> = named
            .map(|t| target_item(&p.source, &p.id, Some(t)))
            .collect();
        std::iter::once(own).chain(named)
    };
    config.pipelines.iter().flat_map(of).collect()
}

/// Makes the runner look at the replays now, not at its next poll: for whoever creates or cancels
/// one in this process.
#[derive(Clone, Debug, Default)]
pub struct ReplayWaker(Arc<Notify>);

impl ReplayWaker {
    pub fn wake(&self) {
        self.0.notify_one();
    }
}

/// Why a run could not start.
#[derive(Debug)]
pub(crate) enum SetupError {
    /// The config does not allow the replay: it fails with this reason, which holds no secret.
    Refused(String),
    /// Something is away: tried again, for as long as the replay is this process's. Only Python
    /// functions need anything before the run that can be.
    #[cfg_attr(not(feature = "python"), allow(dead_code))]
    Retry(String),
}

/// What one run of a replay is given.
pub(crate) struct RunRequest {
    /// As claimed.
    pub replay: Replay,
    pub lease: ConsumerLease,
    pub guard: Option<LeaseGuard>,
    /// It was Pending when this process claimed it.
    pub first_run: bool,
    pub stop: ReplayStop,
    pub on_progress: OnProgress,
    pub on_failure: OnFailure,
    pub on_loss: OnLoss,
    pub on_waiting: OnWaiting,
    pub remaining: Arc<std::sync::atomic::AtomicU64>,
}

/// Runs replays with a config's pipelines; a seam for tests.
#[async_trait::async_trait]
pub(crate) trait Deliver: Send + Sync {
    /// Whether this process's config allows the replay: its pipeline, source and target.
    fn has_target(&self, replay: &Replay) -> bool;

    /// Everything the run needs, built for it alone, and the run. Dropped when the replay is
    /// stopped meanwhile.
    async fn prepare(
        &self,
        request: RunRequest,
    ) -> Result<BoxFuture<'static, ReplayResult>, SetupError>;
}

/// What decides who runs a replay.
#[derive(Clone)]
pub(crate) enum Leases {
    /// This process runs every replay, at its own epoch.
    Single { epoch: u64 },
    /// The holder of the replay's lease does, at the lease's epoch.
    Distributed {
        member: MemberId,
        coordinator: CoordinatorHandle,
    },
}

/// See the module docs.
pub(crate) struct ReplayRunner {
    pub store: Arc<dyn ReplayStore>,
    pub deliver: Arc<dyn Deliver>,
    pub leases: Leases,
    /// The pipelines of this process's config.
    pub pipelines: BTreeSet<String>,
    /// `log.replay.max_running`.
    pub max_running: u32,
    /// How long the runs may take to end at a stop, after which they are told to end at once.
    pub drain: Duration,
    pub metrics: ReplayMetrics,
    pub waker: ReplayWaker,
    /// Masks what a stored failure quotes of the config.
    pub interpolated: Arc<Interpolated>,
}

/// A replay a task of this runner has.
struct Active {
    task: tokio::task::Id,
    /// Ends its run at once.
    cancel: CancellationToken,
    /// Its end is in the store, or somebody else's is: nothing to tell the run any more.
    recorded: Arc<AtomicBool>,
}

/// What became of a replay that a task had.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Outcome {
    /// Its end is recorded.
    Ended,
    /// It is not this process's turn; look again at the next poll.
    NotNow,
    /// It could not be run, or not to its end: try again after a while.
    Later,
}

/// Where a replay can be run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Place {
    Here,
    /// A live member runs it or is about to.
    Elsewhere,
    /// Nobody has its target, for now.
    Nowhere,
}

#[derive(Default)]
struct State {
    active: BTreeMap<ReplayId, Active>,
    tasks: JoinSet<(ReplayId, Outcome)>,
    /// When a replay may be tried again, and the wait that was.
    backoff: BTreeMap<ReplayId, (Instant, Duration)>,
    /// Since when no live member has had a replay's target.
    nowhere: BTreeMap<ReplayId, Instant>,
    /// When the store was last warned about.
    warned: Option<Instant>,
}

/// Starts `runner` and keeps it running until `stop`, whatever happens in it.
pub(crate) fn spawn(runner: ReplayRunner, stop: CancellationToken) -> AbortOnDropHandle<()> {
    let runner = Arc::new(runner);
    AbortOnDropHandle::new(tokio::spawn(async move {
        loop {
            let run = tokio::spawn(Arc::clone(&runner).run(stop.clone()));
            if AbortOnDropHandle::new(run).await.is_ok() {
                return;
            }
            tracing::error!("the replay runner panicked; starting it again");
            tokio::time::sleep(POLL).await;
        }
    }))
}

impl ReplayRunner {
    async fn run(self: Arc<Self>, stop: CancellationToken) {
        let mut state = State::default();
        // Fires when a stop has taken too long: stop retrying store calls too.
        let give_up = CancellationToken::new();
        while !stop.is_cancelled() {
            tokio::select! {
                () = stop.cancelled() => break,
                () = self.look(&mut state, &stop, &give_up) => {}
            }
            let next = tokio::time::sleep(POLL);
            tokio::pin!(next);
            loop {
                tokio::select! {
                    () = stop.cancelled() => break,
                    () = &mut next => break,
                    () = self.waker.0.notified() => break,
                    Some(joined) = state.tasks.join_next() => {
                        // One that ended makes room for another. One that is not to be run now
                        // would only be tried again.
                        if state.settle(joined) == Some(Outcome::Ended) {
                            break;
                        }
                    }
                }
            }
        }
        self.stop(state, give_up).await;
    }

    /// The runs see the stop themselves: wait for them, then end them.
    async fn stop(&self, mut state: State, give_up: CancellationToken) {
        if state.settle_all(self.drain).await {
            return;
        }
        for (id, active) in &state.active {
            tracing::warn!(
                replay = %id,
                waited = ?self.drain,
                "a replay did not stop in time, ending it"
            );
            active.cancel.cancel();
        }
        give_up.cancel();
        // What is left then is aborted: its lease goes back as its task is dropped.
        state.settle_all(ABORT_WAIT).await;
    }

    /// Cancels the runs whose replays have ended, and starts what may start.
    async fn look(
        self: &Arc<Self>,
        state: &mut State,
        stop: &CancellationToken,
        give_up: &CancellationToken,
    ) {
        while let Some(joined) = state.tasks.try_join_next() {
            state.settle(joined);
        }
        let open = [ReplayState::Pending, ReplayState::Running];
        let open = match self.store.list(None, &open).await {
            Ok(open) => open,
            Err(error) => {
                state.warn(&error);
                return;
            }
        };
        let is_open = |id: &ReplayId| open.iter().any(|r| r.id == *id);
        for (id, active) in &state.active {
            if !is_open(id) && !active.recorded.load(Ordering::Relaxed) {
                active.cancel.cancel();
            }
        }
        state.backoff.retain(|id, _| is_open(id));
        state.nowhere.retain(|id, _| is_open(id));
        let view = self.view();
        for pipeline in &self.pipelines {
            let of = open.iter().filter(|r| r.pipeline == *pipeline);
            let (running, pending): (Vec<_>, Vec<_>) =
                of.partition(|r| r.state == ReplayState::Running);
            let max = usize::try_from(self.max_running).unwrap_or(usize::MAX);
            for replay in running.iter().take(max) {
                if self.place(state, view.as_ref(), replay) == Place::Here {
                    self.start(state, replay, stop, give_up);
                }
            }
            // Each older one takes a place, also when another member is about to start it.
            let mut room = max.saturating_sub(running.len());
            for replay in pending {
                if room == 0 {
                    break;
                }
                match self.place(state, view.as_ref(), replay) {
                    Place::Here => self.start(state, replay, stop, give_up),
                    Place::Elsewhere => {}
                    Place::Nowhere => continue,
                }
                room -= 1;
            }
        }
    }

    fn view(&self) -> Option<ClusterView> {
        match &self.leases {
            Leases::Single { .. } => None,
            Leases::Distributed { coordinator, .. } => Some(coordinator.view()),
        }
    }

    /// Where `replay` can be run now. The view is some seconds old at most; the lease decides.
    fn place(&self, state: &mut State, view: Option<&ClusterView>, replay: &Replay) -> Place {
        let Some(view) = view else {
            return Place::Here;
        };
        let key = LeaseName::Replay {
            id: replay.id.0.clone(),
        }
        .as_key();
        let held =
            |l: &walle_core::cluster::LeaseRow| l.holder.is_some() && l.expires_at >= view.now;
        if view.leases.iter().any(|l| l.name == key && held(l)) {
            state.nowhere.remove(&replay.id);
            return Place::Elsewhere;
        }
        if self.deliver.has_target(replay) {
            return Place::Here;
        }
        let item = target_item(
            &replay.namespace.0,
            &replay.pipeline,
            replay.target.as_deref(),
        );
        let has = |m: &walle_core::cluster::MemberRow| {
            m.scope == REPLAYS_SCOPE && m.expires_at >= view.now && m.items.contains(&item)
        };
        if view.members.iter().any(has) {
            state.nowhere.remove(&replay.id);
            return Place::Elsewhere;
        }
        let since = *(state.nowhere.entry(replay.id.clone())).or_insert_with(|| {
            tracing::warn!(
                replay = %replay.id,
                pipeline = %replay.pipeline,
                target = replay.target,
                fails_after = ?NO_TARGET_GRACE,
                "no instance has the target of this replay in its config"
            );
            Instant::now()
        });
        if since.elapsed() >= NO_TARGET_GRACE {
            // Running it here fails it, with the reason.
            Place::Here
        } else {
            Place::Nowhere
        }
    }

    /// Hands `replay` to a task, unless one has it or it was tried a moment ago.
    fn start(
        self: &Arc<Self>,
        state: &mut State,
        replay: &Replay,
        stop: &CancellationToken,
        give_up: &CancellationToken,
    ) {
        let id = replay.id.clone();
        let early = |(until, _): &(Instant, Duration)| Instant::now() < *until;
        if state.active.contains_key(&id) || state.backoff.get(&id).is_some_and(early) {
            return;
        }
        let cancel = CancellationToken::new();
        let recorded = Arc::new(AtomicBool::new(false));
        let attempt = Attempt {
            runner: Arc::clone(self),
            stop: ReplayStop {
                cancel: cancel.clone(),
                shutdown: stop.child_token(),
            },
            give_up: give_up.clone(),
            recorded: Arc::clone(&recorded),
            counts: Arc::default(),
            losses: Arc::default(),
            waiting: Arc::default(),
        };
        let replay = replay.clone();
        let task = state.tasks.spawn(async move {
            let id = replay.id.clone();
            (id, attempt.run(replay).await)
        });
        let task = task.id();
        let active = Active {
            task,
            cancel,
            recorded,
        };
        state.active.insert(id, active);
    }

    /// The lease of replay `id`, if it is free (`distributed`).
    async fn hold(&self, id: &ReplayId) -> Option<Hold> {
        match &self.leases {
            Leases::Single { epoch } => Some(Hold {
                lease: ConsumerLease {
                    member: format!("replay:{id}"),
                    epoch: *epoch,
                },
                leased: None,
            }),
            Leases::Distributed {
                member,
                coordinator,
            } => {
                let name = LeaseName::Replay { id: id.0.clone() };
                // Not when the coordinator stopped just now: it hands the lease back itself.
                let guard = coordinator.acquire(&name).await?.adopt()?;
                Some(Hold {
                    lease: ConsumerLease {
                        member: member.to_string(),
                        epoch: guard.epoch(),
                    },
                    leased: Some((coordinator.clone(), guard)),
                })
            }
        }
    }
}

impl State {
    fn settle(&mut self, joined: Result<(ReplayId, Outcome), JoinError>) -> Option<Outcome> {
        let (id, outcome) = match joined {
            Ok(settled) => settled,
            Err(error) => {
                let task = error.id();
                let of = self.active.iter().find(|(_, active)| active.task == task);
                let (id, _) = of?;
                tracing::error!(replay = %id, "the task of a replay panicked");
                (id.clone(), Outcome::Later)
            }
        };
        self.active.remove(&id);
        if outcome == Outcome::Later {
            let wait = match self.backoff.get(&id) {
                Some((_, wait)) => (*wait * 2).min(RETRY_MAX),
                None => RETRY_MIN,
            };
            self.backoff.insert(id, (Instant::now() + wait, wait));
        } else {
            self.backoff.remove(&id);
        }
        Some(outcome)
    }

    /// Waits at most `limit` for every task to end; `true` once all have.
    async fn settle_all(&mut self, limit: Duration) -> bool {
        let all = async {
            while let Some(joined) = self.tasks.join_next().await {
                self.settle(joined);
            }
        };
        tokio::time::timeout(limit, all).await.is_ok()
    }

    fn warn(&mut self, error: &ReplayError) {
        if self.warned.is_none_or(|at| at.elapsed() >= WARN_EVERY) {
            tracing::warn!(%error, "cannot read the replays; retrying");
            self.warned = Some(Instant::now());
        }
    }
}

/// The right to run a replay. Dropped, it hands its lease back, whatever ended the task.
struct Hold {
    lease: ConsumerLease,
    leased: Option<(CoordinatorHandle, LeaseGuard)>,
}

impl Hold {
    fn guard(&self) -> Option<&LeaseGuard> {
        self.leased.as_ref().map(|(_, guard)| guard)
    }

    fn is_valid(&self) -> bool {
        self.guard().is_none_or(LeaseGuard::is_valid)
    }

    /// Resolves when the lease is lost; never without one.
    async fn lost(guard: Option<LeaseGuard>) {
        match guard {
            Some(guard) => guard.lost().await,
            None => std::future::pending().await,
        }
    }

    /// This process does not speak for the replay any more: do not take it again at once.
    fn relinquish(mut self, reason: &str) {
        if let Some((coordinator, guard)) = self.leased.take() {
            coordinator.relinquish(guard.name(), guard.epoch(), reason);
        }
    }
}

impl Drop for Hold {
    fn drop(&mut self) {
        if let Some((coordinator, guard)) = self.leased.take() {
            coordinator.release(guard.name(), guard.epoch());
        }
    }
}

/// What the run counted, as the store is told.
#[derive(Default)]
struct Counts {
    /// The replay's counters when this process claimed it, with all its run counted since.
    now: ReplayCounters,
    /// What the store has, and whether it was told that this is all.
    stored: Option<(ReplayCounters, bool)>,
}

/// Losses that are not in the store yet.
type Losses = Arc<Mutex<LossReport>>;

fn add(to: &mut ReplayCounters, delta: ReplayCounters) {
    to.delivered += delta.delivered;
    to.filtered += delta.filtered;
    to.skipped += delta.skipped;
}

/// Why the run waits.
#[derive(Default)]
struct Wait {
    now: Option<Waiting>,
    /// What the store has: nothing, once the replay is claimed.
    stored: Option<Waiting>,
}

/// Whether the store refused a runner's call, as opposed to not having done it.
fn refused(error: &ReplayError) -> bool {
    !matches!(error, ReplayError::Backend(_) | ReplayError::Log(_))
}

/// One attempt of this process at a replay: from its lease to its recorded end.
struct Attempt {
    runner: Arc<ReplayRunner>,
    stop: ReplayStop,
    give_up: CancellationToken,
    recorded: Arc<AtomicBool>,
    counts: Arc<Mutex<Counts>>,
    losses: Losses,
    waiting: Arc<Mutex<Wait>>,
}

impl Attempt {
    async fn run(self, listed: Replay) -> Outcome {
        let id = &listed.id;
        let store = &self.runner.store;
        let Some(hold) = self.runner.hold(id).await else {
            return Outcome::NotNow;
        };
        if listed.check_keys().is_err() {
            return self.fail_undecodable(id).await;
        }
        // Read again under the lease: nobody else runs it from here on, so its state says whether
        // anybody ever did.
        let first_run = match store.get(id).await {
            Ok(Some(replay)) if !replay.state.is_terminal() => replay.state == ReplayState::Pending,
            Ok(_) => return Outcome::Ended,
            Err(error) => {
                tracing::warn!(replay = %id, %error, "cannot read a replay; retrying");
                return Outcome::Later;
            }
        };
        let epoch = hold.lease.epoch;
        let max_running = self.runner.max_running;
        let replay = match store.claim_running(id, epoch, max_running).await {
            Ok(replay) => replay,
            Err(ReplayError::AtLimit { .. }) => return Outcome::NotNow,
            Err(ReplayError::Finished(_) | ReplayError::NotFound(_)) => return Outcome::Ended,
            Err(error) => {
                tracing::warn!(replay = %id, %error, "cannot claim a replay; retrying");
                return Outcome::Later;
            }
        };
        tracing::info!(
            replay = %id,
            pipeline = %replay.pipeline,
            target = replay.target,
            epoch,
            "{}",
            if first_run { "replay started" } else { "replay resumed" }
        );
        *self.counts.lock().unwrap_or_else(PoisonError::into_inner) = Counts {
            now: replay.counters,
            stored: Some((replay.counters, false)),
        };
        let end = self.run_claimed(&replay, &hold, first_run).await;
        // Whatever ended it, and before the lease goes back: the next run must find it.
        self.store_losses(id, epoch).await;
        if !matches!(end, ReplayEnd::Completed | ReplayEnd::Failed(_)) {
            self.waits(None);
            self.store_waiting(id, epoch).await;
            self.store_counts(id, epoch, true).await;
        }
        let lost = end == ReplayEnd::LeaseLost;
        let outcome = match end {
            ReplayEnd::Completed | ReplayEnd::Failed(_) => {
                if self.record(&replay, &hold, end, true).await {
                    Outcome::Ended
                } else {
                    Outcome::Later
                }
            }
            // Because of somebody else's end, which is in the store, or because a stop took too
            // long: then the replay goes on later.
            ReplayEnd::Cancelled => match store.get(id).await {
                Ok(Some(ended)) if ended.state.is_terminal() => {
                    self.ended(&ended);
                    Outcome::Ended
                }
                _ => Outcome::Later,
            },
            ReplayEnd::Shutdown | ReplayEnd::Revoked | ReplayEnd::LeaseLost => Outcome::Later,
        };
        if lost {
            hold.relinquish("the replay's lease was lost or taken over");
        } else {
            drop(hold);
        }
        // The store was away. Until it has them, this process does not take the replay again.
        let mut wait = RETRY_MIN;
        loop {
            let losses = self.store_losses(id, epoch).await;
            // The last counts too, if a failure was recorded before the run ended.
            let counts = self.store_counts(id, epoch, true).await;
            if losses && counts {
                break;
            }
            tokio::select! {
                () = tokio::time::sleep(wait) => {}
                () = self.give_up.cancelled() => {
                    if !losses {
                        tracing::error!(
                            replay = %id,
                            "stopping without having stored what the replay lost: its record counts \
                             too few undelivered changes, and only the warnings above have them all"
                        );
                    }
                    if !counts {
                        tracing::warn!(
                            replay = %id,
                            "stopping without having stored the replay's last counts: it delivered \
                             at least what its record says"
                        );
                    }
                    break;
                }
            }
            wait = (wait * 2).min(RETRY_MAX);
        }
        outcome
    }

    /// Runs `replay`, claimed under `hold`, until it ends or this process must stop. Its progress
    /// is stored meanwhile, and so is a failure that is known before the run ends.
    async fn run_claimed(&self, replay: &Replay, hold: &Hold, first_run: bool) -> ReplayEnd {
        let metrics = &self.runner.metrics;
        let running = metrics.start(&replay.pipeline);
        let (failed, mut failure) = watch::channel(None::<ReplayFailure>);
        let on_progress: OnProgress = {
            let (metrics, counts) = (metrics.clone(), Arc::clone(&self.counts));
            let (pipeline, target) = (replay.pipeline.clone(), replay.target.clone());
            Arc::new(move |delta| {
                metrics.changes(&pipeline, target.as_deref(), delta);
                let mut counts = counts.lock().unwrap_or_else(PoisonError::into_inner);
                add(&mut counts.now, delta);
            })
        };
        let on_loss: OnLoss = {
            let (metrics, losses) = (metrics.clone(), Arc::clone(&self.losses));
            let (pipeline, target) = (replay.pipeline.clone(), replay.target.clone());
            Arc::new(move |report: LossReport| {
                let changes = report.lost.iter().map(|u| u.changes).sum();
                metrics.undelivered(&pipeline, target.as_deref(), changes);
                (losses.lock().unwrap_or_else(PoisonError::into_inner)).extend(report);
            })
        };
        let on_waiting: OnWaiting = {
            let waiting = Arc::clone(&self.waiting);
            Arc::new(move |now| {
                waiting.lock().unwrap_or_else(PoisonError::into_inner).now = now;
            })
        };
        let mut setup: Option<Waiting> = None;
        let on_failure: OnFailure = Arc::new(move |why| {
            failed.send_replace(Some(why.clone()));
        });
        let mut wait = RETRY_MIN;
        loop {
            let request = RunRequest {
                replay: replay.clone(),
                lease: hold.lease.clone(),
                guard: hold.guard().cloned(),
                first_run,
                stop: self.stop.clone(),
                on_progress: Arc::clone(&on_progress),
                on_failure: Arc::clone(&on_failure),
                on_loss: Arc::clone(&on_loss),
                on_waiting: Arc::clone(&on_waiting),
                remaining: running.remaining(),
            };
            let deliver = Arc::clone(&self.runner.deliver);
            let mut run = AbortOnDropHandle::new(tokio::spawn(prepare_and_run(deliver, request)));
            let mut ticks = tokio::time::interval_at(Instant::now() + POLL, POLL);
            ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            let ran = loop {
                tokio::select! {
                    ran = &mut run => break ran,
                    _ = ticks.tick() => self.store_progress(replay, hold.lease.epoch).await,
                    Ok(()) = failure.changed() => {
                        if let Ok(ran) = tokio::time::timeout(FAILURE_GRACE, &mut run).await {
                            break ran;
                        }
                        let known = failure.borrow_and_update().clone();
                        if let Some(known) = known {
                            (self.record(replay, hold, ReplayEnd::Failed(known), false)).await;
                        }
                    }
                }
            };
            let why = match ran {
                Ok(Ok(end)) => return end,
                Ok(Err(SetupError::Refused(why))) => {
                    return ReplayEnd::Failed(ReplayFailure::Fatal(why));
                }
                Ok(Err(SetupError::Retry(why))) => why,
                Err(error) if error.is_panic() => {
                    // What it said may hold anything, and the panic hook has printed it.
                    let why = "its run panicked; walle's log has the message".into();
                    return ReplayEnd::Failed(ReplayFailure::Fatal(why));
                }
                Err(_) => return ReplayEnd::Shutdown,
            };
            tracing::warn!(replay = %replay.id, error = why, retry_in = ?wait, "cannot start a replay's run");
            // Until a run says otherwise, which it does within a second.
            let failed = setup.get_or_insert_with(|| Waiting {
                reason: WaitReason::Setup,
                since: unix_micros(),
                attempts: Some(0),
                partition: None,
                detail: None,
            });
            failed.attempts = failed.attempts.map(|n| n.saturating_add(1));
            self.waits(setup.clone());
            self.store_waiting(&replay.id, hold.lease.epoch).await;
            if let Some(end) = stopped(&self.stop, hold.guard().cloned(), wait).await {
                return end;
            }
            wait = (wait * 2).min(RETRY_MAX);
        }
    }

    fn waits(&self, now: Option<Waiting>) {
        let mut waiting = self.waiting.lock().unwrap_or_else(PoisonError::into_inner);
        waiting.now = now;
    }

    /// Stores why the run waits, if that is not what the record says. What cannot be stored now is
    /// tried the next time; a refusal means that the record is not this run's any more, or has no
    /// reason any more because the replay ended.
    async fn store_waiting(&self, id: &ReplayId, epoch: u64) {
        let slot = || self.waiting.lock().unwrap_or_else(PoisonError::into_inner);
        let now = {
            let waiting = slot();
            if waiting.now == waiting.stored {
                return;
            }
            waiting.now.clone()
        };
        let masked = now.clone().map(|mut waiting| {
            let mask = |detail| self.runner.interpolated.mask(detail);
            waiting.detail = waiting.detail.map(mask);
            waiting
        });
        let stored = self.runner.store.set_waiting(id, epoch, masked.as_ref());
        match stored.await {
            Err(error) if !refused(&error) => {
                tracing::warn!(replay = %id, %error, "cannot store why a replay waits; retrying");
            }
            _ => slot().stored = now,
        }
    }

    /// Adds what was counted and lost since the last time to the replay's record. What cannot be
    /// stored now is added the next time. Then why it waits, if that changed.
    async fn store_progress(&self, replay: &Replay, epoch: u64) {
        self.store_losses(&replay.id, epoch).await;
        self.store_waiting(&replay.id, epoch).await;
        self.store_counts(&replay.id, epoch, false).await;
    }

    /// [`count`](Self::count), and whether the store has it now or refused it for good.
    async fn store_counts(&self, id: &ReplayId, epoch: u64, last: bool) -> bool {
        let counted = self.count(id, epoch, last).await;
        if let Err(error) = &counted {
            tracing::warn!(replay = %id, %error, "cannot store a replay's progress; retrying");
        }
        counted.is_ok()
    }

    /// Adds what was lost since the last time to the replay's record, also when that has ended or
    /// is another runner's. `false` when it could not be stored: it is kept.
    async fn store_losses(&self, id: &ReplayId, epoch: u64) -> bool {
        let losses = || self.losses.lock().unwrap_or_else(PoisonError::into_inner);
        let mut report = std::mem::take(&mut *losses());
        if report.is_empty() {
            return true;
        }
        match self.runner.store.record_losses(id, epoch, &report).await {
            Ok(()) => true,
            Err(error) if refused(&error) => {
                tracing::error!(replay = %id, %error, "the store refused what a replay lost");
                true
            }
            Err(error) => {
                tracing::warn!(replay = %id, %error, "cannot store what a replay lost; retrying");
                let mut losses = losses();
                report.extend(std::mem::take(&mut *losses));
                *losses = report;
                false
            }
        }
    }

    /// Tells the store the replay's counters, if they are not what it has, or why that could not be
    /// done. They are told as they are, not as what was added, so a call whose answer was lost can
    /// be repeated. `last`: the run has ended. The store takes them also from a run whose replay
    /// was cancelled or failed meanwhile. A refusal is final, so not an error: the record is not
    /// this run's any more.
    async fn count(&self, id: &ReplayId, epoch: u64, last: bool) -> Result<(), ReplayError> {
        let counts = || self.counts.lock().unwrap_or_else(PoisonError::into_inner);
        let now = {
            let counts = counts();
            if counts.stored == Some((counts.now, last)) {
                return Ok(());
            }
            counts.now
        };
        match self.runner.store.progress(id, epoch, now, last).await {
            Err(error) if !refused(&error) => Err(error),
            _ => {
                counts().stored = Some((now, last));
                Ok(())
            }
        }
    }

    /// Records `end` (Completed or Failed), retrying while the store is away and the lease holds.
    /// `true` once the replay has ended or belongs to another runner. `last`: the run itself has
    /// ended, so its counts are all.
    async fn record(&self, replay: &Replay, hold: &Hold, end: ReplayEnd, last: bool) -> bool {
        if self.recorded.load(Ordering::Relaxed) {
            return true;
        }
        let (state, failure) = match end {
            ReplayEnd::Failed(failure) => (ReplayState::Failed, Some(self.masked(failure))),
            _ => (ReplayState::Completed, None),
        };
        let epoch = hold.lease.epoch;
        let mut wait = RETRY_MIN;
        while hold.is_valid() {
            let store = &self.runner.store;
            // The losses first: whoever sees the end sees them too.
            let stored = self.store_losses(&replay.id, epoch).await;
            let recorded = match self.count(&replay.id, epoch, last).await {
                Ok(()) if !stored => Err(ReplayError::Backend("its losses are not stored".into())),
                Ok(()) => {
                    store
                        .finish(&replay.id, epoch, state, failure.clone())
                        .await
                }
                Err(error) => Err(error),
            };
            match recorded {
                Ok(ended) => {
                    // Only now: an operator may have cancelled the replay meanwhile, and then what
                    // the run ran into is no failure.
                    log_failure(&ended);
                    self.ended(&ended);
                    return true;
                }
                Err(ReplayError::Finished(state)) => {
                    tracing::info!(replay = %replay.id, %state, "the replay had been ended meanwhile");
                    self.recorded.store(true, Ordering::Relaxed);
                    if let Ok(Some(ended)) = store.get(&replay.id).await {
                        // By this run, in a call before this one whose answer was lost.
                        if ended.epoch == epoch && ended.failure == failure {
                            log_failure(&ended);
                        }
                        self.ended(&ended);
                    }
                    return true;
                }
                Err(error) if refused(&error) => {
                    tracing::info!(
                        replay = %replay.id,
                        %error,
                        "a replay's end was not recorded: it is not this run's any more"
                    );
                    self.recorded.store(true, Ordering::Relaxed);
                    return true;
                }
                Err(error) => {
                    tracing::warn!(
                        replay = %replay.id,
                        %error,
                        retry_in = ?wait,
                        "cannot record a replay's end; retrying"
                    );
                }
            }
            tokio::select! {
                () = tokio::time::sleep(wait) => {}
                () = self.give_up.cancelled() => return false,
            }
            wait = (wait * 2).min(RETRY_MAX);
        }
        false
    }

    /// The replay's end is in the store.
    fn ended(&self, ended: &Replay) {
        self.recorded.store(true, Ordering::Relaxed);
        let at = ended.finished_at.unwrap_or(ended.updated_at);
        let after = u64::try_from(at.saturating_sub(ended.created_at)).unwrap_or(0);
        let after = Duration::from_micros(after);
        tracing::info!(replay = %ended.id, state = %ended.state, "replay ended");
        (self.runner.metrics).finished(&ended.pipeline, ended.state, after);
    }

    fn masked(&self, failure: ReplayFailure) -> ReplayFailure {
        let mask = |text: String| self.runner.interpolated.mask(text);
        match failure {
            ReplayFailure::Rejected {
                partition,
                offset,
                reason,
            } => ReplayFailure::Rejected {
                partition,
                offset,
                reason: mask(reason),
            },
            ReplayFailure::Fatal(why) => ReplayFailure::Fatal(mask(why)),
            limit @ ReplayFailure::HoldExceeded { .. } => limit,
        }
    }

    /// Nobody can run a replay whose keys do not decode, and it cannot be claimed, so there is no
    /// epoch to fence its end with.
    async fn fail_undecodable(&self, id: &ReplayId) -> Outcome {
        let why = ReplayFailure::Fatal(walle_core::replay::UndecodableKeys.to_string());
        match self.runner.store.fail(id, why).await {
            Ok(_) => {
                tracing::error!(replay = %id, "a replay failed: its stored keys do not decode");
                Outcome::Ended
            }
            Err(error) if refused(&error) => Outcome::Ended,
            Err(error) => {
                tracing::warn!(replay = %id, %error, "cannot fail a replay; retrying");
                Outcome::Later
            }
        }
    }
}

/// Says why a replay failed, if it did, as its record does.
fn log_failure(ended: &Replay) {
    if let Some(failure) = &ended.failure {
        let (error, partition, offset) = failure.to_columns();
        let offset = offset.map(|offset| offset.0);
        tracing::error!(replay = %ended.id, partition, offset, error, "replay failed");
    }
}

/// Resolves with how a run ends if it is stopped within `wait`.
async fn stopped(
    stop: &ReplayStop,
    guard: Option<LeaseGuard>,
    wait: Duration,
) -> Option<ReplayEnd> {
    tokio::select! {
        biased;
        () = Hold::lost(guard) => Some(ReplayEnd::LeaseLost),
        () = stop.cancel.cancelled() => Some(ReplayEnd::Cancelled),
        () = stop.shutdown.cancelled() => Some(ReplayEnd::Shutdown),
        () = tokio::time::sleep(wait) => None,
    }
}

async fn prepare_and_run(
    deliver: Arc<dyn Deliver>,
    request: RunRequest,
) -> Result<ReplayEnd, SetupError> {
    let (stop, guard) = (request.stop.clone(), request.guard.clone());
    let run = tokio::select! {
        biased;
        Some(end) = stopped(&stop, guard, Duration::MAX) => return Ok(end),
        run = deliver.prepare(request) => run?,
    };
    Ok(run.await.end)
}

#[cfg(test)]
mod tests;
