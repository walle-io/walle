//! Running a replay (`walle_core::replay`): its partitions side by side, each by the loop in
//! `partition::replay`, under one rate and one lease.
//!
//! The caller owns the replay's record: it claims the replay, runs [`run_replay`], stores the
//! progress it reports and records how it ended. This module moves the committed offsets of the
//! replay's own consumer group and nothing else. It never touches the pipeline's group, parked
//! changes, or metrics.

use std::collections::BTreeMap;
use std::num::NonZeroU32;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use governor::clock::Clock as _;
use governor::middleware::NoOpMiddleware;
use governor::state::{InMemoryState, NotKeyed};
use governor::{Quota, RateLimiter};
use opentelemetry::metrics::MeterProvider as _;
use opentelemetry::metrics::noop::NoopMeterProvider;
use tokio::sync::Mutex;
use tokio::task::JoinSet;
use tokio::time::{Instant, MissedTickBehavior, interval_at};
use tokio_util::sync::CancellationToken;
use tracing::Instrument as _;
use walle_core::PythonStep;
use walle_core::cluster::LeaseGuard;
use walle_core::control::PauseGate;
use walle_core::health::ReadyFlag;
use walle_core::log::{ConsumerLease, LogError, LogStore, Offset};
use walle_core::replay::{
    KeyMatcher, LossReport, Replay, ReplayCounters, ReplayFailure, ReplayMark, ReplayRange,
    Undelivered, Waiting, replay_scope,
};
use walle_core::schema::SchemaRegistry;
use walle_core::sink::{DeliveryGuarantee, Sink, SinkError, TransactionalSink};
use walle_telemetry::WorkerMetrics;

use crate::no_parking::NoParking;
use crate::partition::{PartitionEnd, PartitionLease, ReplayJob, Tally};
use crate::{
    PartitionFactory, SchemaCache, SinkHandle, StartGate, WorkerConfig, WorkerError, python,
    system_clock,
};

/// How often progress is reported.
const PROGRESS_INTERVAL: Duration = Duration::from_secs(1);

/// Receives what the replay counted since the last call, about once a second while there is
/// something, and always once before [`run_replay`] returns; the calls add up to
/// [`ReplayResult::counters`]. Must not block.
pub type OnProgress = Arc<dyn Fn(ReplayCounters) + Send + Sync>;

/// Receives what an `at_most_once` replay lost ([`LossReport`]), as soon as it is known and also
/// when [`run_replay`]'s future is dropped; see [`ReplayContext::with_on_loss`]. Must not block.
pub type OnLoss = Arc<dyn Fn(LossReport) + Send + Sync>;

/// Receives what the replay waits for from now on, or `None` when it goes on: at the first report
/// of a run, then when it changes, at most once a second; see [`ReplayContext::with_on_waiting`].
/// Must not block.
pub type OnWaiting = Arc<dyn Fn(Option<Waiting>) + Send + Sync>;

/// Receives why the replay fails, as soon as that is certain; see
/// [`ReplayContext::with_on_failure`]. Must not block.
pub type OnFailure = Arc<dyn Fn(&ReplayFailure) + Send + Sync>;

/// Builds the target's transactional sink for the scope it is given, which names the sink's
/// position and its fencing: `SinkRegistry::build_transactional(kind, scope, config)`. The
/// message of an error is stored with the replay, so it must hold no secret.
pub type BuildTransactional =
    Arc<dyn Fn(&str) -> Result<Arc<dyn TransactionalSink>, SinkError> + Send + Sync>;

/// How a replay reaches its target.
#[derive(Clone)]
enum Target {
    Plain(Arc<dyn Sink>),
    Transactional(BuildTransactional),
}

/// What [`run_replay`] delivers with: the pipeline as it is configured now, and the lease the
/// replay runs under.
#[derive(Clone)]
pub struct ReplayContext {
    log: Arc<dyn LogStore>,
    schemas: Arc<dyn SchemaRegistry>,
    target: Target,
    config: WorkerConfig,
    lease: ConsumerLease,
    guard: Option<LeaseGuard>,
    python: Option<Arc<dyn PythonStep>>,
    pause: PauseGate,
    first_run: bool,
    parallelism: usize,
    on_progress: OnProgress,
    on_failure: OnFailure,
    on_loss: OnLoss,
    on_waiting: OnWaiting,
    remaining: Option<Arc<AtomicU64>>,
    jitter_seed: u64,
}

impl ReplayContext {
    /// At most this many partitions run at once, unless [`Self::with_parallelism`] says otherwise.
    pub const DEFAULT_PARALLELISM: usize = 4;

    /// `log` is the view of the pipeline's namespace. `config` is the pipeline's current one, as
    /// its worker has it, except that its `group`, `assignment` and `python` are not used: the
    /// replay has a group of its own, `lease` stands for the assignment, and see
    /// [`Self::with_python`]. `lease.epoch` must be above that of every earlier runner of the
    /// replay; it is also the epoch of the mark the changes carry.
    ///
    /// For a target that delivers `at_least_once` or `at_most_once`; see [`Self::exactly_once`].
    pub fn new(
        log: Arc<dyn LogStore>,
        schemas: Arc<dyn SchemaRegistry>,
        sink: Arc<dyn Sink>,
        config: WorkerConfig,
        lease: ConsumerLease,
    ) -> Self {
        Self::of(log, schemas, Target::Plain(sink), config, lease)
    }

    /// [`Self::new`] for a target that delivers `exactly_once`. It takes how to build the sink,
    /// not a sink: [`run_replay`] builds one for the replay's own scope ([`replay_scope`]), so it
    /// can never open, and so fence, the live pipeline's sessions.
    pub fn exactly_once(
        log: Arc<dyn LogStore>,
        schemas: Arc<dyn SchemaRegistry>,
        build: BuildTransactional,
        config: WorkerConfig,
        lease: ConsumerLease,
    ) -> Self {
        Self::of(log, schemas, Target::Transactional(build), config, lease)
    }

    fn of(
        log: Arc<dyn LogStore>,
        schemas: Arc<dyn SchemaRegistry>,
        target: Target,
        config: WorkerConfig,
        lease: ConsumerLease,
    ) -> Self {
        let jitter_seed = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_nanos() as u64);
        Self {
            log,
            schemas,
            target,
            config,
            lease,
            guard: None,
            python: None,
            pause: PauseGate::never(),
            first_run: false,
            parallelism: Self::DEFAULT_PARALLELISM,
            on_progress: Arc::new(|_| {}),
            on_failure: Arc::new(|_| {}),
            on_loss: Arc::new(|_| {}),
            on_waiting: Arc::new(|_| {}),
            remaining: None,
            jitter_seed,
        }
    }

    /// The guard of the replay's lease (`cluster.mode: distributed`), whose epoch `lease` has.
    /// Every partition runs under it, and stops when it is lost or revoked.
    pub fn with_guard(mut self, guard: LeaseGuard) -> Self {
        self.guard = Some(guard);
        self
    }

    /// The pipeline's Python functions, in a step of the replay's own. Never the live worker's:
    /// the replay tells the step how many partitions it runs ([`PythonStep::hold`]), which would
    /// overwrite the live count. A pipeline whose `config` has functions is not replayed without,
    /// nor one that has none with.
    pub fn with_python(mut self, step: Arc<dyn PythonStep>) -> Self {
        self.python = Some(step);
        self
    }

    /// The pipeline's pause: while it is paused, the replay delivers nothing.
    pub fn with_pause(mut self, gate: PauseGate) -> Self {
        self.pause = gate;
        self
    }

    /// No run of the replay came before this one: it was pending when the caller claimed it. Under
    /// `exactly_once` a sink without a position of the replay is then as expected; otherwise it is
    /// logged, because an earlier run may have stored a transaction that is now stored again.
    pub fn first_run(mut self) -> Self {
        self.first_run = true;
        self
    }

    /// At most `partitions` (at least 1) run at once.
    pub fn with_parallelism(mut self, partitions: usize) -> Self {
        self.parallelism = partitions.max(1);
        self
    }

    /// Report progress to `on_progress`.
    pub fn with_progress(mut self, on_progress: OnProgress) -> Self {
        self.on_progress = on_progress;
        self
    }

    /// Tell `on_failure` of the replay's failure at once, at most one time per run. The run itself
    /// ends only when its other partitions have: one that has committed an `at_most_once` batch
    /// waits for its sink's answer, however long that takes. A process that dies meanwhile must not
    /// lose the failure, because the next run would go on past the change that was not delivered.
    pub fn with_on_failure(mut self, on_failure: OnFailure) -> Self {
        self.on_failure = on_failure;
        self
    }

    /// Tell `on_loss` of the changes no run will deliver although their offsets are committed, each
    /// once: the changes of the WARN lines about them. In the order it is told, the reports belong
    /// into the replay's record ([`walle_core::replay::ReplayStore::record_losses`]).
    pub fn with_on_loss(mut self, on_loss: OnLoss) -> Self {
        self.on_loss = on_loss;
        self
    }

    /// Tell `on_waiting` why the replay does not go on, while it does not: something fails and is
    /// tried again, or a call has not returned for a while. It is told `None` before
    /// [`run_replay`] returns. A pause is not told: the pipeline's control row says so. No message
    /// of an error is, since it can quote row data.
    pub fn with_on_waiting(mut self, on_waiting: OnWaiting) -> Self {
        self.on_waiting = on_waiting;
        self
    }

    /// Keep `remaining` at the number of log entries between the committed cursors and the ends
    /// of the ranges, selected or not: from the start of the run, about once a second, and at its
    /// end.
    pub fn with_remaining(mut self, remaining: Arc<AtomicU64>) -> Self {
        self.remaining = Some(remaining);
        self
    }

    /// Seed the backoff jitter, for reproducible schedules.
    pub fn with_jitter_seed(mut self, seed: u64) -> Self {
        self.jitter_seed = seed;
        self
    }
}

/// The two ways a caller stops a run ([`run_replay`]). The third is the lease guard: a revoke
/// stops it as `shutdown` does, a loss as `cancel` does.
#[derive(Debug, Clone, Default)]
pub struct ReplayStop {
    /// An operator cancelled the replay: end at once, wherever the run is. Under `at_most_once`
    /// a batch that is committed and not delivered yet is given up: logged, and reported as lost.
    pub cancel: CancellationToken,
    /// This process stops, and the replay is resumed later or elsewhere. `at_least_once` ends at
    /// once, and so does `exactly_once`, whose next run finds out whether an interrupted
    /// transaction was stored. Under `at_most_once` a batch whose commit has started is finished
    /// first (the commit, then its one sink call), because no later run would deliver it; nothing
    /// new is read. That wait has no limit of its own: the process's shutdown deadline is its
    /// bound, and `cancel` cuts it short.
    pub shutdown: CancellationToken,
}

/// How a run of a replay ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReplayEnd {
    /// Every range is delivered and committed.
    Completed,
    /// [`ReplayStop::cancel`] fired.
    Cancelled,
    /// [`ReplayStop::shutdown`] fired. The replay can be resumed.
    Shutdown,
    /// The coordinator asked for the lease back; this member still holds it and should release
    /// it. The replay can be resumed.
    Revoked,
    /// This member must not run the replay any more: its lease was lost, or a newer runner took a
    /// partition over. Not a failure of the replay, which another member resumes.
    LeaseLost,
    /// The replay cannot go on. When somebody else ended it meanwhile (a cancel deletes its group
    /// rows), this is how the runner notices, and the record already says so.
    Failed(ReplayFailure),
}

/// What one run of a replay did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplayResult {
    pub end: ReplayEnd,
    /// Input changes of this run (not of the runs before it) whose offsets are committed. Under
    /// `exactly_once` the changes an earlier run stored but died before committing (at most one
    /// transaction) are in no run's count: what became of each is not known any more.
    pub counters: ReplayCounters,
    /// What this run committed and may not have delivered, as [`ReplayContext::with_on_loss`] was
    /// told; always empty except under `at_most_once`.
    pub undelivered: Vec<Undelivered>,
    /// The last offset this run saw committed, for each partition it took over. For tests of where
    /// a run stops: the record's cursors are the group's committed offsets, read by the store.
    pub cursors: BTreeMap<u32, Offset>,
}

/// Deliver what is left of `replay`'s ranges, from each partition's committed cursor, at most
/// `parallelism` partitions at once and at most `replay.rate` selected changes a second in all.
///
/// A partition that is cancelled, shut down, fails or loses the lease stops the others; one that is
/// revoked does not, since they see the revoke themselves. The gravest end is the result's (a
/// failure or a lost lease over a cancel, that over a shutdown or a revoke), the first of equals.
///
/// Under `exactly_once` every selected change is stored once per replay, in the replay's own sink
/// transactions, however often it is interrupted and resumed. See [`ReplayStop`] for how `stop` and
/// the lease end a run early. Dropping the future ends it as `stop.cancel` does.
///
/// Nothing is delivered when the replay cannot run as it is: its keys do not decode, `ctx` is of
/// another pipeline, or its sink cannot be built or does not fit the delivery mode.
pub async fn run_replay(replay: &Replay, ctx: ReplayContext, stop: ReplayStop) -> ReplayResult {
    let tally = Arc::new(Tally::new(
        replay.undelivered.clone(),
        Arc::clone(&ctx.on_loss),
    ));
    let on_progress = Arc::clone(&ctx.on_progress);
    let remaining = ctx.remaining.clone();
    let left = |tally: &Tally| {
        if let Some(remaining) = &remaining {
            remaining.store(tally.remaining(&replay.ranges), Ordering::Relaxed);
        }
    };
    let on_failure = Arc::clone(&ctx.on_failure);
    let on_waiting = Arc::clone(&ctx.on_waiting);
    let mut told = None;
    let mut waits = |waiting: Option<Waiting>| {
        if told.as_ref() != Some(&waiting) {
            on_waiting(waiting.clone());
            told = Some(waiting);
        }
    };
    let mut reported = ReplayCounters::default();
    let mut report = |tally: &Tally, last: bool| {
        let now = tally.counters();
        if last || now != reported {
            on_progress(ReplayCounters {
                delivered: now.delivered - reported.delivered,
                filtered: now.filtered - reported.filtered,
                skipped: now.skipped - reported.skipped,
            });
            reported = now;
        }
    };
    let end = match prepare(replay, ctx) {
        Ok(run) => {
            let mut ticks = interval_at(Instant::now() + PROGRESS_INTERVAL, PROGRESS_INTERVAL);
            ticks.set_missed_tick_behavior(MissedTickBehavior::Delay);
            if remaining.is_some() {
                tokio::select! {
                    () = run.find_cursors(&replay.ranges, &tally) => {}
                    () = stop.fired() => {}
                }
                left(&tally);
            }
            let mut running = std::pin::pin!(run.run(&replay.ranges, &tally, &stop));
            loop {
                tokio::select! {
                    end = &mut running => break end,
                    _ = ticks.tick() => {
                        report(&tally, false);
                        left(&tally);
                        waits(tally.waiting());
                    }
                }
            }
        }
        Err(refused) => {
            let failure = ReplayFailure::Fatal(refused);
            on_failure(&failure);
            ReplayEnd::Failed(failure)
        }
    };
    report(&tally, true);
    left(&tally);
    waits(None);
    // How it ended is the caller's to log: a replay that somebody cancelled can end here as a
    // failure (its hold is gone), and only the record says which of the two it is.
    match &end {
        ReplayEnd::Failed(_) => {
            tracing::info!(replay = %replay.id, end = "Failed", "replay run ended");
        }
        end => tracing::info!(replay = %replay.id, ?end, "replay run ended"),
    }
    ReplayResult {
        end,
        counters: tally.counters(),
        undelivered: tally.undelivered(),
        cursors: tally.cursors(),
    }
}

/// A replay that may run.
struct Run {
    factory: PartitionFactory,
    lease: PartitionLease,
    mark: Arc<ReplayMark>,
    matcher: Arc<KeyMatcher>,
    rate: Option<Arc<Rate>>,
    first_run: bool,
    parallelism: usize,
    on_failure: OnFailure,
}

/// What `replay` runs with, or why it cannot.
fn prepare(replay: &Replay, ctx: ReplayContext) -> Result<Run, String> {
    let mut config = ctx.config;
    if config.pipeline != replay.pipeline {
        return Err(format!(
            "replay {} is of pipeline {}, not {}",
            replay.id, replay.pipeline, config.pipeline
        ));
    }
    match (&ctx.target, config.delivery) {
        (Target::Plain(_), DeliveryGuarantee::ExactlyOnce) => {
            return Err(format!(
                "pipeline {}: exactly_once needs a transactional sink",
                config.pipeline
            ));
        }
        (Target::Transactional(_), delivery) if delivery != DeliveryGuarantee::ExactlyOnce => {
            return Err(format!(
                "pipeline {}: a transactional sink delivers exactly_once, not {delivery}",
                config.pipeline
            ));
        }
        _ => {}
    }
    let sink = match ctx.target {
        Target::Plain(sink) => SinkHandle::Plain(sink),
        Target::Transactional(build) => {
            let scope = replay_scope(&replay.pipeline, &replay.id);
            let sink = build(&scope)
                .map_err(|e| format!("the transactional sink of {scope} cannot be built: {e}"))?;
            SinkHandle::Transactional(sink)
        }
    };
    if config.python.is_some() && ctx.python.is_none() {
        return Err(format!(
            "pipeline {} has Python functions, and the replay was given no step to run them",
            config.pipeline
        ));
    }
    if config.python.is_none() && ctx.python.is_some() {
        return Err(format!(
            "pipeline {} has no Python functions now, but the replay was given a step with some",
            config.pipeline
        ));
    }
    let keys = replay.keys.as_ref().map_err(ToString::to_string)?;
    let matcher = KeyMatcher::new(&replay.tables, keys).map_err(|e| e.to_string())?;
    let rate = match replay.rate {
        None => None,
        Some(rate) => {
            let rate = NonZeroU32::new(rate).ok_or("the replay's rate is 0 changes per second")?;
            Some(Arc::new(Rate::new(rate)))
        }
    };
    config.group = replay.group();
    config.python = ctx.python;
    let mark = ReplayMark {
        id: replay.id.clone(),
        epoch: ctx.lease.epoch,
    };
    let stuck = python::Stuck::new(config.python_max_stuck_calls);
    Ok(Run {
        factory: PartitionFactory {
            log: ctx.log,
            parking: Arc::new(NoParking),
            schemas: Arc::new(SchemaCache::new(ctx.schemas)),
            sink,
            config,
            clock: system_clock(),
            jitter_seed: ctx.jitter_seed,
            // The pipeline's metrics count live delivery only.
            metrics: WorkerMetrics::new(&NoopMeterProvider::new().meter("walle")),
            pause: ctx.pause,
            retention: None,
            python: Arc::new(stuck),
        },
        lease: PartitionLease {
            lease: ctx.lease,
            guard: ctx.guard,
        },
        mark: Arc::new(mark),
        matcher: Arc::new(matcher),
        rate,
        first_run: ctx.first_run,
        parallelism: ctx.parallelism,
        on_failure: ctx.on_failure,
    })
}

impl Run {
    async fn run(self, ranges: &[ReplayRange], tally: &Arc<Tally>, stop: &ReplayStop) -> ReplayEnd {
        let own = ReplayStop {
            cancel: stop.cancel.child_token(),
            shutdown: stop.shutdown.child_token(),
        };
        let mut left = ranges.iter();
        let mut tasks = JoinSet::new();
        let mut ended = None;
        loop {
            let stopping = own.is_fired();
            while !stopping && tasks.len() < self.parallelism {
                let Some(range) = left.next() else { break };
                tasks.spawn(self.partition(*range, tally, &own));
            }
            self.hold(if stopping { 0 } else { tasks.len() });
            let joined = tokio::select! {
                joined = tasks.join_next() => joined,
                // Releases Python calls that wait for a worker process, as a live stop does.
                () = own.fired(), if !stopping => continue,
            };
            let end = match joined {
                None => break,
                Some(Ok(Ok(PartitionEnd::Done))) => continue,
                Some(Ok(Ok(PartitionEnd::Cancelled))) => ReplayEnd::Cancelled,
                Some(Ok(Ok(PartitionEnd::Shutdown))) => ReplayEnd::Shutdown,
                Some(Ok(Ok(PartitionEnd::Revoked))) => ReplayEnd::Revoked,
                Some(Ok(Err(error))) => end_of(error),
                // Nothing aborts the tasks: it panicked. The message may hold anything.
                Some(Err(_)) => ReplayEnd::Failed(ReplayFailure::Fatal(
                    "a partition of the replay panicked".into(),
                )),
            };
            // The others stop too. After a failure they finish what they have committed, as at a
            // shutdown; without the lease, or cancelled, they do not.
            match end {
                ReplayEnd::LeaseLost | ReplayEnd::Cancelled => own.cancel.cancel(),
                // They see the revoke themselves, and hold the lease until they have ended.
                ReplayEnd::Revoked => {}
                _ => own.shutdown.cancel(),
            }
            // The first of the gravest ends says why the run ended: a batch finished during a
            // stop may still fail, and a stop must not hide that.
            if ended.as_ref().is_none_or(|e| gravity(&end) > gravity(e)) {
                // Nothing outweighs a failure, so it is the run's end.
                if let ReplayEnd::Failed(failure) = &end {
                    (self.on_failure)(failure);
                }
                ended = Some(end);
            }
        }
        // Stopped before every range had its turn.
        if left.next().is_some() {
            ended.get_or_insert(if own.cancel.is_cancelled() {
                ReplayEnd::Cancelled
            } else {
                ReplayEnd::Shutdown
            });
        }
        ended.unwrap_or(ReplayEnd::Completed)
    }

    /// Reads where the replay's group is, only to say how much is left: a partition that starts
    /// reads its cursor again. One that cannot be read counts from its range's start until then.
    async fn find_cursors(&self, ranges: &[ReplayRange], tally: &Tally) {
        let PartitionFactory { log, config, .. } = &self.factory;
        for range in ranges {
            if let Ok(Some(cursor)) = log.committed(&config.group, range.partition).await {
                tally.found(range.partition, cursor);
            }
        }
    }

    fn partition(
        &self,
        range: ReplayRange,
        tally: &Arc<Tally>,
        stop: &ReplayStop,
    ) -> impl Future<Output = Result<PartitionEnd, WorkerError>> + Send + 'static {
        let gate = Arc::new(StartGate::new(1, ReadyFlag::detached()));
        let shutdown = stop.shutdown.clone();
        let worker = (self.factory).build(range.partition, self.lease.clone(), shutdown, gate);
        let job = ReplayJob {
            range,
            mark: Arc::clone(&self.mark),
            first_run: self.first_run,
            matcher: Arc::clone(&self.matcher),
            rate: self.rate.clone(),
            tally: Arc::clone(tally),
            cancel: stop.cancel.clone(),
            handing_over: Arc::default(),
        };
        let span = tracing::info_span!(
            "walle.replay",
            pipeline = self.factory.pipeline(),
            replay = %self.mark.id,
            partition = range.partition,
        );
        worker.replay(job).instrument(span)
    }

    fn hold(&self, partitions: usize) {
        if let Some(step) = &self.factory.config.python {
            step.hold(partitions);
        }
    }
}

impl Drop for Run {
    /// Also when the run's future is dropped.
    fn drop(&mut self) {
        self.hold(0);
    }
}

impl ReplayStop {
    fn is_fired(&self) -> bool {
        self.cancel.is_cancelled() || self.shutdown.is_cancelled()
    }

    async fn fired(&self) {
        tokio::select! {
            () = self.cancel.cancelled() => {}
            () = self.shutdown.cancelled() => {}
        }
    }
}

/// Which of two partitions' ends the run reports: the higher one.
fn gravity(end: &ReplayEnd) -> u8 {
    match end {
        ReplayEnd::Completed => 0,
        ReplayEnd::Shutdown | ReplayEnd::Revoked => 1,
        ReplayEnd::Cancelled => 2,
        ReplayEnd::LeaseLost | ReplayEnd::Failed(_) => 3,
    }
}

fn end_of(error: WorkerError) -> ReplayEnd {
    ReplayEnd::Failed(match error {
        // Fenced in the log or at the sink: only a newer runner of the replay does either.
        WorkerError::LeaseLost { .. }
        | WorkerError::Log(LogError::ConsumerFenced { .. })
        | WorkerError::SinkFenced { .. } => return ReplayEnd::LeaseLost,
        WorkerError::ReplayRejected {
            partition,
            offset,
            reason,
        } => ReplayFailure::Rejected {
            partition,
            offset: Offset(offset),
            reason,
        },
        error => ReplayFailure::Fatal(error.to_string()),
    })
}

/// Tokio's clock, so that the limiter and the waits for it agree (also in a test that pauses
/// time).
#[derive(Clone)]
struct TokioClock(Instant);

impl governor::clock::Clock for TokioClock {
    type Instant = Duration;

    fn now(&self) -> Duration {
        self.0.elapsed()
    }
}

/// The changes a replay may deliver per second, over all its partitions.
pub(crate) struct Rate {
    limiter: RateLimiter<NotKeyed, InMemoryState, TokioClock, NoOpMiddleware<Duration>>,
    clock: TokioClock,
    burst: NonZeroU32,
    /// Held while waiting, so partitions take turns: a large take needs the whole allowance,
    /// which small ones would keep using up before it.
    turn: Mutex<()>,
}

impl Rate {
    fn new(per_second: NonZeroU32) -> Self {
        let clock = TokioClock(Instant::now());
        let limiter = RateLimiter::direct_with_clock(Quota::per_second(per_second), clock.clone());
        // A new limiter allows a second's worth at once. Spend it, so that a run (each resume
        // of a replay is one) starts at the rate, not above it.
        let _ = limiter.check_n(per_second);
        Self {
            limiter,
            clock,
            burst: per_second,
            turn: Mutex::new(()),
        }
    }

    /// The most that can be taken at once: one second's worth.
    pub(crate) fn burst(&self) -> usize {
        self.burst.get() as usize
    }

    /// Wait until `changes` (at most [`Self::burst`]) more may be delivered.
    pub(crate) async fn take(&self, changes: usize) {
        let changes = u32::try_from(changes).unwrap_or(u32::MAX);
        let Some(changes) = NonZeroU32::new(changes.min(self.burst.get())) else {
            return;
        };
        let _turn = self.turn.lock().await;
        // `Err` only for more than the burst.
        while let Ok(Err(early)) = self.limiter.check_n(changes) {
            tokio::time::sleep(early.wait_time_from(self.clock.now())).await;
        }
    }
}
