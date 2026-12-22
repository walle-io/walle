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
    KeyMatcher, Replay, ReplayCounters, ReplayFailure, ReplayMark, ReplayRange,
};
use walle_core::schema::SchemaRegistry;
use walle_core::sink::{DeliveryGuarantee, Sink};
use walle_telemetry::WorkerMetrics;

use crate::no_parking::NoParking;
use crate::partition::{PartitionLease, ReplayJob, Tally};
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

/// What [`run_replay`] delivers with: the pipeline as it is configured now, and the lease the
/// replay runs under.
#[derive(Clone)]
pub struct ReplayContext {
    log: Arc<dyn LogStore>,
    schemas: Arc<dyn SchemaRegistry>,
    sink: SinkHandle,
    config: WorkerConfig,
    lease: ConsumerLease,
    guard: Option<LeaseGuard>,
    python: Option<Arc<dyn PythonStep>>,
    pause: PauseGate,
    parallelism: usize,
    on_progress: OnProgress,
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
    pub fn new(
        log: Arc<dyn LogStore>,
        schemas: Arc<dyn SchemaRegistry>,
        sink: Arc<dyn Sink>,
        config: WorkerConfig,
        lease: ConsumerLease,
    ) -> Self {
        let jitter_seed = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_nanos() as u64);
        Self {
            log,
            schemas,
            sink: SinkHandle::Plain(sink),
            config,
            lease,
            guard: None,
            python: None,
            pause: PauseGate::never(),
            parallelism: Self::DEFAULT_PARALLELISM,
            on_progress: Arc::new(|_| {}),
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
    /// overwrite the live count. A pipeline whose `config` has functions is not replayed without.
    pub fn with_python(mut self, step: Arc<dyn PythonStep>) -> Self {
        self.python = Some(step);
        self
    }

    /// The pipeline's pause: while it is paused, the replay delivers nothing.
    pub fn with_pause(mut self, gate: PauseGate) -> Self {
        self.pause = gate;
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

    /// Seed the backoff jitter, for reproducible schedules.
    pub fn with_jitter_seed(mut self, seed: u64) -> Self {
        self.jitter_seed = seed;
        self
    }
}

/// How a run of a replay ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReplayEnd {
    /// Every range is delivered and committed.
    Completed,
    /// The caller's token fired. The replay can be resumed.
    Cancelled,
    /// This member must not run the replay any more: its lease was lost or asked back, or a newer
    /// runner took a partition over. Not a failure of the replay, which another member resumes.
    LeaseLost,
    /// The replay cannot go on. When somebody else ended it meanwhile (a cancel deletes its group
    /// rows), this is how the runner notices, and the record already says so.
    Failed(ReplayFailure),
}

/// What one run of a replay did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplayResult {
    pub end: ReplayEnd,
    /// Input changes of this run (not of the runs before it) whose offsets are committed.
    pub counters: ReplayCounters,
    /// The last offset this run saw committed, for each partition it took over.
    pub cursors: BTreeMap<u32, Offset>,
}

/// Deliver what is left of `replay`'s ranges, from each partition's committed cursor, at most
/// `parallelism` partitions at once and at most `replay.rate` selected changes a second in all.
///
/// The first partition that does not complete stops the others, and its end is the result's.
/// Firing `cancel` ends the run promptly wherever it waits. Dropping the future stops it too.
///
/// Nothing is delivered when the replay cannot run as it is: its keys do not decode, `ctx` is of
/// another pipeline, or the target delivers `exactly_once`, which a replay does not support yet.
pub async fn run_replay(
    replay: &Replay,
    ctx: ReplayContext,
    cancel: CancellationToken,
) -> ReplayResult {
    let tally = Arc::new(Tally::default());
    let on_progress = Arc::clone(&ctx.on_progress);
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
            let mut running = std::pin::pin!(run.run(&replay.ranges, &tally, cancel));
            loop {
                tokio::select! {
                    end = &mut running => break end,
                    _ = ticks.tick() => report(&tally, false),
                }
            }
        }
        Err(refused) => ReplayEnd::Failed(ReplayFailure::Fatal(refused)),
    };
    report(&tally, true);
    match &end {
        ReplayEnd::Failed(failure) => {
            let (error, partition, offset) = failure.to_columns();
            let offset = offset.map(|offset| offset.0);
            tracing::error!(replay = %replay.id, partition, offset, error, "replay failed");
        }
        end => tracing::info!(replay = %replay.id, ?end, "replay run ended"),
    }
    ReplayResult {
        end,
        counters: tally.counters(),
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
    parallelism: usize,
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
    if config.delivery == DeliveryGuarantee::ExactlyOnce {
        return Err(format!(
            "pipeline {} delivers exactly_once, which a replay does not support yet",
            config.pipeline
        ));
    }
    if config.python.is_some() && ctx.python.is_none() {
        return Err(format!(
            "pipeline {} has Python functions, and the replay was given no step to run them",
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
            sink: ctx.sink,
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
        parallelism: ctx.parallelism,
    })
}

impl Run {
    async fn run(
        self,
        ranges: &[ReplayRange],
        tally: &Arc<Tally>,
        cancel: CancellationToken,
    ) -> ReplayEnd {
        let stop = cancel.child_token();
        let mut left = ranges.iter();
        let mut tasks = JoinSet::new();
        let mut ended = None;
        loop {
            while !stop.is_cancelled() && tasks.len() < self.parallelism {
                let Some(range) = left.next() else { break };
                tasks.spawn(self.partition(*range, tally, &stop));
            }
            self.hold(if stop.is_cancelled() { 0 } else { tasks.len() });
            let joined = tokio::select! {
                joined = tasks.join_next() => joined,
                // Releases Python calls that wait for a worker process, as a live stop does.
                () = stop.cancelled(), if !stop.is_cancelled() => continue,
            };
            let end = match joined {
                None => break,
                Some(Ok(Ok(true))) => continue,
                Some(Ok(Ok(false))) => ReplayEnd::Cancelled,
                Some(Ok(Err(error))) => end_of(error),
                // Nothing aborts the tasks: it panicked. The message may hold anything.
                Some(Err(_)) => ReplayEnd::Failed(ReplayFailure::Fatal(
                    "a partition of the replay panicked".into(),
                )),
            };
            stop.cancel();
            // The first partition to end early says why; the others were told to stop.
            if ended.as_ref().is_none_or(|e| *e == ReplayEnd::Cancelled) {
                ended = Some(end);
            }
        }
        // Cancelled before every range had its turn.
        if left.next().is_some() {
            ended.get_or_insert(ReplayEnd::Cancelled);
        }
        ended.unwrap_or(ReplayEnd::Completed)
    }

    fn partition(
        &self,
        range: ReplayRange,
        tally: &Arc<Tally>,
        stop: &CancellationToken,
    ) -> impl Future<Output = Result<bool, WorkerError>> + Send + 'static {
        let gate = Arc::new(StartGate::new(1, ReadyFlag::detached()));
        let worker = self
            .factory
            .build(range.partition, self.lease.clone(), stop.clone(), gate);
        let job = ReplayJob {
            range,
            mark: Arc::clone(&self.mark),
            matcher: Arc::clone(&self.matcher),
            rate: self.rate.clone(),
            tally: Arc::clone(tally),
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

fn end_of(error: WorkerError) -> ReplayEnd {
    ReplayEnd::Failed(match error {
        WorkerError::LeaseLost { .. } | WorkerError::Log(LogError::ConsumerFenced { .. }) => {
            return ReplayEnd::LeaseLost;
        }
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
