//! Worker: reads the durable log per partition and delivers it to a sink, preserving per-key
//! order.
//!
//! One sequential task per partition. Under `at_least_once` a change the sink fails is *parked*
//! (see `walle_core::parking`) and its key is blocked: later changes of that key are parked behind
//! it, while every other key keeps flowing, and the log offset advances past the whole batch once
//! its failures are parked. Parked changes are redelivered per key in log order with backoff; a
//! fatal error or exhausted retries make a change dead (`exhausted` decides whether a dead change
//! keeps blocking its key). Under `at_most_once` the offset is committed before delivery and
//! failures are only tombstoned. Under `exactly_once` ([`Worker::exactly_once`]) each partition
//! opens a fencing session of a transactional sink, reconciles walle's committed offset with the
//! sink's, and advances the sink's offset only in transactions that carry the batch with it;
//! walle's committed offset follows the sink's.
//!
//! Before delivery every change gets its table schema from the schema registry (`schemas`).
//!
//! A worker configured with a source delivers only that source's changes and commits past the
//! others' (partitions are shared by all sources).
//!
//! **Transform.** The pipeline's [`Transform`] (`walle_transform`) runs in two places. Table and
//! op selection runs when a batch is read, before schema resolution: a deselected change is
//! committed past with its batch and counted in `walle.filtered`. The CEL filter, the route and
//! the column projection run right after schema resolution, on every path (log and retry), so
//! the sink only ever receives transformed changes while the parked store always holds a change
//! as read from the log: the transform re-runs at redelivery, and a parked change the current
//! transform filters out is removed (counted), never delivered (ruling R4). A filtered change is
//! simply absent: per-key order of the delivered changes is unchanged. A transform error follows
//! `on_transform_error`: `dead` parks the change dead with `last_error` `"<stage>: <message>"`
//! (under `at_most_once`, which parks nothing, it is tombstoned `transform_failed`); `skip`
//! tombstones it `transform_skipped`. Both are counted in `walle.transform.errors` and logged at
//! WARN, at most once a minute per partition. The identity transform (no transform fields set)
//! is short-circuited: no runner call, no extra clone, no `transform` phase sample.
//!
//! **Fan-out** (T1, T6). The transform may turn one change into several outputs (`explode`),
//! numbered by `output_index` from 0. They are delivered in the change's slot, in order, each with
//! the change's group key and log offset (so `Delivery::offsets` repeats the offset per output),
//! and they are one unit: the change's outcome is that of its first output that was not
//! delivered, in output order. Under `at_least_once` a failed output parks the change once, as
//! read, and redelivery runs the transform again and sends every output again; outputs the sink
//! already took are deduplicated by their idempotency keys, which include `output_index` (T2).
//! Under `at_most_once` the change is tombstoned once, however many of its outputs failed. Under
//! `exactly_once` (R10) each transaction holds at most `max_batch` outputs, cut at input
//! boundaries, and one input whose fan-out exceeds `max_batch` outputs fails under
//! `on_transform_error`.
//!
//! **Replay** ([`run_replay`]). A stored range of the log delivered again, under a consumer group
//! of its own, through the same selection, transform and sink calls. It parks and tombstones
//! nothing: a change that cannot be delivered ends it. Under `exactly_once` it has a sink position
//! of its own too, so it neither moves nor fences the live one.
//!
//! **Python** (T5 step 5). A pipeline's Python functions ([`WorkerConfig::python`], a
//! [`PythonStep`] so the worker needs no interpreter) run after the built-ins and before the
//! route, on a blocking thread, each call under its function's timeout. A call past it is
//! abandoned (its result is never used) and fails its change retryably; while the pipeline's
//! abandoned calls that have not returned reach [`WorkerConfig::python_max_stuck_calls`], its
//! partitions make no call and deliver nothing past the Python step ([`Worker::python_status`]).

mod assignment;
pub mod chain;
mod no_parking;
mod partition;
mod policy;
mod python;
mod recorder;
mod replay;
pub mod schemas;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use opentelemetry::metrics::MeterProvider as _;
use opentelemetry::metrics::noop::NoopMeterProvider;
use tokio::sync::watch;
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;
use walle_core::control::PauseGate;
use walle_core::health::ReadyFlag;
use walle_core::log::{ConsumerGroup, ConsumerLease, LogError, LogId, LogStore};
use walle_core::parking::{ParkError, ParkingStore};
use walle_core::retention::LogRetention;
use walle_core::schema::SchemaRegistry;
use walle_core::sink::{DeliveryGuarantee, Sink, TransactionalSink};
use walle_core::{Enricher, PythonStep, RouteField, SourceId};
use walle_telemetry::WorkerMetrics;
use walle_transform::Transform;

pub use assignment::{Assignment, PartitionStatus};
pub use partition::IDLE_WAIT;
pub use policy::{
    Clock, Discard, Exhausted, FailurePolicy, INFRA_RETRY, ParkLimits, RetryPolicy, backoff,
    system_clock,
};
pub use python::PythonStatus;
#[cfg(feature = "testing")]
pub use python::python_jobs_on_this_thread;
pub use replay::{
    BuildTransactional, OnFailure, OnLoss, OnProgress, OnWaiting, ReplayContext, ReplayEnd,
    ReplayResult, ReplayStop, run_replay,
};
/// Re-exported from walle-core, where it lives so readers can use it too.
pub use walle_core::cluster::LeaseHandback;

use partition::{PartitionLease, PartitionWorker};
use policy::Jitter;
use recorder::Recorder;
pub use schemas::SchemaCache;

#[derive(Clone)]
pub struct WorkerConfig {
    /// The pipeline this worker delivers for; scopes its parked changes and tombstones.
    pub pipeline: String,
    pub group: ConsumerGroup,
    /// Which partitions this worker consumes, and under which consumer lease: a fixed list with
    /// one lease (`cluster.mode: single`), or the partitions this member holds leases for.
    pub assignment: Assignment,
    pub max_batch: usize,
    /// Deliver only changes of this source. Other sources' changes in the same partitions are
    /// skipped (never delivered) and committed past. `None` delivers every change.
    pub source: Option<SourceId>,
    pub delivery: DeliveryGuarantee,
    pub failure: FailurePolicy,
    /// The sink's [`SinkCapabilities::per_message_outcome`](walle_core::sink::SinkCapabilities).
    /// When `false`, a failed batch holding several keys is redelivered one key at a time so only
    /// the keys that really fail are parked.
    pub per_message_outcome: bool,
    /// The sink kind, as the `sink` attribute of the delivery metrics.
    pub sink_kind: String,
    /// The pipeline's transform: table/op selection, CEL filter and route, column projection.
    /// [`Transform::identity`] (the default) leaves every change untouched at no cost.
    pub transform: Arc<Transform>,
    /// Answers the lookups of the transform's enrichments, one per enrichment per batch. Only
    /// consulted when the transform has an enrichment; a pipeline that has one but no enricher
    /// fails each lookup as a retryable failure (fail closed: never delivered unenriched).
    pub enricher: Option<Arc<dyn Enricher>>,
    /// The pipeline's Python functions (T5 step 5), run after the built-ins and before the
    /// route; `None` (the default) has no Python step and costs nothing.
    pub python: Option<Arc<dyn PythonStep>>,
    /// The most Python calls of the pipeline that may be stuck (abandoned past their timeout,
    /// their thread not returned yet) before the pipeline halts until one returns (P7, R2).
    /// Default 1; 0 counts as 1.
    pub python_max_stuck_calls: usize,
    /// The sink's route fields, which a Python output's route may set (R18).
    pub route_fields: &'static [RouteField],
}

/// Every field, the enricher by presence only (it is not `Debug`).
impl std::fmt::Debug for WorkerConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WorkerConfig")
            .field("pipeline", &self.pipeline)
            .field("group", &self.group)
            .field("assignment", &self.assignment)
            .field("max_batch", &self.max_batch)
            .field("source", &self.source)
            .field("delivery", &self.delivery)
            .field("failure", &self.failure)
            .field("per_message_outcome", &self.per_message_outcome)
            .field("sink_kind", &self.sink_kind)
            .field("transform", &self.transform)
            .field("enricher", &self.enricher.as_ref().map(|_| "<enricher>"))
            .field("python", &self.python.as_ref().map(|p| p.functions()))
            .field("python_max_stuck_calls", &self.python_max_stuck_calls)
            .field("route_fields", &self.route_fields)
            .finish()
    }
}

impl WorkerConfig {
    pub const DEFAULT_MAX_BATCH: usize = 500;
    pub const DEFAULT_PYTHON_MAX_STUCK_CALLS: usize = 1;

    /// All of `partitions` under `lease` ([`Assignment::Static`]), every source,
    /// `at_least_once`, default batch size and failure policy, a sink with per-message outcomes,
    /// the identity transform, no enricher and no Python functions.
    pub fn new(
        pipeline: impl Into<String>,
        group: ConsumerGroup,
        lease: ConsumerLease,
        partitions: Vec<u32>,
    ) -> Self {
        Self {
            pipeline: pipeline.into(),
            group,
            assignment: Assignment::Static { partitions, lease },
            max_batch: Self::DEFAULT_MAX_BATCH,
            source: None,
            delivery: DeliveryGuarantee::AtLeastOnce,
            failure: FailurePolicy::default(),
            per_message_outcome: true,
            sink_kind: "unknown".into(),
            transform: Arc::new(Transform::identity()),
            enricher: None,
            python: None,
            python_max_stuck_calls: Self::DEFAULT_PYTHON_MAX_STUCK_CALLS,
            route_fields: &[],
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum WorkerError {
    /// The sink returned an outcome whose length differs from its batch (`offset` is the batch's
    /// first change): which changes it delivered is unknown.
    #[error("fatal sink error on partition {partition} at offset {offset}: {message}")]
    Fatal {
        partition: u32,
        offset: u64,
        message: String,
    },
    /// A log error that retrying cannot fix, notably `ConsumerFenced` (another worker owns the
    /// partition now).
    #[error(transparent)]
    Log(#[from] LogError),
    /// A parking-store error that retrying cannot fix, notably `Fenced` (a newer owner claimed
    /// the partition; the write was refused in the store, like `ConsumerFenced` for commits).
    #[error("parking store: {0}")]
    Parking(#[from] ParkError),
    /// exactly_once: the sink's committed offset and walle's cannot both be right. Never resolved
    /// silently: an operator decides.
    #[error("partition {partition}: sink and walle disagree: {detail}")]
    SinkDiverged { partition: u32, detail: String },
    /// exactly_once: the sink's committed offset (`sink`) is past the end of walle's log for the
    /// partition, so it was stored against another log: a new system DB (a move to another
    /// backend) or one restored from a backup. Resuming at it would skip the entries the new log
    /// writes below it, so the partition refuses before it delivers anything or moves walle's
    /// committed offset (a group with no offset first joins at the log start, which skips
    /// nothing). There is no override: the remedy is a new sink position.
    #[error(
        "pipeline {pipeline}, partition {partition}: the sink has committed offset {sink} but \
         walle's log ends at {end} (walle has committed {walle}): the sink's position belongs to \
         another log (a new or restored system DB), and resuming at it would skip entries; \
         nothing was delivered. Give the pipeline a new sink position (Kafka: new \
         `transactions.group_prefix` and `transactions.transactional_id_prefix`; NATS: a new \
         `transactions.offsets_prefix`), then restart"
    )]
    SinkAheadOfLog {
        pipeline: String,
        partition: u32,
        sink: u64,
        walle: u64,
        end: u64,
    },
    /// exactly_once: the sink's committed offset (`sink`) carries the identity of another walle
    /// log (`sink_log`) than this system DB's (`walle_log`): a new, moved or replaced system DB.
    /// Checked before divergence and the log's end (decision L6), since it explains both.
    /// Resuming would skip or misattribute entries, so the partition refuses before it delivers
    /// anything or moves walle's committed offset (a group with no offset first joins at the log
    /// start, which skips nothing). There is no override: the remedy is a new sink position.
    #[error(
        "pipeline {pipeline}, partition {partition}: the sink's committed position (offset \
         {sink}) belongs to walle log {sink_log}, but this system DB's log is {walle_log} (a \
         new, moved or replaced system DB); resuming at it would skip or misattribute entries; \
         nothing was delivered. Give the pipeline a new sink position (Kafka: new \
         `transactions.group_prefix` and `transactions.transactional_id_prefix`; NATS: a new \
         `transactions.offsets_prefix`), then restart"
    )]
    SinkLogMismatch {
        pipeline: String,
        partition: u32,
        sink: u64,
        sink_log: LogId,
        walle_log: LogId,
    },
    /// exactly_once: the sink's committed offset (`sink`) carries no log identity (written
    /// before walle recorded them), and this log (`walle_log`) did not hold the pipeline's
    /// consumer group when it gained its identity (decision L3): a new or replaced system DB.
    /// Checked after divergence and the log's end (an unidentified offset past the end is
    /// [`WorkerError::SinkAheadOfLog`]). Resuming could skip entries, so the partition refuses
    /// before it delivers anything or moves walle's committed offset (a group with no offset first
    /// joins at the log start, which skips nothing). There is no override: the remedy is a new
    /// sink position.
    #[error(
        "pipeline {pipeline}, partition {partition}: the sink's committed position (offset \
         {sink}) was written before walle recorded log identities, and walle log {walle_log} \
         did not hold this pipeline's offsets when it gained its identity (a new or replaced \
         system DB); resuming at it could skip entries; nothing was delivered. Give the \
         pipeline a new sink position (Kafka: new `transactions.group_prefix` and \
         `transactions.transactional_id_prefix`; NATS: a new `transactions.offsets_prefix`), \
         then restart"
    )]
    SinkPositionUnidentified {
        pipeline: String,
        partition: u32,
        sink: u64,
        walle_log: LogId,
    },
    /// exactly_once: a newer session of the sink owns the partition.
    #[error("partition {partition}: fenced by a newer sink session: {message}")]
    SinkFenced { partition: u32, message: String },
    /// exactly_once: opening the sink session failed with a fatal error.
    #[error("partition {partition}: opening the sink failed: {message}")]
    SinkOpen { partition: u32, message: String },
    /// The delivery guarantee does not match the kind of sink the worker was built with.
    #[error("worker misconfigured: {0}")]
    Misconfigured(String),
    /// The worker's next offset was trimmed (the log starts at `start`) and no `discard: old`
    /// floor of its group explains it: retention deleted entries the pipeline still needed.
    /// Forgetting the group while the pipeline runs (`walle log forget-group`, or the automatic
    /// forget of an orphan) does this; otherwise it is a bug. Never skipped silently.
    #[error(
        "offset {offset} of partition {partition} was trimmed while this pipeline still needed \
         it (the log starts at {start}); its consumer group was forgotten while it ran (`walle \
         log forget-group`, or the automatic forget of an orphaned group), or this is a bug, \
         please report it"
    )]
    LogTruncated {
        partition: u32,
        offset: u64,
        start: u64,
    },
    /// [`Assignment::Leased`] only: the partition's lease guard is no longer valid (its deadline
    /// passed or the coordinator marked it lost), so this member must not act on the partition
    /// any more. Never returned by [`Worker::run`]: the partition hands the lease back.
    #[error("partition {partition}: the lease was lost")]
    LeaseLost { partition: u32 },
    /// A replay met a change that cannot be delivered: the sink rejected it, its transform
    /// failed under `on_transform_error: dead`, or (`at_most_once`) anything kept it from the
    /// sink. `reason` has no row data. Never returned by [`Worker::run`].
    #[error(
        "replay: the change at offset {offset} of partition {partition} was not delivered: {reason}"
    )]
    ReplayRejected {
        partition: u32,
        offset: u64,
        reason: String,
    },
    /// A replay cannot read its range as it was created. Never returned by [`Worker::run`].
    #[error("replay: partition {partition}: {detail}")]
    ReplayBroken { partition: u32, detail: String },
    /// [`Assignment::Leased`] only: the partition's task panicked. It halts like a fatal error
    /// (the member keeps the lease and restarts it with backoff) instead of ending the process.
    /// Never returned by [`Worker::run`]. In `cluster.mode: single` a panic still fails the run.
    #[error("partition {partition}: the partition task panicked: {message}")]
    Panicked { partition: u32, message: String },
}

/// The sink a worker delivers to: a plain sink (`at_least_once`, `at_most_once`) or a
/// transactional one (`exactly_once`).
#[derive(Clone)]
pub(crate) enum SinkHandle {
    Plain(Arc<dyn Sink>),
    Transactional(Arc<dyn TransactionalSink>),
}

impl SinkHandle {
    pub(crate) fn kind(&self) -> &'static str {
        match self {
            Self::Plain(sink) => sink.kind(),
            Self::Transactional(sink) => sink.kind(),
        }
    }
}

/// Counts the partitions that have not started yet; sets the flag when the last one does.
pub(crate) struct StartGate {
    remaining: AtomicUsize,
    flag: ReadyFlag,
}

impl StartGate {
    pub(crate) fn new(partitions: usize, flag: ReadyFlag) -> Self {
        if partitions == 0 {
            flag.set(true);
        }
        Self {
            remaining: AtomicUsize::new(partitions),
            flag,
        }
    }

    /// One partition started.
    pub(crate) fn started(&self) {
        if self.remaining.fetch_sub(1, Ordering::Relaxed) == 1 {
            self.flag.set(true);
        }
    }
}

pub struct Worker {
    log: Arc<dyn LogStore>,
    parking: Arc<dyn ParkingStore>,
    schemas: Arc<SchemaCache>,
    sink: SinkHandle,
    config: WorkerConfig,
    clock: Clock,
    jitter_seed: u64,
    metrics: WorkerMetrics,
    readiness: ReadyFlag,
    pause: PauseGate,
    retention: Option<Arc<dyn LogRetention>>,
    status: watch::Sender<BTreeMap<u32, PartitionStatus>>,
    python: Arc<python::Stuck>,
}

impl Worker {
    /// A worker whose pipeline delivers `at_least_once` or `at_most_once` through `sink`.
    pub fn new(
        log: Arc<dyn LogStore>,
        parking: Arc<dyn ParkingStore>,
        schemas: Arc<dyn SchemaRegistry>,
        sink: Arc<dyn Sink>,
        config: WorkerConfig,
    ) -> Self {
        Self::build(log, parking, schemas, SinkHandle::Plain(sink), config)
    }

    /// A worker whose pipeline delivers exactly once through `sink`.
    pub fn exactly_once(
        log: Arc<dyn LogStore>,
        parking: Arc<dyn ParkingStore>,
        schemas: Arc<dyn SchemaRegistry>,
        sink: Arc<dyn TransactionalSink>,
        config: WorkerConfig,
    ) -> Self {
        Self::build(
            log,
            parking,
            schemas,
            SinkHandle::Transactional(sink),
            config,
        )
    }

    fn build(
        log: Arc<dyn LogStore>,
        parking: Arc<dyn ParkingStore>,
        schemas: Arc<dyn SchemaRegistry>,
        sink: SinkHandle,
        config: WorkerConfig,
    ) -> Self {
        let jitter_seed = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_nanos() as u64);
        let python = Arc::new(python::Stuck::new(config.python_max_stuck_calls));
        Self {
            log,
            parking,
            schemas: Arc::new(SchemaCache::new(schemas)),
            sink,
            config,
            clock: system_clock(),
            jitter_seed,
            metrics: WorkerMetrics::new(&NoopMeterProvider::new().meter("walle")),
            readiness: ReadyFlag::detached(),
            pause: PauseGate::never(),
            retention: None,
            status: watch::channel(BTreeMap::new()).0,
            python,
        }
    }

    /// Record into `metrics` instead of the default no-op meter.
    pub fn with_metrics(mut self, metrics: WorkerMetrics) -> Self {
        self.metrics = metrics;
        self
    }

    /// Set `flag` once every partition has started (read its start offset, or opened its sink
    /// session under `exactly_once`). It is never cleared: a partition error stops the run.
    /// Under [`Assignment::Leased`] it is set once the first guard map has been applied, whatever
    /// the partitions it holds (none included).
    ///
    /// The flag also reports the pipeline's Python step as degraded while it is
    /// ([`PythonStatus::degraded_reasons`]: a stuck call, a function unchecked or failing its
    /// type check); that never clears it.
    pub fn with_readiness(mut self, flag: ReadyFlag) -> Self {
        flag.watch_degraded(Arc::new(self.python_status()));
        self.readiness = flag;
        self
    }

    /// Pause while `gate` is paused (D19); [`PauseGate::never`] by default. Each partition checks
    /// it at the top of its loop, before the tick that would expire, redeliver parked changes
    /// and read the log: no sink call, sink transaction or uncommitted batch is open there, so a
    /// batch in flight when the pause arrives finishes and commits first (under `exactly_once`
    /// the pause falls between sink transactions); under `at_least_once` it is checked again
    /// between redelivering parked changes and reading the log. While paused a partition reads, delivers and
    /// parks nothing, holds no transaction open and keeps its readiness; it waits for the resume
    /// or `shutdown`.
    pub fn with_pause(mut self, gate: PauseGate) -> Self {
        self.pause = gate;
        self
    }

    /// Record skips to a `discard: old` floor in `retention` (D9, D10): its
    /// [`LogRetention::record_skip`] writes the exact range a partition skipped. Without it (the
    /// default, for logs nothing trims) a partition whose next offset was trimmed stops, even
    /// below a floor, as it could not record the skip.
    pub fn with_retention(mut self, retention: Arc<dyn LogRetention>) -> Self {
        self.retention = Some(retention);
        self
    }

    /// Use `clock` instead of the system clock for parking times (`now`, due times, expiry).
    pub fn with_clock(mut self, clock: Clock) -> Self {
        self.clock = clock;
        self
    }

    /// Seed the backoff jitter, for reproducible schedules.
    pub fn with_jitter_seed(mut self, seed: u64) -> Self {
        self.jitter_seed = seed;
        self
    }

    /// The partitions this worker runs under [`Assignment::Leased`], with their lease epochs and
    /// whether each is halted (a fatal error it retries with backoff while it keeps the lease).
    /// Updated as partitions start, halt, restart and stop. Stays empty under
    /// [`Assignment::Static`], where a fatal error stops the run instead.
    pub fn partition_status(&self) -> watch::Receiver<BTreeMap<u32, PartitionStatus>> {
        self.status.subscribe()
    }

    /// The pipeline's Python step as the worker sees it: its stuck calls and, while one is
    /// stuck, the degraded reason. Always available; without functions nothing is ever stuck.
    pub fn python_status(&self) -> PythonStatus {
        PythonStatus {
            stuck: Arc::clone(&self.python),
            step: self.config.python.clone(),
        }
    }

    /// One task per partition.
    ///
    /// Under [`Assignment::Static`], a partition that hits an error retrying cannot fix (a fenced
    /// or otherwise invalid log operation, a non-backend parking error, a sink breaking its
    /// outcome contract) stops the whole worker: the remaining partitions are cancelled and that
    /// first error is returned once they have stopped. Sink errors never stop the run under
    /// `at_least_once`; they park. Under `exactly_once` a fenced session, a fatal open error and
    /// a disagreement between the sink's committed offset and walle's stop it too. Otherwise
    /// returns `Ok` after `shutdown` fires.
    ///
    /// Under [`Assignment::Leased`] the worker runs the partitions this member holds (see
    /// `assignment`): it starts a partition when its guard appears, and each partition stops on
    /// its own when its lease is revoked or lost, handing the lease back. Partition errors never
    /// stop the run: they stop or halt that partition only. Readiness is set once the first guard
    /// map has been applied (a member holding nothing is ready). Returns `Ok` after `shutdown`
    /// fires and every partition has stopped.
    ///
    /// Returns [`WorkerError::Misconfigured`] at once, before touching any partition, when the
    /// delivery guarantee does not match the sink: `exactly_once` needs
    /// [`Worker::exactly_once`], which accepts nothing else.
    pub async fn run(&self, shutdown: CancellationToken) -> Result<(), WorkerError> {
        let delivery = self.config.delivery;
        let exactly_once = delivery == DeliveryGuarantee::ExactlyOnce;
        match &self.sink {
            SinkHandle::Plain(_) if exactly_once => {
                return Err(WorkerError::Misconfigured(format!(
                    "pipeline {}: exactly_once needs a transactional sink",
                    self.config.pipeline
                )));
            }
            SinkHandle::Transactional(_) if !exactly_once => {
                return Err(WorkerError::Misconfigured(format!(
                    "pipeline {}: a transactional sink delivers exactly_once, not {delivery}",
                    self.config.pipeline
                )));
            }
            _ => {}
        }
        match &self.config.assignment {
            Assignment::Static { partitions, lease } => {
                self.run_static(partitions, lease, shutdown).await
            }
            Assignment::Leased {
                member,
                guards,
                handback,
            } => {
                assignment::run_leased(
                    self,
                    member,
                    guards.clone(),
                    Arc::clone(handback),
                    shutdown,
                )
                .await;
                Ok(())
            }
        }
    }

    async fn run_static(
        &self,
        partitions: &[u32],
        lease: &ConsumerLease,
        shutdown: CancellationToken,
    ) -> Result<(), WorkerError> {
        let shutdown = shutdown.child_token();
        let gate = Arc::new(StartGate::new(partitions.len(), self.readiness.clone()));
        self.hold(partitions.len());
        let mut tasks = JoinSet::new();
        for &partition in partitions {
            let partition_worker = self.factory().build(
                partition,
                PartitionLease {
                    lease: lease.clone(),
                    guard: None,
                },
                shutdown.clone(),
                Arc::clone(&gate),
            );
            tasks.spawn(partition_worker.run());
        }

        let mut first_error = None;
        let mut stopping = false;
        loop {
            let joined = tokio::select! {
                joined = tasks.join_next() => match joined {
                    Some(joined) => joined,
                    None => break,
                },
                // Stopping: the Python step releases calls waiting for a worker process now
                // (R7), so the tasks can stop even while its pool has none.
                () = shutdown.cancelled(), if !stopping => {
                    stopping = true;
                    self.hold(0);
                    continue;
                }
            };
            match joined {
                Ok(Ok(_)) => {}
                Ok(Err(e)) => {
                    tracing::error!(error = %e, "partition stopped");
                    shutdown.cancel();
                    first_error.get_or_insert(e);
                }
                Err(join) => {
                    // Nothing aborts these tasks, so a failed join is a panic: propagate it.
                    std::panic::resume_unwind(join.into_panic());
                }
            }
        }
        self.hold(0);
        first_error.map_or(Ok(()), Err)
    }

    /// Tells the pipeline's Python step how many partitions this worker runs now
    /// ([`PythonStep::hold`]).
    pub(crate) fn hold(&self, partitions: usize) {
        if let Some(step) = &self.config.python {
            step.hold(partitions);
        }
    }

    /// Builds this worker's partition tasks.
    pub(crate) fn factory(&self) -> PartitionFactory {
        PartitionFactory {
            log: Arc::clone(&self.log),
            parking: Arc::clone(&self.parking),
            schemas: Arc::clone(&self.schemas),
            sink: self.sink.clone(),
            config: self.config.clone(),
            clock: Arc::clone(&self.clock),
            jitter_seed: self.jitter_seed,
            metrics: self.metrics.clone(),
            pause: self.pause.clone(),
            retention: self.retention.clone(),
            python: Arc::clone(&self.python),
        }
    }
}

/// Everything a partition task is built from, owned (a leased partition restarts its task).
#[derive(Clone)]
pub(crate) struct PartitionFactory {
    log: Arc<dyn LogStore>,
    parking: Arc<dyn ParkingStore>,
    schemas: Arc<SchemaCache>,
    sink: SinkHandle,
    config: WorkerConfig,
    clock: Clock,
    jitter_seed: u64,
    metrics: WorkerMetrics,
    pause: PauseGate,
    retention: Option<Arc<dyn LogRetention>>,
    python: Arc<python::Stuck>,
}

impl PartitionFactory {
    pub(crate) fn pipeline(&self) -> &str {
        &self.config.pipeline
    }

    /// The task of one partition under `lease`, stopping when `shutdown` fires.
    pub(crate) fn build(
        &self,
        partition: u32,
        lease: PartitionLease,
        shutdown: CancellationToken,
        gate: Arc<StartGate>,
    ) -> PartitionWorker {
        PartitionWorker::new(
            Arc::clone(&self.log),
            Arc::clone(&self.parking),
            Arc::clone(&self.schemas),
            self.sink.clone(),
            self.config.clone(),
            partition,
            lease,
            shutdown,
            Arc::clone(&self.clock),
            Jitter::new(self.jitter_seed ^ u64::from(partition).wrapping_mul(0x9E37_79B9)),
            Recorder::new(
                self.metrics.clone(),
                &self.config.pipeline,
                &self.config.sink_kind,
            ),
            gate,
            self.pause.clone(),
            self.retention.clone(),
            Arc::clone(&self.python),
        )
    }
}
