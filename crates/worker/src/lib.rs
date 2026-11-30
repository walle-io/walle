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

mod partition;
mod policy;
mod recorder;
pub mod schemas;

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use opentelemetry::metrics::MeterProvider as _;
use opentelemetry::metrics::noop::NoopMeterProvider;
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;
use walle_core::SourceId;
use walle_core::control::PauseGate;
use walle_core::health::ReadyFlag;
use walle_core::log::{ConsumerGroup, ConsumerLease, LogError, LogStore};
use walle_core::parking::{ParkError, ParkingStore};
use walle_core::retention::LogRetention;
use walle_core::schema::SchemaRegistry;
use walle_core::sink::{DeliveryGuarantee, Sink, TransactionalSink};
use walle_telemetry::WorkerMetrics;
use walle_transform::Transform;

pub use policy::{
    Clock, Discard, Exhausted, FailurePolicy, INFRA_RETRY, ParkLimits, RetryPolicy, backoff,
    system_clock,
};

use partition::PartitionWorker;
use policy::Jitter;
use recorder::Recorder;
pub use schemas::SchemaCache;

#[derive(Debug, Clone)]
pub struct WorkerConfig {
    /// The pipeline this worker delivers for; scopes its parked changes and tombstones.
    pub pipeline: String,
    pub group: ConsumerGroup,
    pub lease: ConsumerLease,
    /// Static assignment (spike): the partitions this worker consumes.
    pub partitions: Vec<u32>,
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
}

impl WorkerConfig {
    pub const DEFAULT_MAX_BATCH: usize = 500;

    /// All of `partitions`, every source, `at_least_once`, default batch size and failure
    /// policy, a sink with per-message outcomes, and the identity transform.
    pub fn new(
        pipeline: impl Into<String>,
        group: ConsumerGroup,
        lease: ConsumerLease,
        partitions: Vec<u32>,
    ) -> Self {
        Self {
            pipeline: pipeline.into(),
            group,
            lease,
            partitions,
            max_batch: Self::DEFAULT_MAX_BATCH,
            source: None,
            delivery: DeliveryGuarantee::AtLeastOnce,
            failure: FailurePolicy::default(),
            per_message_outcome: true,
            sink_kind: "unknown".into(),
            transform: Arc::new(Transform::identity()),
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
    /// A parking-store error that retrying cannot fix.
    #[error("parking store: {0}")]
    Parking(#[from] ParkError),
    /// exactly_once: the sink's committed offset and walle's cannot both be right. Never resolved
    /// silently: an operator decides.
    #[error("partition {partition}: sink and walle disagree: {detail}")]
    SinkDiverged { partition: u32, detail: String },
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
    fn new(partitions: usize, flag: ReadyFlag) -> Self {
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
        }
    }

    /// Record into `metrics` instead of the default no-op meter.
    pub fn with_metrics(mut self, metrics: WorkerMetrics) -> Self {
        self.metrics = metrics;
        self
    }

    /// Set `flag` once every partition has started (read its start offset, or opened its sink
    /// session under `exactly_once`). It is never cleared: a partition error stops the run.
    pub fn with_readiness(mut self, flag: ReadyFlag) -> Self {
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

    /// One task per partition. A partition that hits an error retrying cannot fix (a fenced or
    /// otherwise invalid log operation, a non-backend parking error, a sink breaking its outcome
    /// contract) stops the whole worker: the remaining partitions are cancelled and that first
    /// error is returned once they have stopped. Sink errors never stop the run under
    /// `at_least_once`; they park. Under `exactly_once` a fenced session, a fatal open error and
    /// a disagreement between the sink's committed offset and walle's stop it too. Otherwise
    /// returns `Ok` after `shutdown` fires.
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
        let shutdown = shutdown.child_token();
        let gate = Arc::new(StartGate::new(
            self.config.partitions.len(),
            self.readiness.clone(),
        ));
        let mut tasks = JoinSet::new();
        for &partition in &self.config.partitions {
            let partition_worker = PartitionWorker::new(
                Arc::clone(&self.log),
                Arc::clone(&self.parking),
                Arc::clone(&self.schemas),
                self.sink.clone(),
                self.config.clone(),
                partition,
                shutdown.clone(),
                Arc::clone(&self.clock),
                Jitter::new(self.jitter_seed ^ u64::from(partition).wrapping_mul(0x9E37_79B9)),
                Recorder::new(
                    self.metrics.clone(),
                    &self.config.pipeline,
                    &self.config.sink_kind,
                ),
                Arc::clone(&gate),
                self.pause.clone(),
                self.retention.clone(),
            );
            tasks.spawn(partition_worker.run());
        }

        let mut first_error = None;
        while let Some(joined) = tasks.join_next().await {
            match joined {
                Ok(Ok(())) => {}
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
        first_error.map_or(Ok(()), Err)
    }
}
