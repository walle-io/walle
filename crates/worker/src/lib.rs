//! Worker: reads the durable log per partition and delivers it to a sink, preserving per-key
//! order.
//!
//! One sequential task per partition. Under `at_least_once` a change the sink fails is *parked*
//! (see `walle_core::parking`) and its key is blocked: later changes of that key are parked behind
//! it, while every other key keeps flowing, and the log offset advances past the whole batch once
//! its failures are parked. Parked changes are redelivered per key in log order with backoff; a
//! fatal error or exhausted retries make a change dead (`exhausted` decides whether a dead change
//! keeps blocking its key). Under `at_most_once` the offset is committed before delivery and
//! failures are only tombstoned.
//!
//! Before delivery every change gets its table schema from the schema registry (`schemas`).
//!
//! A worker configured with a source delivers only that source's changes and commits past the
//! others' (partitions are shared by all sources).

mod partition;
mod policy;
mod recorder;
pub mod schemas;

use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use opentelemetry::metrics::MeterProvider as _;
use opentelemetry::metrics::noop::NoopMeterProvider;
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;
use walle_core::SourceId;
use walle_core::log::{ConsumerGroup, ConsumerLease, LogError, LogStore};
use walle_core::parking::{ParkError, ParkingStore};
use walle_core::schema::SchemaRegistry;
use walle_core::sink::{DeliveryGuarantee, Sink};
use walle_telemetry::WorkerMetrics;

pub use policy::{
    Clock, Discard, Exhausted, FailurePolicy, INFRA_RETRY, ParkLimits, RetryPolicy, backoff,
    system_clock,
};

use partition::PartitionWorker;
use policy::Jitter;
use recorder::Recorder;
use schemas::SchemaCache;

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
}

impl WorkerConfig {
    pub const DEFAULT_MAX_BATCH: usize = 500;

    /// All of `partitions`, every source, `at_least_once`, default batch size and failure
    /// policy, and a sink with per-message outcomes.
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
}

pub struct Worker {
    log: Arc<dyn LogStore>,
    parking: Arc<dyn ParkingStore>,
    schemas: Arc<SchemaCache>,
    sink: Arc<dyn Sink>,
    config: WorkerConfig,
    clock: Clock,
    jitter_seed: u64,
    metrics: WorkerMetrics,
}

impl Worker {
    pub fn new(
        log: Arc<dyn LogStore>,
        parking: Arc<dyn ParkingStore>,
        schemas: Arc<dyn SchemaRegistry>,
        sink: Arc<dyn Sink>,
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
        }
    }

    /// Record into `metrics` instead of the default no-op meter.
    pub fn with_metrics(mut self, metrics: WorkerMetrics) -> Self {
        self.metrics = metrics;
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
    /// error is returned once they have stopped. Sink errors never stop the run; they park.
    /// Otherwise returns `Ok` after `shutdown` fires.
    pub async fn run(&self, shutdown: CancellationToken) -> Result<(), WorkerError> {
        let shutdown = shutdown.child_token();
        let mut tasks = JoinSet::new();
        for &partition in &self.config.partitions {
            let partition_worker = PartitionWorker::new(
                Arc::clone(&self.log),
                Arc::clone(&self.parking),
                Arc::clone(&self.schemas),
                Arc::clone(&self.sink),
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
