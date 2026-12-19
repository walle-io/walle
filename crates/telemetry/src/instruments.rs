//! The walle instrument set. Names, units and attributes are a public contract.

use std::time::Duration;

use opentelemetry::KeyValue;
use opentelemetry::metrics::{Counter, Gauge, Histogram, Meter, UpDownCounter};
use walle_core::log::{AppendObserver, AppendPhase};

use crate::retention::RetentionMetrics;

/// Latency histogram boundaries, in seconds. Finer between 5 ms and 300 ms, where the pipeline's
/// latencies sit.
pub const LATENCY_BOUNDARIES: [f64; 29] = [
    0.001, 0.0025, 0.005, 0.0075, 0.01, 0.015, 0.02, 0.025, 0.03, 0.04, 0.05, 0.06, 0.075, 0.09,
    0.1, 0.125, 0.15, 0.175, 0.2, 0.25, 0.3, 0.4, 0.5, 0.75, 1.0, 2.5, 5.0, 10.0, 30.0,
];

/// Boundaries of the events-per-batch histogram.
pub const BATCH_EVENT_BOUNDARIES: [f64; 6] = [1.0, 10.0, 100.0, 1_000.0, 10_000.0, 100_000.0];

/// 16 KiB to 1 GiB: a bucket below and above what `backfill.chunk_bytes` allows.
pub const CHUNK_BYTES_BOUNDARIES: [f64; 9] = [
    16_384.0,
    65_536.0,
    262_144.0,
    1_048_576.0,
    4_194_304.0,
    16_777_216.0,
    67_108_864.0,
    268_435_456.0,
    1_073_741_824.0,
];

fn counter(meter: &Meter, name: &'static str, description: &'static str) -> Counter<u64> {
    meter
        .u64_counter(name)
        .with_description(description)
        .build()
}

pub(crate) fn seconds(
    meter: &Meter,
    name: &'static str,
    description: &'static str,
) -> Histogram<f64> {
    meter
        .f64_histogram(name)
        .with_unit("s")
        .with_description(description)
        .with_boundaries(LATENCY_BOUNDARIES.to_vec())
        .build()
}

pub(crate) fn gauge(meter: &Meter, name: &'static str, description: &'static str) -> Gauge<i64> {
    meter.i64_gauge(name).with_description(description).build()
}

fn bytes_gauge(meter: &Meter, name: &'static str, description: &'static str) -> Gauge<i64> {
    meter
        .i64_gauge(name)
        .with_unit("By")
        .with_description(description)
        .build()
}

/// Source side. Attributes: `source` on all; `status` on `slot_wal_status`; `reason` on
/// `restarts`; `table` on `schema_registrations`.
#[derive(Clone, Debug)]
pub struct SourceMetrics {
    pub changes: Counter<u64>,
    pub batch_events: Histogram<f64>,
    pub batch_duration: Histogram<f64>,
    /// Newest minus oldest `txn.commit_ts` of a destination batch.
    pub batch_fill: Histogram<f64>,
    pub receive_latency: Histogram<f64>,
    pub slot_lag: Gauge<i64>,
    pub slot_lag_time: Gauge<f64>,
    pub slot_safe_wal_size: Gauge<i64>,
    /// 1 for the current status.
    pub slot_wal_status: Gauge<i64>,
    pub restarts: Counter<u64>,
    pub schema_registrations: Counter<u64>,
    /// The backfill manager's instruments; it runs inside the reader of its source.
    pub backfill: BackfillMetrics,
}

impl SourceMetrics {
    pub fn new(meter: &Meter) -> Self {
        Self {
            changes: counter(
                meter,
                "walle.source.changes",
                "Changes received from the source",
            ),
            batch_events: meter
                .f64_histogram("walle.source.batch.events")
                .with_description("Events per etl batch")
                .with_boundaries(BATCH_EVENT_BOUNDARIES.to_vec())
                .build(),
            batch_duration: seconds(
                meter,
                "walle.source.batch.duration",
                "Convert, register and emit time of one batch",
            ),
            batch_fill: seconds(
                meter,
                "walle.source.batch.fill",
                "Newest minus oldest source commit timestamp of one batch",
            ),
            receive_latency: seconds(
                meter,
                "walle.source.receive.latency",
                "Source commit timestamp to write_events",
            ),
            slot_lag: bytes_gauge(
                meter,
                "walle.source.slot.lag",
                "Replication slot lag behind the current WAL position",
            ),
            slot_lag_time: meter
                .f64_gauge("walle.source.slot.lag.time")
                .with_unit("s")
                .with_description("pg_stat_replication flush lag")
                .build(),
            slot_safe_wal_size: bytes_gauge(
                meter,
                "walle.source.slot.safe_wal_size",
                "WAL the slot can still retain before it is invalidated",
            ),
            slot_wal_status: gauge(
                meter,
                "walle.source.slot.wal_status",
                "1 for the slot's current wal_status",
            ),
            restarts: counter(meter, "walle.source.restarts", "In-process source restarts"),
            schema_registrations: counter(
                meter,
                "walle.schema.registrations",
                "Table schema versions registered",
            ),
            backfill: BackfillMetrics::new(meter),
        }
    }
}

/// Backfill side. Attributes: `source` on all; `table` on `rows`, `chunks`, `evicted`,
/// `followups` and `estimated_rows`; `range` (the key range's number) on `rows`, `chunks`,
/// `evicted`, `followups`, `chunk_duration` and `chunk_bytes` only for a backfill of more than
/// one range; `source` only on `active`, `ranges_active`, `throttle_limit` and `throttle_state`;
/// `outcome` (`emitted`, `abandoned`, `failed`) on `chunks`, with `reason` (`lingering`,
/// `history_gap`, `schema_mismatch`, `key_changed`, `yield_to_ddl`) on abandoned chunks;
/// `outcome` (`queued`, `emitted`, `absent`, `requeued`, `gave_up`) on `followups`; `phase`
/// (`select`, `wait`, `emit`) on `chunk_duration`; `signal` on `throttle_events` and
/// `throttle_signal_unavailable`.
#[derive(Clone, Debug)]
pub struct BackfillMetrics {
    /// Rows dispatched (after eviction) and durable.
    pub rows: Counter<u64>,
    pub chunks: Counter<u64>,
    /// Chunk rows dropped because the stream had a newer change.
    pub evicted: Counter<u64>,
    /// Keys read again because a partial update evicted them, by outcome.
    pub followups: Counter<u64>,
    /// Time per chunk phase; `wait` is the wait for the stream frontier.
    pub chunk_duration: Histogram<f64>,
    /// Bytes per chunk read: the received text of its replicated columns.
    pub chunk_bytes: Histogram<f64>,
    /// Running backfills in this reader.
    pub active: Gauge<i64>,
    /// `pg_class.reltuples` of the table when its backfill started.
    pub estimated_rows: Gauge<i64>,
    /// Key ranges being read across the reader's backfills.
    pub ranges_active: Gauge<i64>,
    /// Chunk reads the throttle allows at once.
    pub throttle_limit: Gauge<i64>,
    /// The throttle's state: 0 running, 1 throttled, 2 paused.
    pub throttle_state: Gauge<i64>,
    /// Throttle steps that lowered or paused the reads, by the `signal` behind them.
    pub throttle_events: Counter<u64>,
    /// Throttle intervals a configured signal could not be read in (hidden by the role's
    /// privileges), by `signal`.
    pub throttle_signal_unavailable: Counter<u64>,
}

impl BackfillMetrics {
    pub fn new(meter: &Meter) -> Self {
        Self {
            rows: meter
                .u64_counter("walle.backfill.rows")
                .with_unit("{row}")
                .with_description("Backfill rows dispatched (after eviction)")
                .build(),
            chunks: meter
                .u64_counter("walle.backfill.chunks")
                .with_unit("{chunk}")
                .with_description("Backfill chunks by outcome")
                .build(),
            evicted: meter
                .u64_counter("walle.backfill.evicted")
                .with_unit("{row}")
                .with_description(
                    "Backfill chunk rows dropped because the stream had a newer change",
                )
                .build(),
            followups: meter
                .u64_counter("walle.backfill.followups")
                .with_unit("{row}")
                .with_description(
                    "Backfill keys read again after a partial update evicted them, by outcome",
                )
                .build(),
            chunk_duration: seconds(
                meter,
                "walle.backfill.chunk.duration",
                "Time per backfill chunk phase",
            ),
            chunk_bytes: meter
                .f64_histogram("walle.backfill.chunk.bytes")
                .with_unit("By")
                .with_description("Bytes per backfill chunk read")
                .with_boundaries(CHUNK_BYTES_BOUNDARIES.to_vec())
                .build(),
            active: meter
                .i64_gauge("walle.backfill.active")
                .with_unit("{backfill}")
                .with_description("Running backfills in this reader")
                .build(),
            estimated_rows: meter
                .i64_gauge("walle.backfill.estimated_rows")
                .with_unit("{row}")
                .with_description("pg_class.reltuples of the table when its backfill started")
                .build(),
            ranges_active: meter
                .i64_gauge("walle.backfill.ranges.active")
                .with_unit("{range}")
                .with_description("Key ranges of backfills being read in this reader")
                .build(),
            throttle_limit: meter
                .i64_gauge("walle.backfill.throttle.limit")
                .with_unit("{read}")
                .with_description("Backfill chunk reads the throttle allows at once")
                .build(),
            throttle_state: meter
                .i64_gauge("walle.backfill.throttle.state")
                .with_unit("1")
                .with_description("Backfill throttle state: 0 running, 1 throttled, 2 paused")
                .build(),
            throttle_events: meter
                .u64_counter("walle.backfill.throttle.events")
                .with_unit("{event}")
                .with_description("Backfill throttle steps that lowered or paused the reads")
                .build(),
            throttle_signal_unavailable: meter
                .u64_counter("walle.backfill.throttle.signal_unavailable")
                .with_unit("{interval}")
                .with_description(
                    "Backfill throttle intervals a configured signal could not be read in",
                )
                .build(),
        }
    }
}

/// Log side. Attributes: `outcome` on append/commit durations; `phase` on `append_phase`; `group`
/// and `partition` on `lag`.
#[derive(Clone, Debug)]
pub struct LogMetrics {
    pub append_duration: Histogram<f64>,
    pub append_phase: Histogram<f64>,
    /// From an append returning `Ok` to the first read in this process that returns its last
    /// offset.
    pub visible_latency: Histogram<f64>,
    pub append_changes: Counter<u64>,
    pub commit_duration: Histogram<f64>,
    /// Changes: end minus committed.
    pub lag: Gauge<i64>,
    /// The janitor's: size, backlogs, trims, floors and orphans.
    pub retention: RetentionMetrics,
}

impl LogMetrics {
    pub fn new(meter: &Meter) -> Self {
        Self {
            append_duration: seconds(meter, "walle.log.append.duration", "Log append time"),
            append_phase: seconds(
                meter,
                "walle.log.append.phase.duration",
                "Time inside one log append, by phase",
            ),
            visible_latency: seconds(
                meter,
                "walle.log.visible.latency",
                "Append returning Ok to the first read returning its last offset",
            ),
            append_changes: counter(
                meter,
                "walle.log.append.changes",
                "Changes appended to the log",
            ),
            commit_duration: seconds(meter, "walle.log.commit.duration", "Offset commit time"),
            lag: gauge(
                meter,
                "walle.log.lag",
                "Changes between the log end and the committed offset",
            ),
            retention: RetentionMetrics::new(meter),
        }
    }
}

impl AppendObserver for LogMetrics {
    fn phase(&self, phase: AppendPhase, elapsed: Duration) {
        self.append_phase.record(
            elapsed.as_secs_f64(),
            &[KeyValue::new("phase", phase.as_str())],
        );
    }
}

/// Worker side. Attributes: `pipeline` on all; `phase` on `phase_duration`; `sink` on delivery
/// metrics and `transactions`; `outcome` on `deliveries`, `retries` and `transactions`; `path`
/// (`log` | `retry`) on `transactions`; `status` on parked metrics; `reason` on `tombstones` and `filtered`;
/// `stage` and `action` (`dead` | `skip`) on `transform_errors`; `function` (a column rule's
/// name) on `transform_duration` and `transform_outputs`; `enrichment` (its name) on the
/// `enrich_*` metrics, and `kind` (`timeout` | `query` | `connect`) on `enrich_errors`;
/// `function` (a Python function's name) on `python_timeouts`. A Python function's own time and
/// outputs are `transform_duration` and `transform_outputs` with `function` = `py:<name>`.
#[derive(Clone, Debug)]
pub struct WorkerMetrics {
    pub read_latency: Histogram<f64>,
    pub delivery_latency: Histogram<f64>,
    pub delivery_duration: Histogram<f64>,
    pub phase_duration: Histogram<f64>,
    pub deliveries: Counter<u64>,
    /// exactly_once sink transactions, by path and outcome.
    pub transactions: Counter<u64>,
    pub retries: Counter<u64>,
    pub parked: Counter<u64>,
    pub parked_messages: Gauge<i64>,
    pub parked_bytes: Gauge<i64>,
    pub tombstones: Counter<u64>,
    /// Changes a pipeline's table, op or filter selection left out, by `reason`.
    pub filtered: Counter<u64>,
    /// Transform failures, by `stage` and `action`.
    pub transform_errors: Counter<u64>,
    /// Time spent in one column rule's step per batch, by `function`.
    pub transform_duration: Histogram<f64>,
    /// Changes one column rule produced, by `function`.
    pub transform_outputs: Counter<u64>,
    /// One enrichment lookup (one per enrichment per batch), by `enrichment`.
    pub enrich_duration: Histogram<f64>,
    /// Distinct join values looked up, by `enrichment`.
    pub enrich_keys: Counter<u64>,
    /// Rows the lookups matched, by `enrichment`.
    pub enrich_rows: Counter<u64>,
    /// Failed lookups, by `enrichment` and `kind`.
    pub enrich_errors: Counter<u64>,
    /// 1 while an enrichment's query is prepared, 0 while it is not (its database unreachable at
    /// start), by `enrichment`.
    pub enrich_ready: Gauge<i64>,
    /// Python calls abandoned past their timeout, by `function`.
    pub python_timeouts: Counter<u64>,
    /// Abandoned Python calls whose thread has not returned yet (stuck), per pipeline.
    pub python_stuck_calls: Gauge<i64>,
    pub discard_block_stalls: Counter<u64>,
    pub partitions_stalled: UpDownCounter<i64>,
    /// Log entries a worker skipped to its group's `discard: old` floor, by `pipeline` and
    /// `reason` (the limit: `max_messages`, `max_bytes`, `max_age`).
    pub discarded: Counter<u64>,
}

impl WorkerMetrics {
    pub fn new(meter: &Meter) -> Self {
        Self {
            read_latency: seconds(
                meter,
                "walle.worker.read.latency",
                "Source commit timestamp to read from the log",
            ),
            delivery_latency: seconds(
                meter,
                "walle.delivery.latency",
                "Source commit timestamp to sink acknowledgement",
            ),
            delivery_duration: seconds(meter, "walle.delivery.duration", "One deliver call"),
            phase_duration: seconds(
                meter,
                "walle.worker.phase.duration",
                "Time per worker tick phase",
            ),
            deliveries: counter(meter, "walle.deliveries", "Changes by delivery outcome"),
            transactions: counter(
                meter,
                "walle.transactions",
                "exactly_once sink transactions by path and outcome",
            ),
            retries: counter(meter, "walle.retries", "Retry-path attempts"),
            parked: counter(meter, "walle.parked", "Changes parked"),
            parked_messages: gauge(meter, "walle.parked.messages", "Parked messages by status"),
            parked_bytes: bytes_gauge(meter, "walle.parked.bytes", "Parked bytes by status"),
            tombstones: counter(meter, "walle.tombstones", "Changes tombstoned"),
            filtered: counter(
                meter,
                "walle.filtered",
                "Changes filtered out of a pipeline, by reason",
            ),
            transform_errors: counter(
                meter,
                "walle.transform.errors",
                "Transform failures by stage and action",
            ),
            transform_duration: seconds(
                meter,
                "walle.transform.duration",
                "Time in one column rule per batch, by function",
            ),
            transform_outputs: counter(
                meter,
                "walle.transform.outputs",
                "Changes a column rule produced, by function",
            ),
            enrich_duration: seconds(
                meter,
                "walle.enrich.duration",
                "One enrichment lookup, by enrichment",
            ),
            enrich_keys: counter(
                meter,
                "walle.enrich.keys",
                "Distinct join values looked up, by enrichment",
            ),
            enrich_rows: counter(
                meter,
                "walle.enrich.rows",
                "Rows enrichment lookups matched, by enrichment",
            ),
            enrich_errors: counter(
                meter,
                "walle.enrich.errors",
                "Failed enrichment lookups, by enrichment and kind",
            ),
            enrich_ready: gauge(
                meter,
                "walle.enrich.ready",
                "1 when an enrichment's query is prepared, 0 when not, by enrichment",
            ),
            python_timeouts: counter(
                meter,
                "walle.python.timeouts",
                "Python calls abandoned past their timeout, by function",
            ),
            python_stuck_calls: gauge(
                meter,
                "walle.python.stuck_calls",
                "Abandoned Python calls whose thread has not returned yet",
            ),
            discard_block_stalls: counter(
                meter,
                "walle.discard.block.stalls",
                "Stall episodes of a discard-blocked partition",
            ),
            partitions_stalled: meter
                .i64_up_down_counter("walle.partitions.stalled")
                .with_description("Partitions currently stalled")
                .build(),
            discarded: meter
                .u64_counter("walle.log.discarded")
                .with_unit("{entry}")
                .with_description("Log entries a pipeline skipped to its discard floor, by reason")
                .build(),
        }
    }
}

/// A pipeline's Python functions (plan 16c), outside the worker: their load-time and schema
/// change type checks (P5, P6). Attributes: `pipeline` and `function` (the function's name).
#[derive(Clone, Debug)]
pub struct PythonMetrics {
    /// 1 while a function's types are stale: it failed its type check after a schema change,
    /// or one of its tables has no schema yet (loaded unchecked); 0 once a check passes.
    pub typecheck_failed: Gauge<i64>,
}

impl PythonMetrics {
    pub fn new(meter: &Meter) -> Self {
        Self {
            typecheck_failed: gauge(
                meter,
                "walle.transform.typecheck.failed",
                "1 while a Python function's types are stale: it failed its type check after a schema \
                 change, or is unchecked (a table of it has no schema yet); 0 once a check passes",
            ),
        }
    }
}

/// A pipeline's process pool of Python children (plan 16e, W12). Attributes: `pipeline` on
/// all; `function` (the function's name, `""` for an idle child) and `reason` (`timeout`,
/// `crash` or `memory`) on `kills`. A dry run's or `walle dev`'s pool records none (D11).
#[derive(Clone, Debug)]
pub struct PoolMetrics {
    /// The pipeline's live children.
    pub workers: Gauge<i64>,
    /// Children killed under a call (or idle, for memory), by function and reason.
    pub kills: Counter<u64>,
    /// Children started to replace one that died or was killed.
    pub restarts: Counter<u64>,
}

impl PoolMetrics {
    pub fn new(meter: &Meter) -> Self {
        Self {
            workers: gauge(
                meter,
                "walle.python.pool.workers",
                "Live Python worker processes of a pipeline's pool",
            ),
            kills: counter(
                meter,
                "walle.python.pool.kills",
                "Python worker processes killed, by function and reason",
            ),
            restarts: counter(
                meter,
                "walle.python.pool.restarts",
                "Python worker processes started to replace one that died or was killed",
            ),
        }
    }
}

/// The developer loop's dry runs and sample exports (plan 16d, D11), by the API. Attributes:
/// `pipeline`, `kind` (`dry_run` or `export`) and `outcome` (`ok`, `error` or `busy`). A dry run
/// records nothing under the pipeline's `walle.transform.*` or delivery instruments.
#[derive(Clone, Debug)]
pub struct DevloopMetrics {
    pub runs: Counter<u64>,
}

impl DevloopMetrics {
    pub fn new(meter: &Meter) -> Self {
        Self {
            runs: counter(
                meter,
                "walle.devloop.runs",
                "Dry runs and sample exports of a pipeline, by kind and outcome",
            ),
        }
    }
}

/// NATS sink side. Attributes: `stream` on `duplicates`; `event` (`connected`, `disconnected`,
/// `server_error`, `slow_consumer`, `lame_duck`, `client_error`) on `connection_events`.
#[derive(Clone, Debug)]
pub struct NatsMetrics {
    /// Publish acks with `duplicate: true`: JetStream already held the message id.
    pub duplicates: Counter<u64>,
    pub connection_events: Counter<u64>,
}

impl NatsMetrics {
    pub fn new(meter: &Meter) -> Self {
        Self {
            duplicates: counter(
                meter,
                "walle.nats.duplicates",
                "NATS publish acks reporting a duplicate message id",
            ),
            connection_events: counter(
                meter,
                "walle.nats.connection.events",
                "NATS client connection events",
            ),
        }
    }
}

/// Request-level retries of the batch sinks (SQS, SNS): one per request attempt retried
/// inside a delivery. Attributes: `sink` (the sink kind) and `reason`.
#[derive(Clone, Debug)]
pub struct SinkRequestMetrics {
    pub retries: Counter<u64>,
}

impl SinkRequestMetrics {
    pub fn new(meter: &Meter) -> Self {
        Self {
            retries: counter(
                meter,
                "walle.sink.request.retries",
                "Sink requests retried inside a delivery, by sink and reason",
            ),
        }
    }
}

#[cfg(test)]
mod tests {
    use opentelemetry::KeyValue;

    use super::*;
    use crate::testing::MetricsCapture;

    #[tokio::test]
    async fn pool_metrics_record_by_pipeline() {
        let capture = MetricsCapture::new();
        let metrics = PoolMetrics::new(&capture.meter());
        let pipeline = KeyValue::new("pipeline", "p");
        metrics.workers.record(2, std::slice::from_ref(&pipeline));
        metrics.kills.add(
            1,
            &[
                pipeline.clone(),
                KeyValue::new("function", "f"),
                KeyValue::new("reason", "timeout"),
            ],
        );
        metrics.restarts.add(1, std::slice::from_ref(&pipeline));
        let snapshot = capture.collect().await;
        assert_eq!(
            snapshot.gauge("walle.python.pool.workers", &[("pipeline", "p")]),
            Some(2.0)
        );
        assert_eq!(
            snapshot.counter(
                "walle.python.pool.kills",
                &[("pipeline", "p"), ("function", "f"), ("reason", "timeout")]
            ),
            Some(1.0)
        );
        assert_eq!(
            snapshot.counter("walle.python.pool.restarts", &[("pipeline", "p")]),
            Some(1.0)
        );
    }

    #[tokio::test]
    async fn sink_request_retries_count_by_sink_and_reason() {
        let capture = MetricsCapture::new();
        let metrics = SinkRequestMetrics::new(&capture.meter());
        let attrs = [
            KeyValue::new("sink", "sqs"),
            KeyValue::new("reason", "throttled"),
        ];
        metrics.retries.add(1, &attrs);
        metrics.retries.add(2, &attrs);
        let snapshot = capture.collect().await;
        assert_eq!(
            snapshot.counter(
                "walle.sink.request.retries",
                &[("sink", "sqs"), ("reason", "throttled")]
            ),
            Some(3.0)
        );
    }
}
