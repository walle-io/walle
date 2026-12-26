//! Records one partition's [`WorkerMetrics`]. Attribute arrays are built once, so the hot path
//! only indexes into them.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use opentelemetry::KeyValue;
use walle_core::parking::ParkedStatus;
use walle_core::retention::LimitKind;
use walle_core::sink::{ErrorClass, SinkError};
use walle_core::{Change, EnrichErrorKind};
use walle_telemetry::WorkerMetrics;
use walle_transform::{FilterReason, OnTransformError, Stage};

/// The result of one change's delivery, as the `outcome` attribute.
#[derive(Clone, Copy)]
pub(crate) enum Outcome {
    Ok,
    Retryable,
    Fatal,
}

impl Outcome {
    pub(crate) fn of(result: &Result<(), SinkError>) -> Self {
        match result {
            Ok(()) => Self::Ok,
            Err(e) => Self::failed(e),
        }
    }

    pub(crate) fn failed(error: &SinkError) -> Self {
        match error.class {
            ErrorClass::Retryable => Self::Retryable,
            ErrorClass::Fatal => Self::Fatal,
        }
    }

    fn name(self) -> &'static str {
        match self {
            Self::Ok => "ok",
            Self::Retryable => "retryable",
            Self::Fatal => "fatal",
        }
    }
}

const OUTCOMES: [Outcome; 3] = [Outcome::Ok, Outcome::Retryable, Outcome::Fatal];

/// Why changes were tombstoned, as the `reason` attribute.
#[derive(Clone, Copy)]
pub(crate) enum Reason {
    DiscardedOld,
    Expired,
    AtMostOnceFailed,
    TransformFailed,
    TransformSkipped,
}

/// The tick phases of the `phase` attribute of `walle.worker.phase.duration`.
const PHASES: [&str; 10] = [
    "expire",
    "retry",
    "read",
    "blocked",
    "transform",
    "resolve",
    "deliver",
    "park",
    "commit",
    "wait",
];

/// The `reason` attribute of `walle.filtered`, in [`FilterReason`] order.
const FILTER_REASONS: [FilterReason; 6] = [
    FilterReason::Table,
    FilterReason::Op,
    FilterReason::Filter,
    FilterReason::DropIf,
    FilterReason::ExplodeEmpty,
    FilterReason::Python,
];
/// The `stage` attribute of `walle.transform.errors`, indexed by `stage as usize`.
const STAGES: [Stage; 7] = [
    Stage::Filter,
    Stage::Route,
    Stage::Columns,
    Stage::Compute,
    Stage::Enrich,
    Stage::Python,
    Stage::Schema,
];
// `STAGES[i]` is the stage whose discriminant is `i`, so the array cannot drift from the enum.
const _: () = {
    let mut i = 0;
    while i < STAGES.len() {
        assert!(STAGES[i] as usize == i, "STAGES is in discriminant order");
        i += 1;
    }
};
const TRANSFORM_ACTIONS: [OnTransformError; 2] = [OnTransformError::Dead, OnTransformError::Skip];

/// The `path` and `outcome` attributes of `walle.transactions`.
const TXN_PATHS: [&str; 2] = ["log", "retry"];
const TXN_OUTCOMES: [&str; 5] = ["committed", "retry", "rejected", "fenced", "unknown"];

/// The `reason` attribute of `walle.log.discarded`, by [`Recorder::limit_index`].
const LIMITS: [LimitKind; 3] = [LimitKind::Messages, LimitKind::Bytes, LimitKind::Age];

pub(crate) struct Recorder {
    metrics: WorkerMetrics,
    phases: [[KeyValue; 2]; 10],
    pipeline: [KeyValue; 1],
    sink: [KeyValue; 2],
    deliveries: [[KeyValue; 3]; 3],
    transactions: [[[KeyValue; 4]; 5]; 2],
    retries: [[KeyValue; 2]; 3],
    parked: [[KeyValue; 2]; 2],
    tombstones: [[KeyValue; 2]; 5],
    filtered: [[KeyValue; 2]; FILTER_REASONS.len()],
    transform_errors: [[[KeyValue; 3]; 2]; STAGES.len()],
    discarded: [[KeyValue; 2]; 3],
}

impl Recorder {
    pub(crate) fn new(metrics: WorkerMetrics, pipeline: &str, sink: &str) -> Self {
        let pipeline_kv = || KeyValue::new("pipeline", pipeline.to_owned());
        let sink_kv = || KeyValue::new("sink", sink.to_owned());
        let with =
            |key: &'static str, value: &'static str| [pipeline_kv(), KeyValue::new(key, value)];
        Self {
            metrics,
            phases: PHASES.map(|p| with("phase", p)),
            pipeline: [pipeline_kv()],
            sink: [pipeline_kv(), sink_kv()],
            deliveries: OUTCOMES
                .map(|o| [pipeline_kv(), sink_kv(), KeyValue::new("outcome", o.name())]),
            transactions: TXN_PATHS.map(|path| {
                TXN_OUTCOMES.map(|outcome| {
                    [
                        pipeline_kv(),
                        sink_kv(),
                        KeyValue::new("path", path),
                        KeyValue::new("outcome", outcome),
                    ]
                })
            }),
            retries: OUTCOMES.map(|o| with("outcome", o.name())),
            parked: ["retrying", "dead"].map(|s| with("status", s)),
            tombstones: [
                "discarded_old",
                "expired",
                "at_most_once_failed",
                "transform_failed",
                "transform_skipped",
            ]
            .map(|r| with("reason", r)),
            filtered: FILTER_REASONS.map(|r| with("reason", r.as_str())),
            discarded: LIMITS.map(|l| with("reason", l.as_str())),
            transform_errors: STAGES.map(|stage| {
                TRANSFORM_ACTIONS.map(|action| {
                    [
                        pipeline_kv(),
                        KeyValue::new("stage", stage.as_str()),
                        KeyValue::new("action", action.as_str()),
                    ]
                })
            }),
        }
    }

    /// Time since each change's source commit, for changes that carry a timestamp.
    fn latencies<'a>(changes: impl IntoIterator<Item = &'a Change>) -> impl Iterator<Item = f64> {
        let now = unix_micros();
        changes
            .into_iter()
            .filter_map(|c| c.txn.as_ref())
            .map(move |txn| now.saturating_sub(txn.commit_ts) as f64 / 1e6)
    }

    /// One tick phase took `elapsed`.
    pub(crate) fn phase(&self, phase: &'static str, elapsed: Duration) {
        if let Some(index) = PHASES.iter().position(|p| *p == phase) {
            self.metrics
                .phase_duration
                .record(elapsed.as_secs_f64(), &self.phases[index]);
        }
    }

    /// `changes` were read from the log and resolved: one sample per change read, so a
    /// fanned-out change's later outputs (`output_index` above 0) add none.
    pub(crate) fn read(&self, changes: &[Change]) {
        for latency in Self::latencies(changes.iter().filter(|c| c.output_index == 0)) {
            self.metrics.read_latency.record(latency, &self.pipeline);
        }
    }

    /// One sink call took `seconds`.
    pub(crate) fn call(&self, seconds: f64) {
        self.metrics.delivery_duration.record(seconds, &self.sink);
    }

    /// The outcome of each of `changes` (`None`: never sent, not a delivery), counted per
    /// message. Acknowledged changes also record their delivery latency, once per change read
    /// (as [`Self::read`]): a fanned-out change's later outputs (`output_index` above 0) add none.
    pub(crate) fn deliveries(
        &self,
        changes: &[Change],
        outcomes: impl Iterator<Item = Option<Outcome>>,
    ) {
        let now = unix_micros();
        let mut counts = [0u64; 3];
        for (change, outcome) in changes.iter().zip(outcomes) {
            let Some(outcome) = outcome else { continue };
            counts[outcome as usize] += 1;
            if let (Outcome::Ok, Some(txn), 0) = (outcome, &change.txn, change.output_index) {
                let latency = now.saturating_sub(txn.commit_ts) as f64 / 1e6;
                self.metrics.delivery_latency.record(latency, &self.sink);
            }
        }
        for (count, attributes) in counts.into_iter().zip(&self.deliveries) {
            if count > 0 {
                self.metrics.deliveries.add(count, attributes);
            }
        }
    }

    /// One exactly_once sink transaction on `path` (`log` | `retry`) ended with `outcome`
    /// (`committed` | `retry` | `rejected` | `fenced` | `unknown`).
    pub(crate) fn transaction(&self, path: &'static str, outcome: &'static str) {
        let path = TXN_PATHS.iter().position(|p| *p == path);
        let outcome = TXN_OUTCOMES.iter().position(|o| *o == outcome);
        if let (Some(path), Some(outcome)) = (path, outcome) {
            self.metrics
                .transactions
                .add(1, &self.transactions[path][outcome]);
        }
    }

    /// A retry-path attempt of one parked change.
    pub(crate) fn retry(&self, outcome: Outcome) {
        self.metrics.retries.add(1, &self.retries[outcome as usize]);
    }

    pub(crate) fn parked(&self, status: ParkedStatus, count: usize) {
        if count > 0 {
            let status = match status {
                ParkedStatus::Retrying => 0,
                ParkedStatus::Dead => 1,
            };
            self.metrics.parked.add(count as u64, &self.parked[status]);
        }
    }

    pub(crate) fn tombstones(&self, reason: Reason, count: u64) {
        if count > 0 {
            self.metrics
                .tombstones
                .add(count, &self.tombstones[reason as usize]);
        }
    }

    /// `count` changes were filtered out of the pipeline for `reason`.
    pub(crate) fn filtered(&self, reason: FilterReason, count: u64) {
        if count > 0 {
            self.metrics
                .filtered
                .add(count, &self.filtered[reason as usize]);
        }
    }

    /// A transform `stage` failed on one change, handled per `action`.
    pub(crate) fn transform_error(&self, stage: Stage, action: OnTransformError) {
        self.metrics
            .transform_errors
            .add(1, &self.transform_errors[stage as usize][action as usize]);
    }

    /// The column rule labelled `function` spent `elapsed` in one batch and produced `outputs`:
    /// one `walle.transform.duration` sample (none for an untimed, projection-only rule), and
    /// `outputs` added to `walle.transform.outputs`.
    /// Called once per rule per batch, so the attributes are built here.
    pub(crate) fn transform_rule(&self, function: &str, elapsed: Option<Duration>, outputs: u64) {
        let attributes = [
            self.pipeline[0].clone(),
            KeyValue::new("function", function.to_owned()),
        ];
        if let Some(elapsed) = elapsed {
            self.metrics
                .transform_duration
                .record(elapsed.as_secs_f64(), &attributes);
        }
        self.metrics.transform_outputs.add(outputs, &attributes);
    }

    /// A call of the Python function `function` was abandoned past its timeout: one more in
    /// `walle.python.timeouts`. Rare, so the attributes are built here.
    pub(crate) fn python_timeout(&self, function: &str) {
        self.metrics.python_timeouts.add(
            1,
            &[
                self.pipeline[0].clone(),
                KeyValue::new("function", function.to_owned()),
            ],
        );
    }

    /// The pipeline's `walle.python.stuck_calls` gauge, for whoever changes the count.
    pub(crate) fn stuck_calls(&self) -> StuckCalls {
        StuckCalls {
            gauge: self.metrics.python_stuck_calls.clone(),
            attributes: self.pipeline.to_vec(),
        }
    }

    /// One lookup of the enrichment `name` for `keys` distinct join values took `elapsed` and
    /// matched `rows` rows, or failed with `error`. Called once per enrichment per batch, so the
    /// attributes are built here.
    pub(crate) fn enrich(
        &self,
        name: &str,
        elapsed: Duration,
        keys: usize,
        result: Result<usize, EnrichErrorKind>,
    ) {
        let attributes = [
            self.pipeline[0].clone(),
            KeyValue::new("enrichment", name.to_owned()),
        ];
        self.metrics
            .enrich_duration
            .record(elapsed.as_secs_f64(), &attributes);
        self.metrics.enrich_keys.add(keys as u64, &attributes);
        match result {
            Ok(rows) => self.metrics.enrich_rows.add(rows as u64, &attributes),
            Err(kind) => {
                let [pipeline, enrichment] = attributes;
                self.metrics.enrich_errors.add(
                    1,
                    &[pipeline, enrichment, KeyValue::new("kind", kind.as_str())],
                );
            }
        }
    }

    /// Exhaustive, so a new limit cannot be added without a slot in [`LIMITS`].
    const fn limit_index(limit: LimitKind) -> usize {
        match limit {
            LimitKind::Messages => 0,
            LimitKind::Bytes => 1,
            LimitKind::Age => 2,
        }
    }

    /// `entries` log entries were skipped to a `discard: old` floor raised for `reason`.
    pub(crate) fn discarded(&self, reason: LimitKind, entries: u64) {
        if entries > 0 {
            self.metrics
                .discarded
                .add(entries, &self.discarded[Self::limit_index(reason)]);
        }
    }

    /// A partition entered (`true`) or left (`false`) a `discard: block` stall.
    pub(crate) fn stalled(&self, entered: bool) {
        if entered {
            self.metrics.discard_block_stalls.add(1, &self.pipeline);
        }
        self.metrics
            .partitions_stalled
            .add(if entered { 1 } else { -1 }, &self.pipeline);
    }
}

/// Records a count of stuck Python calls: a pipeline's (`walle.python.stuck_calls`), or a dry
/// run's ([`Self::devloop`]).
#[derive(Clone)]
pub(crate) struct StuckCalls {
    gauge: opentelemetry::metrics::Gauge<i64>,
    attributes: Vec<KeyValue>,
}

impl StuckCalls {
    /// The dry run's own gauge, `walle.devloop.stuck_calls` (D5, D11): never the pipeline's.
    pub(crate) fn devloop(meter: &opentelemetry::metrics::Meter, pipeline: &str) -> Self {
        Self {
            gauge: meter
                .i64_gauge("walle.devloop.stuck_calls")
                .with_description(
                    "Abandoned dry-run Python calls whose thread has not returned yet",
                )
                .build(),
            attributes: vec![KeyValue::new("pipeline", pipeline.to_owned())],
        }
    }

    pub(crate) fn record(&self, stuck: usize) {
        self.gauge
            .record(i64::try_from(stuck).unwrap_or(i64::MAX), &self.attributes);
    }
}

/// Now, by this process's clock.
pub(crate) fn unix_micros() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_micros() as i64)
}

#[cfg(test)]
mod tests {
    use walle_telemetry::testing::MetricsCapture;

    use super::*;

    fn recorder(capture: &MetricsCapture) -> Recorder {
        Recorder::new(WorkerMetrics::new(&capture.meter()), "p", "s")
    }

    #[tokio::test]
    async fn filtered_counter_has_reason() {
        let capture = MetricsCapture::new();
        let recorder = recorder(&capture);
        recorder.filtered(FilterReason::Table, 3);
        recorder.filtered(FilterReason::Op, 1);
        recorder.filtered(FilterReason::Filter, 2);
        recorder.filtered(FilterReason::Filter, 0);
        recorder.filtered(FilterReason::DropIf, 4);
        recorder.filtered(FilterReason::ExplodeEmpty, 5);
        recorder.filtered(FilterReason::Python, 6);
        let snapshot = capture.collect().await;
        for (reason, n) in [
            ("table", 3.0),
            ("op", 1.0),
            ("filter", 2.0),
            ("drop_if", 4.0),
            ("explode_empty", 5.0),
            ("python", 6.0),
        ] {
            assert_eq!(
                snapshot.counter("walle.filtered", &[("pipeline", "p"), ("reason", reason)]),
                Some(n)
            );
        }
    }

    #[tokio::test]
    async fn transform_errors_have_stage_and_action() {
        let capture = MetricsCapture::new();
        let recorder = recorder(&capture);
        recorder.transform_error(Stage::Filter, OnTransformError::Dead);
        recorder.transform_error(Stage::Route, OnTransformError::Skip);
        recorder.transform_error(Stage::Route, OnTransformError::Skip);
        recorder.transform_error(Stage::Columns, OnTransformError::Dead);
        recorder.transform_error(Stage::Compute, OnTransformError::Skip);
        recorder.transform_error(Stage::Enrich, OnTransformError::Dead);
        recorder.transform_error(Stage::Python, OnTransformError::Skip);
        recorder.transform_error(Stage::Schema, OnTransformError::Dead);
        let snapshot = capture.collect().await;
        for (stage, action, n) in [
            ("filter", "dead", 1.0),
            ("route", "skip", 2.0),
            ("columns", "dead", 1.0),
            ("compute", "skip", 1.0),
            ("enrich", "dead", 1.0),
            ("python", "skip", 1.0),
            ("schema", "dead", 1.0),
        ] {
            assert_eq!(
                snapshot.counter(
                    "walle.transform.errors",
                    &[("pipeline", "p"), ("stage", stage), ("action", action)]
                ),
                Some(n)
            );
        }
    }

    #[tokio::test]
    async fn enrich_metrics_have_enrichment_and_kind() {
        let capture = MetricsCapture::new();
        let recorder = recorder(&capture);
        recorder.enrich("customer", Duration::from_millis(3), 4, Ok(2));
        recorder.enrich(
            "customer",
            Duration::from_millis(1),
            1,
            Err(EnrichErrorKind::Timeout),
        );
        let snapshot = capture.collect().await;
        let at = [("pipeline", "p"), ("enrichment", "customer")];
        assert_eq!(
            snapshot.histogram_count("walle.enrich.duration", &at),
            Some(2)
        );
        assert_eq!(snapshot.counter("walle.enrich.keys", &at), Some(5.0));
        assert_eq!(snapshot.counter("walle.enrich.rows", &at), Some(2.0));
        assert_eq!(
            snapshot.counter(
                "walle.enrich.errors",
                &[
                    ("pipeline", "p"),
                    ("enrichment", "customer"),
                    ("kind", "timeout")
                ]
            ),
            Some(1.0)
        );
    }

    /// A fanned-out change samples its delivery latency once (as `read` samples it once), while
    /// `walle.deliveries` counts every message.
    #[tokio::test]
    async fn delivery_latency_once_per_change() {
        let capture = MetricsCapture::new();
        let recorder = recorder(&capture);
        let output = |index: u32| Change {
            txn: Some(walle_core::Txn {
                id: 1,
                commit_ts: 1,
                seq: 0,
                last: true,
            }),
            output_index: index,
            ..walle_testkit::change("s", 0, 1)
        };
        let outputs = [output(0), output(1), output(2)];
        recorder.deliveries(&outputs, std::iter::repeat_n(Some(Outcome::Ok), 3));
        let snapshot = capture.collect().await;
        let sink = [("pipeline", "p"), ("sink", "s")];
        assert_eq!(
            snapshot.histogram_count("walle.delivery.latency", &sink),
            Some(1)
        );
        assert_eq!(
            snapshot.counter(
                "walle.deliveries",
                &[("pipeline", "p"), ("sink", "s"), ("outcome", "ok")]
            ),
            Some(3.0)
        );
    }

    #[tokio::test]
    async fn transform_tombstones_and_phase() {
        let capture = MetricsCapture::new();
        let recorder = recorder(&capture);
        recorder.tombstones(Reason::TransformFailed, 2);
        recorder.tombstones(Reason::TransformSkipped, 1);
        recorder.phase("transform", Duration::from_millis(1));
        let snapshot = capture.collect().await;
        for (reason, n) in [("transform_failed", 2.0), ("transform_skipped", 1.0)] {
            assert_eq!(
                snapshot.counter("walle.tombstones", &[("pipeline", "p"), ("reason", reason)]),
                Some(n)
            );
        }
        assert_eq!(
            snapshot.histogram_count(
                "walle.worker.phase.duration",
                &[("pipeline", "p"), ("phase", "transform")]
            ),
            Some(1)
        );
    }

    /// Per-rule metrics, from a runner's stats: one histogram sample per rule per batch, and the
    /// outputs summed; an unnamed rule is labelled by its index.
    #[tokio::test]
    async fn transform_rule_metrics() {
        use std::sync::Arc;
        use walle_core::schema::{Column, TableSchema};
        use walle_transform::{ColumnRule, ExplodeSpec, Transform, TransformConfig};

        let capture = MetricsCapture::new();
        let recorder = recorder(&capture);
        let rule = |table: &str| ColumnRule {
            tables: vec![format!("public.{table}")],
            explode: Some(ExplodeSpec {
                expr: "[1, 2]".into(),
                r#as: "n".into(),
            }),
            ..ColumnRule::default()
        };
        let config = TransformConfig {
            columns: vec![
                ColumnRule {
                    name: Some("pii".into()),
                    ..rule("t")
                },
                rule("u"),
            ],
            ..TransformConfig::default()
        };
        let transform = Arc::new(Transform::compile(&config, &[]).unwrap());
        let mut runner = transform.runner();
        let change = |table: &str| {
            let schema = TableSchema {
                source_id: "s".into(),
                namespace: "public".into(),
                table: table.into(),
                version: 1,
                columns: vec![Column {
                    name: "id".into(),
                    type_name: "int8".into(),
                    nullable: false,
                    key_ordinal: Some(1),
                    source: serde_json::Value::Null,
                }],
                first_position: walle_core::Position::postgres(0, 0),
                last_position: walle_core::Position::postgres(0, 0),
            };
            Change {
                table: table.into(),
                schema: Some(Arc::new(schema)),
                ..walle_testkit::change("s", 0, 1)
            }
        };
        let mut batch = |tables: &[&str]| {
            for table in tables {
                runner.apply(change(table));
            }
            for (function, elapsed, outputs) in runner.take_rule_stats() {
                recorder.transform_rule(&function, elapsed, outputs);
            }
        };
        batch(&["t", "t"]);
        batch(&["t", "u"]);
        let snapshot = capture.collect().await;
        let pii = [("pipeline", "p"), ("function", "pii")];
        assert_eq!(
            snapshot.histogram_count("walle.transform.duration", &pii),
            Some(2)
        );
        assert_eq!(snapshot.counter("walle.transform.outputs", &pii), Some(6.0));
        let unnamed = [("pipeline", "p"), ("function", "columns[1]")];
        assert_eq!(
            snapshot.histogram_count("walle.transform.duration", &unnamed),
            Some(1)
        );
        assert_eq!(
            snapshot.counter("walle.transform.outputs", &unnamed),
            Some(2.0)
        );
    }
}
