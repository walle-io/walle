//! Records one partition's [`WorkerMetrics`]. Attribute arrays are built once, so the hot path
//! only indexes into them.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use opentelemetry::KeyValue;
use walle_core::Change;
use walle_core::parking::ParkedStatus;
use walle_core::retention::LimitKind;
use walle_core::sink::{ErrorClass, SinkError};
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
const FILTER_REASONS: [FilterReason; 3] =
    [FilterReason::Table, FilterReason::Op, FilterReason::Filter];
const STAGES: [Stage; 3] = [Stage::Filter, Stage::Route, Stage::Columns];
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
    filtered: [[KeyValue; 2]; 3],
    transform_errors: [[[KeyValue; 3]; 2]; 3],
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
    fn latencies<'a>(changes: &'a [Change]) -> impl Iterator<Item = f64> + 'a {
        let now = unix_micros();
        changes
            .iter()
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

    /// `changes` were read from the log and resolved.
    pub(crate) fn read(&self, changes: &[Change]) {
        for latency in Self::latencies(changes) {
            self.metrics.read_latency.record(latency, &self.pipeline);
        }
    }

    /// One sink call took `seconds`.
    pub(crate) fn call(&self, seconds: f64) {
        self.metrics.delivery_duration.record(seconds, &self.sink);
    }

    /// The outcome of each of `changes` (`None`: never sent, not a delivery). Acknowledged
    /// changes also record their delivery latency.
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
            if let (Outcome::Ok, Some(txn)) = (outcome, &change.txn) {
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

fn unix_micros() -> i64 {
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
        let snapshot = capture.collect().await;
        for (reason, n) in [("table", 3.0), ("op", 1.0), ("filter", 2.0)] {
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
        let snapshot = capture.collect().await;
        for (stage, action, n) in [
            ("filter", "dead", 1.0),
            ("route", "skip", 2.0),
            ("columns", "dead", 1.0),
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
}
