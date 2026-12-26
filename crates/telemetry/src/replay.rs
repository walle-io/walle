//! The replay runner's instruments. Attributes name the pipeline and the target, never the replay:
//! every replay has a new id. The gauges are observable and read at each collection what this
//! process runs then, so they are 0 for a pipeline it runs no replay of; across instances they
//! add up.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use opentelemetry::KeyValue;
use opentelemetry::metrics::{Counter, Histogram, Meter};
use walle_core::replay::{ReplayCounters, ReplayState};

/// Boundaries of a replay's duration, in seconds: 1 s to a day.
const DURATION_BOUNDARIES: [f64; 13] = [
    1.0, 5.0, 15.0, 30.0, 60.0, 300.0, 900.0, 1_800.0, 3_600.0, 7_200.0, 21_600.0, 43_200.0,
    86_400.0,
];

/// The `target` of a replay to the pipeline's own sink.
pub const OWN_SINK: &str = "";

/// The replays running here, by pipeline: how much is left of each.
type Running = Arc<Mutex<BTreeMap<String, Vec<Arc<AtomicU64>>>>>;

/// Attributes: `pipeline` on all; `target` (empty for the pipeline's own sink) and `outcome`
/// (`delivered`, `filtered`, `skipped`, `undelivered`) on `walle.replay.changes`; `state`
/// (`completed`, `cancelled`, `failed`) on `walle.replay.finished`.
#[derive(Clone, Debug)]
pub struct ReplayMetrics {
    changes: Counter<u64>,
    finished: Counter<u64>,
    duration: Histogram<f64>,
    running: Running,
}

/// A replay that runs here, until it is dropped.
#[derive(Debug)]
pub struct RunningReplay {
    running: Running,
    pipeline: String,
    remaining: Arc<AtomicU64>,
}

impl ReplayMetrics {
    /// For a process that can run replays of `pipelines`.
    pub fn new(meter: &Meter, pipelines: impl IntoIterator<Item = String>) -> Self {
        let running = pipelines.into_iter().map(|p| (p, Vec::new())).collect();
        let running: Running = Arc::new(Mutex::new(running));
        let observe = |name: &'static str,
                       unit: &'static str,
                       description: &'static str,
                       of: fn(&[Arc<AtomicU64>]) -> u64| {
            let running = Arc::clone(&running);
            meter
                .i64_observable_gauge(name)
                .with_unit(unit)
                .with_description(description)
                .with_callback(move |gauge| {
                    let running = running.lock().unwrap_or_else(PoisonError::into_inner);
                    for (pipeline, replays) in running.iter() {
                        gauge.observe(
                            i64::try_from(of(replays)).unwrap_or(i64::MAX),
                            &[KeyValue::new("pipeline", pipeline.clone())],
                        );
                    }
                })
                .build();
        };
        observe(
            "walle.replay.running",
            "{replay}",
            "Replays this process runs",
            |replays| replays.len() as u64,
        );
        observe(
            "walle.replay.remaining.changes",
            "{change}",
            "Log entries left in the ranges of the replays this process runs, selected or not",
            |replays| replays.iter().map(|r| r.load(Ordering::Relaxed)).sum(),
        );
        Self {
            changes: meter
                .u64_counter("walle.replay.changes")
                .with_unit("{change}")
                .with_description("Changes replays have delivered, filtered, skipped or lost")
                .build(),
            finished: meter
                .u64_counter("walle.replay.finished")
                .with_unit("{replay}")
                .with_description("Replays that ended while they ran in this process")
                .build(),
            duration: meter
                .f64_histogram("walle.replay.duration")
                .with_unit("s")
                .with_description("From a replay's creation to its end")
                .with_boundaries(DURATION_BOUNDARIES.to_vec())
                .build(),
            running,
        }
    }

    /// A replay of `pipeline` runs from now on; its runner keeps
    /// [`remaining`](RunningReplay::remaining) up to date.
    pub fn start(&self, pipeline: &str) -> RunningReplay {
        let remaining = Arc::new(AtomicU64::new(0));
        let mut running = self.running.lock().unwrap_or_else(PoisonError::into_inner);
        let replays = running.entry(pipeline.to_owned()).or_default();
        replays.push(Arc::clone(&remaining));
        RunningReplay {
            running: Arc::clone(&self.running),
            pipeline: pipeline.to_owned(),
            remaining,
        }
    }

    /// What a run counted since it was last told.
    pub fn changes(&self, pipeline: &str, target: Option<&str>, delta: ReplayCounters) {
        for (outcome, count) in [
            ("delivered", delta.delivered),
            ("filtered", delta.filtered),
            ("skipped", delta.skipped),
        ] {
            self.count(pipeline, target, outcome, count);
        }
    }

    /// Changes an `at_most_once` run committed and may not have delivered.
    pub fn undelivered(&self, pipeline: &str, target: Option<&str>, count: u64) {
        self.count(pipeline, target, "undelivered", count);
    }

    fn count(&self, pipeline: &str, target: Option<&str>, outcome: &'static str, count: u64) {
        if count > 0 {
            let attributes = [
                KeyValue::new("pipeline", pipeline.to_owned()),
                KeyValue::new("target", target.unwrap_or(OWN_SINK).to_owned()),
                KeyValue::new("outcome", outcome),
            ];
            self.changes.add(count, &attributes);
        }
    }

    /// A replay that ran here ended in `state`, `after` its creation.
    pub fn finished(&self, pipeline: &str, state: ReplayState, after: Duration) {
        let pipeline = KeyValue::new("pipeline", pipeline.to_owned());
        self.duration
            .record(after.as_secs_f64(), std::slice::from_ref(&pipeline));
        self.finished
            .add(1, &[pipeline, KeyValue::new("state", state.as_str())]);
    }
}

impl RunningReplay {
    /// Log entries left in the replay's ranges.
    pub fn remaining(&self) -> Arc<AtomicU64> {
        Arc::clone(&self.remaining)
    }
}

impl Drop for RunningReplay {
    fn drop(&mut self) {
        let mut running = self.running.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(replays) = running.get_mut(&self.pipeline) {
            replays.retain(|r| !Arc::ptr_eq(r, &self.remaining));
        }
    }
}
