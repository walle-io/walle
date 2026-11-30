//! The log janitor's instruments (D12). The gauges are observable, read from the janitor's last
//! report at each collection, so a partition or pipeline that goes away stops being reported.
//! Every janitor reports the same gauges: aggregate them with `max`.

use std::sync::{Arc, Mutex, PoisonError};

use opentelemetry::KeyValue;
use opentelemetry::metrics::{AsyncInstrument, Counter, Histogram, Meter};
use walle_core::retention::{BacklogDiscard, BacklogState, LogUsage};

use crate::instruments::LATENCY_BOUNDARIES;

/// One partition's gauges.
#[derive(Debug, Clone)]
struct PartitionSeries {
    attributes: [KeyValue; 1],
    bytes: i64,
    entries: i64,
    age: f64,
}

/// One pipeline's gauges.
#[derive(Debug, Clone)]
struct PipelineSeries {
    attributes: [KeyValue; 1],
    changes: i64,
    bytes: i64,
    age: f64,
    blocked: i64,
}

/// What the gauges report: the last [`RetentionMetrics::publish`]ed report.
#[derive(Debug, Clone, Default)]
struct Observed {
    partitions: Vec<PartitionSeries>,
    pipelines: Vec<PipelineSeries>,
    orphans: i64,
}

type Shared = Arc<Mutex<Option<Observed>>>;

/// Retention side. Attributes: `partition` on `walle.log.size`, `walle.log.entries` and
/// `walle.log.age`; `pipeline` on the `walle.backlog.*` gauges and on `walle.log.floor.raised`,
/// which also has `reason` (`max_bytes`, `max_messages`, `max_age`).
#[derive(Clone, Debug)]
pub struct RetentionMetrics {
    observed: Shared,
    /// Entries deleted by trims.
    pub trimmed_entries: Counter<u64>,
    /// Payload bytes deleted by trims.
    pub trimmed_bytes: Counter<u64>,
    /// One trim of one partition.
    pub trim_duration: Histogram<f64>,
    /// One `VACUUM` of the log's batches.
    pub vacuum_duration: Histogram<f64>,
    /// Entries a `discard: old` floor raise gave up.
    pub floor_raised: Counter<u64>,
    /// Orphaned consumer groups forgotten after `log.orphan_grace`.
    pub orphans_forgotten: Counter<u64>,
}

fn i64_gauge(
    meter: &Meter,
    observed: &Shared,
    name: &'static str,
    unit: &'static str,
    description: &'static str,
    observe: fn(&Observed, &dyn AsyncInstrument<i64>),
) {
    let observed = Arc::clone(observed);
    meter
        .i64_observable_gauge(name)
        .with_unit(unit)
        .with_description(description)
        .with_callback(move |instrument| {
            if let Some(o) = observed
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .as_ref()
            {
                observe(o, instrument);
            }
        })
        .build();
}

fn f64_gauge(
    meter: &Meter,
    observed: &Shared,
    name: &'static str,
    description: &'static str,
    observe: fn(&Observed, &dyn AsyncInstrument<f64>),
) {
    let observed = Arc::clone(observed);
    meter
        .f64_observable_gauge(name)
        .with_unit("s")
        .with_description(description)
        .with_callback(move |instrument| {
            if let Some(o) = observed
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .as_ref()
            {
                observe(o, instrument);
            }
        })
        .build();
}

fn count(
    meter: &Meter,
    name: &'static str,
    unit: &'static str,
    description: &'static str,
) -> Counter<u64> {
    meter
        .u64_counter(name)
        .with_unit(unit)
        .with_description(description)
        .build()
}

fn seconds(meter: &Meter, name: &'static str, description: &'static str) -> Histogram<f64> {
    meter
        .f64_histogram(name)
        .with_unit("s")
        .with_description(description)
        .with_boundaries(LATENCY_BOUNDARIES.to_vec())
        .build()
}

fn saturating(value: u64) -> i64 {
    i64::try_from(value).unwrap_or(i64::MAX)
}

impl RetentionMetrics {
    pub fn new(meter: &Meter) -> Self {
        let observed = Shared::default();
        i64_gauge(
            meter,
            &observed,
            "walle.log.size",
            "By",
            "Payload bytes retained in the log, by partition",
            |o, i| {
                for p in &o.partitions {
                    i.observe(p.bytes, &p.attributes);
                }
            },
        );
        i64_gauge(
            meter,
            &observed,
            "walle.log.entries",
            "{entry}",
            "Entries retained in the log, by partition",
            |o, i| {
                for p in &o.partitions {
                    i.observe(p.entries, &p.attributes);
                }
            },
        );
        f64_gauge(
            meter,
            &observed,
            "walle.log.age",
            "Age of the oldest retained batch, by partition",
            |o, i| {
                for p in &o.partitions {
                    i.observe(p.age, &p.attributes);
                }
            },
        );
        i64_gauge(
            meter,
            &observed,
            "walle.backlog.changes",
            "{change}",
            "Log entries a pipeline has not committed past",
            |o, i| {
                for p in &o.pipelines {
                    i.observe(p.changes, &p.attributes);
                }
            },
        );
        i64_gauge(
            meter,
            &observed,
            "walle.backlog.bytes",
            "By",
            "Payload bytes of a pipeline's backlog",
            |o, i| {
                for p in &o.pipelines {
                    i.observe(p.bytes, &p.attributes);
                }
            },
        );
        f64_gauge(
            meter,
            &observed,
            "walle.backlog.age",
            "Age of the oldest batch of a pipeline's backlog",
            |o, i| {
                for p in &o.pipelines {
                    i.observe(p.age, &p.attributes);
                }
            },
        );
        i64_gauge(
            meter,
            &observed,
            "walle.backlog.blocked",
            "",
            "1 while a pipeline's backlog blocks every reader",
            |o, i| {
                for p in &o.pipelines {
                    i.observe(p.blocked, &p.attributes);
                }
            },
        );
        i64_gauge(
            meter,
            &observed,
            "walle.log.orphans",
            "{group}",
            "Consumer groups no running instance's config has",
            |o, i| {
                i.observe(o.orphans, &[]);
            },
        );
        Self {
            observed,
            trimmed_entries: count(
                meter,
                "walle.log.trimmed.entries",
                "{entry}",
                "Log entries deleted by retention",
            ),
            trimmed_bytes: count(
                meter,
                "walle.log.trimmed.bytes",
                "By",
                "Log payload bytes deleted by retention",
            ),
            trim_duration: seconds(
                meter,
                "walle.log.trim.duration",
                "One trim of one log partition",
            ),
            vacuum_duration: seconds(
                meter,
                "walle.log.vacuum.duration",
                "One VACUUM of the log's batches",
            ),
            floor_raised: count(
                meter,
                "walle.log.floor.raised",
                "{entry}",
                "Log entries a discard: old floor raise gave up",
            ),
            orphans_forgotten: count(
                meter,
                "walle.log.orphans.forgotten",
                "{group}",
                "Orphaned consumer groups forgotten after log.orphan_grace",
            ),
        }
    }

    /// Report `usage`, `backlogs` and the number of `orphans` from now on.
    pub fn publish(&self, usage: &LogUsage, backlogs: &[BacklogState], orphans: usize) {
        let age = |oldest: Option<i64>| {
            oldest.map_or(0.0, |at| {
                std::time::Duration::from_micros(usage.now.saturating_sub(at).max(0).unsigned_abs())
                    .as_secs_f64()
            })
        };
        let observed = Observed {
            partitions: usage
                .partitions
                .iter()
                .map(|p| PartitionSeries {
                    attributes: [KeyValue::new("partition", i64::from(p.partition))],
                    bytes: saturating(p.bytes),
                    entries: saturating(p.end.0.saturating_sub(p.start.0)),
                    age: age(p.oldest),
                })
                .collect(),
            pipelines: backlogs
                .iter()
                .map(|b| PipelineSeries {
                    attributes: [KeyValue::new("pipeline", b.group.clone())],
                    changes: saturating(b.entries),
                    bytes: saturating(b.bytes),
                    age: b.age.map_or(0.0, |a| a.as_secs_f64()),
                    blocked: i64::from(b.discard == BacklogDiscard::Block && !b.over.is_empty()),
                })
                .collect(),
            orphans: saturating(orphans as u64),
        };
        *self.observed.lock().unwrap_or_else(PoisonError::into_inner) = Some(observed);
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use walle_core::log::Offset;
    use walle_core::retention::{LimitKind, PartitionUsage};

    use super::*;
    use crate::testing::MetricsCapture;

    const SEC: i64 = 1_000_000;

    fn backlog(group: &str, discard: BacklogDiscard, over: Vec<LimitKind>) -> BacklogState {
        BacklogState {
            group: group.into(),
            entries: 7,
            bytes: 700,
            age: Some(Duration::from_secs(3)),
            over,
            discard,
        }
    }

    #[tokio::test]
    async fn gauges_report_the_last_publish_only() {
        let capture = MetricsCapture::new();
        let metrics = RetentionMetrics::new(&capture.meter());
        assert_eq!(
            capture.collect().await.gauge("walle.log.orphans", &[]),
            None
        );
        let usage = LogUsage {
            now: 100 * SEC,
            partitions: vec![
                PartitionUsage {
                    partition: 0,
                    start: Offset(10),
                    end: Offset(25),
                    bytes: 1500,
                    oldest: Some(90 * SEC),
                },
                PartitionUsage {
                    partition: 1,
                    start: Offset(4),
                    end: Offset(4),
                    bytes: 0,
                    oldest: None,
                },
            ],
            groups: Vec::new(),
        };
        let backlogs = [
            backlog("held", BacklogDiscard::Block, vec![LimitKind::Bytes]),
            backlog("dropping", BacklogDiscard::Old, vec![LimitKind::Bytes]),
        ];
        metrics.publish(&usage, &backlogs, 2);
        let snap = capture.collect().await;
        let p0 = [("partition", "0")];
        assert_eq!(snap.gauge("walle.log.size", &p0), Some(1500.0));
        assert_eq!(snap.gauge("walle.log.entries", &p0), Some(15.0));
        assert_eq!(snap.gauge("walle.log.age", &p0), Some(10.0));
        assert_eq!(
            snap.gauge("walle.log.age", &[("partition", "1")]),
            Some(0.0)
        );
        let held = [("pipeline", "held")];
        assert_eq!(snap.gauge("walle.backlog.changes", &held), Some(7.0));
        assert_eq!(snap.gauge("walle.backlog.bytes", &held), Some(700.0));
        assert_eq!(snap.gauge("walle.backlog.age", &held), Some(3.0));
        assert_eq!(snap.gauge("walle.backlog.blocked", &held), Some(1.0));
        assert_eq!(
            snap.gauge("walle.backlog.blocked", &[("pipeline", "dropping")]),
            Some(0.0),
            "discard: old never blocks"
        );
        assert_eq!(snap.gauge("walle.log.orphans", &[]), Some(2.0));

        // A pipeline that went away is no longer reported.
        metrics.publish(&usage, &backlogs[1..], 0);
        let snap = capture.collect().await;
        assert_eq!(snap.gauge("walle.backlog.changes", &held), None);
        assert_eq!(snap.gauge("walle.log.orphans", &[]), Some(0.0));
    }
}
