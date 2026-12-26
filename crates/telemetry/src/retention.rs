//! The log janitor's instruments (D12, plan 12c N12). The gauges are observable, read from the
//! janitor's last report at each collection, so a partition, pipeline or source that goes away
//! stops being reported. Every janitor reports the same gauges: aggregate them with `max`.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex, PoisonError};

use opentelemetry::KeyValue;
use opentelemetry::metrics::{AsyncInstrument, Counter, Histogram, Meter};
use walle_core::emit::BlockMap;
use walle_core::log::{SHARED_NAMESPACE, namespace_label};
use walle_core::retention::{BacklogState, GroupKind, Held, LogUsage};

use crate::instruments::LATENCY_BOUNDARIES;

/// One partition's gauges, by namespace and logical index.
#[derive(Debug, Clone)]
struct PartitionSeries {
    attributes: [KeyValue; 2],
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
    shared_changes: i64,
}

/// One source's block gauge.
#[derive(Debug, Clone)]
struct SourceSeries {
    attributes: [KeyValue; 1],
    blocked: i64,
}

/// What one pipeline's replays alone hold.
#[derive(Debug, Clone)]
struct ReplaySeries {
    attributes: [KeyValue; 1],
    changes: i64,
    bytes: i64,
}

/// What the gauges report: the last [`RetentionMetrics::publish`]ed report.
#[derive(Debug, Clone, Default)]
struct Observed {
    partitions: Vec<PartitionSeries>,
    pipelines: Vec<PipelineSeries>,
    sources: Vec<SourceSeries>,
    replays: Vec<ReplaySeries>,
    orphans: i64,
}

type Shared = Arc<Mutex<Option<Observed>>>;

/// Retention side. Attributes: `namespace` (the source id, `shared` for the shared range) and
/// `partition` (its logical index) on `walle.log.size`, `walle.log.entries` and
/// `walle.log.age`; `source` on `walle.log.blocked`; `pipeline` on the `walle.backlog.*` gauges
/// and on `walle.log.floor.raised`, which also has `reason` (`max_bytes`, `max_messages`,
/// `max_age`), and on `walle.log.replay.held.*`, where it is the pipeline the replays are of. A
/// replay's group is in no attribute: every replay has a new one.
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
            "Payload bytes retained in the log, by namespace and partition",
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
            "Entries retained in the log, by namespace and partition",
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
            "Age of the oldest retained batch, by namespace and partition",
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
            "1 while a pipeline's backlog holds its source's reader",
            |o, i| {
                for p in &o.pipelines {
                    i.observe(p.blocked, &p.attributes);
                }
            },
        );
        i64_gauge(
            meter,
            &observed,
            "walle.backlog.shared.changes",
            "{change}",
            "Entries of a pipeline's backlog written to the shared range before namespaces",
            |o, i| {
                for p in &o.pipelines {
                    i.observe(p.shared_changes, &p.attributes);
                }
            },
        );
        i64_gauge(
            meter,
            &observed,
            "walle.log.blocked",
            "",
            "1 while a source's appends are held by discard: block",
            |o, i| {
                for s in &o.sources {
                    i.observe(s.blocked, &s.attributes);
                }
            },
        );
        i64_gauge(
            meter,
            &observed,
            "walle.log.replay.held.changes",
            "{change}",
            "Log entries only a pipeline's replays hold",
            |o, i| {
                for r in &o.replays {
                    i.observe(r.changes, &r.attributes);
                }
            },
        );
        i64_gauge(
            meter,
            &observed,
            "walle.log.replay.held.bytes",
            "By",
            "Payload bytes only a pipeline's replays hold in the log",
            |o, i| {
                for r in &o.replays {
                    i.observe(r.bytes, &r.attributes);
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

    /// Report `usage`, `backlogs`, the sources `block` holds, the number of `orphans` and what each
    /// pipeline's `replays` alone hold from now on. Replay groups among `backlogs` get no
    /// `walle.backlog.*` series. Every source with a namespace in `usage`, a backlog or an entry in `block` gets a
    /// `walle.log.blocked` series.
    pub fn publish(
        &self,
        usage: &LogUsage,
        backlogs: &[BacklogState],
        block: &BlockMap,
        orphans: usize,
        replays: &BTreeMap<&str, Held>,
    ) {
        let age = |oldest: Option<i64>| {
            oldest.map_or(0.0, |at| {
                std::time::Duration::from_micros(usage.now.saturating_sub(at).max(0).unsigned_abs())
                    .as_secs_f64()
            })
        };
        let mut shared: BTreeMap<&str, u64> = BTreeMap::new();
        for g in &usage.groups {
            *shared.entry(g.group.as_str()).or_default() += g.shared_entries;
        }
        let sources: BTreeSet<String> = usage
            .partitions
            .iter()
            .filter(|p| p.namespace != SHARED_NAMESPACE)
            .map(|p| p.namespace.clone())
            .chain(
                backlogs
                    .iter()
                    .filter_map(|b| b.source.as_ref().map(|s| s.0.clone())),
            )
            .chain(block.keys().map(|s| s.0.clone()))
            .collect();
        let observed = Observed {
            partitions: usage
                .partitions
                .iter()
                .map(|p| PartitionSeries {
                    attributes: [
                        KeyValue::new("namespace", namespace_label(&p.namespace).to_owned()),
                        KeyValue::new("partition", i64::from(p.partition)),
                    ],
                    bytes: saturating(p.bytes),
                    entries: saturating(p.end.0.saturating_sub(p.start.0)),
                    age: age(p.oldest),
                })
                .collect(),
            pipelines: backlogs
                .iter()
                .filter(|b| b.kind == GroupKind::Pipeline)
                .map(|b| PipelineSeries {
                    attributes: [KeyValue::new("pipeline", b.group.clone())],
                    changes: saturating(b.entries),
                    bytes: saturating(b.bytes),
                    age: b.age.map_or(0.0, |a| a.as_secs_f64()),
                    blocked: i64::from(b.blocks()),
                    shared_changes: saturating(shared.get(b.group.as_str()).copied().unwrap_or(0)),
                })
                .collect(),
            sources: sources
                .into_iter()
                .map(|source| SourceSeries {
                    blocked: i64::from(block.keys().any(|s| s.0 == source)),
                    attributes: [KeyValue::new("source", source)],
                })
                .collect(),
            replays: replays
                .iter()
                .map(|(pipeline, held)| ReplaySeries {
                    attributes: [KeyValue::new("pipeline", (*pipeline).to_owned())],
                    changes: saturating(held.entries),
                    bytes: saturating(held.bytes),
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

    use walle_core::SourceId;
    use walle_core::emit::Blocked;
    use walle_core::log::Offset;
    use walle_core::retention::{BacklogDiscard, GroupUsage, LimitKind, PartitionUsage};

    use super::*;
    use crate::testing::MetricsCapture;

    const SEC: i64 = 1_000_000;

    fn backlog(group: &str, discard: BacklogDiscard, over: Vec<LimitKind>) -> BacklogState {
        BacklogState {
            group: group.into(),
            kind: GroupKind::of(group),
            entries: 7,
            bytes: 700,
            age: Some(Duration::from_secs(3)),
            block_entries: 7,
            block_bytes: 700,
            block_age: Some(Duration::from_secs(3)),
            block_over: over.clone(),
            over,
            discard,
            source: None,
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
        let partition =
            |namespace: &str, partition, physical, start, end, bytes, oldest| PartitionUsage {
                namespace: String::from(namespace),
                partition,
                physical,
                start: Offset(start),
                end: Offset(end),
                bytes,
                oldest,
            };
        let group = |group: &str, partition, entries, shared_entries| GroupUsage {
            group: group.into(),
            namespace: Some("main".into()),
            partition,
            committed: Offset(0),
            floor: None,
            entries,
            shared_entries,
            bytes: 0,
            oldest: None,
        };
        let usage = LogUsage {
            now: 100 * SEC,
            partitions: vec![
                partition("", 0, 0, 10, 25, 1500, Some(90 * SEC)),
                partition("", 1, 1, 4, 4, 0, None),
                partition("main", 0, 2, 25, 30, 500, Some(95 * SEC)),
                partition("main", 1, 3, 4, 4, 0, None),
                partition("idle", 0, 4, 0, 0, 0, None),
                partition("idle", 1, 5, 0, 0, 0, None),
            ],
            groups: vec![
                group("held", 0, 7, 3),
                group("held", 1, 0, 0),
                group("dropping", 0, 2, 0),
            ],
        };
        let backlogs = [
            backlog("held", BacklogDiscard::Block, vec![LimitKind::Bytes]),
            backlog("dropping", BacklogDiscard::Old, vec![LimitKind::Bytes]),
        ];
        let block = BlockMap::from([(
            SourceId::from("main"),
            Blocked {
                pipelines: vec!["held".into()],
                reasons: vec![LimitKind::Bytes],
            },
        )]);
        metrics.publish(&usage, &backlogs, &block, 2, &BTreeMap::new());
        let snap = capture.collect().await;
        // Each partition by its namespace (the shared range as `shared`) and logical index.
        let shared0 = [("namespace", "shared"), ("partition", "0")];
        assert_eq!(snap.gauge("walle.log.size", &shared0), Some(1500.0));
        assert_eq!(snap.gauge("walle.log.entries", &shared0), Some(15.0));
        assert_eq!(snap.gauge("walle.log.age", &shared0), Some(10.0));
        assert_eq!(
            snap.gauge(
                "walle.log.age",
                &[("namespace", "shared"), ("partition", "1")]
            ),
            Some(0.0)
        );
        let main0 = [("namespace", "main"), ("partition", "0")];
        assert_eq!(snap.gauge("walle.log.size", &main0), Some(500.0));
        assert_eq!(snap.gauge("walle.log.entries", &main0), Some(5.0));
        assert_eq!(snap.gauge("walle.log.age", &main0), Some(5.0));
        assert_eq!(
            snap.gauge("walle.log.entries", &[("partition", "2")]),
            None,
            "no physical partition numbers"
        );
        let held = [("pipeline", "held")];
        assert_eq!(snap.gauge("walle.backlog.changes", &held), Some(7.0));
        assert_eq!(snap.gauge("walle.backlog.bytes", &held), Some(700.0));
        assert_eq!(snap.gauge("walle.backlog.age", &held), Some(3.0));
        assert_eq!(snap.gauge("walle.backlog.blocked", &held), Some(1.0));
        assert_eq!(
            snap.gauge("walle.backlog.shared.changes", &held),
            Some(3.0),
            "the shared remainder over its partitions"
        );
        let dropping = [("pipeline", "dropping")];
        assert_eq!(
            snap.gauge("walle.backlog.blocked", &dropping),
            Some(0.0),
            "discard: old never blocks"
        );
        assert_eq!(
            snap.gauge("walle.backlog.shared.changes", &dropping),
            Some(0.0)
        );
        // Every source's block: held, or not.
        assert_eq!(
            snap.gauge("walle.log.blocked", &[("source", "main")]),
            Some(1.0)
        );
        assert_eq!(
            snap.gauge("walle.log.blocked", &[("source", "idle")]),
            Some(0.0)
        );
        assert_eq!(
            snap.gauge("walle.log.blocked", &[("source", "shared")]),
            None,
            "the shared range has no source"
        );
        assert_eq!(snap.gauge("walle.log.orphans", &[]), Some(2.0));

        // A pipeline that went away is no longer reported; an unblocked source reads 0.
        metrics.publish(
            &usage,
            &backlogs[1..],
            &BlockMap::new(),
            0,
            &BTreeMap::new(),
        );
        let snap = capture.collect().await;
        assert_eq!(snap.gauge("walle.backlog.changes", &held), None);
        assert_eq!(snap.gauge("walle.backlog.shared.changes", &held), None);
        assert_eq!(
            snap.gauge("walle.log.blocked", &[("source", "main")]),
            Some(0.0)
        );
        assert_eq!(snap.gauge("walle.log.orphans", &[]), Some(0.0));
    }

    /// What replays hold is reported by pipeline, and a replay's group, whose name is new for
    /// every replay, has no series of its own.
    #[tokio::test]
    async fn replays_are_reported_by_pipeline_only() {
        let capture = MetricsCapture::new();
        let metrics = RetentionMetrics::new(&capture.meter());
        let usage = LogUsage {
            now: 0,
            partitions: Vec::new(),
            groups: Vec::new(),
        };
        let backlogs = ["p", "p~rp-7"].map(|g| backlog(g, BacklogDiscard::Block, Vec::new()));
        let held = Held {
            entries: 3,
            bytes: 300,
        };
        let replays = BTreeMap::from([("p", held)]);
        metrics.publish(&usage, &backlogs, &BlockMap::new(), 0, &replays);
        let snap = capture.collect().await;
        let p = [("pipeline", "p")];
        assert_eq!(snap.gauge("walle.log.replay.held.changes", &p), Some(3.0));
        assert_eq!(snap.gauge("walle.log.replay.held.bytes", &p), Some(300.0));
        assert_eq!(snap.gauge("walle.backlog.changes", &p), Some(7.0));
        let replay = [("pipeline", "p~rp-7")];
        for name in ["walle.backlog.changes", "walle.log.replay.held.changes"] {
            assert_eq!(snap.gauge(name, &replay), None, "{name}");
        }
        // Without a replay group the series are gone.
        metrics.publish(
            &usage,
            &backlogs[..1],
            &BlockMap::new(),
            0,
            &BTreeMap::new(),
        );
        let snap = capture.collect().await;
        assert_eq!(snap.gauge("walle.log.replay.held.bytes", &p), None);
    }
}
