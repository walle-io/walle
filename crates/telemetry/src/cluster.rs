//! Cluster instruments (distributed mode, D11) and the coordinator observer that feeds them.
//!
//! Names, units and attributes are a public contract. `scope` is `readers` or
//! `workers:<pipeline>` or `replays`, so its cardinality is the number of pipelines plus two.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use opentelemetry::KeyValue;
use opentelemetry::metrics::{Counter, Gauge, Histogram, Meter};
use walle_core::cluster::{ClusterView, CoordinatorObserver, LeaseEvent, LeaseName};

use crate::instruments::{gauge, seconds};

/// The scope prefix of a pipeline's workers, as the coordinator names it.
const WORKERS_PREFIX: &str = "workers:";

/// Cluster side. Attributes: `scope` on `members`, `leases.held` and `lease.events`; `event`
/// (`acquired`, `released`, `lost`, `expired_taken`, `walsender_terminated`) on `lease.events`,
/// with `source` on `walsender_terminated`; `pipeline` on `rebalance.duration`, `config_drift`
/// and `partition.halted`; `source` on `walle.reader.leader`.
///
/// Built in distributed mode only: single mode never constructs it, and none of the instruments
/// emits a series until something records into it.
#[derive(Clone, Debug)]
pub struct ClusterMetrics {
    /// Live members of a scope (membership rows not yet expired).
    pub members: Gauge<i64>,
    /// Leases of a scope this member holds.
    pub leases_held: Gauge<i64>,
    pub lease_events: Counter<u64>,
    /// From the first moment a member's target and holdings differed to the moment it holds its
    /// full target again.
    pub rebalance_duration: Histogram<f64>,
    /// One lease renewal round trip (success or failure).
    pub renew_duration: Histogram<f64>,
    /// 1 on the leader of a source, 0 on a standby.
    pub reader_leader: Gauge<i64>,
    /// 1 when the live members of a pipeline's scope run different config digests.
    pub config_drift: Gauge<i64>,
    /// Halted partitions on this member (they keep their lease and restart with backoff).
    pub partition_halted: Gauge<i64>,
}

impl ClusterMetrics {
    pub fn new(meter: &Meter) -> Self {
        Self {
            members: gauge(meter, "walle.cluster.members", "Live members of a scope"),
            leases_held: gauge(
                meter,
                "walle.cluster.leases.held",
                "Leases of a scope this member holds",
            ),
            lease_events: meter
                .u64_counter("walle.cluster.lease.events")
                .with_description("Lease events")
                .build(),
            rebalance_duration: seconds(
                meter,
                "walle.cluster.rebalance.duration",
                "First target change to this member holding its full target",
            ),
            renew_duration: seconds(
                meter,
                "walle.cluster.renew.duration",
                "One lease renewal round trip",
            ),
            reader_leader: gauge(
                meter,
                "walle.reader.leader",
                "1 when this member leads the source",
            ),
            config_drift: gauge(
                meter,
                "walle.cluster.config_drift",
                "1 when the live members of a pipeline run different config digests",
            ),
            partition_halted: meter
                .i64_gauge("walle.cluster.partition.halted")
                .with_unit("{partition}")
                .with_description("Halted partitions on this member")
                .build(),
        }
    }

    /// A reader leader terminated the stale walsender holding its slot (`takeover_terminate`).
    pub fn walsender_terminated(&self, source: &str) {
        self.lease_events.add(
            1,
            &[
                KeyValue::new("source", source.to_owned()),
                KeyValue::new("scope", "readers"),
                KeyValue::new("event", "walsender_terminated"),
            ],
        );
    }

    /// Records the members per scope from the coordinator's last `view` (live ones only), the
    /// leases this member holds per scope from `held` (every scope it takes part in, 0 included)
    /// and, per pipeline, whether the live members of its scope run different config digests.
    pub fn record_view(&self, view: &ClusterView, held: &BTreeMap<String, usize>) {
        let mut live: BTreeMap<&str, Vec<&str>> = held
            .keys()
            .map(|scope| (scope.as_str(), Vec::new()))
            .collect();
        for member in view.members.iter().filter(|m| m.expires_at >= view.now) {
            if let Some(digests) = live.get_mut(member.scope.as_str()) {
                digests.push(member.digest.as_str());
            }
        }
        for (scope, digests) in &live {
            let attributes = [KeyValue::new("scope", (*scope).to_owned())];
            self.members.record(to_i64(digests.len()), &attributes);
            if let Some(pipeline) = scope.strip_prefix(WORKERS_PREFIX) {
                let distinct: BTreeSet<&&str> = digests.iter().collect();
                self.config_drift.record(
                    i64::from(distinct.len() > 1),
                    &[KeyValue::new("pipeline", pipeline.to_owned())],
                );
            }
        }
        for (scope, count) in held {
            self.leases_held
                .record(to_i64(*count), &[KeyValue::new("scope", scope.clone())]);
        }
    }

    /// `leader` is whether this member leads `source` (a halted leader still does).
    pub fn set_reader_leader(&self, source: &str, leader: bool) {
        self.reader_leader.record(
            i64::from(leader),
            &[KeyValue::new("source", source.to_owned())],
        );
    }

    /// The halted partitions of `pipeline` on this member.
    pub fn set_partitions_halted(&self, pipeline: &str, halted: usize) {
        self.partition_halted.record(
            to_i64(halted),
            &[KeyValue::new("pipeline", pipeline.to_owned())],
        );
    }
}

fn to_i64(n: usize) -> i64 {
    i64::try_from(n).unwrap_or(i64::MAX)
}

/// The coordinator's hook: lease events become counters, acquires and releases also become
/// short `cluster.acquire` and `cluster.release` spans (attributes `lease` and `epoch`).
impl CoordinatorObserver for ClusterMetrics {
    fn lease_event(&self, scope: &str, event: LeaseEvent, name: &LeaseName, epoch: u64) {
        self.lease_events.add(
            1,
            &[
                KeyValue::new("scope", scope.to_owned()),
                KeyValue::new("event", event.as_str()),
            ],
        );
        let span = match event {
            LeaseEvent::Acquired | LeaseEvent::ExpiredTaken => {
                tracing::info_span!("cluster.acquire", lease = %name.as_key(), epoch, event = event.as_str())
            }
            LeaseEvent::Released => {
                tracing::info_span!("cluster.release", lease = %name.as_key(), epoch)
            }
            LeaseEvent::Lost => return,
        };
        drop(span.entered());
    }

    fn renew(&self, elapsed: Duration, _ok: bool) {
        self.renew_duration.record(elapsed.as_secs_f64(), &[]);
    }

    fn rebalanced(&self, _scope: &str, pipeline: &str, elapsed: Duration) {
        self.rebalance_duration.record(
            elapsed.as_secs_f64(),
            &[KeyValue::new("pipeline", pipeline.to_owned())],
        );
    }
}
