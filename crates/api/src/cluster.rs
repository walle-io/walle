//! The cluster view (D11): members, leases, each source's leader and each pipeline's partition
//! assignment, read from the `walle` member and lease tables.
//!
//! Read only, and without a coordinator: an API-only process reads the tables on its own pool.
//! Every age is judged on the store's clock ([`ClusterView::now`]), never the API host's. Only a
//! `distributed` process has a [`ClusterSource`]; without one the view is empty and the status
//! fields are `null`.

use std::collections::HashMap;

use async_trait::async_trait;
use uuid::Uuid;
use walle_core::cluster::{ClusterView, LeaseError, LeaseName, LeaseRow, LeaseStore};
use walle_core::instances::{ClusterReport, Instance, InstanceListing, is_stale};

use crate::dto::{
    ClusterLease, ClusterMember, ClusterViewBody, LeaderView, PartitionAssignment, StandbyView,
};
use crate::routes::audit::rfc3339;

/// Where the API reads the member and lease tables.
#[async_trait]
pub trait ClusterSource: Send + Sync {
    /// Every member row and every lease row.
    async fn view(&self) -> Result<ClusterView, LeaseError>;
}

#[async_trait]
impl<T: LeaseStore + ?Sized> ClusterSource for T {
    async fn view(&self) -> Result<ClusterView, LeaseError> {
        self.list().await
    }
}

/// The `readers` membership scope: its items are the sources a member can lead.
const READERS_SCOPE: &str = "readers";

/// Whether the lease is held at the store's `now`.
fn held(row: &LeaseRow, now: i64) -> bool {
    row.holder.is_some() && row.expires_at > now
}

fn expires_in_ms(at: i64, now: i64) -> i64 {
    (at - now) / 1000
}

fn instance_of(listing: &InstanceListing, id: Uuid) -> Option<&Instance> {
    listing.instances.iter().find(|i| i.id == id)
}

/// The cluster report of the heartbeat of instance `id`, only while that heartbeat is fresh: a
/// stale instance's `halted` is history, not state.
fn live_report(listing: &InstanceListing, id: Uuid) -> Option<&ClusterReport> {
    instance_of(listing, id)
        .filter(|i| !is_stale(listing.now, i.last_seen))
        .and_then(|i| i.report.cluster.as_ref())
}

/// `GET /api/v1/cluster`.
pub fn body(mode: &str, view: &ClusterView, listing: &InstanceListing) -> ClusterViewBody {
    let now = view.now;
    let members = view
        .members
        .iter()
        .map(|row| {
            let instance = instance_of(listing, row.member.0);
            ClusterMember {
                scope: row.scope.clone(),
                instance: row.member.0,
                hostname: instance.map(|i| i.hostname.clone()),
                roles: instance.map(|i| i.roles.clone()).unwrap_or_default(),
                joined_at: rfc3339(row.joined_at),
                expires_in_ms: expires_in_ms(row.expires_at, now),
                digest: row.digest.clone(),
            }
        })
        .collect();
    let leases = view
        .leases
        .iter()
        .filter_map(|row| {
            let name = LeaseName::from_key(&row.name)?;
            let (kind, source, pipeline, partition) = match name {
                LeaseName::Reader { source } => ("reader", Some(source), None, None),
                LeaseName::Partition {
                    pipeline,
                    partition,
                } => ("partition", None, Some(pipeline), Some(partition)),
                LeaseName::Replay { .. } => ("replay", None, None, None),
            };
            Some(ClusterLease {
                name: row.name.clone(),
                kind: kind.into(),
                source,
                pipeline,
                partition,
                holder: row.holder.map(|h| h.0),
                hostname: row
                    .holder
                    .and_then(|h| instance_of(listing, h.0))
                    .map(|i| i.hostname.clone()),
                epoch: row.epoch,
                acquired_at: rfc3339(row.acquired_at),
                expires_in_ms: expires_in_ms(row.expires_at, now),
            })
        })
        .collect();
    ClusterViewBody {
        mode: mode.into(),
        members,
        leases,
    }
}

/// The empty view of a `single` process.
pub fn single_body() -> ClusterViewBody {
    ClusterViewBody {
        mode: "single".into(),
        members: Vec::new(),
        leases: Vec::new(),
    }
}

/// The leader of `source` and its standbys.
pub fn leader_and_standbys(
    source: &str,
    view: &ClusterView,
    listing: &InstanceListing,
) -> (Option<LeaderView>, Vec<StandbyView>) {
    let now = view.now;
    let key = LeaseName::Reader {
        source: source.to_owned(),
    }
    .as_key();
    let leader = view
        .leases
        .iter()
        .find(|row| row.name == key && held(row, now))
        .and_then(|row| {
            let id = row.holder?.0;
            let instance = instance_of(listing, id);
            Some(LeaderView {
                instance: id,
                hostname: instance.map(|i| i.hostname.clone()),
                since: rfc3339(row.acquired_at),
                epoch: row.epoch,
                halted: live_report(listing, id)
                    .and_then(|c| c.halted_sources.get(source).cloned()),
            })
        });
    let leading = leader.as_ref().map(|l| l.instance);
    let standbys = view
        .members
        .iter()
        .filter(|m| {
            m.scope == READERS_SCOPE
                && m.expires_at > now
                && m.items.iter().any(|s| s == source)
                && Some(m.member.0) != leading
        })
        .map(|m| StandbyView {
            instance: m.member.0,
            hostname: instance_of(listing, m.member.0).map(|i| i.hostname.clone()),
        })
        .collect();
    (leader, standbys)
}

/// One entry per partition `0..partitions` of `pipeline`: its holder, or none.
pub fn assignment(
    pipeline: &str,
    partitions: u32,
    view: &ClusterView,
    listing: &InstanceListing,
) -> Vec<PartitionAssignment> {
    let now = view.now;
    let rows: HashMap<&str, &LeaseRow> = view.leases.iter().map(|r| (r.name.as_str(), r)).collect();
    (0..partitions)
        .map(|partition| {
            let key = LeaseName::Partition {
                pipeline: pipeline.to_owned(),
                partition,
            }
            .as_key();
            let holder = rows
                .get(key.as_str())
                .filter(|row| held(row, now))
                .and_then(|row| Some((row.holder?.0, row.epoch)));
            let instance = holder.and_then(|(id, _)| instance_of(listing, id));
            PartitionAssignment {
                partition,
                instance: holder.map(|(id, _)| id),
                hostname: instance.map(|i| i.hostname.clone()),
                epoch: holder.map(|(_, epoch)| epoch),
                halted: holder
                    .and_then(|(id, _)| live_report(listing, id))
                    .and_then(|c| c.halted_partitions.get(pipeline))
                    .and_then(|halted| halted.get(&partition).cloned()),
            }
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use walle_core::cluster::MemberId;
    use walle_core::instances::InstanceReport;

    use super::*;

    const NOW: i64 = 1_000_000_000_000;

    fn holder(last_seen: i64) -> Instance {
        let mut report: InstanceReport = serde_json::from_value(serde_json::json!({
            "readiness": walle_core::health::Readiness::new().report(),
            "totals": walle_core::instances::Totals::default(),
            "slots": [], "paused": {},
        }))
        .unwrap();
        report.cluster = Some(ClusterReport {
            halted_sources: BTreeMap::from([("main".into(), "slot lost".into())]),
            halted_partitions: BTreeMap::from([(
                "orders".into(),
                BTreeMap::from([(0, "diverged".into())]),
            )]),
            ..ClusterReport::default()
        });
        Instance {
            id: Uuid::from_u128(1),
            hostname: "host-1".into(),
            version: "0".into(),
            roles: vec!["worker".into()],
            started_at: 0,
            last_seen,
            config_digest: String::new(),
            report,
        }
    }

    fn view() -> ClusterView {
        let lease = |name: &str| LeaseRow {
            name: name.into(),
            holder: Some(MemberId(Uuid::from_u128(1))),
            epoch: 5,
            acquired_at: NOW - 1_000_000,
            expires_at: NOW + 10_000_000,
        };
        ClusterView {
            token: walle_core::cluster::ChangeSignal::new().token(),
            members: Vec::new(),
            leases: vec![lease("reader:main"), lease("partition:orders:0")],
            now: NOW,
        }
    }

    #[test]
    fn halted_comes_only_from_a_live_heartbeat() {
        let stale = InstanceListing {
            now: NOW,
            instances: vec![holder(NOW - 60_000_000)],
        };
        let (leader, _) = leader_and_standbys("main", &view(), &stale);
        let leader = leader.unwrap();
        assert_eq!(leader.hostname.as_deref(), Some("host-1"));
        assert_eq!(leader.halted, None);
        let a = assignment("orders", 1, &view(), &stale);
        assert_eq!(a[0].hostname.as_deref(), Some("host-1"));
        assert_eq!(a[0].halted, None);

        let live = InstanceListing {
            now: NOW,
            instances: vec![holder(NOW - 1_000_000)],
        };
        let (leader, _) = leader_and_standbys("main", &view(), &live);
        assert_eq!(leader.unwrap().halted.as_deref(), Some("slot lost"));
        assert_eq!(
            assignment("orders", 1, &view(), &live)[0].halted.as_deref(),
            Some("diverged")
        );
    }
}
