//! The registry of running walle processes (D13): each one upserts a heartbeat row every few
//! seconds, so any instance can report every other's readiness, config digest, counter totals
//! and slot stats.
//!
//! **Time.** `started_at` and `last_seen` are `i64` unix microseconds. The registry stamps
//! `last_seen` itself on every [`InstanceRegistry::heartbeat`]; the caller's value is ignored.

use std::collections::BTreeMap;
use std::time::Duration;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::emit::Blocked;
use crate::health::ReadinessReport;

/// An instance not seen for longer than this is stale (D13): it stopped without a clean
/// shutdown, or cannot reach the system DB.
pub const STALE_AFTER: Duration = Duration::from_secs(30);

/// Whether an instance last seen at `last_seen` is stale at `now`, both on the registry's clock
/// ([`InstanceListing::now`]), the one that stamped `last_seen`, so a skewed local clock changes
/// nothing.
pub fn is_stale(now: i64, last_seen: i64) -> bool {
    last_seen < now.saturating_sub(i64::try_from(STALE_AFTER.as_micros()).unwrap_or(i64::MAX))
}

/// Running totals of walle's own counters in one process since it started (D14).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Totals {
    /// `walle.source.changes` by source id: changes read from the source.
    pub sources: BTreeMap<String, u64>,
    /// `walle.log.append.changes`: changes appended to the log.
    pub appended: u64,
    /// Per pipeline id.
    pub pipelines: BTreeMap<String, PipelineTotals>,
}

/// One pipeline's totals.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PipelineTotals {
    /// `walle.deliveries` with `outcome = ok`.
    pub delivered: u64,
    /// `walle.deliveries` with any other outcome (`retryable`, `fatal`).
    pub failed: u64,
    /// `walle.filtered`, every reason.
    pub filtered: u64,
    /// `walle.parked`, every status.
    pub parked: u64,
}

/// One source's replication slot, as its reader last sampled it (D15).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SlotReport {
    pub source: String,
    pub slot: String,
    /// WAL bytes behind the current position; `None` when the last sample failed or the slot
    /// does not exist yet.
    pub lag_bytes: Option<u64>,
    /// `reserved`, `extended`, `unreserved` or `lost`.
    pub wal_status: Option<String>,
    /// A walsender holds the slot.
    pub active: bool,
}

/// What a process reports about itself in each heartbeat.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct InstanceReport {
    pub readiness: ReadinessReport,
    pub totals: Totals,
    /// One per source this process reads.
    pub slots: Vec<SlotReport>,
    /// The pause state each of its workers observes, by pipeline id.
    pub paused: BTreeMap<String, bool>,
    /// The ids of the pipelines in its config, whatever its roles: a consumer group in none of
    /// the non-stale instances' configs is orphaned (D4).
    #[serde(default)]
    pub pipelines: Vec<String>,
    /// Why its readers' appends are held, while they are (D7).
    #[serde(default)]
    pub blocked: Option<Blocked>,
    /// The log as its janitor last measured it; `None` without a janitor or before its first
    /// measurement.
    #[serde(default)]
    pub log: Option<LogSummary>,
}

/// The whole log, summed over partitions.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct LogSummary {
    /// Payload bytes of the retained batches.
    pub bytes: u64,
    /// Retained entries.
    pub entries: u64,
    /// Age of the oldest retained batch by the system DB's clock; `None` when nothing is retained.
    pub oldest_age_secs: Option<u64>,
}

/// One running process.
#[derive(Debug, Clone, PartialEq)]
pub struct Instance {
    /// A uuid v7 chosen at start; a restart is a new instance.
    pub id: Uuid,
    pub hostname: String,
    /// The walle version.
    pub version: String,
    /// The roles the process runs (`reader`, `worker`, `api`).
    pub roles: Vec<String>,
    pub started_at: i64,
    /// When the registry stored its last heartbeat.
    pub last_seen: i64,
    /// The blake3 hex digest of its `walle describe --json` output.
    pub config_digest: String,
    pub report: InstanceReport,
}

/// What [`InstanceRegistry::list`] returns: every instance, and the registry's clock when it
/// listed them, so staleness is judged on the clock that stamped `last_seen`.
#[derive(Debug, Clone, PartialEq)]
pub struct InstanceListing {
    /// The registry's current time, in unix microseconds.
    pub now: i64,
    /// Ordered by id (so by start time).
    pub instances: Vec<Instance>,
}

#[derive(Debug, thiserror::Error)]
pub enum InstanceError {
    #[error("instance registry: {0}")]
    Backend(Box<dyn std::error::Error + Send + Sync>),
}

#[async_trait]
pub trait InstanceRegistry: Send + Sync {
    /// Inserts or replaces the row of `i.id` and stamps its `last_seen` with the registry's
    /// clock.
    async fn heartbeat(&self, i: &Instance) -> Result<(), InstanceError>;

    /// Deletes the row of `id`, if there is one.
    async fn remove(&self, id: Uuid) -> Result<(), InstanceError>;

    /// Every instance, ordered by id (so by start time), with the registry's clock.
    async fn list(&self) -> Result<InstanceListing, InstanceError>;

    /// Deletes every instance last seen more than `stale_for` ago; returns how many.
    async fn prune(&self, stale_for: Duration) -> Result<u64, InstanceError>;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn report_serde_round_trips() {
        let report = InstanceReport {
            readiness: crate::health::Readiness::new().report(),
            totals: Totals {
                sources: BTreeMap::from([("main".into(), 5)]),
                appended: 5,
                pipelines: BTreeMap::from([(
                    "p".into(),
                    PipelineTotals {
                        delivered: 3,
                        failed: 1,
                        filtered: 2,
                        parked: 1,
                    },
                )]),
            },
            slots: vec![SlotReport {
                source: "main".into(),
                slot: "walle_apply_main".into(),
                lag_bytes: Some(42),
                wal_status: Some("reserved".into()),
                active: true,
            }],
            paused: BTreeMap::new(),
            pipelines: vec!["orders".into()],
            blocked: Some(Blocked {
                pipelines: vec!["orders".into()],
                reasons: vec![crate::retention::LimitKind::Bytes],
            }),
            log: Some(LogSummary {
                bytes: 10,
                entries: 2,
                oldest_age_secs: Some(3),
            }),
        };
        let json = serde_json::to_string(&report).unwrap();
        assert_eq!(
            serde_json::from_str::<InstanceReport>(&json).unwrap(),
            report
        );
    }

    /// Reports written before plan 10 have no `pipelines`, `blocked` or `log`.
    #[test]
    fn old_report_reads_with_defaults() {
        let json = serde_json::json!({
            "readiness": crate::health::Readiness::new().report(),
            "totals": Totals::default(),
            "slots": [],
            "paused": {},
        });
        let report: InstanceReport = serde_json::from_value(json).unwrap();
        assert!(report.pipelines.is_empty());
        assert_eq!((report.blocked, report.log), (None, None));
    }

    #[test]
    fn stale_after_thirty_seconds() {
        let now = 100_000_000;
        assert!(
            !is_stale(now, now - 30_000_000),
            "exactly 30 s is not stale"
        );
        assert!(is_stale(now, now - 30_000_001));
    }
}
