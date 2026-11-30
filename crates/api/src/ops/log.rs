//! The log's status, built the same way for `GET /api/v1/log` and `walle log status --json`.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use walle_core::emit::Blocked;
use walle_core::instances::{Instance, InstanceListing};
use walle_core::retention::LogUsage;

use crate::catalog::LogSettings;
use crate::dto::{
    BlockedView, GroupBacklogView, LogStatus, OrphanView, PartitionUsageView, RetentionView,
};
use crate::routes::audit::rfc3339;
use crate::routes::instances::is_stale;

fn micros(d: Duration) -> i64 {
    i64::try_from(d.as_micros()).unwrap_or(i64::MAX)
}

/// The union of the `blocked` reasons, or `None` when there are none.
pub fn merge_blocked<'a>(blocked: impl Iterator<Item = &'a Blocked>) -> Option<BlockedView> {
    let mut pipelines = BTreeSet::new();
    let mut reasons = BTreeSet::new();
    let mut any = false;
    for b in blocked {
        any = true;
        pipelines.extend(b.pipelines.iter().cloned());
        reasons.extend(b.reasons.iter().copied());
    }
    any.then(|| BlockedView {
        pipelines: pipelines.into_iter().collect(),
        reasons: reasons.into_iter().map(|r| r.as_str().to_owned()).collect(),
    })
}

/// Every non-stale instance of `listing`.
pub fn live(listing: &InstanceListing) -> impl Iterator<Item = &Instance> {
    let now = listing.now;
    listing
        .instances
        .iter()
        .filter(move |i| !is_stale(now, i.last_seen))
}

/// The pipelines of every live instance's config in `listing`, and `also`.
pub fn configured_pipelines(
    listing: &InstanceListing,
    also: &BTreeSet<String>,
) -> BTreeSet<String> {
    let mut known = also.clone();
    for instance in live(listing) {
        known.extend(instance.report.pipelines.iter().cloned());
    }
    known
}

/// Every group of `usage` with its backlog summed over the partitions, by group id; a group is
/// `configured` when `configured` has it.
pub fn group_backlogs(usage: &LogUsage, configured: &BTreeSet<String>) -> Vec<GroupBacklogView> {
    let mut groups: BTreeMap<&str, (u64, u64, Option<i64>)> = BTreeMap::new();
    for g in &usage.groups {
        let (entries, bytes, oldest) = groups.entry(&g.group).or_default();
        *entries += g.entries;
        *bytes += g.bytes;
        *oldest = match (*oldest, g.oldest) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        };
    }
    groups
        .into_iter()
        .map(|(group, (entries, bytes, oldest))| GroupBacklogView {
            group: group.to_owned(),
            entries,
            bytes,
            oldest_age_secs: oldest.map(|at| usage.now.saturating_sub(at).max(0) as f64 / 1e6),
            configured: configured.contains(group),
        })
        .collect()
}

/// The status of the log: `usage` and `physical_bytes` as the store reports them, `orphans` as
/// `LogRetention::orphans` lists them, and the blocked reasons of the live instances of
/// `listing`. A group is configured when a live instance's config has it, or `configured` does.
pub fn log_status(
    usage: &LogUsage,
    physical_bytes: u64,
    orphans: Vec<(String, i64)>,
    listing: &InstanceListing,
    settings: &LogSettings,
    configured: &BTreeSet<String>,
) -> LogStatus {
    let age =
        |oldest: Option<i64>| oldest.map(|at| usage.now.saturating_sub(at).max(0) as f64 / 1e6);
    let groups = group_backlogs(usage, &configured_pipelines(listing, configured));
    let grace = settings.orphan_grace;
    let orphans = orphans
        .into_iter()
        .map(|(group, first_seen)| {
            let (entries, bytes) = usage
                .groups
                .iter()
                .filter(|g| g.group == group)
                .fold((0, 0), |(e, b), g| (e + g.entries, b + g.bytes));
            OrphanView {
                group,
                first_seen: rfc3339(first_seen),
                forget_at: grace.map(|grace| rfc3339(first_seen.saturating_add(micros(grace)))),
                entries,
                bytes,
            }
        })
        .collect();
    LogStatus {
        partitions: usage
            .partitions
            .iter()
            .map(|p| PartitionUsageView {
                partition: p.partition,
                start: p.start.0,
                end: p.end.0,
                entries: p.end.0.saturating_sub(p.start.0),
                bytes: p.bytes,
                oldest_age_secs: age(p.oldest),
            })
            .collect(),
        bytes: usage.partitions.iter().map(|p| p.bytes).sum(),
        entries: usage
            .partitions
            .iter()
            .map(|p| p.end.0.saturating_sub(p.start.0))
            .sum(),
        oldest_age_secs: age(usage.partitions.iter().filter_map(|p| p.oldest).min()),
        physical_bytes,
        blocked: merge_blocked(live(listing).filter_map(|i| i.report.blocked.as_ref())),
        orphans,
        groups,
        retention: RetentionView {
            keep_secs: settings.keep.as_secs(),
            interval_secs: settings.interval.as_secs(),
        },
    }
}
