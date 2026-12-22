//! The log's status, built the same way for `GET /api/v1/log` and `walle log status --json`.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use walle_core::SourceId;
use walle_core::emit::{BlockMap, Blocked};
use walle_core::instances::{Instance, InstanceListing};
use walle_core::log::{LogError, SHARED_NAMESPACE, namespace_label};
use walle_core::retention::{
    BacklogDiscard, BacklogLimits, LogRetention, LogUsage, PartitionUsage, ReplayHold,
    evaluate_unconsumed, held_by_replay, is_replay_group,
};

use crate::catalog::LogSettings;
use crate::dto::{
    BacklogState, BlockedView, GroupBacklogView, LimitsView, LogStatus, NamespaceView, OrphanView,
    PartitionUsageView, ReplayGroupView, RetentionView, UnconsumedView,
};
use crate::routes::audit::rfc3339;
use crate::routes::instances::is_stale;

fn micros(d: Duration) -> i64 {
    i64::try_from(d.as_micros()).unwrap_or(i64::MAX)
}

/// The union of the `blocked` entries (each a source and why it is held), or `None` when there
/// are none.
pub fn merge_blocked<'a>(
    blocked: impl Iterator<Item = (&'a SourceId, &'a Blocked)>,
) -> Option<BlockedView> {
    let mut pipelines = BTreeSet::new();
    let mut reasons = BTreeSet::new();
    let mut sources = BTreeSet::new();
    for (source, b) in blocked {
        sources.insert(source.0.clone());
        pipelines.extend(b.pipelines.iter().cloned());
        reasons.extend(b.reasons.iter().copied());
    }
    (!sources.is_empty()).then(|| BlockedView {
        pipelines: pipelines.into_iter().collect(),
        reasons: reasons.into_iter().map(|r| r.as_str().to_owned()).collect(),
        sources: sources.into_iter().collect(),
    })
}

/// Every live instance's block entries (decision N7), as its readiness reports them.
pub fn live_blocks(listing: &InstanceListing) -> impl Iterator<Item = (&SourceId, &Blocked)> {
    live(listing).flat_map(|i| i.report.readiness.blocked.iter())
}

/// The live instances' block maps merged, by source.
pub fn live_block_map(listing: &InstanceListing) -> BlockMap {
    let mut map = BlockMap::new();
    for (source, b) in live_blocks(listing) {
        let merged = Blocked::merge(map.get(source).into_iter().chain([b]));
        map.insert(source.clone(), merged.unwrap_or_else(|| b.clone()));
    }
    map
}

/// `source`'s own block: its entries in the live instances' block maps.
pub fn source_blocked(listing: &InstanceListing, source: &str) -> Option<BlockedView> {
    merge_blocked(live_blocks(listing).filter(|(s, _)| s.0 == source))
}

/// `limits` as the API shows them.
pub fn limits_view(limits: &BacklogLimits) -> LimitsView {
    LimitsView {
        max_messages: limits.max_messages,
        max_bytes: limits.max_bytes,
        max_age_secs: limits.max_age.map(|age| age.as_secs()),
        discard: limits.discard.as_str().to_owned(),
    }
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

/// What each replay alone holds in the log, read only when `usage` lists a replay's group.
pub async fn replay_holds(
    log: &dyn LogRetention,
    usage: &LogUsage,
    keep: Duration,
) -> Result<Vec<ReplayHold>, LogError> {
    match usage.has_replay_groups() {
        true => log.replay_holds(keep).await,
        false => Ok(Vec::new()),
    }
}

/// Every group of `usage` with its backlog summed over the partitions, by group id; a group is
/// `configured` when `configured` has it (a replay's: when it has its pipeline). `holds` is what
/// the replays among them alone hold ([`replay_holds`]).
pub fn group_backlogs(
    usage: &LogUsage,
    holds: &[ReplayHold],
    configured: &BTreeSet<String>,
) -> Vec<GroupBacklogView> {
    let held = held_by_replay(holds);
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
        .map(|(group, (entries, bytes, oldest))| {
            let replay = is_replay_group(group);
            GroupBacklogView {
                group: group.to_owned(),
                entries,
                bytes,
                oldest_age_secs: oldest.map(|at| usage.now.saturating_sub(at).max(0) as f64 / 1e6),
                configured: configured.contains(replay.map_or(group, |(pipeline, _)| pipeline)),
                replay: replay.map(|(pipeline, id)| {
                    // A group that appeared between the two reads holds nothing yet.
                    let held = held.get(group).copied().unwrap_or_default();
                    ReplayGroupView {
                        id: id.to_owned(),
                        pipeline: pipeline.to_owned(),
                        held_entries: held.entries,
                        held_bytes: held.bytes,
                    }
                }),
            }
        })
        .collect()
}

/// The status of the log: `usage` and `physical_bytes` as the store reports them, `holds` as
/// [`replay_holds`] reads them, `orphans` as `LogRetention::orphans` lists them, and the blocked reasons of the live instances of
/// `listing`. A group is configured when a live instance's config has it, or `configured` does.
pub fn log_status(
    usage: &LogUsage,
    holds: &[ReplayHold],
    physical_bytes: u64,
    orphans: Vec<(String, i64)>,
    listing: &InstanceListing,
    settings: &LogSettings,
    configured: &BTreeSet<String>,
) -> LogStatus {
    let age =
        |oldest: Option<i64>| oldest.map(|at| usage.now.saturating_sub(at).max(0) as f64 / 1e6);
    let groups = group_backlogs(usage, holds, &configured_pipelines(listing, configured));
    let grace = settings.orphan_grace;
    let orphans = orphans
        .into_iter()
        // A replay's group is never an orphan, whatever an older walle recorded.
        .filter(|(group, _)| is_replay_group(group).is_none())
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
    let partition_view = |p: &PartitionUsage| PartitionUsageView {
        namespace: namespace_label(&p.namespace).to_owned(),
        partition: p.partition,
        physical: p.physical,
        start: p.start.0,
        end: p.end.0,
        entries: p.end.0.saturating_sub(p.start.0),
        bytes: p.bytes,
        oldest_age_secs: age(p.oldest),
    };
    let blocks = live_block_map(listing);
    let unconsumed: BTreeMap<String, BacklogState> = evaluate_unconsumed(usage, &settings.backlog)
        .into_iter()
        .filter_map(|state| {
            let source = state.source.clone()?;
            let at_limit = match state.discard {
                BacklogDiscard::Block if state.blocks() => BacklogState::Blocking,
                BacklogDiscard::Old if !state.over.is_empty() => BacklogState::Discarding,
                _ => BacklogState::Ok,
            };
            Some((source.0, at_limit))
        })
        .collect();
    // In the store's order: the shared range first, then each namespace by its base.
    let mut order: Vec<&str> = Vec::new();
    for p in &usage.partitions {
        if !order.contains(&p.namespace.as_str()) {
            order.push(&p.namespace);
        }
    }
    let namespaces = order
        .into_iter()
        .map(|id| {
            let partitions: Vec<&PartitionUsage> = usage
                .partitions
                .iter()
                .filter(|p| p.namespace == id)
                .collect();
            let blocked = (id != SHARED_NAMESPACE)
                .then(|| merge_blocked(blocks.get_key_value(&SourceId::from(id)).into_iter()))
                .flatten();
            NamespaceView {
                id: namespace_label(id).to_owned(),
                size: partitions.iter().map(|p| p.bytes).sum(),
                entries: partitions
                    .iter()
                    .map(|p| p.end.0.saturating_sub(p.start.0))
                    .sum(),
                oldest: age(partitions.iter().filter_map(|p| p.oldest).min()),
                partitions: partitions.into_iter().map(partition_view).collect(),
                blocked,
                unconsumed: unconsumed.get(id).map(|&state| UnconsumedView {
                    limits: limits_view(&settings.backlog),
                    state,
                }),
            }
        })
        .collect();
    LogStatus {
        partitions: usage.partitions.iter().map(partition_view).collect(),
        namespaces,
        bytes: usage.partitions.iter().map(|p| p.bytes).sum(),
        entries: usage
            .partitions
            .iter()
            .map(|p| p.end.0.saturating_sub(p.start.0))
            .sum(),
        oldest_age_secs: age(usage.partitions.iter().filter_map(|p| p.oldest).min()),
        physical_bytes,
        blocked: merge_blocked(blocks.iter()),
        orphans,
        groups,
        retention: RetentionView {
            keep_secs: settings.keep.as_secs(),
            interval_secs: settings.interval.as_secs(),
        },
    }
}
