//! Log retention: what the log holds ([`LogUsage`]), deleting what no consumer group needs
//! ([`LogRetention::trim`]), `discard: old` floors ([`LogRetention::raise_floors`]) and their
//! records ([`Discard`]), and the limits a pipeline's backlog can hit ([`LimitKind`]).
//!
//! **Time.** Every time value is `i64` unix microseconds by the store's clock (the system DB's
//! `now()` on Postgres), so ages compare against [`LogUsage::now`], never the local clock.
//!
//! **The retention floor.** Everything at or above `min over groups of max(committed, floor)` of
//! a partition is kept, for every group with a `consumer_offsets` row in it (paused and orphaned
//! groups included). A partition with no group keeps everything. Trims delete whole batches.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};

use crate::log::{LogError, Offset};
use crate::parking::OwnerFence;

/// Which limit of a pipeline's backlog was reached.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LimitKind {
    Messages,
    Bytes,
    Age,
}

impl LimitKind {
    /// The config key of this limit.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Messages => "max_messages",
            Self::Bytes => "max_bytes",
            Self::Age => "max_age",
        }
    }
}

/// One partition of the log.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PartitionUsage {
    pub partition: u32,
    /// The log start: the first retained offset.
    pub start: Offset,
    /// The head: the next offset to be written.
    pub end: Offset,
    /// The payload bytes of the retained batches.
    pub bytes: u64,
    /// When the first retained batch was appended; `None` when nothing is retained.
    pub oldest: Option<i64>,
}

/// One consumer group's backlog in one partition, measured from `max(committed, floor)`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GroupUsage {
    pub group: String,
    pub partition: u32,
    pub committed: Offset,
    pub floor: Option<Offset>,
    /// Entries from `max(committed, floor)` to the end.
    pub entries: u64,
    /// The payload bytes of the whole batches from the one containing `max(committed, floor)` to
    /// the end (the first retained batch when that offset was trimmed).
    pub bytes: u64,
    /// When that first batch was appended; `None` when the backlog is empty.
    pub oldest: Option<i64>,
}

/// Everything the janitor measures in one tick, read in one snapshot.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LogUsage {
    /// The store's clock when it was read.
    pub now: i64,
    /// Every partition, in partition order.
    pub partitions: Vec<PartitionUsage>,
    /// Every `(group, partition)` with a committed offset, by group then partition.
    pub groups: Vec<GroupUsage>,
}

/// One retained batch: offsets `[start, end)`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BatchSpan {
    pub start: Offset,
    pub end: Offset,
    /// Its payload bytes.
    pub bytes: u64,
    /// When it was appended.
    pub created_at: i64,
}

/// Raise `group`'s floor in `partition` to `to` because `reason` was exceeded.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FloorRaise {
    pub group: String,
    pub partition: u32,
    pub to: Offset,
    pub reason: LimitKind,
}

/// What one trim deleted from one partition.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Trimmed {
    pub partition: u32,
    pub batches: u64,
    pub entries: u64,
    pub bytes: u64,
    /// The log start after the trim; the deleted entries are `[start - entries, start)`.
    pub start: Offset,
}

/// Whether a discard is the janitor's floor raise or the worker's skip to the floor.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DiscardKind {
    FloorRaised,
    Skipped,
}

impl DiscardKind {
    /// The snake_case name, as stored.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::FloorRaised => "floor_raised",
            Self::Skipped => "skipped",
        }
    }

    /// The inverse of [`DiscardKind::as_str`].
    pub fn parse(text: &str) -> Option<Self> {
        match text {
            "floor_raised" => Some(Self::FloorRaised),
            "skipped" => Some(Self::Skipped),
            _ => None,
        }
    }
}

impl LimitKind {
    /// The inverse of [`LimitKind::as_str`].
    pub fn parse(text: &str) -> Option<Self> {
        match text {
            "max_messages" => Some(Self::Messages),
            "max_bytes" => Some(Self::Bytes),
            "max_age" => Some(Self::Age),
            _ => None,
        }
    }
}

/// A range of log entries `[from, to)` a pipeline gave up (D10). Entries are log entries of every
/// source in the partition, counted before the pipeline's filters.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Discard {
    pub pipeline: String,
    pub partition: u32,
    pub from: Offset,
    pub to: Offset,
    pub entries: u64,
    pub kind: DiscardKind,
    pub reason: LimitKind,
    /// When it was recorded, stamped by the store (a value passed to
    /// [`LogRetention::record_skip`] is ignored).
    pub at: i64,
}

/// Who forgets a consumer group, for the audit record of [`LogRetention::forget_group`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ForgetBy {
    /// The janitor, after `log.orphan_grace` (actor `walle`, kind `system`).
    Grace,
    /// `walle log forget-group`, run by the OS user `actor` (kind `cli`).
    Cli { actor: String },
}

impl ForgetBy {
    /// The audit record's `actor`.
    pub fn actor(&self) -> &str {
        match self {
            Self::Grace => "walle",
            Self::Cli { actor } => actor,
        }
    }

    /// The audit record's `actor_kind`.
    pub fn actor_kind(&self) -> &'static str {
        match self {
            Self::Grace => "system",
            Self::Cli { .. } => "cli",
        }
    }
}

/// The audit action of [`LogRetention::forget_group`].
pub const FORGET_GROUP_ACTION: &str = "log.forget_group";

/// Retention of a log store (D1, D2, D4, D9, D10). Every instance may call these concurrently;
/// the ones that change the log coordinate through try-locks and report `None` when another
/// process holds the lock.
#[async_trait]
pub trait LogRetention: Send + Sync {
    /// Every partition's and every group's usage. One round trip on Postgres.
    async fn usage(&self) -> Result<LogUsage, LogError>;

    /// Delete up to `max_batches` whole batches from the front of `partition` that every group
    /// is past (`max(committed, floor)`) and that were appended at least `keep` ago, and move the
    /// log start past them. `None` when another process holds the partition's trim lock; `Some`
    /// with zero counts when nothing is trimmable.
    async fn trim(
        &self,
        partition: u32,
        keep: Duration,
        max_batches: u32,
    ) -> Result<Option<Trimmed>, LogError>;

    /// Up to `limit` retained batches of `partition`, in offset order, from the one containing
    /// `from` (or the first retained one after it).
    async fn oldest_batches(
        &self,
        partition: u32,
        from: Offset,
        limit: u32,
    ) -> Result<Vec<BatchSpan>, LogError>;

    /// Raise `group`'s floors (`raises` are all `group`'s). `None` when another process holds
    /// the group's limits lock. Floors only move up: a raise to or below the stored floor does
    /// nothing. Each effective raise records one `floor_raised` discard whose `from` is
    /// `max(committed, old floor)` read in the same transaction and whose `entries` is
    /// `to - from`, unless that is not positive. Returns the records written.
    async fn raise_floors(
        &self,
        group: &str,
        raises: &[FloorRaise],
    ) -> Result<Option<Vec<Discard>>, LogError>;

    /// Record a worker's `skipped` discard.
    ///
    /// Owner-fenced like the parking store's worker writes (see `walle_core::parking`, "Owner
    /// fencing"): with `Some(fence)`, an epoch recorded for the fence's `(group, partition)` above
    /// `fence.epoch` fails the call with `ConsumerFenced` (its `member` empty: a fence names no
    /// member) and records nothing. Workers pass `Some`.
    async fn record_skip(
        &self,
        discard: &Discard,
        fence: Option<&OwnerFence>,
    ) -> Result<(), LogError>;

    /// `pipeline`'s discards with a sequence number above `after_seq`, oldest first, at most
    /// `limit`, with their sequence numbers.
    async fn discards(
        &self,
        pipeline: &str,
        after_seq: Option<i64>,
        limit: u32,
    ) -> Result<Vec<(i64, Discard)>, LogError>;

    /// Forget `group`: delete its committed offsets, floors and orphan record, so it no longer
    /// holds retention, and record it in the audit log (action [`FORGET_GROUP_ACTION`],
    /// resource `pipeline:<group>`, params `{entries, bytes}` it held) in the same transaction.
    /// Returns how many committed offsets (partitions) it held. A [`ForgetBy::Grace`] forget of
    /// a group with no committed offset (another janitor forgot it first) writes no audit
    /// record.
    async fn forget_group(&self, group: &str, by: ForgetBy) -> Result<u32, LogError>;

    /// Record `orphans` as orphaned groups where they are not yet (keeping the first time each
    /// was seen), forget the orphan records of every group in `configured`, and return every
    /// orphan with when it was first seen.
    async fn mark_orphans(
        &self,
        orphans: &BTreeSet<String>,
        configured: &BTreeSet<String>,
    ) -> Result<Vec<(String, i64)>, LogError>;

    /// Vacuum the log's batches table, unless another process is: `false` then. Stores with
    /// nothing to vacuum return `true`.
    async fn vacuum(&self) -> Result<bool, LogError>;

    /// Every orphaned group with when it was first seen, by group. Read only: unlike
    /// [`LogRetention::mark_orphans`] it writes nothing.
    async fn orphans(&self) -> Result<Vec<(String, i64)>, LogError>;

    /// The entries `pipeline` has skipped over all time (the sum of its `skipped` discards).
    async fn discarded_entries(&self, pipeline: &str) -> Result<u64, LogError>;

    /// What the log's batches table takes on disk, indexes and TOAST included
    /// (`pg_total_relation_size`); an estimate (the retained payload bytes) on stores with no
    /// table.
    async fn physical_bytes(&self) -> Result<u64, LogError>;
}

/// What a pipeline does when its backlog reaches a limit (D6, D9). walle never discards new
/// changes, so there is no `new`.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize, schemars::JsonSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum BacklogDiscard {
    /// Stop every reader until the backlog is under its limits.
    #[default]
    Block,
    /// Raise the group's floors past its oldest batches (D9).
    Old,
}

impl BacklogDiscard {
    /// The config value.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Block => "block",
            Self::Old => "old",
        }
    }
}

/// The limits of one pipeline's backlog (D6). A limit is reached when the backlog is at or above
/// it; `None` is no limit.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct BacklogLimits {
    pub max_messages: Option<u64>,
    pub max_bytes: Option<u64>,
    pub max_age: Option<Duration>,
    pub discard: BacklogDiscard,
}

/// One consumer group's backlog against its limits.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BacklogState {
    pub group: String,
    /// Entries over the group's partitions.
    pub entries: u64,
    /// Payload bytes over the group's partitions.
    pub bytes: u64,
    /// The age of the oldest partition's oldest batch by [`LogUsage::now`]; `None` when empty.
    pub age: Option<Duration>,
    /// The limits reached, in the order `max_bytes`, `max_messages`, `max_age`.
    pub over: Vec<LimitKind>,
    pub discard: BacklogDiscard,
}

/// The age of a batch appended at `created_at`, by a clock reading `now` (never negative).
fn age_since(now: i64, created_at: i64) -> Duration {
    Duration::from_micros(now.saturating_sub(created_at).max(0) as u64)
}

/// Which limits `entries`, `bytes` and `age` have reached.
fn limits_reached(
    limits: &BacklogLimits,
    entries: u64,
    bytes: u64,
    age: Option<Duration>,
) -> Vec<LimitKind> {
    let mut over = Vec::new();
    if limits.max_bytes.is_some_and(|max| bytes >= max) {
        over.push(LimitKind::Bytes);
    }
    if limits.max_messages.is_some_and(|max| entries >= max) {
        over.push(LimitKind::Messages);
    }
    if let (Some(max), Some(age)) = (limits.max_age, age)
        && age >= max
    {
        over.push(LimitKind::Age);
    }
    over
}

/// Every group of `usage` against `limits(group)`, by group name.
pub fn evaluate_backlogs(
    usage: &LogUsage,
    limits: &dyn Fn(&str) -> BacklogLimits,
) -> Vec<BacklogState> {
    let mut groups: BTreeMap<&str, (u64, u64, Option<i64>)> = BTreeMap::new();
    for g in &usage.groups {
        let total = groups.entry(g.group.as_str()).or_default();
        total.0 += g.entries;
        total.1 += g.bytes;
        total.2 = match (total.2, g.oldest) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        };
    }
    groups
        .into_iter()
        .map(|(group, (entries, bytes, oldest))| {
            let limits = limits(group);
            let age = oldest.map(|at| age_since(usage.now, at));
            BacklogState {
                group: group.to_owned(),
                entries,
                bytes,
                age,
                over: limits_reached(&limits, entries, bytes, age),
                discard: limits.discard,
            }
        })
        .collect()
}

/// The floor raises that bring a `discard: old` group's backlog under `limits` (D9): whole
/// batches, oldest first across partitions (by `created_at`, then partition), one raise per
/// partition touched, to the end of its last batch taken. `oldest` holds each partition's
/// retained batches in offset order from the group's position. When the batches run out before
/// the group is under its limits, the raises so far are returned and the next tick continues.
pub fn plan_discards(
    state: &BacklogState,
    limits: &BacklogLimits,
    usage: &LogUsage,
    oldest: &BTreeMap<u32, Vec<BatchSpan>>,
) -> Vec<FloorRaise> {
    let Some(&reason) = state.over.first() else {
        return Vec::new();
    };
    if limits.discard != BacklogDiscard::Old {
        return Vec::new();
    }
    // Per partition: the group's position, the batches not yet taken, and the end of the last
    // batch taken.
    struct Cursor<'a> {
        position: u64,
        rest: &'a [BatchSpan],
        taken_to: Option<Offset>,
        /// The oldest batch's time when no batch list was given: the usage's own.
        unlisted_oldest: Option<i64>,
    }
    let mut cursors: BTreeMap<u32, Cursor<'_>> = BTreeMap::new();
    for g in usage.groups.iter().filter(|g| g.group == state.group) {
        let position = g.committed.0.max(g.floor.map_or(0, |floor| floor.0));
        let listed = oldest.get(&g.partition).map(Vec::as_slice);
        let rest = listed.unwrap_or_default();
        let skip = rest.iter().take_while(|b| b.end.0 <= position).count();
        cursors.insert(
            g.partition,
            Cursor {
                position,
                rest: &rest[skip..],
                taken_to: None,
                unlisted_oldest: if listed.is_none() { g.oldest } else { None },
            },
        );
    }
    let (mut entries, mut bytes) = (state.entries, state.bytes);
    let mut over = state.over.clone();
    while !over.is_empty() {
        let Some((_, cursor)) = cursors
            .iter_mut()
            .filter(|(_, c)| !c.rest.is_empty())
            .min_by_key(|(partition, c)| (c.rest[0].created_at, **partition))
        else {
            break;
        };
        let batch = cursor.rest[0].clone();
        entries = entries.saturating_sub(batch.end.0 - batch.start.0.max(cursor.position));
        bytes = bytes.saturating_sub(batch.bytes);
        cursor.taken_to = Some(batch.end);
        cursor.position = batch.end.0;
        cursor.rest = &cursor.rest[1..];
        let age = cursors
            .values()
            .filter_map(|c| c.rest.first().map(|b| b.created_at).or(c.unlisted_oldest))
            .min()
            .map(|at| age_since(usage.now, at));
        over = limits_reached(limits, entries, bytes, age);
    }
    cursors
        .into_iter()
        .filter_map(|(partition, c)| {
            c.taken_to.map(|to| FloorRaise {
                group: state.group.clone(),
                partition,
                to,
                reason,
            })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_match_the_config_keys_and_serde() {
        for (kind, name) in [
            (LimitKind::Messages, "max_messages"),
            (LimitKind::Bytes, "max_bytes"),
            (LimitKind::Age, "max_age"),
        ] {
            assert_eq!(kind.as_str(), name);
            assert_eq!(
                serde_json::to_string(&kind).unwrap(),
                format!("\"{}\"", name.trim_start_matches("max_"))
            );
            assert_eq!(LimitKind::parse(name), Some(kind));
        }
        assert_eq!(LimitKind::parse("bytes"), None);
    }

    #[test]
    fn discard_kinds_round_trip() {
        for kind in [DiscardKind::FloorRaised, DiscardKind::Skipped] {
            assert_eq!(DiscardKind::parse(kind.as_str()), Some(kind));
            assert_eq!(
                serde_json::to_string(&kind).unwrap(),
                format!("\"{}\"", kind.as_str())
            );
        }
        assert_eq!(DiscardKind::parse("dropped"), None);
    }

    #[test]
    fn forget_by_names_the_actor() {
        assert_eq!(ForgetBy::Grace.actor(), "walle");
        assert_eq!(ForgetBy::Grace.actor_kind(), "system");
        let cli = ForgetBy::Cli {
            actor: "alice".into(),
        };
        assert_eq!((cli.actor(), cli.actor_kind()), ("alice", "cli"));
    }

    const SEC: i64 = 1_000_000;

    fn group_usage(
        group: &str,
        partition: u32,
        entries: u64,
        bytes: u64,
        oldest: i64,
    ) -> GroupUsage {
        GroupUsage {
            group: group.into(),
            partition,
            committed: Offset(0),
            floor: None,
            entries,
            bytes,
            oldest: (entries > 0).then_some(oldest),
        }
    }

    fn usage(groups: Vec<GroupUsage>) -> LogUsage {
        LogUsage {
            now: 1000 * SEC,
            partitions: Vec::new(),
            groups,
        }
    }

    fn span(start: u64, end: u64, bytes: u64, created_at: i64) -> BatchSpan {
        BatchSpan {
            start: Offset(start),
            end: Offset(end),
            bytes,
            created_at: created_at * SEC,
        }
    }

    fn old(max_messages: Option<u64>, max_bytes: Option<u64>) -> BacklogLimits {
        BacklogLimits {
            max_messages,
            max_bytes,
            max_age: None,
            discard: BacklogDiscard::Old,
        }
    }

    #[test]
    fn evaluate_sums_partitions_and_takes_the_oldest_age() {
        let u = usage(vec![
            group_usage("a", 0, 10, 100, 900 * SEC),
            group_usage("a", 1, 5, 50, 800 * SEC),
            group_usage("b", 0, 0, 0, 0),
        ]);
        let states = evaluate_backlogs(&u, &|_| BacklogLimits::default());
        assert_eq!(states.len(), 2);
        assert_eq!(states[0].group, "a");
        assert_eq!((states[0].entries, states[0].bytes), (15, 150));
        assert_eq!(states[0].age, Some(Duration::from_secs(200)));
        assert_eq!(states[1].age, None);
        assert!(
            states.iter().all(|s| s.over.is_empty()),
            "no limits: never over"
        );
    }

    #[test]
    fn evaluate_counts_at_the_limit_as_over() {
        let u = usage(vec![group_usage("a", 0, 100, 1000, 900 * SEC)]);
        let at = BacklogLimits {
            max_messages: Some(100),
            max_bytes: Some(1000),
            max_age: Some(Duration::from_secs(100)),
            discard: BacklogDiscard::Block,
        };
        let state = &evaluate_backlogs(&u, &|_| at)[0];
        assert_eq!(
            state.over,
            vec![LimitKind::Bytes, LimitKind::Messages, LimitKind::Age]
        );
        let below = BacklogLimits {
            max_messages: Some(101),
            max_bytes: Some(1001),
            max_age: Some(Duration::from_secs(101)),
            ..at
        };
        assert!(evaluate_backlogs(&u, &|_| below)[0].over.is_empty());
    }

    #[test]
    fn evaluate_asks_for_each_groups_limits_orphans_included() {
        let u = usage(vec![
            group_usage("configured", 0, 10, 10, 999 * SEC),
            group_usage("orphan", 0, 10, 10, 999 * SEC),
        ]);
        let states = evaluate_backlogs(&u, &|group| BacklogLimits {
            max_messages: Some(if group == "configured" { 100 } else { 5 }),
            ..BacklogLimits::default()
        });
        assert!(states[0].over.is_empty());
        assert_eq!(states[1].over, vec![LimitKind::Messages]);
    }

    /// Partition 0 holds 100, 100, 50 entries appended at 10, 30, 50 s; partition 1 holds 100,
    /// 50, 50 appended at 20, 40, 60 s.
    fn two_partitions() -> (LogUsage, BTreeMap<u32, Vec<BatchSpan>>) {
        let u = usage(vec![
            group_usage("g", 0, 250, 2500, 10),
            group_usage("g", 1, 200, 2000, 20),
        ]);
        let batches = BTreeMap::from([
            (
                0,
                vec![
                    span(0, 100, 1000, 10),
                    span(100, 200, 1000, 30),
                    span(200, 250, 500, 50),
                ],
            ),
            (
                1,
                vec![
                    span(0, 100, 1000, 20),
                    span(100, 150, 500, 40),
                    span(150, 200, 500, 60),
                ],
            ),
        ]);
        (u, batches)
    }

    fn plan(
        limits: BacklogLimits,
        u: &LogUsage,
        b: &BTreeMap<u32, Vec<BatchSpan>>,
    ) -> Vec<FloorRaise> {
        let state = evaluate_backlogs(u, &|_| limits).remove(0);
        plan_discards(&state, &limits, u, b)
    }

    #[test]
    fn plan_discards_takes_oldest_across_partitions() {
        let (u, b) = two_partitions();
        // 450 entries, limit 300: the two oldest batches (p0 @10, p1 @20) leave 250.
        let raises = plan(old(Some(300), None), &u, &b);
        let raise = |partition, to| FloorRaise {
            group: "g".into(),
            partition,
            to: Offset(to),
            reason: LimitKind::Messages,
        };
        assert_eq!(raises, vec![raise(0, 100), raise(1, 100)]);
    }

    #[test]
    fn plan_discards_stops_at_the_first_batch_under_the_limit() {
        let (u, b) = two_partitions();
        // Limit 400: only p0 @10 (100 entries) is needed, leaving 350.
        let raises = plan(old(Some(400), None), &u, &b);
        assert_eq!(raises.len(), 1);
        assert_eq!((raises[0].partition, raises[0].to), (0, Offset(100)));
    }

    #[test]
    fn plan_discards_never_splits_a_batch() {
        let (u, b) = two_partitions();
        // 5 entries over still takes a whole batch of 100.
        let raises = plan(old(Some(446), None), &u, &b);
        assert_eq!(raises.len(), 1);
        assert_eq!(raises[0].to, Offset(100));
    }

    #[test]
    fn plan_discards_reasons_in_the_order_bytes_messages_age() {
        let (u, b) = two_partitions();
        let raises = plan(old(Some(300), Some(4000)), &u, &b);
        assert!(raises.iter().all(|r| r.reason == LimitKind::Bytes));
        let raises = plan(old(Some(300), None), &u, &b);
        assert!(raises.iter().all(|r| r.reason == LimitKind::Messages));
    }

    #[test]
    fn plan_discards_by_age_takes_batches_until_the_oldest_is_young_enough() {
        let (u, b) = two_partitions();
        // now = 1000 s; max_age 960 s: p0 @10 is 990 s old, p1 @20 is 980 s, p0 @30 is 970 s,
        // p1 @40 is 960 s (still at the limit), p0 @50 is 950 s: four batches go.
        let limits = BacklogLimits {
            max_age: Some(Duration::from_secs(960)),
            discard: BacklogDiscard::Old,
            ..BacklogLimits::default()
        };
        let raises = plan(limits, &u, &b);
        assert_eq!(
            raises
                .iter()
                .map(|r| (r.partition, r.to))
                .collect::<Vec<_>>(),
            vec![(0, Offset(200)), (1, Offset(150))]
        );
        assert!(raises.iter().all(|r| r.reason == LimitKind::Age));
    }

    #[test]
    fn plan_discards_for_block_is_empty() {
        let (u, b) = two_partitions();
        let limits = BacklogLimits {
            max_messages: Some(1),
            ..BacklogLimits::default()
        };
        assert!(plan(limits, &u, &b).is_empty());
    }

    #[test]
    fn plan_discards_under_the_limits_is_empty() {
        let (u, b) = two_partitions();
        assert!(plan(old(Some(451), None), &u, &b).is_empty());
    }

    #[test]
    fn plan_discards_stops_when_batches_run_out() {
        let (u, mut b) = two_partitions();
        b.get_mut(&0).unwrap().truncate(1);
        b.get_mut(&1).unwrap().truncate(1);
        // Everything would have to go, but only two batches are known.
        let raises = plan(old(Some(1), None), &u, &b);
        assert_eq!(
            raises
                .iter()
                .map(|r| (r.partition, r.to))
                .collect::<Vec<_>>(),
            vec![(0, Offset(100)), (1, Offset(100))]
        );
    }

    #[test]
    fn plan_discards_counts_only_entries_past_the_groups_position() {
        // The group is at offset 150 inside the second batch of partition 0: the first batch is
        // behind it and counts for nothing; the second counts its 50 entries but all its bytes.
        let mut g = group_usage("g", 0, 100, 2000, 30);
        g.committed = Offset(150);
        let u = usage(vec![g]);
        let b = BTreeMap::from([(0, vec![span(100, 200, 1000, 30), span(200, 250, 1000, 50)])]);
        // 100 entries, limit 80: taking the first batch (50 entries) leaves 50.
        let raises = plan(old(Some(80), None), &u, &b);
        assert_eq!(raises.len(), 1);
        assert_eq!(raises[0].to, Offset(200));
    }
}
