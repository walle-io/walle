//! Log retention: what the log holds ([`LogUsage`]), deleting what no consumer group needs
//! ([`LogRetention::trim`]), `discard: old` floors ([`LogRetention::raise_floors`]) and their
//! records ([`Discard`]), and the limits a pipeline's backlog can hit ([`LimitKind`]).
//!
//! **Time.** Every time value is `i64` unix microseconds by the store's clock (the system DB's
//! `now()` on Postgres), so ages compare against [`LogUsage::now`], never the local clock.
//!
//! **Namespaces (decision N6).** Usage lists physical partitions, each with its namespace and
//! logical index; groups are measured on their stream (the shared partition below the frozen end
//! `E_i`, then their namespace's partition). Trims and `oldest_batches` take a physical partition
//! or a namespace with a logical one.
//!
//! **The retention floor.** Everything at or above `min over groups of max(committed, floor)` of
//! a physical partition is kept, over the groups that read it: in a namespace's partition, the
//! groups of that namespace and the groups with no namespace yet; in the shared partition `i`,
//! every group of logical partition `i` (each bounded by `E_i`). Paused and orphaned groups count.
//! A partition no group bounds keeps everything unless the caller gives an `unconsumed_to`
//! (decision N8). Trims delete whole batches.
//!
//! **Limits per source (decisions N7, N8).** Limits are per pipeline, on the whole stream
//! backlog ([`evaluate_backlogs`]); `discard: block` is judged on its namespace part alone and
//! holds only the group's source ([`block_map`]). A namespace no group reads is measured from
//! its log start against the default `log.backlog` ([`evaluate_unconsumed`]).
//!
//! **Replay groups.** A replay reads the log under a group of its own, `<pipeline>~<replay id>`
//! ([`is_replay_group`]). Its rows hold the log and make its namespace a read one, like any
//! group's, so no trim passes them. Everything else about it differs: it has no `log.backlog`
//! limits, so it never blocks a source and never gets a floor (stores ignore a raise of one), and
//! it is never an orphan. What bounds it is `log.replay.max_backlog` ([`ReplayLimits`]), on what
//! it alone holds ([`ReplayHold`]); a replay over it is failed, never skipped forward.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};

use crate::SourceId;
use crate::emit::{BlockMap, Blocked};
use crate::log::{LogError, Offset, SHARED_NAMESPACE};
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

/// One physical partition of the log.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PartitionUsage {
    /// Its namespace's id ([`SHARED_NAMESPACE`](crate::log::SHARED_NAMESPACE) for the shared
    /// range).
    #[serde(default)]
    pub namespace: String,
    /// Its logical index in the namespace, `0..log.partitions`.
    pub partition: u32,
    /// Its physical number: the namespace's base plus `partition`.
    #[serde(default)]
    pub physical: u32,
    /// The log start: the first retained offset.
    pub start: Offset,
    /// The head: the next offset to be written.
    pub end: Offset,
    /// The payload bytes of the retained batches.
    pub bytes: u64,
    /// When the first retained batch was appended; `None` when nothing is retained.
    pub oldest: Option<i64>,
}

/// One consumer group's backlog in one (logical) partition, measured on its stream from
/// `max(committed, floor)`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GroupUsage {
    pub group: String,
    /// The namespace its row records; `None` for a row written before namespaces whose pipeline
    /// has not joined since (measured in the shared range).
    #[serde(default)]
    pub namespace: Option<String>,
    pub partition: u32,
    pub committed: Offset,
    pub floor: Option<Offset>,
    /// Entries from `max(committed, floor)` to the end of the stream.
    pub entries: u64,
    /// The part of `entries` below the shared range's end `E_i` (decision N2).
    #[serde(default)]
    pub shared_entries: u64,
    /// The payload bytes of the whole batches from the one containing `max(committed, floor)` to
    /// the end (the first retained batch when that offset was trimmed), across the shared
    /// segment and the namespace's.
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

/// `(pipeline, replay id)` of a replay's consumer group `<pipeline>~<replay id>`
/// ([`replay_group`](crate::replay::replay_group)), `None` for a pipeline's own group: no pipeline
/// id contains `~`.
pub fn is_replay_group(group: &str) -> Option<(&str, &str)> {
    group.rsplit_once('~')
}

/// Whose group a consumer group is.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum GroupKind {
    /// A pipeline's own (and an unconsumed namespace's pseudo-group).
    Pipeline,
    /// A replay's ([`is_replay_group`]).
    Replay,
}

impl GroupKind {
    pub fn of(group: &str) -> Self {
        match is_replay_group(group) {
            Some(_) => Self::Replay,
            None => Self::Pipeline,
        }
    }
}

/// What one replay alone holds in one logical partition of its stream: the retained batches it
/// needs (they end above its cursor) that every pipeline's group reading them is past
/// (`max(committed, floor)`), up to the first one appended less than `keep` ago. A trim would
/// delete them if no replay held them. Whole batches, like a trim, over the stream's shared
/// segment and its namespace's.
///
/// - *Several replays holding the same batches* each count them in full: none of them is the one
///   to blame, and if each left them to the others, they would hold the log without limit.
/// - *No pipeline's group reads the partition.* In a namespace's partition everything from the
///   cursor counts: the replay makes the namespace a read one, which suspends the `log.backlog`
///   bound of unread namespaces, so its own limit is the only bound left. In the shared range
///   nothing counts: it is frozen, and a trim keeps all of it when no group reads it.
/// - *Append times out of offset order.* The SQL stores find the first young batch by a binary
///   search over the offsets, so that measuring costs a few index probes however much a replay
///   holds. Where times are out of order by up to `d` (an append records when its transaction
///   began, and appends wait for each other), a batch may be counted on the wrong side only if its
///   age is within `d` of `keep`: the hold is what it would be for a `keep` that differs by at
///   most `d`. In order, it is exact.
/// - *The error is always an over-count.* Every batch before the first young one is old, so the
///   search never stops before it, only at a later young one. After the system DB's clock was set
///   back, `d` is the size of that step: batches from before it look young among older ones, and
///   for that long a replay can be found to hold too much and be ended early.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplayHold {
    /// The replay's group.
    pub group: String,
    /// The namespace it reads.
    pub namespace: String,
    /// The logical partition.
    pub partition: u32,
    pub entries: u64,
    /// Payload bytes.
    pub bytes: u64,
}

/// [`ReplayHold`]s added up.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Held {
    pub entries: u64,
    pub bytes: u64,
}

/// What each replay group of `holds` alone holds, over its partitions.
pub fn held_by_replay(holds: &[ReplayHold]) -> BTreeMap<&str, Held> {
    let mut groups: BTreeMap<&str, Held> = BTreeMap::new();
    for h in holds {
        let held = groups.entry(&h.group).or_default();
        held.entries += h.entries;
        held.bytes += h.bytes;
    }
    groups
}

/// What the replays of each pipeline hold together, every batch counted once: replays of one
/// stream hold from their cursors to the same end, so the largest hold of a partition covers the
/// others.
pub fn held_by_pipeline(holds: &[ReplayHold]) -> BTreeMap<&str, Held> {
    let mut streams: BTreeMap<(&str, &str, u32), Held> = BTreeMap::new();
    for h in holds {
        let Some((pipeline, _)) = is_replay_group(&h.group) else {
            continue;
        };
        let held = streams
            .entry((pipeline, &h.namespace, h.partition))
            .or_default();
        held.entries = held.entries.max(h.entries);
        held.bytes = held.bytes.max(h.bytes);
    }
    let mut pipelines: BTreeMap<&str, Held> = BTreeMap::new();
    for ((pipeline, ..), h) in streams {
        let held = pipelines.entry(pipeline).or_default();
        held.entries += h.entries;
        held.bytes += h.bytes;
    }
    pipelines
}

/// `log.replay.max_backlog`: the most one replay alone may hold ([`ReplayHold`]); `None` is no
/// limit.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ReplayLimits {
    pub max_messages: Option<u64>,
    pub max_bytes: Option<u64>,
}

impl ReplayLimits {
    /// The limit `held` is above, `max_bytes` first.
    pub fn exceeded(&self, held: Held) -> Option<LimitKind> {
        if self.max_bytes.is_some_and(|max| held.bytes > max) {
            Some(LimitKind::Bytes)
        } else if self.max_messages.is_some_and(|max| held.entries > max) {
            Some(LimitKind::Messages)
        } else {
            None
        }
    }
}

impl LogUsage {
    /// Whether a replay's group ([`is_replay_group`]) has a consumer row.
    pub fn has_replay_groups(&self) -> bool {
        self.groups
            .iter()
            .any(|g| is_replay_group(&g.group).is_some())
    }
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

/// How far a trim may go in a partition no group reads (decision N8), and the `log.backlog`
/// limit that made it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UnconsumedBound {
    pub to: Offset,
    pub reason: LimitKind,
}

/// What one trim deleted from one physical partition.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Trimmed {
    /// The namespace the partition belongs to.
    #[serde(default)]
    pub namespace: String,
    /// The physical partition.
    pub partition: u32,
    pub batches: u64,
    pub entries: u64,
    pub bytes: u64,
    /// The log start after the trim; the deleted entries are `[start - entries, start)`.
    pub start: Offset,
    /// The discard the trim recorded, when an [`UnconsumedBound`] bounded it and it deleted
    /// entries (see [`LogRetention::trim`]).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub discard: Option<Discard>,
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
    /// The namespace of the pipeline's stream; `None` when unknown (a row with no namespace, or
    /// a record written before namespaces).
    #[serde(default)]
    pub namespace: Option<String>,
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

    /// What each replay group alone holds ([`ReplayHold`]) under `log.retention.keep` of `keep`:
    /// one entry per consumer row of a replay group (zeros where it holds nothing alone), by group
    /// then partition, read in one snapshot. For callers that saw a replay group in
    /// [`usage`](Self::usage).
    async fn replay_holds(&self, keep: Duration) -> Result<Vec<ReplayHold>, LogError>;

    /// Delete up to `max_batches` whole batches from the front of physical partition `physical`
    /// that every group reading it is past (`max(committed, floor)`, see "The retention floor")
    /// and that were appended at least `keep` ago, and move the log start past them. When no
    /// group bounds the partition, `unconsumed` does (decision N8), and `None` keeps
    /// everything. `None` when another process holds the partition's trim lock; `Some` with
    /// zero counts when nothing is trimmable.
    ///
    /// A trim that `unconsumed` bounded and that deleted entries also records what it gave up,
    /// atomically with the deletion: a `floor_raised` discard with an empty pipeline, the
    /// partition's namespace and logical partition, the deleted range and `unconsumed.reason`,
    /// returned in [`Trimmed::discard`].
    async fn trim(
        &self,
        physical: u32,
        keep: Duration,
        max_batches: u32,
        unconsumed: Option<UnconsumedBound>,
    ) -> Result<Option<Trimmed>, LogError>;

    /// Up to `limit` retained batches of `namespace`'s stream `partition` (logical), in offset
    /// order, from the one containing `from` (or the first retained one after it): the shared
    /// partition's below its end `E_i`, then the namespace's. For
    /// [`SHARED_NAMESPACE`](crate::log::SHARED_NAMESPACE), the shared partition's only.
    async fn oldest_batches(
        &self,
        namespace: &str,
        partition: u32,
        from: Offset,
        limit: u32,
    ) -> Result<Vec<BatchSpan>, LogError>;

    /// Raise `group`'s floors (`raises` are all `group`'s). `None` when another process holds
    /// the group's limits lock. Floors only move up: a raise to or below the stored floor does
    /// nothing. Each effective raise records one `floor_raised` discard whose `from` is
    /// `max(committed, old floor)` read in the same transaction and whose `entries` is
    /// `to - from`, unless that is not positive, and the namespace of the group's row. Returns
    /// the records written. Raises of a replay group ([`is_replay_group`]) are ignored: a replay
    /// never skips.
    async fn raise_floors(
        &self,
        group: &str,
        raises: &[FloorRaise],
    ) -> Result<Option<Vec<Discard>>, LogError>;

    /// Record a worker's `skipped` discard. With no `namespace`, it records the namespace of the
    /// group's row in its partition (the pipeline's), if any.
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
    /// Stop the pipeline's source's reader until the backlog is under its limits.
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
    /// The group; empty for an unconsumed namespace's pseudo-state ([`evaluate_unconsumed`]).
    pub group: String,
    /// Whose group it is. A replay's is measured, but against no limits.
    pub kind: GroupKind,
    /// The source whose namespace the group reads and whose reader a `discard: block` holds
    /// (decision N7): its pipeline's source, else the namespace its rows record; `None` when
    /// neither is known (a group with no namespace yet and no configured pipeline). For an
    /// unconsumed namespace, that namespace's source.
    pub source: Option<SourceId>,
    /// Entries over the group's partitions.
    pub entries: u64,
    /// Payload bytes over the group's partitions.
    pub bytes: u64,
    /// The age of the oldest partition's oldest batch by [`LogUsage::now`]; `None` when empty.
    pub age: Option<Duration>,
    /// The limits reached, in the order `max_bytes`, `max_messages`, `max_age`.
    pub over: Vec<LimitKind>,
    /// The namespace part of `entries` (decision N7): from `max(committed, floor, E_i)` to the
    /// head, i.e. without the shared remainder (and, below `E_i`, without entries its namespace
    /// trimmed above `E_i`).
    pub block_entries: u64,
    /// The namespace part of `bytes`.
    pub block_bytes: u64,
    /// The age of the namespace part's oldest batch; `None` when that part is empty.
    pub block_age: Option<Duration>,
    /// The limits the namespace part reached, in the order of `over`: what `discard: block` is
    /// judged on, since stopping a source cannot shrink the frozen shared range.
    pub block_over: Vec<LimitKind>,
    pub discard: BacklogDiscard,
}

impl BacklogState {
    /// Whether this backlog holds its source's reader: `discard: block` and its namespace part
    /// at a limit. Never a replay's. Orphans aside ([`block_map`]).
    pub fn blocks(&self) -> bool {
        self.kind == GroupKind::Pipeline
            && self.discard == BacklogDiscard::Block
            && !self.block_over.is_empty()
    }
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

/// The earlier of two optional times.
fn earliest(a: Option<i64>, b: Option<i64>) -> Option<i64> {
    match (a, b) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (a, b) => a.or(b),
    }
}

/// The namespace part of one group row's backlog (decision N7): its entries, bytes and oldest
/// batch time above the shared range's end `E_i`.
///
/// With no shared remainder that is the whole row. With one, the group is below `E_i`, so below
/// its namespace partition's log start (which is `E_i`, or above it when the partition was
/// trimmed past `E_i`): the namespace part is that whole partition, whose entries
/// (`end - start`), bytes and oldest batch `usage` lists. A row with no namespace yet is measured
/// in the shared range, so it has no namespace part, even when `shared_entries` is 0.
fn namespace_part(usage: &LogUsage, g: &GroupUsage) -> (u64, u64, Option<i64>) {
    // Explicit, whatever `shared_entries` says (a missing `log_legacy` row reads as 0): an
    // unadopted group never blocks on its shared backlog.
    let Some(namespace) = &g.namespace else {
        return (0, 0, None);
    };
    let entries = g.entries.saturating_sub(g.shared_entries);
    if g.shared_entries == 0 {
        return (entries, g.bytes, g.oldest);
    }
    if entries == 0 {
        return (0, 0, None);
    }
    let partition = usage
        .partitions
        .iter()
        .find(|p| p.namespace == *namespace && p.partition == g.partition);
    match partition {
        Some(p) => (
            entries.min(p.end.0.saturating_sub(p.start.0)),
            p.bytes,
            p.oldest,
        ),
        None => (entries, 0, None),
    }
}

/// Every group of `usage` against `limits(group)`, by group name. `source_of(group)` is the
/// source of the group's pipeline, if configured; a group it does not know reads the namespace
/// its rows record. A replay group is measured like any, but `limits` are not asked for it: it has
/// none, so it is never over one.
pub fn evaluate_backlogs(
    usage: &LogUsage,
    limits: &dyn Fn(&str) -> BacklogLimits,
    source_of: &dyn Fn(&str) -> Option<SourceId>,
) -> Vec<BacklogState> {
    #[derive(Default)]
    struct Total<'a> {
        entries: u64,
        bytes: u64,
        oldest: Option<i64>,
        block_entries: u64,
        block_bytes: u64,
        block_oldest: Option<i64>,
        namespace: Option<&'a str>,
    }
    let mut groups: BTreeMap<&str, Total<'_>> = BTreeMap::new();
    for g in &usage.groups {
        let total = groups.entry(g.group.as_str()).or_default();
        total.entries += g.entries;
        total.bytes += g.bytes;
        total.oldest = earliest(total.oldest, g.oldest);
        let (entries, bytes, oldest) = namespace_part(usage, g);
        total.block_entries += entries;
        total.block_bytes += bytes;
        total.block_oldest = earliest(total.block_oldest, oldest);
        total.namespace = total.namespace.or(g.namespace.as_deref());
    }
    groups
        .into_iter()
        .map(|(group, t)| {
            let kind = GroupKind::of(group);
            let limits = match kind {
                GroupKind::Pipeline => limits(group),
                GroupKind::Replay => BacklogLimits::default(),
            };
            let age = t.oldest.map(|at| age_since(usage.now, at));
            let block_age = t.block_oldest.map(|at| age_since(usage.now, at));
            BacklogState {
                group: group.to_owned(),
                kind,
                source: source_of(group).or_else(|| t.namespace.map(SourceId::from)),
                entries: t.entries,
                bytes: t.bytes,
                age,
                over: limits_reached(&limits, t.entries, t.bytes, age),
                block_entries: t.block_entries,
                block_bytes: t.block_bytes,
                block_age,
                block_over: limits_reached(&limits, t.block_entries, t.block_bytes, block_age),
                discard: limits.discard,
            }
        })
        .collect()
}

/// The namespaces no consumer group reads (decision N8): every namespace but the shared one
/// with no group row recording it. None while some row records no namespace yet: that group
/// holds every namespace until it is adopted (decision N6), so it may be any namespace's.
pub fn unconsumed_namespaces(usage: &LogUsage) -> BTreeSet<String> {
    if usage.groups.iter().any(|g| g.namespace.is_none()) {
        return BTreeSet::new();
    }
    let read: BTreeSet<&str> = usage
        .groups
        .iter()
        .filter_map(|g| g.namespace.as_deref())
        .collect();
    usage
        .partitions
        .iter()
        .filter(|p| p.namespace != SHARED_NAMESPACE && !read.contains(p.namespace.as_str()))
        .map(|p| p.namespace.clone())
        .collect()
}

/// `namespace` as one pseudo-group `""` measured from its log start (decision N8): one row per
/// logical partition, committed at the partition's start, with the namespace's partitions.
/// [`plan_discards`] plans its trims on it.
pub fn unconsumed_usage(usage: &LogUsage, namespace: &str) -> LogUsage {
    let partitions: Vec<PartitionUsage> = usage
        .partitions
        .iter()
        .filter(|p| p.namespace == namespace)
        .cloned()
        .collect();
    let groups = partitions
        .iter()
        .map(|p| GroupUsage {
            group: String::new(),
            namespace: Some(namespace.to_owned()),
            partition: p.partition,
            committed: p.start,
            floor: None,
            entries: p.end.0.saturating_sub(p.start.0),
            shared_entries: 0,
            bytes: p.bytes,
            oldest: p.oldest,
        })
        .collect();
    LogUsage {
        now: usage.now,
        partitions,
        groups,
    }
}

/// Every unconsumed namespace ([`unconsumed_namespaces`]) against `limits` (the default
/// `log.backlog`), as a pseudo-state with group `""` and its namespace's source, by namespace.
pub fn evaluate_unconsumed(usage: &LogUsage, limits: &BacklogLimits) -> Vec<BacklogState> {
    unconsumed_namespaces(usage)
        .into_iter()
        .flat_map(|namespace| {
            let source = SourceId::from(namespace.as_str());
            evaluate_backlogs(&unconsumed_usage(usage, &namespace), &|_| *limits, &|_| {
                Some(source.clone())
            })
        })
        .collect()
}

/// The sources `discard: block` holds (decision N7), each with the groups holding it and every
/// limit they reached: the states that [block](BacklogState::blocks), but orphaned groups (D4,
/// execution ruling) and states with no known source. An unconsumed namespace's pseudo-state
/// holds its source naming no pipeline.
pub fn block_map(states: &[BacklogState], orphans: &BTreeSet<String>) -> BlockMap {
    let mut held: BTreeMap<SourceId, (BTreeSet<String>, BTreeSet<LimitKind>)> = BTreeMap::new();
    for state in states
        .iter()
        .filter(|s| s.blocks() && !orphans.contains(&s.group))
    {
        let Some(source) = &state.source else {
            continue;
        };
        let (pipelines, reasons) = held.entry(source.clone()).or_default();
        if !state.group.is_empty() {
            pipelines.insert(state.group.clone());
        }
        reasons.extend(state.block_over.iter().copied());
    }
    held.into_iter()
        .map(|(source, (pipelines, reasons))| {
            (
                source,
                Blocked {
                    pipelines: pipelines.into_iter().collect(),
                    reasons: reasons.into_iter().collect(),
                },
            )
        })
        .collect()
}

/// The floor raises that bring a `discard: old` group's backlog under `limits` (D9): whole
/// batches, oldest first across partitions (by `created_at`, then partition), one raise per
/// partition touched, to the end of its last batch taken. `oldest` holds each partition's
/// retained batches in offset order from the group's position. When the batches run out before
/// the group is under its limits, the raises so far are returned and the next tick continues.
/// None for a replay's group, which never skips.
pub fn plan_discards(
    state: &BacklogState,
    limits: &BacklogLimits,
    usage: &LogUsage,
    oldest: &BTreeMap<u32, Vec<BatchSpan>>,
) -> Vec<FloorRaise> {
    let Some(&reason) = state.over.first() else {
        return Vec::new();
    };
    if limits.discard != BacklogDiscard::Old || state.kind == GroupKind::Replay {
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

    fn no_source(_: &str) -> Option<SourceId> {
        None
    }

    fn group_usage(
        group: &str,
        partition: u32,
        entries: u64,
        bytes: u64,
        oldest: i64,
    ) -> GroupUsage {
        GroupUsage {
            group: group.into(),
            namespace: None,
            partition,
            committed: Offset(0),
            floor: None,
            entries,
            shared_entries: 0,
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
    fn replay_groups_split_at_the_last_tilde() {
        assert_eq!(is_replay_group("orders~rp-7"), Some(("orders", "rp-7")));
        assert_eq!(is_replay_group("a~b~rp-7"), Some(("a~b", "rp-7")));
        assert_eq!(
            is_replay_group("orders-rp-1~rp-7-4f2a9c1e"),
            Some(("orders-rp-1", "rp-7-4f2a9c1e"))
        );
        assert_eq!(is_replay_group("orders"), None);
        assert_eq!(is_replay_group(""), None);
        let id = crate::replay::ReplayId("rp-7".into());
        let group = crate::replay::replay_group("orders", &id);
        assert_eq!(is_replay_group(&group.0), Some(("orders", "rp-7")));
    }

    /// A replay group far over what `log.backlog` allows is measured, but over nothing: it holds
    /// no source, whether its namespace is known or not, and gets no floor.
    #[test]
    fn replay_group_never_blocks() {
        let mut u = usage(vec![
            on("p~rp-1", "a", 150, 0, 1500),
            on("p", "a", 150, 0, 1500),
        ]);
        u.partitions = vec![partition("a", 0, 0, 150, 1500)];
        let at = |discard| BacklogLimits {
            max_messages: Some(1),
            max_bytes: Some(1),
            max_age: Some(Duration::from_secs(1)),
            discard,
        };
        let states = evaluate_backlogs(&u, &|_| at(BacklogDiscard::Block), &no_source);
        let [pipeline, replay] = &states[..] else {
            panic!("{states:?}")
        };
        assert_eq!(
            (pipeline.kind, replay.kind),
            (GroupKind::Pipeline, GroupKind::Replay)
        );
        assert_eq!((replay.entries, replay.bytes), (150, 1500), "measured");
        assert!(replay.over.is_empty() && replay.block_over.is_empty());
        assert!(pipeline.blocks() && !replay.blocks());
        assert_eq!(block_map(&states[1..], &BTreeSet::new()), BlockMap::new());
        // Whatever a state says is over, a replay's never blocks.
        let over = BacklogState {
            block_over: vec![LimitKind::Bytes],
            over: vec![LimitKind::Bytes],
            ..replay.clone()
        };
        assert_eq!(
            block_map(std::slice::from_ref(&over), &BTreeSet::new()),
            BlockMap::new()
        );
        let batches = BTreeMap::from([(0, vec![span(0, 150, 1500, 900)])]);
        let old = at(BacklogDiscard::Old);
        assert_eq!(plan_discards(&over, &old, &u, &batches), []);
        assert_eq!(
            plan_discards(
                &evaluate_backlogs(&u, &|_| old, &no_source)[1],
                &old,
                &u,
                &batches
            ),
            []
        );
    }

    /// A namespace only a replay reads is a read one: the bound of unread namespaces, which would
    /// trim it, does not apply.
    #[test]
    fn a_replay_group_reads_its_namespace() {
        let mut u = usage(Vec::new());
        u.partitions = vec![partition("a", 0, 0, 150, 1500)];
        assert_eq!(unconsumed_namespaces(&u), BTreeSet::from(["a".to_owned()]));
        u.groups = vec![on("p~rp-1", "a", 150, 0, 1500)];
        assert_eq!(unconsumed_namespaces(&u), BTreeSet::new());
        assert_eq!(evaluate_unconsumed(&u, &block(1)), []);
    }

    #[test]
    fn holds_add_up_by_replay_and_once_per_batch_by_pipeline() {
        let hold = |group: &str, partition, entries| ReplayHold {
            group: group.into(),
            namespace: "a".into(),
            partition,
            entries,
            bytes: entries * 10,
        };
        let holds = [
            hold("p~rp-1", 0, 5),
            hold("p~rp-1", 1, 7),
            // The same stream from a later cursor: its 3 are among the 5.
            hold("p~rp-2", 0, 3),
            hold("q~rp-3", 0, 2),
        ];
        let held = |entries| Held {
            entries,
            bytes: entries * 10,
        };
        assert_eq!(
            held_by_replay(&holds),
            BTreeMap::from([
                ("p~rp-1", held(12)),
                ("p~rp-2", held(3)),
                ("q~rp-3", held(2))
            ])
        );
        assert_eq!(
            held_by_pipeline(&holds),
            BTreeMap::from([("p", held(12)), ("q", held(2))])
        );
        let limits = |max_messages, max_bytes| ReplayLimits {
            max_messages,
            max_bytes,
        };
        assert_eq!(limits(None, None).exceeded(held(u64::MAX / 10)), None);
        assert_eq!(limits(Some(12), Some(120)).exceeded(held(12)), None);
        assert_eq!(
            limits(Some(11), None).exceeded(held(12)),
            Some(LimitKind::Messages)
        );
        assert_eq!(
            limits(Some(11), Some(119)).exceeded(held(12)),
            Some(LimitKind::Bytes)
        );
    }

    #[test]
    fn evaluate_sums_partitions_and_takes_the_oldest_age() {
        let u = usage(vec![
            group_usage("a", 0, 10, 100, 900 * SEC),
            group_usage("a", 1, 5, 50, 800 * SEC),
            group_usage("b", 0, 0, 0, 0),
        ]);
        let states = evaluate_backlogs(&u, &|_| BacklogLimits::default(), &no_source);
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
        let state = &evaluate_backlogs(&u, &|_| at, &no_source)[0];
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
        assert!(
            evaluate_backlogs(&u, &|_| below, &no_source)[0]
                .over
                .is_empty()
        );
    }

    #[test]
    fn evaluate_asks_for_each_groups_limits_orphans_included() {
        let u = usage(vec![
            group_usage("configured", 0, 10, 10, 999 * SEC),
            group_usage("orphan", 0, 10, 10, 999 * SEC),
        ]);
        let states = evaluate_backlogs(
            &u,
            &|group| BacklogLimits {
                max_messages: Some(if group == "configured" { 100 } else { 5 }),
                ..BacklogLimits::default()
            },
            &no_source,
        );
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
        let state = evaluate_backlogs(u, &|_| limits, &no_source).remove(0);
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

    fn partition(
        namespace: &str,
        logical: u32,
        start: u64,
        end: u64,
        bytes: u64,
    ) -> PartitionUsage {
        PartitionUsage {
            namespace: namespace.into(),
            partition: logical,
            physical: logical,
            start: Offset(start),
            end: Offset(end),
            bytes,
            oldest: (end > start).then_some(950 * SEC),
        }
    }

    /// `group` on namespace `ns` in partition 0: `entries` in all, `shared` of them in the
    /// shared remainder.
    fn on(group: &str, ns: &str, entries: u64, shared: u64, bytes: u64) -> GroupUsage {
        GroupUsage {
            namespace: Some(ns.into()),
            shared_entries: shared,
            ..group_usage(group, 0, entries, bytes, 900 * SEC)
        }
    }

    fn block(max_messages: u64) -> BacklogLimits {
        BacklogLimits {
            max_messages: Some(max_messages),
            ..BacklogLimits::default()
        }
    }

    #[test]
    fn namespace_part_counts_only_the_retained_namespace_entries() {
        // `pa` is at 380, below E_0 = 500 (120 shared entries), while a's partition was trimmed
        // above E_0 to 520: its namespace part is the 10 entries retained, not the 30 from E_0
        // to the head.
        let mut u = usage(vec![on("pa", "a", 150, 120, 1500)]);
        u.partitions = vec![
            partition(SHARED_NAMESPACE, 0, 380, 500, 1200),
            partition("a", 0, 520, 530, 100),
        ];
        let states = evaluate_backlogs(&u, &|_| block(20), &|_| Some(SourceId::from("a")));
        let pa = &states[0];
        assert_eq!((pa.block_entries, pa.block_bytes), (10, 100));
        assert!(pa.block_over.is_empty() && !pa.blocks(), "{pa:?}");
    }

    #[test]
    fn block_is_judged_on_the_namespace_part() {
        // `pa` (source a) has 150 entries, 120 of them shared: over 100 in all, 30 in its
        // namespace. `pb` (source b) has 150, none shared.
        let mut u = usage(vec![
            on("pa", "a", 150, 120, 1500),
            on("pb", "b", 150, 0, 1500),
        ]);
        u.partitions = vec![
            partition(SHARED_NAMESPACE, 0, 0, 500, 5000),
            partition("a", 0, 500, 530, 300),
            partition("b", 0, 500, 650, 1500),
        ];
        let source_of = |group: &str| Some(SourceId::from(&group[1..]));
        let states = evaluate_backlogs(&u, &|_| block(100), &source_of);
        let pa = &states[0];
        assert_eq!(pa.source, Some(SourceId::from("a")));
        assert_eq!(pa.over, [LimitKind::Messages], "the whole backlog is over");
        assert_eq!((pa.block_entries, pa.block_bytes), (30, 300));
        assert_eq!(
            pa.block_age,
            Some(Duration::from_secs(50)),
            "a's oldest batch"
        );
        assert!(pa.block_over.is_empty() && !pa.blocks(), "{pa:?}");
        let pb = &states[1];
        assert_eq!((pb.block_entries, pb.block_bytes), (150, 1500));
        assert_eq!(pb.block_over, [LimitKind::Messages]);
        assert!(pb.blocks());
        assert_eq!(
            block_map(&states, &BTreeSet::new()),
            BlockMap::from([(
                SourceId::from("b"),
                Blocked {
                    pipelines: vec!["pb".into()],
                    reasons: vec![LimitKind::Messages],
                }
            )]),
            "only b is held"
        );
        // The namespace part over: a is held too.
        let states = evaluate_backlogs(&u, &|_| block(30), &source_of);
        assert!(states[0].blocks());
        assert_eq!(
            block_map(&states, &BTreeSet::new())
                .keys()
                .cloned()
                .collect::<Vec<_>>(),
            [SourceId::from("a"), SourceId::from("b")]
        );
        // `discard: old` never blocks, whatever its namespace part.
        let old = BacklogLimits {
            discard: BacklogDiscard::Old,
            ..block(1)
        };
        let states = evaluate_backlogs(&u, &|_| old, &source_of);
        assert!(block_map(&states, &BTreeSet::new()).is_empty());
    }

    #[test]
    fn source_falls_back_to_the_rows_namespace() {
        let u = usage(vec![on("gone", "a", 10, 0, 10)]);
        let states = evaluate_backlogs(&u, &|_| block(1), &no_source);
        assert_eq!(states[0].source, Some(SourceId::from("a")));
        let states = evaluate_backlogs(&u, &|_| block(1), &|_| Some(SourceId::from("z")));
        assert_eq!(
            states[0].source,
            Some(SourceId::from("z")),
            "the config wins"
        );
        let unadopted = usage(vec![group_usage("new", 0, 10, 10, 900 * SEC)]);
        let states = evaluate_backlogs(&unadopted, &|_| block(1), &no_source);
        assert_eq!(states[0].source, None);
        assert!(
            block_map(&states, &BTreeSet::new()).is_empty(),
            "no source to hold"
        );
    }

    #[test]
    fn block_map_names_each_source_and_skips_orphans() {
        let u = usage(vec![
            on("p1", "a", 10, 0, 10),
            on("p2", "a", 20, 0, 10),
            on("p3", "b", 10, 0, 10),
            on("gone", "c", 50, 0, 10),
        ]);
        let limits = |group: &str| BacklogLimits {
            max_messages: Some(5),
            max_bytes: (group == "p2").then_some(10),
            ..BacklogLimits::default()
        };
        let states = evaluate_backlogs(&u, &limits, &no_source);
        let orphans = BTreeSet::from(["gone".to_owned()]);
        let blocked = |pipelines: &[&str], reasons: &[LimitKind]| Blocked {
            pipelines: pipelines.iter().map(|p| (*p).to_owned()).collect(),
            reasons: reasons.to_vec(),
        };
        assert_eq!(
            block_map(&states, &orphans),
            BlockMap::from([
                (
                    SourceId::from("a"),
                    blocked(&["p1", "p2"], &[LimitKind::Messages, LimitKind::Bytes])
                ),
                (
                    SourceId::from("b"),
                    blocked(&["p3"], &[LimitKind::Messages])
                ),
            ]),
            "the orphan's source c is not held"
        );
    }

    #[test]
    fn unconsumed_namespaces_are_measured_from_their_log_start() {
        let mut u = usage(vec![on("pa", "a", 5, 0, 10)]);
        u.partitions = vec![
            partition(SHARED_NAMESPACE, 0, 0, 0, 0),
            partition("a", 0, 0, 5, 10),
            partition("c", 0, 10, 70, 600),
            partition("c", 1, 0, 0, 0),
        ];
        assert_eq!(unconsumed_namespaces(&u), BTreeSet::from(["c".to_owned()]));
        let states = evaluate_unconsumed(&u, &block(50));
        assert_eq!(states.len(), 1);
        let c = &states[0];
        assert_eq!(c.group, "");
        assert_eq!(c.source, Some(SourceId::from("c")));
        assert_eq!((c.entries, c.bytes, c.block_entries), (60, 600, 60));
        assert!(c.blocks());
        assert_eq!(
            block_map(&states, &BTreeSet::new()),
            BlockMap::from([(
                SourceId::from("c"),
                Blocked {
                    pipelines: Vec::new(),
                    reasons: vec![LimitKind::Messages],
                }
            )])
        );
        // A row with no namespace yet may be c's: nothing is unconsumed.
        u.groups.push(group_usage("new", 0, 0, 0, 0));
        assert!(unconsumed_namespaces(&u).is_empty());
    }

    #[test]
    fn unconsumed_namespace_plans_trims_from_its_log_start() {
        let mut u = usage(Vec::new());
        u.partitions = vec![partition("c", 0, 10, 70, 600)];
        let limits = BacklogLimits {
            discard: BacklogDiscard::Old,
            ..block(50)
        };
        let state = evaluate_unconsumed(&u, &limits).remove(0);
        let pseudo = unconsumed_usage(&u, "c");
        let batches = BTreeMap::from([(
            0,
            vec![
                span(10, 30, 200, 900),
                span(30, 50, 200, 910),
                span(50, 70, 200, 920),
            ],
        )]);
        // 60 entries, limit 50: the first batch of 20 leaves 40.
        assert_eq!(
            plan_discards(&state, &limits, &pseudo, &batches),
            vec![FloorRaise {
                group: String::new(),
                partition: 0,
                to: Offset(30),
                reason: LimitKind::Messages,
            }]
        );
    }

    #[test]
    fn an_unadopted_group_has_no_namespace_part() {
        // No `log_legacy` row: `shared_entries` reads 0, yet the whole backlog is shared.
        let u = usage(vec![group_usage("new", 0, 500, 5000, 900 * SEC)]);
        let state =
            evaluate_backlogs(&u, &|_| block(100), &|_| Some(SourceId::from("a"))).remove(0);
        assert_eq!(state.over, [LimitKind::Messages], "still reported");
        assert_eq!(
            (state.block_entries, state.block_bytes, state.block_age),
            (0, 0, None)
        );
        assert!(!state.blocks());
        assert!(block_map(&[state], &BTreeSet::new()).is_empty());
    }
}
