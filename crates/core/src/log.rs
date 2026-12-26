//! The durable internal log between readers/backfillers and workers.

use std::collections::HashMap;
use std::fmt;
use std::str::FromStr;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::retention::LimitKind;
use crate::{Change, SourceId};

/// The id of the shared range: the log's partitions as they were before per-source namespaces,
/// frozen (decision N4). Shown as [`SHARED_LABEL`].
pub const SHARED_NAMESPACE: &str = "";

/// How the shared range is shown in reports.
pub const SHARED_LABEL: &str = "shared";

/// How a namespace id is shown: the source id, or [`SHARED_LABEL`] for the shared range.
pub fn namespace_label(id: &str) -> &str {
    if id == SHARED_NAMESPACE {
        SHARED_LABEL
    } else {
        id
    }
}

/// One namespace of a log: a block of physical partitions `[base, base + partitions)` holding one
/// source's entries (decision N1), or the shared range ([`SHARED_NAMESPACE`], base 0).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Namespace {
    /// The source id, or [`SHARED_NAMESPACE`].
    pub id: String,
    /// The first physical partition: `slot * partitions`. Slots are never reused.
    pub base: u32,
    pub partitions: u32,
}

impl Namespace {
    /// The physical partition of logical partition `i`.
    pub fn physical(&self, i: u32) -> u32 {
        self.base + i
    }
}

/// The per-source views of a log (decision N13).
///
/// Every view has [`partitions`](Self::partitions) logical partitions. Logical partition `i` of a
/// view is one stream: the frozen shared partition `i` up to its end `E_i`, then the namespace's
/// own physical partition from `E_i` on (decision N2).
#[async_trait]
pub trait LogNamespaces: Send + Sync {
    /// The view of `namespace`'s streams, creating the namespace on first use. Idempotent: every
    /// call for one namespace returns a view on the same streams. Opening [`SHARED_NAMESPACE`] is
    /// an error: nothing appends to the shared range.
    async fn open(&self, namespace: &SourceId) -> Result<Arc<dyn LogStore>, LogError>;

    /// Every namespace, the shared range included, by base.
    async fn namespaces(&self) -> Result<Vec<Namespace>, LogError>;

    /// The partitions of every namespace (the count the log was created with, decision N3).
    fn partitions(&self) -> u32;
}

/// Position of a change within one log partition. Contiguous, starting at 0.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct Offset(pub u64);

/// Half-open offset range `[start, end)`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct OffsetRange {
    pub start: Offset,
    pub end: Offset,
}

/// Proof of write ownership. `writer` names a fencing domain, e.g. `"reader:<source_id>"` or
/// `"backfill:<backfill_id>"`, so a source's reader and its backfillers fence independently.
///
/// Appends whose `epoch` is lower than the highest seen for `writer` (in any partition) are
/// rejected, fencing a stale writer after failover. Equal epochs are accepted, so whoever grants
/// leases must issue a strictly increasing epoch per grant.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WriterLease {
    pub writer: String,
    pub epoch: u64,
}

/// Proof of consumer ownership of a `(group, partition)`. Commits whose `epoch` is lower than the
/// highest seen for that pair are rejected, fencing a stale consumer after a rebalance. Equal
/// epochs are accepted, so whoever grants leases must issue a strictly increasing epoch per grant.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConsumerLease {
    pub member: String,
    pub epoch: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ConsumerGroup(pub String);

/// The identity of a walle log: a UUID created with the system DB, the same for every namespace
/// and every view of it (decision L1). An `exactly_once` sink records it in its commits, so a
/// resume against a different log is detected.
///
/// Displayed as the hyphenated lowercase form; [`FromStr`] accepts only that form (36 characters,
/// either case).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct LogId(pub Uuid);

impl LogId {
    /// The id with these 128 bits.
    pub const fn from_u128(v: u128) -> Self {
        Self(Uuid::from_u128(v))
    }
}

impl fmt::Display for LogId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0.hyphenated())
    }
}

impl FromStr for LogId {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        // `Uuid::parse_str` also takes the simple, braced and URN forms; only the hyphenated one
        // has 36 characters.
        if s.len() != 36 {
            return Err(format!("log id {s:?} is not a hyphenated UUID"));
        }
        Uuid::parse_str(s)
            .map(Self)
            .map_err(|e| format!("log id {s:?} is not a UUID: {e}"))
    }
}

/// What a log tells a consumer group about itself (see [`LogStore::identity`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LogIdentity {
    pub id: LogId,
    /// Whether a sink position written before logs had identities (one with no [`LogId`]) is
    /// this log's for the group: the group already had offsets here when the log gained its
    /// identity (decision L3).
    pub accepts_legacy: bool,
}

/// A `discard: old` floor of one group in one partition (see [`LogStore::floor`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Floor {
    /// The group's entries below it may be deleted.
    pub offset: Offset,
    /// The limit whose excess raised it last.
    pub reason: LimitKind,
}

/// Where the retained part of a stream begins (see [`LogStore::oldest`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OldestRetained {
    /// The log start: the first retained offset, [`end`](LogStore::end) when nothing is retained.
    pub start: Offset,
    /// When the first retained batch (in offset order) was appended, in unix microseconds by the
    /// log's clock. `None` when nothing is retained.
    pub append_us: Option<i64>,
    /// What is known of the batches before `start`.
    pub deleted: Deleted,
}

/// What a stream's trims recorded of the batches they deleted. The default: nothing was deleted.
///
/// A trim records, in the transaction that deletes, the newest append time it ever deleted from
/// the partition and the log start it left. A start that is not the recorded one was moved by a
/// trim that records nothing (an older walle version), and so was a moved one with no record. The
/// next trim that finds one records when it did, also if it deletes nothing, and so did the
/// migration that added the record: what is gone was appended before that.
///
/// What this can miss: unrecorded deletions of batches appended while the log's clock was ahead,
/// the clock then set back before their absence is recorded, and a `since` between that record's
/// time and theirs.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Deleted {
    /// The newest append time, in unix microseconds, among the batches known to be deleted: the
    /// maximum, as append times can be slightly out of offset order.
    pub newest_us: Option<i64>,
    /// Batches appended up to this time may have been deleted without being counted in
    /// `newest_us`: `i64::MAX` when the last trim left no record, else when such a one was last
    /// found. It never moves back. `None` when every deletion was recorded.
    pub unrecorded_us: Option<i64>,
}

impl Deleted {
    /// Of one physical partition, for a store. `origin` is the log start the partition was created
    /// with and `start` its log start now; the rest is what its trims recorded.
    pub fn of_partition(
        origin: Offset,
        start: Offset,
        trimmed_to: Option<Offset>,
        newest_us: Option<i64>,
        unrecorded_us: Option<i64>,
    ) -> Self {
        let recorded = trimmed_to.unwrap_or(origin) == start;
        Self {
            newest_us,
            unrecorded_us: if recorded {
                unrecorded_us
            } else {
                Some(i64::MAX)
            },
        }
    }

    /// Of two segments of one stream.
    #[must_use]
    pub fn and(self, other: Self) -> Self {
        Self {
            newest_us: self.newest_us.max(other.newest_us),
            unrecorded_us: self.unrecorded_us.max(other.unrecorded_us),
        }
    }
}

impl OldestRetained {
    /// Whether a batch appended at or after `since_us` is known to be deleted.
    pub fn deleted_since(&self, since_us: i64) -> bool {
        self.deleted.newest_us.is_some_and(|at| at >= since_us)
    }

    /// Whether a batch appended at or after `since_us` may be deleted. Where deletions went
    /// unrecorded at or after that time, the oldest retained batch decides: they came before it,
    /// so it must not be newer than `since_us`.
    pub fn may_miss_since(&self, since_us: i64) -> bool {
        self.deleted_since(since_us)
            || (self.deleted.unrecorded_us.is_some_and(|at| at >= since_us)
                && self.append_us.is_none_or(|at| at > since_us))
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct LogEntry {
    pub offset: Offset,
    pub change: Change,
}

#[derive(Debug, thiserror::Error)]
pub enum LogError {
    #[error("writer {writer} fenced: epoch {epoch} < {current}")]
    Fenced {
        writer: String,
        epoch: u64,
        current: u64,
    },
    #[error("consumer {member} fenced on {group}/{partition}: epoch {epoch} < {current}")]
    ConsumerFenced {
        group: String,
        partition: u32,
        member: String,
        epoch: u64,
        current: u64,
    },
    #[error("commit for {group}/{partition} would move back from {committed} to {next}")]
    CommitRegression {
        group: String,
        partition: u32,
        committed: u64,
        next: u64,
    },
    #[error("partition {0} out of range")]
    NoSuchPartition(u32),
    #[error("offset {offset} unavailable in partition {partition}")]
    OffsetOutOfRange { partition: u32, offset: u64 },
    /// A read from below the partition's log start, the first offset retention kept: the entries
    /// before `start` were deleted.
    #[error("offset {offset} of partition {partition} was trimmed; the log starts at {start}")]
    Truncated {
        partition: u32,
        offset: u64,
        start: u64,
    },
    /// An earlier append of this writer failed, so this one was not run: appends must stay in
    /// order. Transient: re-emit after the emitter is reset (see `emit::Emitter`).
    #[error("an earlier append of writer {writer} failed; re-emit after reset")]
    Poisoned { writer: String },
    /// The lease the emitter appends under (`LogEmitter::with_guard`, distributed mode) is no
    /// longer valid, so the append was not run. Transient like [`LogError::Poisoned`]: it fails
    /// the emit, so the source never acknowledges the position; the reader stops on the loss and
    /// the next leader replays it. Never produced in `cluster.mode: single`.
    #[error("writer {writer} lost its lease (epoch {epoch}); the append was not run")]
    LeaseLost { writer: String, epoch: u64 },
    /// A `join` or `claim` of `group` on a view of `requested` while the group's row in
    /// `partition` belongs to namespace `stored` (decision N9): its committed offset is a position
    /// in another source's stream. Forget the group, or use a new pipeline id.
    #[error(
        "consumer group {group} partition {partition} reads namespace {stored:?}, not {requested:?}"
    )]
    NamespaceMismatch {
        group: String,
        partition: u32,
        stored: String,
        requested: String,
    },
    /// A `commit_existing` of a group that has no row in `partition`: it was forgotten, or (a
    /// replay's group) the replay ended. Nothing was written.
    #[error("consumer group {group} has no committed offset in partition {partition}")]
    GroupMissing { group: String, partition: u32 },
    #[error(transparent)]
    Backend(Box<dyn std::error::Error + Send + Sync>),
}

/// A phase of one log append, for [`AppendObserver`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum AppendPhase {
    /// Waiting for a pooled connection and opening the transaction.
    Acquire,
    /// The writer-epoch statement, including any lock wait.
    Fence,
    /// The head lock and the dedupe read.
    Head,
    /// Replay filtering and payload encoding.
    Encode,
    /// The head update, batch insert and positions upsert.
    Write,
    /// The transaction commit.
    Commit,
}

impl AppendPhase {
    /// Every phase, in the order an append runs them.
    pub const ALL: [AppendPhase; 6] = [
        Self::Acquire,
        Self::Fence,
        Self::Head,
        Self::Encode,
        Self::Write,
        Self::Commit,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Acquire => "acquire",
            Self::Fence => "fence",
            Self::Head => "head",
            Self::Encode => "encode",
            Self::Write => "write",
            Self::Commit => "commit",
        }
    }
}

/// Receives the time a log backend spent in each phase of an append.
pub trait AppendObserver: Send + Sync {
    fn phase(&self, phase: AppendPhase, elapsed: Duration);
}

/// One view of the log: the streams of one namespace (see [`LogNamespaces`]), or a backend that
/// has no namespaces.
///
/// Partitions are logical, `0..partitions()`. Below [`shared_end(i)`](Self::shared_end) a view's
/// stream holds the shared range's entries of every source (readers filter by source); from it on,
/// only the view's own appends. Offsets start at 0 per logical partition and are contiguous
/// across the shared end, so committed offsets, floors and dedupe state are per (group or writer,
/// logical partition) whichever segment they fall in.
#[async_trait]
pub trait LogStore: Send + Sync {
    fn partitions(&self) -> u32;

    /// The end of the frozen shared range in `partition`: the first offset of the view's own
    /// segment. `Offset(0)` for a backend without a shared range. No default: a wrapper must
    /// delegate it, or the shared remainder it reports is silently wrong.
    async fn shared_end(&self, partition: u32) -> Result<Offset, LogError>;

    /// Durable when it returns `Ok`. Atomic: all of `batch` or nothing.
    /// An empty batch writes no data and returns `[next, next)`, but it is still an append by
    /// `lease`: it records `lease.epoch` for the writer, fencing every lower epoch on all
    /// partitions, and fails with `Fenced` if the epoch is already lower than the writer's.
    ///
    /// Fencing is checked first: a fenced append writes nothing, not even dedupe state.
    ///
    /// **Replay dedupe.** A reader restarting after a crash replays changes from its last
    /// confirmed position, so it may re-append changes already in the log. Per
    /// `(lease.writer, partition)` the store remembers the last appended position `P` and the
    /// set `K` of `idempotency_key`s appended at exactly `P`. In a new batch, a change is
    /// skipped if `position < P`, or `position == P` and its idempotency key is in `K`.
    /// Remaining changes are appended in order, and `P`/`K` are updated in the same transaction
    /// (each kept change is checked against the state left by the ones before it, so a batch
    /// cannot duplicate itself either). The returned range covers only appended changes
    /// (`start == end` when all were skipped).
    ///
    /// Dedupe requires that one writer's appends to one partition are issued sequentially, never
    /// concurrently, with positions non-decreasing within a batch and across calls, as they are
    /// from a reader. A change whose position is below one already appended for that
    /// `(writer, partition)` is skipped, even if it was never appended itself; backends log a
    /// [`ReplayWarnings`]-limited warning when an append skips anything. Writers that cannot keep
    /// that order (backfillers, parallel writers) must use distinct `writer`s.
    async fn append(
        &self,
        lease: &WriterLease,
        partition: u32,
        batch: Vec<Change>,
    ) -> Result<OffsetRange, LogError>;

    /// Up to `max` entries starting at `from`. `from == end` → empty; `from > end` → `OffsetOutOfRange`.
    ///
    /// Retention deletes entries from the front of a partition: the *log start* is the first
    /// retained offset (`end` when nothing is retained). `from` below it, with `from < end` and
    /// `max > 0`, → `Truncated`, whose `start` is the log start the read saw (or a later one).
    /// `from == start` is fine. A read with `max == 0` returns empty without checking the start.
    async fn read(
        &self,
        partition: u32,
        from: Offset,
        max: usize,
    ) -> Result<Vec<LogEntry>, LogError>;

    /// The next offset to be written in `partition` (the high watermark).
    async fn end(&self, partition: u32) -> Result<Offset, LogError>;

    /// Resolve when `end(partition) > after` or `timeout` elapses. May return `true` spuriously
    /// right after a wakeup (an append or a notification of one) without `end > after`; callers
    /// read and, finding nothing, wait again. Returns `false` only on timeout with no new data.
    async fn wait_for(
        &self,
        partition: u32,
        after: Offset,
        timeout: Duration,
    ) -> Result<bool, LogError>;

    /// Record that `group` has processed everything before `next` in `partition`.
    ///
    /// Checked in order: unknown partition → `NoSuchPartition`; `lease.epoch` below the highest
    /// seen for `(group, partition)` → `ConsumerFenced`; the group's row belongs to another
    /// namespace → `NamespaceMismatch`; `next` below the committed offset →
    /// `CommitRegression`; `next` above `end(partition)` → `OffsetOutOfRange`. A row the commit
    /// creates, or one with no namespace yet (written before namespaces), records the view's
    /// namespace.
    async fn commit(
        &self,
        group: &ConsumerGroup,
        lease: &ConsumerLease,
        partition: u32,
        next: Offset,
    ) -> Result<(), LogError>;

    async fn committed(
        &self,
        group: &ConsumerGroup,
        partition: u32,
    ) -> Result<Option<Offset>, LogError>;

    /// Where `group` starts consuming `partition`: its committed offset, or, for a group with
    /// none, the partition's log start, committed for it (with `lease`) atomically with reading
    /// the start, so retention cannot delete what the join chose. Returns that offset.
    ///
    /// Fenced like [`commit`](Self::commit): unknown partition → `NoSuchPartition`;
    /// `lease.epoch` below the highest seen for `(group, partition)` → `ConsumerFenced`. Then the
    /// group's namespace: a row with none records the view's, a row with another fails with
    /// `NamespaceMismatch` and nothing is recorded. Joining a group that has committed changes
    /// nothing else (its epoch is not recorded).
    async fn join(
        &self,
        group: &ConsumerGroup,
        lease: &ConsumerLease,
        partition: u32,
    ) -> Result<Offset, LogError>;

    /// [`join`](Self::join), except that a group with no row starts at `at` instead of the log
    /// start: `at` is committed for it (with `lease`) atomically with checking it against the
    /// start, so retention cannot delete what the group holds from then on.
    ///
    /// walle itself does not call it. A replay takes the same hold for all its partitions at once
    /// ([`ReplayStore::create`](crate::replay::ReplayStore::create)), and its runner takes over
    /// only rows that exist ([`claim_existing`](Self::claim_existing)). It is how a test puts a
    /// group at an offset, held as in production: committing there without a hold would race trims.
    ///
    /// Checked like `join`: unknown partition → `NoSuchPartition`, then on an existing row
    /// `ConsumerFenced` and `NamespaceMismatch`; otherwise a group that has a row keeps it and
    /// its offset is returned, whatever `at` is. Without a row, `at` below the log start →
    /// `Truncated` (`offset: at`, and the start), `at` above `end(partition)` →
    /// `OffsetOutOfRange`; nothing is written in either case.
    async fn join_at(
        &self,
        group: &ConsumerGroup,
        lease: &ConsumerLease,
        partition: u32,
        at: Offset,
    ) -> Result<Offset, LogError>;

    /// [`join`](Self::join), and additionally record `lease.epoch` and `lease.member` for
    /// `(group, partition)` when the epoch is not lower than the stored one, also for a group that
    /// has committed (its committed offset is unchanged). A new owner of a partition claims it
    /// before it acts, so from then on every older owner's commit, join and claim is
    /// `ConsumerFenced`, and so is every owner-fenced parking write
    /// ([`OwnerFence`](crate::parking::OwnerFence)), even before the new owner first commits.
    ///
    /// Checked like `join`: unknown partition → `NoSuchPartition`; `lease.epoch` below the stored
    /// one → `ConsumerFenced`; another namespace on the row → `NamespaceMismatch`; in both cases
    /// nothing is recorded. A row with no namespace records the view's. Returns where `group`
    /// starts consuming `partition`, as `join` does.
    async fn claim(
        &self,
        group: &ConsumerGroup,
        lease: &ConsumerLease,
        partition: u32,
    ) -> Result<Offset, LogError>;

    /// [`claim`](Self::claim) of a row that exists, with the same checks: records the lease and
    /// returns the committed offset. `None`, writing nothing, when `group` has no row in
    /// `partition` (where `claim` would start it at the log start).
    async fn claim_existing(
        &self,
        group: &ConsumerGroup,
        lease: &ConsumerLease,
        partition: u32,
    ) -> Result<Option<Offset>, LogError>;

    /// [`commit`](Self::commit) on a row that exists, with the same checks in the same order,
    /// except that a `group` with no row in `partition` is `GroupMissing` (checked before the
    /// end of the log) and stays without one. For a group whose rows another party deletes to end
    /// it (a replay's): a late commit of its old owner cannot bring the group back.
    async fn commit_existing(
        &self,
        group: &ConsumerGroup,
        lease: &ConsumerLease,
        partition: u32,
        next: Offset,
    ) -> Result<(), LogError>;

    /// The start of the first retained batch of `partition` (in offset order) appended at or
    /// after `at_us` (unix microseconds, the log's clock); [`end`](Self::end) when there is none.
    /// Batches can carry append times slightly out of offset order (concurrent appends), so a
    /// batch after the returned offset may be older than `at_us`. Only what a reader of the
    /// stream can reach from its start counts. Scans the partition's batches.
    async fn first_offset_at(&self, partition: u32, at_us: i64) -> Result<Offset, LogError>;

    /// The log start of `partition`, the append time of the batch there and what is known of the
    /// batches deleted before it, read together: no trim or append falls between them. A stream
    /// that still reaches the shared range starts in it; one that does not leaves that range's
    /// batches out, and those still there count as deleted. What was deleted covers both
    /// segments. No default: a wrapper must delegate it, or a replay could not tell a trimmed
    /// range from a complete one.
    async fn oldest(&self, partition: u32) -> Result<OldestRetained, LogError>;

    /// The identity of this log, and whether `group`'s unidentified sink positions are its own.
    ///
    /// L1: one identity per system DB, the same for every namespace and view, constant for the
    /// life of the DB. L3: `accepts_legacy` is true only for a group that already had a
    /// consumer row when the log gained its identity; a log created with one (or a group first
    /// seen later) never accepts an unidentified position. No default: a wrapper must delegate
    /// it, or the check that depends on it silently sees another log's identity.
    async fn identity(&self, group: &ConsumerGroup) -> Result<LogIdentity, LogError>;

    /// The floor retention's `discard: old` raised for `group` in `partition`: the group's
    /// entries below it may be deleted although it has not committed past them, with the limit
    /// that raised it last. `None` until one is raised.
    async fn floor(&self, group: &ConsumerGroup, partition: u32)
    -> Result<Option<Floor>, LogError>;
}

/// How often a log backend warns, per `(writer, partition)`, that an append skipped changes as
/// replayed (see [`LogStore::append`]).
pub const REPLAY_WARNING_INTERVAL: Duration = Duration::from_secs(60);

/// Rate limit for the warning a log backend logs when an append skips changes as replayed. A skip
/// is normal after a reader restart; skips that keep coming can also mean the source's positions
/// went backwards (point-in-time restore, standby promotion, the source repointed at another
/// cluster), in which case every change below the stored position is dropped.
#[derive(Debug)]
pub struct ReplayWarnings {
    interval: Duration,
    last: Mutex<HashMap<(String, u32), Instant>>,
}

impl ReplayWarnings {
    pub fn new(interval: Duration) -> Self {
        Self {
            interval,
            last: Mutex::default(),
        }
    }

    /// Whether to warn now about a skip by `writer` in `partition`: `true` at most once per
    /// interval for each `(writer, partition)`, recording `now` when it is.
    pub fn should_warn(&self, writer: &str, partition: u32, now: Instant) -> bool {
        let mut last = self.last.lock().unwrap_or_else(|e| e.into_inner());
        let key = (writer.to_owned(), partition);
        if last
            .get(&key)
            .is_some_and(|t| now.saturating_duration_since(*t) < self.interval)
        {
            return false;
        }
        last.insert(key, now);
        true
    }
}

impl Default for ReplayWarnings {
    fn default() -> Self {
        Self::new(REPLAY_WARNING_INTERVAL)
    }
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, Instant};

    use super::*;
    use crate::Position;

    #[test]
    fn log_id_round_trips() {
        let text = "0193c1a2-7b4e-4c1d-9f00-1234567890ab";
        let id: LogId = text.parse().expect("hyphenated form parses");
        assert_eq!(id.to_string(), text);
        let upper: LogId = text.to_uppercase().parse().expect("uppercase parses");
        assert_eq!(upper, id);
        assert_eq!(upper.to_string(), text);
    }

    #[test]
    fn log_id_rejects_non_hyphenated() {
        for bad in [
            "0193c1a27b4e4c1d9f001234567890ab",
            "",
            "not-a-uuid",
            "{0193c1a2-7b4e-4c1d-9f00-1234567890ab}",
            "urn:uuid:0193c1a2-7b4e-4c1d-9f00-1234567890ab",
        ] {
            assert!(bad.parse::<LogId>().is_err(), "{bad:?} must be rejected");
        }
    }

    #[test]
    fn replay_warnings_are_rate_limited_per_writer_and_partition() {
        let warnings = ReplayWarnings::new(Duration::from_secs(60));
        let t0 = Instant::now();
        assert!(warnings.should_warn("reader:a", 0, t0));
        assert!(!warnings.should_warn("reader:a", 0, t0 + Duration::from_secs(59)));
        // Other partitions and writers have their own limit.
        assert!(warnings.should_warn("reader:a", 1, t0));
        assert!(warnings.should_warn("reader:b", 0, t0));
        assert!(warnings.should_warn("reader:a", 0, t0 + Duration::from_secs(60)));
        assert!(!warnings.should_warn("reader:a", 0, t0 + Duration::from_secs(61)));
        assert_eq!(ReplayWarnings::default().interval, REPLAY_WARNING_INTERVAL);
    }

    #[test]
    fn namespaces_map_logical_to_physical_partitions() {
        let ns = Namespace {
            id: "orders".into(),
            base: 8,
            partitions: 4,
        };
        assert_eq!((ns.physical(0), ns.physical(3)), (8, 11));
        assert_eq!(namespace_label(SHARED_NAMESPACE), "shared");
        assert_eq!(namespace_label("orders"), "orders");
        let mismatch = LogError::NamespaceMismatch {
            group: "p".into(),
            partition: 2,
            stored: "a".into(),
            requested: "b".into(),
        };
        assert_eq!(
            mismatch.to_string(),
            "consumer group p partition 2 reads namespace \"a\", not \"b\""
        );
    }

    #[test]
    fn append_phase_names_are_stable() {
        let names: Vec<_> = AppendPhase::ALL.iter().map(|p| p.as_str()).collect();
        assert_eq!(
            names,
            ["acquire", "fence", "head", "encode", "write", "commit"]
        );
    }

    #[test]
    fn positions_display_readably() {
        assert_eq!(
            Position::postgres(0x1_6B37_48D8, 7).to_string(),
            "1/6B3748D8:7"
        );
        assert_eq!(
            Position::from_bytes(bytes::Bytes::from_static(b"\x01\xab")).to_string(),
            "0x01ab"
        );
    }
}
