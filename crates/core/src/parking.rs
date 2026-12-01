//! The per-pipeline, delivery-side store for changes a sink failed to take.
//!
//! `Retrying` entries are a durable retry queue, redelivered per group key in log order. `Dead`
//! entries are the dead-letter queue. Entries leave the store only by being delivered, or by being
//! deleted with a [`Tombstone`] recording why (purged, expired, removed by an operator).
//!
//! **Time.** Every time value is `i64` unix microseconds supplied by the caller (`now`); a store
//! never reads the clock.
//!
//! **Blocking head.** For one group key in one partition of one pipeline, under
//! [`Blocking::DeadBlocks`] the head is the entry with the lowest `log_offset`, whatever its
//! status; under [`Blocking::DeadSkips`] it is the lowest-offset `Retrying` entry (dead entries
//! are ignored). A key is *blocked* iff it has a head: no newer change of that key may be
//! delivered until the head is gone. An entry is *due* at `now` when it is `Retrying` and its
//! `next_attempt_at` is `None` or `<= now`.
//!
//! **Due run.** A blocked key's due run is the longest prefix, in `log_offset` order, of the key's
//! entries that count under `blocking` (all of them under `DeadBlocks`, the `Retrying` ones under
//! `DeadSkips`), starting at the head, in which every entry is due: it stops at the first entry
//! that is `Dead` or not yet due, so it is empty when the head itself is not due. Delivering a run
//! in order keeps the key's log order, because nothing of the key precedes it.
//!
//! **Owner fencing (D14).** The partition-scoped writes a worker makes (`park`, `delivered`,
//! `failed`, `remove`, `tombstone`, `begin_redelivery`, `finish_redelivery`,
//! `abandon_redelivery`) take `fence: Option<&OwnerFence>`. With `Some`, the store checks,
//! atomically with the write, that the epoch stored for the fence's `(group, partition)` (what
//! [`LogStore`](crate::log::LogStore) commits, joins and claims record) is not above
//! `fence.epoch`; above it, the call fails with [`ParkError::Fenced`] and writes nothing. A
//! missing record is not fenced. The check comes first: a fenced call fails even when it would
//! have written nothing (an empty batch, an unknown id). Until the write commits, no newer epoch
//! can be recorded for that pair, so a stale owner that passed its local checks and then stalled
//! can never land a write after a newer owner claimed the partition. Workers always pass `Some`;
//! operators (the DLQ CLI and API) pass `None`. Pipeline-wide maintenance (`purge_oldest`,
//! `expire_dead`), operator-only writes (`retry_now`, `remove_where`) and reads take no fence.
//! `park` and `tombstone` expect entries of the fence's partition only (debug-asserted).

use async_trait::async_trait;
use bytes::Bytes;
use serde::{Deserialize, Serialize};

use crate::Change;
use crate::log::{ConsumerGroup, Offset};

pub type ParkedId = i64;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ParkedStatus {
    Retrying,
    Dead,
}

/// What kind of failure parked an entry, or last failed its delivery (D9).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ErrorKind {
    /// The sink said retrying could succeed.
    Retryable,
    /// The sink said retrying cannot succeed.
    Fatal,
    /// The pipeline's transform failed on the change.
    Transform,
    /// Not known: the entry never failed (parked behind its key's head, or never sent), or it
    /// was stored before error kinds were recorded.
    #[default]
    Unknown,
}

impl ErrorKind {
    /// The snake_case name, as stored and served.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Retryable => "retryable",
            Self::Fatal => "fatal",
            Self::Transform => "transform",
            Self::Unknown => "unknown",
        }
    }
}

/// The structured part of a parked entry's last error, kept beside its message so the kind and
/// the sink's protocol status can be shown without the message, which may hold row values.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub struct ErrorInfo {
    pub kind: ErrorKind,
    /// The sink's protocol status, e.g. the webhook's HTTP status.
    pub status: Option<u16>,
}

impl ErrorInfo {
    /// The kind and status of a sink's error.
    pub fn sink(error: &crate::sink::SinkError) -> Self {
        Self {
            kind: match error.class {
                crate::sink::ErrorClass::Retryable => ErrorKind::Retryable,
                crate::sink::ErrorClass::Fatal => ErrorKind::Fatal,
            },
            status: error.status,
        }
    }

    /// A transform failure.
    pub fn transform() -> Self {
        Self {
            kind: ErrorKind::Transform,
            status: None,
        }
    }
}

/// An entry to park, as handed to [`ParkingStore::park`].
#[derive(Debug, Clone, PartialEq)]
pub struct NewParked {
    pub partition: u32,
    pub log_offset: Offset,
    pub group_key: Bytes,
    pub change: Change,
    pub status: ParkedStatus,
    pub attempts: u32,
    /// Unix microseconds; `None` means due immediately.
    pub next_attempt_at: Option<i64>,
    pub last_error: Option<String>,
    /// The kind and status of `last_error`; [`ErrorInfo::default`] (kind `unknown`) when there is
    /// none.
    pub error_info: ErrorInfo,
}

/// A stored entry.
#[derive(Debug, Clone, PartialEq)]
pub struct Parked {
    pub id: ParkedId,
    pub pipeline: String,
    pub partition: u32,
    pub log_offset: Offset,
    pub group_key: Bytes,
    pub change: Change,
    pub status: ParkedStatus,
    pub attempts: u32,
    pub next_attempt_at: Option<i64>,
    pub last_error: Option<String>,
    /// The kind and status of `last_error`. Kind `unknown` when the entry never failed, or was
    /// stored before kinds were recorded.
    pub error_info: ErrorInfo,
    /// The `now` passed to the `park` call that stored this entry.
    pub created_at: i64,
    /// When the entry became `Dead` (the `now` of the `park` that stored it dead, or of the
    /// `failed` call that made it dead); `None` while it is `Retrying`. `max_age` counts from here.
    pub dead_since: Option<i64>,
    /// [`change_bytes`] of `change`.
    pub bytes: u64,
}

/// What a `Dead` entry means for its key (from the pipeline's `exhausted` setting).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Blocking {
    /// A dead entry keeps blocking its key until an operator retries or removes it.
    DeadBlocks,
    /// Dead entries do not block; later changes of the key flow past them.
    DeadSkips,
}

/// Record of a change that left the pipeline undelivered. Never holds the payload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Tombstone {
    pub pipeline: String,
    pub partition: u32,
    pub log_offset: Offset,
    pub group_key: Bytes,
    pub reason: String,
    pub at: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ParkedUsage {
    pub messages: u64,
    pub bytes: u64,
}

/// [`ParkedUsage`] of a pipeline split by status.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ParkedStats {
    pub retrying: ParkedUsage,
    pub dead: ParkedUsage,
}

/// Selects entries for [`ParkingStore::list`]; `None` fields match everything.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParkedFilter {
    pub status: Option<ParkedStatus>,
    pub partition: Option<u32>,
    /// Only entries with an id greater than this (a page cursor: the last id of the previous
    /// page).
    pub after: Option<ParkedId>,
    pub limit: usize,
}

/// A redelivery transaction that was started but not yet settled: it carries the parked entries
/// `ids` of one partition under sink transaction sequence `seq`, written by the worker holding
/// lease `epoch` (its `ConsumerLease::epoch`), so a record a fenced worker left behind is told
/// apart from the current worker's own.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PendingRedelivery {
    pub partition: u32,
    pub seq: u64,
    pub epoch: u64,
    pub ids: Vec<ParkedId>,
}

/// Proof that a worker owns `partition` of consumer group `group` (its pipeline) at lease
/// `epoch`, checked by owner-fenced writes (see the module docs, "Owner fencing").
///
/// In production `group` is always `ConsumerGroup(<pipeline id>)`, the group the pipeline's
/// worker commits with, and the parking store is keyed by that same pipeline id: the fence of a
/// write to pipeline `p` reads the epoch the log records for group `p`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OwnerFence {
    pub group: ConsumerGroup,
    pub partition: u32,
    pub epoch: u64,
}

#[derive(Debug, thiserror::Error)]
pub enum ParkError {
    #[error("parked entry {0} not found")]
    NotFound(ParkedId),
    #[error("a redelivery is already pending for {pipeline}/{partition} (seq {seq})")]
    RedeliveryPending {
        pipeline: String,
        partition: u32,
        seq: u64,
    },
    /// An owner-fenced write whose fence `epoch` is below the epoch `current` recorded for its
    /// `(group, partition)`: a newer owner claimed the partition. Nothing was written.
    #[error("parking write on {group}/{partition} fenced: epoch {epoch} < {current}")]
    Fenced {
        group: String,
        partition: u32,
        epoch: u64,
        current: u64,
    },
    #[error(transparent)]
    Backend(Box<dyn std::error::Error + Send + Sync>),
}

/// Size an entry counts for in [`ParkedUsage`]: the length of `change` encoded as JSON.
pub fn change_bytes(change: &Change) -> u64 {
    serde_json::to_vec(change)
        .expect("a Change always serializes")
        .len() as u64
}

#[async_trait]
pub trait ParkingStore: Send + Sync {
    /// Store `entries` for `pipeline` with `created_at = now` (and `dead_since = now` for `Dead`
    /// entries). Atomic: all or nothing.
    ///
    /// Idempotent on `(pipeline, partition, log_offset)`: an entry whose triple already exists
    /// (stored earlier or earlier in the same batch) is skipped and the stored one is unchanged.
    ///
    /// Owner-fenced (module docs).
    async fn park(
        &self,
        pipeline: &str,
        entries: Vec<NewParked>,
        now: i64,
        fence: Option<&OwnerFence>,
    ) -> Result<(), ParkError>;

    /// Whether `partition` of `pipeline` holds any entry, of any status. A cheap existence probe
    /// for callers that would otherwise run [`ParkingStore::due`] and
    /// [`ParkingStore::blocked_keys`] to learn that there is nothing to do: `false` means both
    /// would return empty, under either [`Blocking`].
    async fn any_parked(&self, pipeline: &str, partition: u32) -> Result<bool, ParkError>;

    /// The group keys among `keys` that are blocked in `partition` under `blocking` (see the
    /// module docs), in the order they appear in `keys`. Precondition: `keys` are distinct.
    async fn blocked_keys(
        &self,
        pipeline: &str,
        partition: u32,
        keys: &[Bytes],
        blocking: Blocking,
    ) -> Result<Vec<Bytes>, ParkError>;

    /// The due runs in `partition` under `blocking` at `now` (see the module docs): one non-empty
    /// `Vec` per key, each in `log_offset` order and cut to at most `run_len` entries; keys ordered
    /// by their head's `log_offset`, at most `max_keys` of them. A key whose head is not due
    /// contributes nothing, even if a later entry of that key would be. `max_keys` caps keys after
    /// heads are picked; it never limits the entries considered when picking them.
    ///
    /// `max_total` is a budget on the entries across all returned runs. Runs are taken in
    /// head-offset order and each is a prefix starting at its key's head; the budget is spent in
    /// that order and the last run may be cut short (its tail stays parked). A key's earlier
    /// entries are never skipped to fit a later one, so the result never exceeds `max_total`
    /// entries and a store need not read or decode more than that.
    #[allow(clippy::too_many_arguments)]
    async fn due(
        &self,
        pipeline: &str,
        partition: u32,
        now: i64,
        blocking: Blocking,
        max_keys: usize,
        run_len: usize,
        max_total: usize,
    ) -> Result<Vec<Vec<Parked>>, ParkError>;

    /// The entry was delivered: remove it without a tombstone. Unknown `id` → `NotFound`.
    /// Owner-fenced (module docs).
    async fn delivered(&self, id: ParkedId, fence: Option<&OwnerFence>) -> Result<(), ParkError>;

    /// A delivery attempt failed at `now`: set `status`, `attempts`, `next_attempt_at`,
    /// `last_error = Some(error)` and `error_info = info`. `dead_since` becomes `now` when the entry turns `Dead` (an
    /// entry already `Dead` keeps its `dead_since`) and `None` when `status` is `Retrying`.
    /// Unknown `id` → `NotFound`. Owner-fenced (module docs).
    #[allow(clippy::too_many_arguments)]
    async fn failed(
        &self,
        id: ParkedId,
        status: ParkedStatus,
        attempts: u32,
        next_attempt_at: Option<i64>,
        error: String,
        info: ErrorInfo,
        now: i64,
        fence: Option<&OwnerFence>,
    ) -> Result<(), ParkError>;

    /// Count and total [`Parked::bytes`] of the pipeline's entries, both statuses.
    async fn usage(&self, pipeline: &str) -> Result<ParkedUsage, ParkError>;

    /// [`ParkingStore::usage`] split by status.
    async fn stats(&self, pipeline: &str) -> Result<ParkedStats, ParkError>;

    /// Delete the pipeline's entries in ascending `id` order, any status, until
    /// `messages <= max_messages` and `bytes <= max_bytes`; tombstone each with `reason` at `now`.
    /// Returns the number deleted.
    ///
    /// Concurrent calls for one pipeline never together delete more than one call would have on
    /// the same entries. Limits are approximate across concurrent parkers: callers check usage
    /// and then park, so entries parked meanwhile can exceed the limits until the next purge.
    async fn purge_oldest(
        &self,
        pipeline: &str,
        max_messages: u64,
        max_bytes: u64,
        reason: &str,
        now: i64,
    ) -> Result<u64, ParkError>;

    /// Delete the pipeline's `Dead` entries with `dead_since < before`; tombstone each with
    /// reason `expired` at `now`. Returns the number deleted.
    async fn expire_dead(&self, pipeline: &str, before: i64, now: i64) -> Result<u64, ParkError>;

    /// The pipeline's entries matching `filter`, in ascending `id` order, at most `filter.limit`.
    async fn list(&self, pipeline: &str, filter: ParkedFilter) -> Result<Vec<Parked>, ParkError>;

    /// The entry `id` if it belongs to `pipeline`; `None` when it does not exist or belongs to
    /// another pipeline.
    async fn get(&self, pipeline: &str, id: ParkedId) -> Result<Option<Parked>, ParkError>;

    /// Make entries due now: set `status = Retrying`, `attempts = 0`, `next_attempt_at = now`,
    /// `dead_since = None`.
    /// `Some(ids)` targets those entries of the pipeline (any status; ids not in the pipeline are
    /// ignored); `None` targets every `Dead` entry of the pipeline. Returns the number updated.
    async fn retry_now(
        &self,
        pipeline: &str,
        ids: Option<&[ParkedId]>,
        now: i64,
    ) -> Result<u64, ParkError>;

    /// Delete the given entries of the pipeline (skip/discard); tombstone each with `reason` at
    /// `now`. Ids not in the pipeline are ignored. Returns the number deleted. Owner-fenced
    /// (module docs).
    async fn remove(
        &self,
        pipeline: &str,
        ids: &[ParkedId],
        reason: &str,
        now: i64,
        fence: Option<&OwnerFence>,
    ) -> Result<u64, ParkError>;

    /// Delete every entry of the pipeline with `status` (any status when `None`) and tombstone
    /// each with `reason` at `now`, as [`ParkingStore::remove`] does, without reading the
    /// entries' payloads. Atomic. Returns the number deleted.
    async fn remove_where(
        &self,
        pipeline: &str,
        status: Option<ParkedStatus>,
        reason: &str,
        now: i64,
    ) -> Result<u64, ParkError>;

    /// Write tombstones directly, for changes dropped without ever being parked
    /// (e.g. `at_most_once` delivery failures). Owner-fenced (module docs).
    async fn tombstone(
        &self,
        entries: Vec<Tombstone>,
        fence: Option<&OwnerFence>,
    ) -> Result<(), ParkError>;

    /// The pipeline's tombstones, most recently written first, at most `limit`.
    async fn tombstones(&self, pipeline: &str, limit: usize) -> Result<Vec<Tombstone>, ParkError>;

    /// Record that a transaction with sequence `seq`, written by the worker with lease `epoch`,
    /// carries `ids`. At most one per `(pipeline, partition)`: an existing record →
    /// `RedeliveryPending` (nothing written). The record keeps no reference to the entries, so
    /// removing one never fails. Owner-fenced (module docs).
    #[allow(clippy::too_many_arguments)]
    async fn begin_redelivery(
        &self,
        pipeline: &str,
        partition: u32,
        seq: u64,
        epoch: u64,
        ids: &[ParkedId],
        fence: Option<&OwnerFence>,
    ) -> Result<(), ParkError>;

    /// The record [`ParkingStore::begin_redelivery`] wrote for `partition`, if still unsettled.
    async fn pending_redelivery(
        &self,
        pipeline: &str,
        partition: u32,
    ) -> Result<Option<PendingRedelivery>, ParkError>;

    /// The transaction `seq` of the worker with lease `epoch` committed: delete the record and its
    /// ids that still exist (ids an operator removed meanwhile are ignored), without tombstones.
    /// Returns the number of entries deleted. No record, or a record with another `seq` or
    /// `epoch` → `Ok(0)` and nothing changes: a record is only ever settled by the pair it was
    /// begun with, so one worker never settles another's record by mistake. Owner-fenced (module
    /// docs).
    async fn finish_redelivery(
        &self,
        pipeline: &str,
        partition: u32,
        seq: u64,
        epoch: u64,
        fence: Option<&OwnerFence>,
    ) -> Result<u64, ParkError>;

    /// The transaction `seq` of the worker with lease `epoch` did not commit: delete the record
    /// only. Another `seq` or `epoch`, or no record, is a no-op. Owner-fenced (module
    /// docs).
    async fn abandon_redelivery(
        &self,
        pipeline: &str,
        partition: u32,
        seq: u64,
        epoch: u64,
        fence: Option<&OwnerFence>,
    ) -> Result<(), ParkError>;
}
