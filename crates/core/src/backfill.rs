//! The durable state of backfills: one record per (source, table) snapshot copy, its resume
//! cursor, progress counters and lifecycle.
//!
//! **State machine.** `Pending → Running → Completed`; `Pending | Running → Cancelled | Failed`.
//! Completed, Cancelled and Failed are terminal: no call changes a backfill that reached one, so a
//! `cancel` always wins over a later `chunk_done`.
//!
//! **Time.** Every timestamp is `i64` unix microseconds, read by the store when the call is made.
//!
//! **Ranges.** A backfill copies its table in one or more key ranges ([`RangeSpec`]), each with its
//! own cursor, follow-up set and counters ([`RangeState`]). [`BackfillStore::start`] records the
//! plan ([`StartPlan`]) once: the first writer's ranges win. The backfill completes when every
//! range is exhausted and has no follow-ups.
//!
//! **Cursor.** The last emitted key of a range as output text, one entry per key column (`None`
//! for NULL). It moves only through [`BackfillStore::chunk_done`], and only while the backfill is
//! Running. [`Backfill::cursor`] is range 0's cursor while there is exactly one range.
//!
//! **Follow-ups.** Keys of a range that must be read again (a row a chunk could not settle), kept
//! in insertion order, at most [`MAX_FOLLOWUPS`] per range; keys over the cap count as given up.
//!
//! **Error.** The reason a Failed backfill failed; while Pending or Running, the last transient
//! failure recorded by [`BackfillStore::note_error`] since the last durable chunk.
//!
//! **Fencing.** The writes of the process that reads a source (`start`, `chunk_done`, `record_key`,
//! `note_error`, `fail`, `record_throttle`) take a fence: in distributed mode `backfill:<source>`
//! at the reader leader's epoch, `None` in single mode and for operators. A fenced write happens
//! only while the writer's recorded epoch (`walle.writer_epochs`, 0 if absent) is at most the
//! fence's; otherwise it changes nothing and returns [`BackfillError::Fenced`]. A store must also
//! hold this against a newer epoch recorded while the write waits for a lock: it reads the epoch
//! after it holds the row it changes, until it commits. A new leader records its epoch first and
//! only then takes a backfill over with `start`, which locks the same row. So an older leader's
//! write either commits before that `start` reads the ranges, or is refused.

use std::collections::{HashMap, HashSet};

use async_trait::async_trait;
use serde::{Deserialize, Serialize};

use crate::SourceId;
use crate::log::WriterLease;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BackfillState {
    Pending,
    Running,
    Completed,
    Cancelled,
    Failed,
}

impl BackfillState {
    /// True for Completed, Cancelled and Failed.
    pub fn is_terminal(self) -> bool {
        matches!(self, Self::Completed | Self::Cancelled | Self::Failed)
    }
}

/// The most follow-up keys one range keeps; further requeued keys count as `gave_up` at once.
pub const MAX_FOLLOWUPS: usize = 50_000;

/// The most given-up keys a backfill remembers (the most recent ones); the count is exact.
pub const MAX_GAVE_UP_KEYS: usize = 100;

/// Append `keys` to a backfill's given-up list, oldest first, dropping from the front so that at
/// most [`MAX_GAVE_UP_KEYS`] remain.
pub fn push_gave_up_keys(list: &mut Vec<Vec<Option<String>>>, keys: Vec<Vec<Option<String>>>) {
    list.extend(keys);
    if list.len() > MAX_GAVE_UP_KEYS {
        list.drain(..list.len() - MAX_GAVE_UP_KEYS);
    }
}

/// What [`RangeState::apply`] gave up on: the count to add to the backfill's `gave_up`, and the
/// keys (those of `ChunkDone::gave_up_keys` plus the requeued keys over [`MAX_FOLLOWUPS`]) to add
/// to its `gave_up_keys`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct GaveUp {
    pub count: u64,
    pub keys: Vec<Vec<Option<String>>>,
}

/// Where a backfill's key columns come from.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum KeySource {
    PrimaryKey,
    ReplicaIdentity,
    Declared,
}

impl KeySource {
    /// The text a store records (the serde name).
    pub fn as_str(self) -> &'static str {
        match self {
            Self::PrimaryKey => "primary_key",
            Self::ReplicaIdentity => "replica_identity",
            Self::Declared => "declared",
        }
    }

    /// The inverse of [`KeySource::as_str`].
    pub fn parse(text: &str) -> Option<Self> {
        match text {
            "primary_key" => Some(Self::PrimaryKey),
            "replica_identity" => Some(Self::ReplicaIdentity),
            "declared" => Some(Self::Declared),
            _ => None,
        }
    }
}

/// A key of a range to read again, with how many times that was tried.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FollowUp {
    pub key: Vec<Option<String>>,
    pub attempts: u32,
}

/// One key range of a backfill: the rows with the first key column in `lo..hi`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RangeSpec {
    pub no: u32,
    /// Text of the first key column; `None` is an open end.
    pub lo: Option<String>,
    pub hi: Option<String>,
}

/// The durable state of one range.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RangeState {
    pub spec: RangeSpec,
    /// The last emitted key of the range; `None` before the first chunk.
    pub cursor: Option<Vec<Option<String>>>,
    /// The range's main scan reached its end.
    pub exhausted: bool,
    /// Keys to read again, in insertion order.
    pub followups: Vec<FollowUp>,
    pub rows: u64,
    pub chunks: u64,
    pub evicted: u64,
    pub gave_up: u64,
}

impl RangeState {
    /// A range before its first chunk.
    pub fn new(spec: RangeSpec) -> Self {
        Self {
            spec,
            cursor: None,
            exhausted: false,
            followups: Vec::new(),
            rows: 0,
            chunks: 0,
            evicted: 0,
            gave_up: 0,
        }
    }

    /// The range is done: exhausted, nothing left to read again.
    pub fn is_settled(&self) -> bool {
        self.exhausted && self.followups.is_empty()
    }

    /// Apply one chunk to the range: settle and requeue follow-ups, move the cursor, count.
    /// Returns what was given up (`done.gave_up` plus the requeued keys over [`MAX_FOLLOWUPS`],
    /// and those keys), which the backfill's own count and key list must add too.
    ///
    /// Settled keys go first. A requeued key already present keeps its position and the higher
    /// `attempts`. `last` sets `exhausted` with a cursor; a follow-up chunk (no cursor) can only
    /// set it, never clear it.
    pub fn apply(&mut self, done: &ChunkDone) -> GaveUp {
        if !done.settled.is_empty() {
            let settled: HashSet<&Vec<Option<String>>> = done.settled.iter().collect();
            self.followups.retain(|f| !settled.contains(&f.key));
        }
        let mut gave_up = GaveUp {
            count: done.gave_up,
            keys: done.gave_up_keys.clone(),
        };
        if !done.requeue.is_empty() {
            let mut at: HashMap<Vec<Option<String>>, usize> = self
                .followups
                .iter()
                .enumerate()
                .map(|(i, f)| (f.key.clone(), i))
                .collect();
            for f in &done.requeue {
                if let Some(&i) = at.get(&f.key) {
                    let kept = &mut self.followups[i];
                    kept.attempts = kept.attempts.max(f.attempts);
                } else if self.followups.len() < MAX_FOLLOWUPS {
                    at.insert(f.key.clone(), self.followups.len());
                    self.followups.push(f.clone());
                } else {
                    gave_up.count += 1;
                    gave_up.keys.push(f.key.clone());
                }
            }
        }
        if let Some(cursor) = &done.cursor {
            self.cursor = Some(cursor.clone());
            self.exhausted = done.last;
        } else {
            self.exhausted |= done.last;
        }
        self.rows += done.rows;
        self.chunks += 1;
        self.evicted += done.evicted;
        self.gave_up += gave_up.count;
        gave_up
    }
}

/// What [`BackfillStore::start`] records the first time: how the table is read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StartPlan {
    pub key_source: KeySource,
    /// The key columns; empty is stored as unset, which means "resolve them again at the next
    /// chunk".
    pub key_columns: Vec<String>,
    pub ranges: Vec<RangeSpec>,
}

/// [`Backfill::cursor`] of `ranges`: range 0's cursor while there is exactly one range.
pub fn single_range_cursor(ranges: &[RangeState]) -> Option<Vec<Option<String>>> {
    match ranges {
        [only] if only.spec.no == 0 => only.cursor.clone(),
        _ => None,
    }
}

/// A backfill to create, as handed to [`BackfillStore::create`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewBackfill {
    pub source_id: SourceId,
    pub namespace: String,
    pub table: String,
    /// A SQL boolean expression restricting the copied rows.
    pub filter: Option<String>,
    /// The pipelines that receive the rows; `None` is every pipeline of the source.
    pub pipelines: Option<Vec<String>>,
    /// The initial-snapshot key (`"source"` or `"pipeline:<id>"`) of a backfill created by
    /// [`BackfillStore::create_initial`]; `None` for an operator-requested one.
    pub initial: Option<String>,
    /// Key columns declared by the operator; `None` resolves them from the table.
    pub key: Option<Vec<String>>,
    /// How many ranges to read at once; `None` is the default.
    pub parallelism: Option<u32>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Backfill {
    /// `bf-<n>`, with `n` increasing per store.
    pub id: String,
    pub source_id: SourceId,
    pub namespace: String,
    pub table: String,
    pub filter: Option<String>,
    pub pipelines: Option<Vec<String>>,
    pub initial: Option<String>,
    pub state: BackfillState,
    /// The last emitted key, output text per key column; `None` before the first chunk. Range 0's
    /// cursor while there is exactly one range, else `None` (see [`Backfill::ranges`]).
    pub cursor: Option<Vec<Option<String>>>,
    /// The operator-declared key columns the backfill was created with.
    pub key: Option<Vec<String>>,
    pub parallelism: Option<u32>,
    /// Set by [`BackfillStore::start`] when it records the plan.
    pub key_source: Option<KeySource>,
    /// The resolved key columns; `None` until resolved (resolve at the next chunk).
    pub key_columns: Option<Vec<String>>,
    /// In range order; empty until the plan is recorded.
    pub ranges: Vec<RangeState>,
    /// Keys given up on, over all ranges.
    pub gave_up: u64,
    /// The most recent given-up keys, oldest first, at most [`MAX_GAVE_UP_KEYS`] (`gave_up` is the
    /// total count).
    pub gave_up_keys: Vec<Vec<Option<String>>>,
    pub rows: u64,
    pub chunks: u64,
    pub evicted: u64,
    pub estimated_rows: Option<u64>,
    /// Why it failed; while Pending or Running, the last retried failure since the last durable
    /// chunk (see [`BackfillStore::note_error`]).
    pub error: Option<String>,
    pub created_at: i64,
    pub updated_at: i64,
    pub finished_at: Option<i64>,
}

/// One durable chunk of a range: the new cursor, the follow-up changes and the counts to add.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChunkDone {
    /// The new cursor of the range; `None` for a follow-up chunk, which leaves it alone.
    pub cursor: Option<Vec<Option<String>>>,
    pub rows: u64,
    pub evicted: u64,
    /// The chunk was the range's last: it is exhausted.
    pub last: bool,
    /// Keys to read again; see [`RangeState::apply`].
    pub requeue: Vec<FollowUp>,
    /// Keys no longer to read again.
    pub settled: Vec<Vec<Option<String>>>,
    /// Keys the reader gave up on in this chunk.
    pub gave_up: u64,
    /// The keys behind `gave_up` (the store adds the keys it drops over [`MAX_FOLLOWUPS`] itself).
    pub gave_up_keys: Vec<Vec<Option<String>>>,
}

/// How a source's backfill reads are throttled.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ThrottleMode {
    /// Reads run at the source's `max_connections`.
    Running,
    /// Fewer reads run at once than `max_connections`.
    Throttled,
    /// No new read starts.
    Paused,
}

impl ThrottleMode {
    /// The text a store records (the serde name).
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Running => "running",
            Self::Throttled => "throttled",
            Self::Paused => "paused",
        }
    }

    /// The inverse of [`ThrottleMode::as_str`].
    pub fn parse(text: &str) -> Option<Self> {
        match text {
            "running" => Some(Self::Running),
            "throttled" => Some(Self::Throttled),
            "paused" => Some(Self::Paused),
            _ => None,
        }
    }
}

/// The throttle of one source's backfill reads, as the reader leader last recorded it
/// ([`BackfillStore::record_throttle`]).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThrottleView {
    pub state: ThrottleMode,
    /// The signals that throttled or paused the reads (e.g. `slot_lag`, `log_blocked`); empty
    /// while `Running`.
    pub reasons: Vec<String>,
    /// Chunk reads allowed at once now.
    pub limit: u32,
    /// The source's `max_connections`: the limit while `Running`.
    pub max: u32,
    /// When the state last changed (unix microseconds, the store's clock); ignored on write.
    pub updated_at: i64,
}

impl ThrottleView {
    /// Whether `self` and `other` differ in anything but `updated_at`.
    pub fn differs(&self, other: &ThrottleView) -> bool {
        (self.state, &self.reasons, self.limit, self.max)
            != (other.state, &other.reasons, other.limit, other.max)
    }
}

#[derive(Debug, thiserror::Error)]
pub enum BackfillError {
    #[error("backfill {0} not found")]
    NotFound(String),
    #[error("backfill {id} cannot go from {from:?} to {to:?}")]
    InvalidTransition {
        id: String,
        from: BackfillState,
        to: BackfillState,
    },
    /// A fenced write (distributed mode) was refused: `writer` has a newer epoch than `epoch` in
    /// `walle.writer_epochs`, so a newer reader leader owns the source. Nothing was changed. `id`
    /// is the source's for [`BackfillStore::record_throttle`].
    #[error("backfill {id}: writer {writer} at epoch {epoch} is fenced by a newer epoch")]
    Fenced {
        id: String,
        writer: String,
        epoch: u64,
    },
    /// [`BackfillStore::start`] with a plan of no ranges: nothing was changed.
    #[error("backfill {0}: a plan needs at least one range")]
    EmptyPlan(String),
    #[error("backfill store: {0}")]
    Backend(Box<dyn std::error::Error + Send + Sync>),
}

#[async_trait]
pub trait BackfillStore: Send + Sync {
    /// Create a Pending backfill with the next id (`bf-<n>`).
    async fn create(&self, new: NewBackfill) -> Result<Backfill, BackfillError>;

    /// Idempotent per (`source`, `initial` key): creates a Pending backfill for every `(namespace,
    /// table)` of `tables`, each with `initial` set, and records the marker, all in one
    /// transaction; or creates nothing, returning `[]`, when the marker already exists. Returns
    /// the created backfills in `tables` order.
    async fn create_initial(
        &self,
        source: &SourceId,
        initial: &str,
        pipelines: Option<Vec<String>>,
        tables: Vec<(String, String)>,
    ) -> Result<Vec<Backfill>, BackfillError>;

    async fn get(&self, id: &str) -> Result<Option<Backfill>, BackfillError>;

    /// Backfills of `source` (all sources when `None`) in one of `states` (any state when empty),
    /// in id order.
    async fn list(
        &self,
        source: Option<&SourceId>,
        states: &[BackfillState],
    ) -> Result<Vec<Backfill>, BackfillError>;

    /// Pending → Running, setting `estimated_rows`; a Running backfill stays Running (a `Some`
    /// estimate replaces the stored one). `Err(InvalidTransition)` from a terminal state.
    ///
    /// Records `plan` when the backfill has no ranges yet; otherwise the existing ranges (a
    /// resume, or another leader's plan) win and are returned, and `plan` is ignored: the first
    /// writer's plan wins. The key source and key columns are recorded only with the
    /// ranges. A plan with no ranges is refused with `Err(EmptyPlan)`, changing nothing, so the
    /// first plan recorded always has a range.
    ///
    /// Fenced (module docs). It locks the backfill before it reads the ranges it returns.
    async fn start(
        &self,
        id: &str,
        estimated_rows: Option<u64>,
        plan: StartPlan,
        fence: Option<&WriterLease>,
    ) -> Result<Backfill, BackfillError>;

    /// Only while Running, in one transaction: applies `done` to range `range` (see
    /// [`RangeState::apply`]), adds its counts to the backfill and clears `error`. The backfill
    /// becomes Completed when every range is settled. `Err(InvalidTransition)` otherwise, leaving
    /// the backfill unchanged; `Err(NotFound)` for a range the plan does not have. Fenced (module
    /// docs).
    async fn chunk_done(
        &self,
        id: &str,
        range: u32,
        done: ChunkDone,
        fence: Option<&WriterLease>,
    ) -> Result<Backfill, BackfillError>;

    /// Only while Pending | Running: records the key a chunk resolved (`key_source`,
    /// `key_columns`) when the backfill's key columns are unset (a backfill planned before key
    /// strategies existed) and `key_columns` is not empty; otherwise changes nothing. Returns the
    /// backfill. `Err(InvalidTransition)` (with `to` Running) from a terminal state. Fenced (module
    /// docs).
    async fn record_key(
        &self,
        id: &str,
        key_source: KeySource,
        key_columns: Vec<String>,
        fence: Option<&WriterLease>,
    ) -> Result<Backfill, BackfillError>;

    /// Only while Pending | Running: records `error` as the last failure the backfill retries,
    /// without changing its state; the next `chunk_done` clears it. `Err(InvalidTransition)`
    /// (with `to` Running) from a terminal state, leaving the backfill unchanged. Fenced (module
    /// docs).
    async fn note_error(
        &self,
        id: &str,
        error: &str,
        fence: Option<&WriterLease>,
    ) -> Result<Backfill, BackfillError>;

    /// Pending | Running → Failed, recording `error`. Fenced (module docs).
    async fn fail(
        &self,
        id: &str,
        error: &str,
        fence: Option<&WriterLease>,
    ) -> Result<Backfill, BackfillError>;

    /// Pending | Running → Cancelled.
    async fn cancel(&self, id: &str) -> Result<Backfill, BackfillError>;

    /// Records `view` as `source`'s throttle (one record per source), stamping `updated_at` with
    /// the store's clock; `view.updated_at` is ignored. A view equal to the recorded one in
    /// everything but `updated_at` changes nothing, so `updated_at` is when the state last
    /// changed. Fenced (module docs).
    async fn record_throttle(
        &self,
        source: &SourceId,
        view: &ThrottleView,
        fence: Option<&WriterLease>,
    ) -> Result<(), BackfillError>;

    /// `source`'s throttle as last recorded; `None` before its first record.
    async fn throttle(&self, source: &SourceId) -> Result<Option<ThrottleView>, BackfillError>;
}
