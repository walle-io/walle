//! The durable state of backfills: one record per (source, table) snapshot copy, its resume
//! cursor, progress counters and lifecycle.
//!
//! **State machine.** `Pending → Running → Completed`; `Pending | Running → Cancelled | Failed`.
//! Completed, Cancelled and Failed are terminal: no call changes a backfill that reached one, so a
//! `cancel` always wins over a later `chunk_done`.
//!
//! **Time.** Every timestamp is `i64` unix microseconds, read by the store when the call is made.
//!
//! **Cursor.** The last emitted key as output text, one entry per key column (`None` for NULL).
//! It moves only through [`BackfillStore::chunk_done`], and only while the backfill is Running.
//!
//! **Error.** The reason a Failed backfill failed; while Pending or Running, the last transient
//! failure recorded by [`BackfillStore::note_error`] since the last durable chunk.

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
    /// The last emitted key, output text per key column; `None` before the first chunk.
    pub cursor: Option<Vec<Option<String>>>,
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

/// One durable chunk: the new cursor and the counts to add.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChunkDone {
    pub cursor: Vec<Option<String>>,
    pub rows: u64,
    pub evicted: u64,
    /// The chunk was the table's last: the backfill becomes Completed.
    pub last: bool,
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
    /// `walle.writer_epochs`, so a newer reader leader owns the source. Nothing was changed.
    #[error("backfill {id}: writer {writer} at epoch {epoch} is fenced by a newer epoch")]
    Fenced {
        id: String,
        writer: String,
        epoch: u64,
    },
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
    async fn start(&self, id: &str, estimated_rows: Option<u64>)
    -> Result<Backfill, BackfillError>;

    /// Only while Running: sets the cursor, adds the counts, bumps `chunks` and clears `error`;
    /// `last` completes the backfill. `Err(InvalidTransition)` otherwise, leaving the backfill
    /// unchanged.
    async fn chunk_done(&self, id: &str, done: ChunkDone) -> Result<Backfill, BackfillError>;

    /// Only while Pending | Running: records `error` as the last failure the backfill retries,
    /// without changing its state; the next `chunk_done` clears it. `Err(InvalidTransition)`
    /// (with `to` Running) from a terminal state, leaving the backfill unchanged.
    async fn note_error(&self, id: &str, error: &str) -> Result<Backfill, BackfillError>;

    /// Pending | Running → Failed, recording `error`.
    ///
    /// With `fence` (a distributed-mode reader leader: `backfill:<source>` at its epoch), only
    /// while the writer's recorded epoch (`walle.writer_epochs`, 0 if absent) is at most
    /// `fence.epoch`, in the same statement: otherwise `Err(Fenced)`, leaving the backfill
    /// unchanged. `None` (single mode, operators) is unconditional.
    async fn fail(
        &self,
        id: &str,
        error: &str,
        fence: Option<&WriterLease>,
    ) -> Result<Backfill, BackfillError>;

    /// Pending | Running → Cancelled.
    async fn cancel(&self, id: &str) -> Result<Backfill, BackfillError>;
}
