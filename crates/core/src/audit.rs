//! The audit log of management API mutations (D12).
//!
//! **Two phases.** [`AuditStore::begin`] stores a `Started` event before the mutation runs, and
//! [`AuditStore::finish`] records its outcome (`Ok` or `Error`, with the HTTP status). A crash
//! between the two leaves `Started`, which reads as "outcome unknown". A refused mutation is one
//! `Denied` event ([`AuditStore::record_denied`]).
//!
//! **Time.** Every time value is `i64` unix microseconds. The store stamps `at` when an event is
//! stored and `finished_at` when it is finished.
//!
//! **Params.** The request parameters with payloads removed (ids, flags, a backfill's filter
//! text). Callers never put row data into them.

use std::fmt;
use std::net::IpAddr;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};

/// What an event says about its mutation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AuditResult {
    /// Stored before the mutation ran; not finished yet, or the process stopped in between.
    Started,
    Ok,
    Error,
    /// Refused by the authorizer; the mutation never ran.
    Denied,
}

impl AuditResult {
    /// The snake_case name, as stored.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Started => "started",
            Self::Ok => "ok",
            Self::Error => "error",
            Self::Denied => "denied",
        }
    }

    /// The inverse of [`AuditResult::as_str`].
    pub fn parse(text: &str) -> Option<Self> {
        match text {
            "started" => Some(Self::Started),
            "ok" => Some(Self::Ok),
            "error" => Some(Self::Error),
            "denied" => Some(Self::Denied),
            _ => None,
        }
    }
}

impl fmt::Display for AuditResult {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// An event to store, as handed to [`AuditStore::begin`] and [`AuditStore::record_denied`].
#[derive(Debug, Clone, PartialEq)]
pub struct NewAuditEvent {
    /// The principal's subject.
    pub actor: String,
    /// How the principal authenticated: `anonymous`, `token` or `proxy`.
    pub actor_kind: String,
    /// The action's snake_case name.
    pub action: String,
    /// What the action applies to: `global`, `source:<id>`, `pipeline:<id>` or `backfill:<id>`.
    pub resource: String,
    pub request_id: String,
    /// The direct TCP peer.
    pub source_addr: IpAddr,
    /// The request parameters without payloads.
    pub params: serde_json::Value,
}

/// A stored event.
#[derive(Debug, Clone, PartialEq)]
pub struct AuditEvent {
    /// Increases with every stored event.
    pub id: i64,
    /// When the event was stored.
    pub at: i64,
    /// When it was finished; `None` while `Started`, and for `Denied`.
    pub finished_at: Option<i64>,
    pub actor: String,
    pub actor_kind: String,
    pub action: String,
    pub resource: String,
    pub request_id: String,
    pub source_addr: IpAddr,
    pub params: serde_json::Value,
    pub result: AuditResult,
    /// The HTTP status of the response; `None` while `Started`.
    pub status: Option<u16>,
    pub detail: Option<String>,
}

/// Selects events for [`AuditStore::list`]: newest first, `None` fields match everything.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuditFilter {
    /// Only events with an id below this one (a cursor: the last id of the previous page).
    pub after: Option<i64>,
    pub limit: usize,
    pub actor: Option<String>,
    pub action: Option<String>,
}

#[derive(Debug, thiserror::Error)]
pub enum AuditError {
    #[error("audit event {0} not found, or already finished")]
    NotFound(i64),
    #[error("audit store: {0}")]
    Backend(Box<dyn std::error::Error + Send + Sync>),
}

#[async_trait]
pub trait AuditStore: Send + Sync {
    /// Stores `e` as `Started` and returns its id.
    async fn begin(&self, e: NewAuditEvent) -> Result<i64, AuditError>;

    /// Records the outcome of the `Started` event `id` (`result` is `Ok` or `Error`) and stamps
    /// `finished_at`. `Err(NotFound)` when there is no `Started` event `id`.
    async fn finish(
        &self,
        id: i64,
        result: AuditResult,
        status: u16,
        detail: Option<&str>,
    ) -> Result<(), AuditError>;

    /// Stores `e` as one `Denied` event with status 403 and `detail`, and returns its id.
    async fn record_denied(&self, e: NewAuditEvent, detail: &str) -> Result<i64, AuditError>;

    /// Events matching `f`, newest (highest id) first, at most `f.limit`.
    async fn list(&self, f: AuditFilter) -> Result<Vec<AuditEvent>, AuditError>;

    /// Deletes every event stored before `before` (`at < before`); returns how many.
    async fn prune(&self, before: i64) -> Result<u64, AuditError>;
}
