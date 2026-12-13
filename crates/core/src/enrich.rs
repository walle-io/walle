//! The enrichment contract: how the worker asks for rows of a database to attach to changes.
//!
//! An [`Enricher`] answers one lookup per batch and enrichment, never one per change. The rows it
//! returns live only as long as the batch they were fetched for.

use std::collections::{BTreeMap, HashMap};
use std::fmt;

use async_trait::async_trait;

/// What one change was enriched with: enrichment name to the matched row as a JSON object, or
/// `None` (JSON `null`) when no row matched or the join value was null.
pub type Enriched = BTreeMap<String, Option<serde_json::Value>>;

/// Looks up rows for the enrichments of a pipeline.
#[async_trait]
pub trait Enricher: Send + Sync {
    /// Runs the enrichment `name`'s query for `keys`, the distinct join values of a batch in
    /// their canonical text. Returns the matched rows keyed by the key column's text; when
    /// several rows share a key, the first in result order.
    async fn lookup(
        &self,
        name: &str,
        keys: &[String],
    ) -> Result<HashMap<String, serde_json::Value>, EnrichError>;
}

/// Why a lookup failed; the `kind` label of `walle.enrich.errors`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum EnrichErrorKind {
    /// The query ran past its timeout.
    Timeout,
    /// The query failed (including an attempt to write).
    Query,
    /// No connection could be made or kept.
    Connect,
}

impl EnrichErrorKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Timeout => "timeout",
            Self::Query => "query",
            Self::Connect => "connect",
        }
    }
}

/// A failed lookup.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{}: {message}", kind.as_str())]
pub struct EnrichError {
    pub kind: EnrichErrorKind,
    pub message: String,
}

impl fmt::Display for EnrichErrorKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn error_kind_names() {
        assert_eq!(EnrichErrorKind::Timeout.as_str(), "timeout");
        assert_eq!(EnrichErrorKind::Query.as_str(), "query");
        assert_eq!(EnrichErrorKind::Connect.as_str(), "connect");
        let e = EnrichError {
            kind: EnrichErrorKind::Query,
            message: "boom".into(),
        };
        assert_eq!(e.to_string(), "query: boom");
    }
}
