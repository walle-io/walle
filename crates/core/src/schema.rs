//! Table schema history: every distinct column set a source has shown, versioned per table.
//!
//! Versions are per `(source_id, namespace, table)`, start at 1 and are assigned on first sight of
//! a distinct column list. Version `0` on a [`Change`](crate::Change) means "unknown".

use std::sync::Arc;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};

use crate::{Position, SourceId};

/// One column of a table schema.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Column {
    pub name: String,
    /// Source type name, e.g. "int4", "text", "timestamptz", "_int4".
    pub type_name: String,
    pub nullable: bool,
    /// Member of the change's `key` (in key order: `key_ordinal` 1, 2, ...).
    pub key_ordinal: Option<u16>,
    /// Reader-specific facts the reader needs back (PG: {"attnum","type_oid","typmod"}).
    pub source: serde_json::Value,
}

/// A schema to register, as handed to [`SchemaRegistry::register`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewSchema {
    pub source_id: SourceId,
    pub namespace: String,
    pub table: String,
    pub columns: Vec<Column>,
    /// The first change of this sighting: the stream showed this column set from here on.
    pub first_position: Position,
}

/// A registered schema version.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TableSchema {
    pub source_id: SourceId,
    pub namespace: String,
    pub table: String,
    pub version: u32,
    pub columns: Vec<Column>,
    /// The first change seen with it.
    pub first_position: Position,
    /// The greatest position it was registered at: where the stream last switched to it (equal
    /// to `first_position` until it is sighted again, e.g. after a schema change and its revert).
    pub last_position: Position,
}

/// Fingerprint of a column list: blake3 of its JSON encoding (struct fields in declaration order,
/// so the encoding is stable). Column order is part of the schema.
pub fn fingerprint(columns: &[Column]) -> [u8; 32] {
    let json = serde_json::to_vec(columns).expect("columns serialize to JSON");
    *blake3::hash(&json).as_bytes()
}

#[derive(Debug, thiserror::Error)]
pub enum SchemaError {
    #[error(transparent)]
    Backend(Box<dyn std::error::Error + Send + Sync>),
}

/// The outcome of [`SchemaRegistry::register`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Registered {
    pub version: u32,
    /// A new version was recorded, or a forgotten one was revived; `false` when the column list
    /// was already in the history.
    pub created: bool,
}

#[async_trait]
pub trait SchemaRegistry: Send + Sync {
    /// Idempotent on (source, namespace, table, columns): the same column list returns the same
    /// version (`first_position` of the first registration is kept, `last_position` moves to this
    /// registration's position when that is greater). A new list gets max+1, with both positions
    /// at this registration's. Registering a [forgotten](Self::forget) list returns its version,
    /// back in the history with both positions at this registration's. `created` tells a repeat
    /// from a new or revived version.
    async fn register(&self, schema: NewSchema) -> Result<Registered, SchemaError>;

    async fn get(
        &self,
        source: &SourceId,
        namespace: &str,
        table: &str,
        version: u32,
    ) -> Result<Option<Arc<TableSchema>>, SchemaError>;

    /// Every version not [forgotten](Self::forget) of every table of `source`, ordered by
    /// (namespace, table, version).
    async fn history(&self, source: &SourceId) -> Result<Vec<TableSchema>, SchemaError>;

    /// Drop every version of one table from the [history](Self::history); returns how many were
    /// dropped. Forgotten versions still resolve through [`get`](Self::get) (changes already in
    /// the log carry them) and their numbers are never reused.
    async fn forget(
        &self,
        source: &SourceId,
        namespace: &str,
        table: &str,
    ) -> Result<u64, SchemaError>;
}

#[cfg(test)]
mod tests {
    use super::*;

    fn col(name: &str) -> Column {
        Column {
            name: name.into(),
            type_name: "int4".into(),
            nullable: false,
            key_ordinal: None,
            source: serde_json::json!({"attnum": 1}),
        }
    }

    #[test]
    fn fingerprint_depends_on_columns_and_order() {
        let ab = [col("a"), col("b")];
        let ba = [col("b"), col("a")];
        assert_eq!(fingerprint(&ab), fingerprint(&ab.clone()));
        assert_ne!(fingerprint(&ab), fingerprint(&ba));
        assert_ne!(fingerprint(&ab), fingerprint(&ab[..1]));
    }
}
