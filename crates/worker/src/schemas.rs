//! Resolves each change's table schema from the schema registry before delivery.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, PoisonError};

use walle_core::schema::{Column, SchemaError, SchemaRegistry, TableSchema};
use walle_core::{Change, SourceId};

/// `(source, namespace, table, version)`.
type Key = (SourceId, String, String, u32);

/// Per-worker cache over a [`SchemaRegistry`], shared by the worker's partition tasks.
///
/// A registered version never changes, so it is cached forever. A version the registry does not
/// know (`0`, or a change written before schemas were recorded) gets a synthesized schema with
/// positional column names `"1"`, `"2"`, ...; it is never cached and logged once per
/// `(source, namespace, table, version)`.
pub struct SchemaCache {
    registry: Arc<dyn SchemaRegistry>,
    known: Mutex<HashMap<Key, Arc<TableSchema>>>,
    warned: Mutex<HashSet<Key>>,
}

impl SchemaCache {
    pub fn new(registry: Arc<dyn SchemaRegistry>) -> Self {
        Self {
            registry,
            known: Mutex::default(),
            warned: Mutex::default(),
        }
    }

    /// Set `schema` on every change. A registry `Backend` error is returned as is (the caller
    /// retries); changes already resolved keep their schema.
    pub async fn resolve(&self, changes: &mut [Change]) -> Result<(), SchemaError> {
        for change in changes {
            change.schema = Some(self.schema_for(change).await?);
        }
        Ok(())
    }

    async fn schema_for(&self, change: &Change) -> Result<Arc<TableSchema>, SchemaError> {
        let key: Key = (
            change.source_id.clone(),
            change.namespace.clone(),
            change.table.clone(),
            change.schema_version,
        );
        if let Some(schema) = self.cached(&key) {
            return Ok(schema);
        }
        if change.schema_version != 0 {
            let found = self
                .registry
                .get(
                    &change.source_id,
                    &change.namespace,
                    &change.table,
                    change.schema_version,
                )
                .await?;
            if let Some(schema) = found {
                self.known
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .insert(key, Arc::clone(&schema));
                return Ok(schema);
            }
        }
        if self
            .warned
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(key)
        {
            tracing::warn!(
                source = %change.source_id,
                namespace = %change.namespace,
                table = %change.table,
                schema_version = change.schema_version,
                "unknown schema version, using positional column names"
            );
        }
        Ok(Arc::new(positional(change)))
    }

    fn cached(&self, key: &Key) -> Option<Arc<TableSchema>> {
        self.known
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(key)
            .cloned()
    }
}

/// A schema with columns named `"1"`, `"2"`, ... as wide as the change's widest row.
fn positional(change: &Change) -> TableSchema {
    let width = [change.before.as_ref(), change.after.as_ref()]
        .into_iter()
        .flatten()
        .map(|row| row.0.len())
        .max()
        .unwrap_or(0);
    TableSchema {
        source_id: change.source_id.clone(),
        namespace: change.namespace.clone(),
        table: change.table.clone(),
        version: change.schema_version,
        columns: (1..=width)
            .map(|n| Column {
                name: n.to_string(),
                type_name: "unknown".into(),
                nullable: true,
                key_ordinal: None,
                source: serde_json::Value::Null,
            })
            .collect(),
        first_position: change.position.clone(),
        last_position: change.position.clone(),
    }
}
