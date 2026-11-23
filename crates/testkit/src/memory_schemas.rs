use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use async_trait::async_trait;
use tokio::sync::Mutex;
use walle_core::SourceId;
use walle_core::schema::{
    NewSchema, Registered, SchemaError, SchemaRegistry, TableSchema, fingerprint,
};

/// (source, namespace, table, version).
type VersionKey = (SourceId, String, String, u32);

/// In-memory `SchemaRegistry` for tests. Not durable.
pub struct MemorySchemaRegistry {
    /// Keyed by (source, namespace, table, version), so iteration is in history order.
    versions: Mutex<BTreeMap<VersionKey, Arc<TableSchema>>>,
    /// Versions dropped from the history by `forget`.
    forgotten: Mutex<BTreeSet<VersionKey>>,
}

impl MemorySchemaRegistry {
    pub fn new() -> Self {
        Self {
            versions: Mutex::new(BTreeMap::new()),
            forgotten: Mutex::new(BTreeSet::new()),
        }
    }
}

impl Default for MemorySchemaRegistry {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl SchemaRegistry for MemorySchemaRegistry {
    async fn register(&self, schema: NewSchema) -> Result<Registered, SchemaError> {
        let mut versions = self.versions.lock().await;
        let lo = (
            schema.source_id.clone(),
            schema.namespace.clone(),
            schema.table.clone(),
            0,
        );
        let hi = (
            schema.source_id.clone(),
            schema.namespace.clone(),
            schema.table.clone(),
            u32::MAX,
        );
        let print = fingerprint(&schema.columns);
        let mut max = 0;
        let mut found = None;
        for (key, existing) in versions.range(lo..=hi) {
            if fingerprint(&existing.columns) == print {
                found = Some(key.clone());
                break;
            }
            max = max.max(existing.version);
        }
        if let Some(key) = found {
            let revive = self.forgotten.lock().await.remove(&key);
            let existing = &versions[&key];
            if revive {
                let revived = TableSchema {
                    first_position: schema.first_position.clone(),
                    last_position: schema.first_position,
                    ..(**existing).clone()
                };
                versions.insert(key.clone(), Arc::new(revived));
            } else if schema.first_position > existing.last_position {
                let sighted = TableSchema {
                    last_position: schema.first_position,
                    ..(**existing).clone()
                };
                versions.insert(key.clone(), Arc::new(sighted));
            }
            return Ok(Registered {
                version: key.3,
                created: revive,
            });
        }
        let version = max + 1;
        let key = (
            schema.source_id.clone(),
            schema.namespace.clone(),
            schema.table.clone(),
            version,
        );
        versions.insert(
            key,
            Arc::new(TableSchema {
                source_id: schema.source_id,
                namespace: schema.namespace,
                table: schema.table,
                version,
                columns: schema.columns,
                last_position: schema.first_position.clone(),
                first_position: schema.first_position,
            }),
        );
        Ok(Registered {
            version,
            created: true,
        })
    }

    async fn get(
        &self,
        source: &SourceId,
        namespace: &str,
        table: &str,
        version: u32,
    ) -> Result<Option<Arc<TableSchema>>, SchemaError> {
        let key = (
            source.clone(),
            namespace.to_owned(),
            table.to_owned(),
            version,
        );
        Ok(self.versions.lock().await.get(&key).cloned())
    }

    async fn history(&self, source: &SourceId) -> Result<Vec<TableSchema>, SchemaError> {
        let versions = self.versions.lock().await;
        let forgotten = self.forgotten.lock().await;
        Ok(versions
            .iter()
            .filter(|(key, v)| &v.source_id == source && !forgotten.contains(*key))
            .map(|(_, v)| (**v).clone())
            .collect())
    }

    async fn forget(
        &self,
        source: &SourceId,
        namespace: &str,
        table: &str,
    ) -> Result<u64, SchemaError> {
        let versions = self.versions.lock().await;
        let mut forgotten = self.forgotten.lock().await;
        let lo = (source.clone(), namespace.to_owned(), table.to_owned(), 0);
        let hi = (
            source.clone(),
            namespace.to_owned(),
            table.to_owned(),
            u32::MAX,
        );
        let mut count = 0;
        for key in versions.range(lo..=hi).map(|(k, _)| k) {
            if forgotten.insert(key.clone()) {
                count += 1;
            }
        }
        Ok(count)
    }
}
