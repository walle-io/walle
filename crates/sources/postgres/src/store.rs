//! etl's store for walle: table state and replication progress in the system DB (Postgres or
//! SQLite, see [`crate::state_store`]), table schemas in memory.
//!
//! walle seeds every table schema on every start (see [`crate::seed`]), and nothing else writes
//! one (no table sync, no DDL event trigger), so the schemas need no persistence. Keeping them in
//! memory also lets a seeded union schema hold a renamed column's old and new names at one
//! `attnum`, which etl's Postgres schema table refuses (unique per ordinal position).

use std::{collections::BTreeMap, sync::Arc};

use etl::{
    destination::DestinationTableMetadata,
    error::EtlResult,
    schema::{PgLsn, SnapshotId, TableId, TableSchema},
    store::{
        CachedStore, MemoryStore, SchemaStore, StateStore, TableState, TableStateLifecycleStore,
        TableStateOperation, TableStates, WorkerType,
    },
};

/// `state` for everything but table schemas, which live in memory for the pipeline's lifetime.
#[derive(Debug, Clone)]
pub(crate) struct SeededStore<S> {
    state: S,
    schemas: MemoryStore,
}

impl<S> SeededStore<S> {
    pub(crate) fn new(state: S) -> Self {
        Self {
            state,
            schemas: MemoryStore::new(),
        }
    }
}

impl<S: CachedStore + Send + Sync> CachedStore for SeededStore<S> {
    async fn load_cache(&self) -> EtlResult<()> {
        self.state.load_cache().await
    }
}

impl<S: CachedStore + Send + Sync> SchemaStore for SeededStore<S> {
    async fn get_table_schema(
        &self,
        table_id: &TableId,
        snapshot_id: SnapshotId,
    ) -> EtlResult<Option<Arc<TableSchema>>> {
        self.schemas.get_table_schema(table_id, snapshot_id).await
    }

    async fn get_table_schemas(&self) -> EtlResult<Vec<Arc<TableSchema>>> {
        self.schemas.get_table_schemas().await
    }

    async fn store_table_schema(&self, table_schema: TableSchema) -> EtlResult<Arc<TableSchema>> {
        self.schemas.store_table_schema(table_schema).await
    }

    async fn prune_table_schemas(
        &self,
        retention_snapshot_ids: BTreeMap<TableId, SnapshotId>,
    ) -> EtlResult<u64> {
        self.schemas
            .prune_table_schemas(retention_snapshot_ids)
            .await
    }
}

impl<S: StateStore + Send + Sync> StateStore for SeededStore<S> {
    async fn get_table_state(&self, table_id: TableId) -> EtlResult<Option<TableState>> {
        self.state.get_table_state(table_id).await
    }

    async fn get_table_states(&self) -> EtlResult<TableStates> {
        self.state.get_table_states().await
    }

    async fn update_table_states(&self, updates: Vec<(TableId, TableState)>) -> EtlResult<()> {
        self.state.update_table_states(updates).await
    }

    async fn rollback_table_state(&self, table_id: TableId) -> EtlResult<TableState> {
        self.state.rollback_table_state(table_id).await
    }

    async fn get_replication_checkpoint(
        &self,
        worker_type: WorkerType,
    ) -> EtlResult<Option<PgLsn>> {
        self.state.get_replication_checkpoint(worker_type).await
    }

    async fn upsert_replication_checkpoint(
        &self,
        worker_type: WorkerType,
        checkpoint_lsn: PgLsn,
    ) -> EtlResult<PgLsn> {
        self.state
            .upsert_replication_checkpoint(worker_type, checkpoint_lsn)
            .await
    }

    async fn delete_replication_checkpoint(&self, worker_type: WorkerType) -> EtlResult<()> {
        self.state.delete_replication_checkpoint(worker_type).await
    }

    async fn get_destination_table_metadata(
        &self,
        table_id: TableId,
    ) -> EtlResult<Option<DestinationTableMetadata>> {
        self.state.get_destination_table_metadata(table_id).await
    }

    async fn store_destination_table_metadata(
        &self,
        table_id: TableId,
        metadata: DestinationTableMetadata,
    ) -> EtlResult<()> {
        self.state
            .store_destination_table_metadata(table_id, metadata)
            .await
    }
}

/// Lifecycle operations (resync, delete, prepare for copy) go to the state store only; the
/// in-memory schemas are not touched. That is sound only because table sync never runs for
/// walle's tables (no copy, every table seeded `Ready`), so nothing expects those operations to
/// drop or replace a schema.
impl<S: TableStateLifecycleStore + Send + Sync> TableStateLifecycleStore for SeededStore<S> {
    async fn apply_table_state_operation(&self, operation: TableStateOperation) -> EtlResult<()> {
        self.state.apply_table_state_operation(operation).await
    }
}

#[cfg(test)]
mod tests {
    use etl::schema::{ColumnSchema, TableName, Type};

    use super::*;

    #[tokio::test]
    async fn holds_two_names_at_one_ordinal_and_keeps_state_in_the_inner_store() {
        let inner = MemoryStore::new();
        let store = SeededStore::new(inner.clone());
        let schema = TableSchema::new(
            TableId::new(1),
            TableName::new("public".into(), "t".into()),
            vec![
                ColumnSchema::new("b".into(), Type::TEXT, -1, 3, true),
                ColumnSchema::new("c".into(), Type::TEXT, -1, 3, true),
            ],
        );
        store
            .store_table_schema(schema.clone())
            .await
            .expect("store");
        let got = store
            .get_table_schema(&TableId::new(1), SnapshotId::initial())
            .await
            .expect("get")
            .expect("schema");
        assert_eq!(*got, schema);
        assert!(inner.get_table_schemas().await.expect("inner").is_empty());

        store
            .update_table_state(TableId::new(1), TableState::Ready)
            .await
            .expect("state");
        assert!(matches!(
            inner.get_table_state(TableId::new(1)).await.expect("inner"),
            Some(TableState::Ready)
        ));
    }
}
