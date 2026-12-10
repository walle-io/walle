//! Where etl's state lives: [`StateStoreConfig`] picks the backend, and [`WalleStore`] puts
//! either one behind one type, so the pipeline's store is `SeededStore<WalleStore>` with no
//! generic parameter leaking out of the source.

use etl::{
    destination::DestinationTableMetadata,
    error::EtlResult,
    schema::{PgLsn, TableId},
    store::{
        CachedStore, PostgresStore, StateStore, TableState, TableStateLifecycleStore,
        TableStateOperation, TableStates, WorkerType,
    },
};
use walle_log_sqlite::SqliteDb;

use crate::sqlite_store::SqliteStateStore;

/// The system DB that holds etl's state store (table states, replication checkpoints,
/// destination metadata) for the source's pipeline.
#[derive(Debug, Clone)]
pub enum StateStoreConfig {
    /// A Postgres system DB, by `postgres://` URL: etl's own `PostgresStore` (schema `etl`).
    Postgres(String),
    /// The SQLite system DB of single-container mode (open and migrated): walle's
    /// `etl_*` tables in that file.
    Sqlite(SqliteDb),
}

/// etl's state store on either backend; every etl trait method goes to the one inside.
#[derive(Debug, Clone)]
pub(crate) enum WalleStore {
    Postgres(PostgresStore),
    Sqlite(SqliteStateStore),
}

impl CachedStore for WalleStore {
    async fn load_cache(&self) -> EtlResult<()> {
        match self {
            WalleStore::Postgres(store) => store.load_cache().await,
            WalleStore::Sqlite(store) => store.load_cache().await,
        }
    }
}

impl StateStore for WalleStore {
    async fn get_table_state(&self, table_id: TableId) -> EtlResult<Option<TableState>> {
        match self {
            WalleStore::Postgres(store) => store.get_table_state(table_id).await,
            WalleStore::Sqlite(store) => store.get_table_state(table_id).await,
        }
    }

    async fn get_table_states(&self) -> EtlResult<TableStates> {
        match self {
            WalleStore::Postgres(store) => store.get_table_states().await,
            WalleStore::Sqlite(store) => store.get_table_states().await,
        }
    }

    async fn update_table_states(&self, updates: Vec<(TableId, TableState)>) -> EtlResult<()> {
        match self {
            WalleStore::Postgres(store) => store.update_table_states(updates).await,
            WalleStore::Sqlite(store) => store.update_table_states(updates).await,
        }
    }

    async fn update_table_state(&self, table_id: TableId, state: TableState) -> EtlResult<()> {
        match self {
            WalleStore::Postgres(store) => store.update_table_state(table_id, state).await,
            WalleStore::Sqlite(store) => store.update_table_state(table_id, state).await,
        }
    }

    async fn rollback_table_state(&self, table_id: TableId) -> EtlResult<TableState> {
        match self {
            WalleStore::Postgres(store) => store.rollback_table_state(table_id).await,
            WalleStore::Sqlite(store) => store.rollback_table_state(table_id).await,
        }
    }

    async fn get_replication_checkpoint(
        &self,
        worker_type: WorkerType,
    ) -> EtlResult<Option<PgLsn>> {
        match self {
            WalleStore::Postgres(store) => store.get_replication_checkpoint(worker_type).await,
            WalleStore::Sqlite(store) => store.get_replication_checkpoint(worker_type).await,
        }
    }

    async fn upsert_replication_checkpoint(
        &self,
        worker_type: WorkerType,
        checkpoint_lsn: PgLsn,
    ) -> EtlResult<PgLsn> {
        match self {
            WalleStore::Postgres(store) => {
                store
                    .upsert_replication_checkpoint(worker_type, checkpoint_lsn)
                    .await
            }
            WalleStore::Sqlite(store) => {
                store
                    .upsert_replication_checkpoint(worker_type, checkpoint_lsn)
                    .await
            }
        }
    }

    async fn delete_replication_checkpoint(&self, worker_type: WorkerType) -> EtlResult<()> {
        match self {
            WalleStore::Postgres(store) => store.delete_replication_checkpoint(worker_type).await,
            WalleStore::Sqlite(store) => store.delete_replication_checkpoint(worker_type).await,
        }
    }

    async fn get_destination_table_metadata(
        &self,
        table_id: TableId,
    ) -> EtlResult<Option<DestinationTableMetadata>> {
        match self {
            WalleStore::Postgres(store) => store.get_destination_table_metadata(table_id).await,
            WalleStore::Sqlite(store) => store.get_destination_table_metadata(table_id).await,
        }
    }

    async fn store_destination_table_metadata(
        &self,
        table_id: TableId,
        metadata: DestinationTableMetadata,
    ) -> EtlResult<()> {
        match self {
            WalleStore::Postgres(store) => {
                store
                    .store_destination_table_metadata(table_id, metadata)
                    .await
            }
            WalleStore::Sqlite(store) => {
                store
                    .store_destination_table_metadata(table_id, metadata)
                    .await
            }
        }
    }
}

impl TableStateLifecycleStore for WalleStore {
    async fn apply_table_state_operation(&self, operation: TableStateOperation) -> EtlResult<()> {
        match self {
            WalleStore::Postgres(store) => store.apply_table_state_operation(operation).await,
            WalleStore::Sqlite(store) => store.apply_table_state_operation(operation).await,
        }
    }

    async fn prepare_table_state_for_copy(&self, table_id: TableId) -> EtlResult<()> {
        match self {
            WalleStore::Postgres(store) => store.prepare_table_state_for_copy(table_id).await,
            WalleStore::Sqlite(store) => store.prepare_table_state_for_copy(table_id).await,
        }
    }

    async fn reset_table_states_for_resync(&self) -> EtlResult<()> {
        match self {
            WalleStore::Postgres(store) => store.reset_table_states_for_resync().await,
            WalleStore::Sqlite(store) => store.reset_table_states_for_resync().await,
        }
    }

    async fn delete_table_state(&self, table_id: TableId) -> EtlResult<()> {
        match self {
            WalleStore::Postgres(store) => store.delete_table_state(table_id).await,
            WalleStore::Sqlite(store) => store.delete_table_state(table_id).await,
        }
    }
}
