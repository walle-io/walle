//! etl's state store on SQLite (S8): table states, replication checkpoints and destination
//! metadata in walle's own tables of the system DB file (`etl_table_state`,
//! `etl_replication_checkpoint`, `etl_destination_metadata`, migration `0007_sessions_etl.sql`
//! of `walle-log-sqlite`), keyed by etl pipeline id, with the semantics of etl's `PostgresStore`
//! at the pinned rev. Table schemas are not stored: [`crate::store::SeededStore`] keeps them in
//! memory.
//!
//! **Table states** keep etl's history chain: every update inserts a row and marks the one it
//! replaces not current, and `rollback_table_state` deletes the current row and makes the one it
//! replaced current again (an error, changing nothing, when there is none). A state is stored as
//! the serde_json encoding of etl's own `TableState`, written through
//! `TableState::to_storage_format`, so the in-memory-only states (`SyncWait`, `Catchup`) are
//! refused as etl's Postgres store refuses them.
//!
//! **Checkpoints** are monotonic: an upsert keeps the larger LSN, compared as `u64` in Rust (the
//! column holds the LSN's bits).
//!
//! **Lifecycle operations** do what etl's Postgres store does to these three tables:
//! `PrepareForCopy` deletes the table's destination metadata and table-sync checkpoint;
//! `ResetForResync` pushes `Init` for every table and deletes the apply checkpoint (table-sync
//! checkpoints and metadata stay, as in etl); `Delete` removes the table's state history,
//! table-sync checkpoint and metadata.
//!
//! **Caching and writes.** As in etl's Postgres store, one mutex orders the cache and every
//! mutation, reads are served from the cache, and a mutation marks the cache unusable before its
//! first await and usable again only after its commit, so a cancelled or failed mutation makes the
//! next access reload everything. Every write is one `BEGIN IMMEDIATE` transaction on the
//! database's single writer connection.
//!
//! **Why a reload sees every write.** A cancelled mutation can leave its COMMIT running after the
//! mutex is released: sqlx's SQLite worker keeps executing commands already sent to it when the
//! future that sent them is dropped. etl's Postgres store orders its reload after such a commit
//! with a pipeline-scoped transaction advisory lock. Here the order comes from the writer instead:
//! every load (the first one included) reads on the writer connection, the only one
//! ([`walle_log_sqlite::WRITER_CONNECTIONS`], enforced there), which runs its commands one at a
//! time in the order they were sent. The reload's `BEGIN IMMEDIATE` is queued behind the cancelled
//! transaction's COMMIT (and the ROLLBACK its drop queues), so the reload reads what the commit
//! wrote. `BEGIN IMMEDIATE` also takes the WAL write lock, so it waits for any transaction still
//! holding that lock to finish; it must never be weakened to a plain (deferred) `BEGIN`, whose
//! snapshot is taken at its first read without that wait. A reader-pool snapshot taken while
//! that COMMIT was still queued would miss it, and the stale cache would then serve reads until
//! the next mutation.

use std::collections::{BTreeMap, HashMap};
use std::str::FromStr;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use etl::{
    destination::{DestinationTableMetadata, DestinationTableSchema},
    error::{ErrorKind, EtlError, EtlResult, Retryability},
    etl_error,
    schema::{PgLsn, ReplicationMask, SnapshotId, TableId},
    store::{
        CachedStore, StateStore, TableState, TableStateLifecycleStore, TableStateOperation,
        TableStates, WorkerType,
    },
};
use sqlx::{Sqlite, SqliteConnection, Transaction};
use tokio::sync::{Mutex, MutexGuard};
use walle_log_sqlite::SqliteDb;

/// Every write transaction (the system DB's rule: one writer, `BEGIN IMMEDIATE`).
const BEGIN: &str = "BEGIN IMMEDIATE";

/// `etl_replication_checkpoint.worker` of the apply worker, whose `table_id` is 0.
const APPLY: &str = "apply";
/// `etl_replication_checkpoint.worker` of a table-sync worker.
const TABLE_SYNC: &str = "table_sync";

/// The cache: every domain, loaded together.
#[derive(Debug, Default)]
struct Inner {
    /// False until a complete load or a committed mutation publishes confirmed state.
    usable: bool,
    table_states: TableStates,
    checkpoints: HashMap<WorkerType, PgLsn>,
    metadata: BTreeMap<TableId, DestinationTableMetadata>,
}

/// etl's state store for one pipeline in the SQLite system DB. Clones share the cache; use one
/// store (and its clones) per pipeline, as with etl's Postgres store.
#[derive(Debug, Clone)]
pub(crate) struct SqliteStateStore {
    db: SqliteDb,
    pipeline: String,
    inner: Arc<Mutex<Inner>>,
    #[cfg(test)]
    seam: SeamSlot,
}

impl SqliteStateStore {
    /// The store of etl pipeline `pipeline` in `db` (open and migrated). The cache loads on
    /// first use.
    pub(crate) fn new(db: SqliteDb, pipeline: String) -> Self {
        // The reload ordering (module docs) needs the single writer connection.
        debug_assert_eq!(
            db.writer().options().get_max_connections(),
            walle_log_sqlite::WRITER_CONNECTIONS
        );
        Self {
            db,
            pipeline,
            inner: Arc::new(Mutex::new(Inner::default())),
            #[cfg(test)]
            seam: SeamSlot::default(),
        }
    }

    /// The cache, reloaded first when a mutation was interrupted or nothing is loaded yet.
    async fn lock_cache(&self) -> EtlResult<MutexGuard<'_, Inner>> {
        let mut inner = self.inner.lock().await;
        if !inner.usable {
            self.refresh(&mut inner).await?;
        }
        Ok(inner)
    }

    /// Replaces the whole cache from the database, publishing nothing on failure.
    async fn refresh(&self, inner: &mut Inner) -> EtlResult<()> {
        inner.usable = false;
        let mut loaded = self.load().await?;
        loaded.usable = true;
        *inner = loaded;
        tracing::debug!(pipeline = %self.pipeline, "loaded the etl state store cache");
        Ok(())
    }

    /// Reads every domain in one transaction on the writer connection, so the read is ordered
    /// after any write still in flight there (see the module docs). The first load uses it too:
    /// one path, and it runs once per pipeline start.
    async fn load(&self) -> EtlResult<Inner> {
        let failed = query_failed("Loading the etl state store failed");
        let mut tx = self.db.writer().begin_with(BEGIN).await.map_err(&failed)?;

        let rows: Vec<(i64, String)> = sqlx::query_as(
            "SELECT table_id, state FROM etl_table_state WHERE pipeline = ?1 AND is_current = 1",
        )
        .bind(&self.pipeline)
        .fetch_all(&mut *tx)
        .await
        .map_err(&failed)?;
        let mut table_states = BTreeMap::new();
        for (table, state) in rows {
            table_states.insert(table_id(table)?, decode_state(&state)?);
        }

        let rows: Vec<(String, i64, i64)> = sqlx::query_as(
            "SELECT worker, table_id, lsn FROM etl_replication_checkpoint WHERE pipeline = ?1",
        )
        .bind(&self.pipeline)
        .fetch_all(&mut *tx)
        .await
        .map_err(&failed)?;
        let mut checkpoints = HashMap::new();
        for (worker, table, bits) in rows {
            let worker = match worker.as_str() {
                APPLY => WorkerType::Apply,
                _ => WorkerType::TableSync {
                    table_id: table_id(table)?,
                },
            };
            checkpoints.insert(worker, lsn(bits));
        }

        let rows: Vec<MetadataRow> = sqlx::query_as(
            "SELECT table_id, destination_table_id, schema_status, snapshot_id, replication_mask, \
             previous_snapshot_id, previous_replication_mask \
             FROM etl_destination_metadata WHERE pipeline = ?1",
        )
        .bind(&self.pipeline)
        .fetch_all(&mut *tx)
        .await
        .map_err(&failed)?;
        let mut metadata = BTreeMap::new();
        for row in rows {
            let table = table_id(row.0)?;
            metadata.insert(table, decode_metadata(row)?);
        }

        tx.commit().await.map_err(&failed)?;
        Ok(Inner {
            usable: false,
            table_states: Arc::new(table_states),
            checkpoints,
            metadata,
        })
    }

    async fn begin(&self) -> EtlResult<Transaction<'static, Sqlite>> {
        self.db
            .writer()
            .begin_with(BEGIN)
            .await
            .map_err(query_failed(
                "Starting an etl state store transaction failed",
            ))
    }

    /// Commits `tx`. Under test, an armed [`CommitSeam`] hands the commit to a task of its own
    /// that waits for the seam's gate and leaves this future pending: dropping it then cancels a
    /// write whose COMMIT is in flight.
    async fn commit(&self, tx: Transaction<'static, Sqlite>) -> EtlResult<()> {
        #[cfg(test)]
        if let Some(seam) = self.seam.take() {
            tokio::spawn(async move {
                let _ = seam.gate.await;
                tx.commit().await.expect("in-flight commit");
            });
            seam.issued.notify_one();
            return std::future::pending().await;
        }
        tx.commit().await.map_err(query_failed(
            "Committing an etl state store transaction failed",
        ))
    }

    /// Arms the next commit's seam (see [`SqliteStateStore::commit`]).
    #[cfg(test)]
    fn arm_commit_seam(&self, seam: CommitSeam) {
        *self.seam.0.lock().expect("seam") = Some(seam);
    }
}

/// The test seam of [`SqliteStateStore::commit`].
#[cfg(test)]
struct CommitSeam {
    /// Signalled once the commit has been handed to its own task.
    issued: Arc<tokio::sync::Notify>,
    /// The commit runs once this fires (or its sender is dropped).
    gate: tokio::sync::oneshot::Receiver<()>,
}

/// Where a test arms the next commit's [`CommitSeam`].
#[cfg(test)]
#[derive(Clone, Default)]
struct SeamSlot(Arc<std::sync::Mutex<Option<CommitSeam>>>);

#[cfg(test)]
impl SeamSlot {
    fn take(&self) -> Option<CommitSeam> {
        self.0.lock().expect("seam").take()
    }
}

#[cfg(test)]
impl std::fmt::Debug for SeamSlot {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("SeamSlot")
    }
}

/// The columns of an `etl_destination_metadata` row, `table_id` first.
type MetadataRow = (
    i64,
    String,
    String,
    String,
    Vec<u8>,
    Option<String>,
    Option<Vec<u8>>,
);

/// A failed state-store query as an etl error, classified (decision E10): contention on the
/// SQLite file and I/O failures are transient, so etl's apply and table sync workers retry them
/// (a timed retry, bounded by `table_error_retry_max_attempts`); anything else is a real query or
/// logic error and stays `SourceQueryFailed`, which etl does not retry.
fn query_failed(description: &'static str) -> impl Fn(sqlx::Error) -> EtlError {
    move |error| match transient_kind(&error) {
        Some(kind) => {
            etl_error!(kind, description, source: error).with_retryability(Retryability::Retryable)
        }
        None => etl_error!(ErrorKind::SourceQueryFailed, description, source: error),
    }
}

/// The retryable etl kind of a transient state-store error, or `None` for a permanent one:
/// - `SQLITE_BUSY` (5) or `SQLITE_LOCKED` (6), extended codes included (another connection,
///   such as an operator command beside `walle run`, held the write lock past the busy
///   timeout) → `SourceLockTimeout`;
/// - the writer pool's acquire timing out (a long write in this process) →
///   `SourceConnectionFailed`;
/// - `SQLITE_IOERR` (10, extended included) or an I/O error reaching SQLite →
///   `SourceIoError`, marked retryable (etl's default for it is permanent).
fn transient_kind(error: &sqlx::Error) -> Option<ErrorKind> {
    match error {
        sqlx::Error::PoolTimedOut => Some(ErrorKind::SourceConnectionFailed),
        sqlx::Error::Io(_) => Some(ErrorKind::SourceIoError),
        sqlx::Error::Database(db) => {
            let code = db.code()?.parse::<i32>().ok()?;
            match code & 0xff {
                5 | 6 => Some(ErrorKind::SourceLockTimeout),
                10 => Some(ErrorKind::SourceIoError),
                _ => None,
            }
        }
        _ => None,
    }
}

/// The process clock as unix microseconds.
fn now_micros() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_micros()).unwrap_or(i64::MAX))
}

fn table_param(table: TableId) -> i64 {
    i64::from(table.into_inner())
}

fn table_id(value: i64) -> EtlResult<TableId> {
    u32::try_from(value).map(TableId::new).map_err(|_| {
        etl_error!(
            ErrorKind::InvalidState,
            "Stored table id is not an OID",
            format!("etl state store table id {value} is out of range")
        )
    })
}

/// An LSN's bits as a SQLite INTEGER (LSNs above `i64::MAX` stay distinct and round-trip).
fn lsn_param(lsn: PgLsn) -> i64 {
    i64::from_ne_bytes(u64::from(lsn).to_ne_bytes())
}

fn lsn(bits: i64) -> PgLsn {
    PgLsn::from(u64::from_ne_bytes(bits.to_ne_bytes()))
}

/// The `(worker, table_id)` key of a worker's checkpoint.
fn worker_key(worker: WorkerType) -> (&'static str, i64) {
    match worker {
        WorkerType::Apply => (APPLY, 0),
        WorkerType::TableSync { table_id } => (TABLE_SYNC, table_param(table_id)),
    }
}

/// `state` as stored, refusing the in-memory-only states as etl's Postgres store does.
fn encode_state(state: &TableState) -> EtlResult<String> {
    let (_, json) = state.to_storage_format()?;
    Ok(json.to_string())
}

fn decode_state(text: &str) -> EtlResult<TableState> {
    serde_json::from_str(text).map_err(|error| {
        etl_error!(
            ErrorKind::DeserializationError,
            "Table state deserialization failed",
            format!("etl_table_state holds an unreadable state: {error}")
        )
    })
}

fn snapshot_id(text: &str) -> EtlResult<SnapshotId> {
    SnapshotId::from_str(text).map_err(|error| {
        etl_error!(
            ErrorKind::DeserializationError,
            "Snapshot id deserialization failed",
            format!("etl_destination_metadata holds an unreadable snapshot id {text:?}: {error}")
        )
    })
}

/// Rebuilds etl's metadata from a row, as etl's Postgres store does.
fn decode_metadata(row: MetadataRow) -> EtlResult<DestinationTableMetadata> {
    let (_, destination, status, snapshot, mask, previous_snapshot, previous_mask) = row;
    let snapshot = snapshot_id(&snapshot)?;
    let mask = ReplicationMask::from_bytes(mask);
    match (status.as_str(), previous_snapshot, previous_mask) {
        ("creating", None, None) => Ok(DestinationTableMetadata::new_creating(
            destination,
            snapshot,
            mask,
        )),
        ("applying", Some(previous_snapshot), Some(previous_mask)) => {
            DestinationTableMetadata::new_applied(
                destination,
                snapshot_id(&previous_snapshot)?,
                ReplicationMask::from_bytes(previous_mask),
            )
            .with_schema_change(snapshot, mask)
        }
        ("applied", None, None) => Ok(DestinationTableMetadata::new_applied(
            destination,
            snapshot,
            mask,
        )),
        (status, previous_snapshot, previous_mask) => Err(etl_error!(
            ErrorKind::InvalidState,
            "Destination table metadata has an invalid schema endpoint",
            format!(
                "table '{destination}' has schema status '{status}', previous snapshot present: \
                 {}, previous replication mask present: {}",
                previous_snapshot.is_some(),
                previous_mask.is_some()
            )
        )),
    }
}

/// Makes `state` the current state of `table`, keeping the replaced row as its `prev`.
async fn push_state(
    conn: &mut SqliteConnection,
    pipeline: &str,
    table: TableId,
    state: &str,
    now: i64,
) -> EtlResult<()> {
    let failed = query_failed("Table state storage failed");
    let prev: Option<i64> = sqlx::query_scalar(
        "UPDATE etl_table_state SET is_current = 0, updated_at = ?3 \
         WHERE pipeline = ?1 AND table_id = ?2 AND is_current = 1 RETURNING id",
    )
    .bind(pipeline)
    .bind(table_param(table))
    .bind(now)
    .fetch_optional(&mut *conn)
    .await
    .map_err(&failed)?;
    sqlx::query(
        "INSERT INTO etl_table_state (pipeline, table_id, state, prev, is_current, updated_at) \
         VALUES (?1, ?2, ?3, ?4, 1, ?5)",
    )
    .bind(pipeline)
    .bind(table_param(table))
    .bind(state)
    .bind(prev)
    .bind(now)
    .execute(&mut *conn)
    .await
    .map_err(&failed)?;
    Ok(())
}

async fn delete_metadata(
    conn: &mut SqliteConnection,
    pipeline: &str,
    table: TableId,
) -> EtlResult<()> {
    sqlx::query("DELETE FROM etl_destination_metadata WHERE pipeline = ?1 AND table_id = ?2")
        .bind(pipeline)
        .bind(table_param(table))
        .execute(conn)
        .await
        .map_err(query_failed("Destination table metadata deletion failed"))?;
    Ok(())
}

async fn delete_checkpoint(
    conn: &mut SqliteConnection,
    pipeline: &str,
    worker: WorkerType,
) -> EtlResult<()> {
    let (worker, table) = worker_key(worker);
    sqlx::query(
        "DELETE FROM etl_replication_checkpoint \
         WHERE pipeline = ?1 AND worker = ?2 AND table_id = ?3",
    )
    .bind(pipeline)
    .bind(worker)
    .bind(table)
    .execute(conn)
    .await
    .map_err(query_failed("Replication checkpoint deletion failed"))?;
    Ok(())
}

impl CachedStore for SqliteStateStore {
    async fn load_cache(&self) -> EtlResult<()> {
        let mut inner = self.inner.lock().await;
        self.refresh(&mut inner).await
    }
}

impl StateStore for SqliteStateStore {
    async fn get_table_state(&self, table_id: TableId) -> EtlResult<Option<TableState>> {
        let inner = self.lock_cache().await?;
        Ok(inner.table_states.get(&table_id).cloned())
    }

    async fn get_table_states(&self) -> EtlResult<TableStates> {
        let inner = self.lock_cache().await?;
        Ok(Arc::clone(&inner.table_states))
    }

    /// Commits every update in one transaction, then updates the cache.
    async fn update_table_states(&self, updates: Vec<(TableId, TableState)>) -> EtlResult<()> {
        let mut inner = self.lock_cache().await?;
        if updates.is_empty() {
            return Ok(());
        }
        // Encode first, so a state that cannot be stored changes nothing.
        let encoded = updates
            .iter()
            .map(|(table, state)| Ok((*table, encode_state(state)?)))
            .collect::<EtlResult<Vec<_>>>()?;

        inner.usable = false;
        let mut tx = self.begin().await?;
        let now = now_micros();
        for (table, state) in &encoded {
            push_state(&mut tx, &self.pipeline, *table, state, now).await?;
        }
        self.commit(tx).await?;

        let states = Arc::make_mut(&mut inner.table_states);
        for (table, state) in updates {
            states.insert(table, state);
        }
        inner.usable = true;
        Ok(())
    }

    /// Restores and returns the state the current one replaced; an error, changing nothing, when
    /// there is none.
    async fn rollback_table_state(&self, table_id: TableId) -> EtlResult<TableState> {
        let mut inner = self.lock_cache().await?;
        let failed = query_failed("Table state rollback failed");

        inner.usable = false;
        let mut tx = self.begin().await?;
        let current: Option<(i64, Option<i64>)> = sqlx::query_as(
            "SELECT id, prev FROM etl_table_state \
             WHERE pipeline = ?1 AND table_id = ?2 AND is_current = 1",
        )
        .bind(&self.pipeline)
        .bind(table_param(table_id))
        .fetch_optional(&mut *tx)
        .await
        .map_err(&failed)?;
        let Some((current, Some(prev))) = current else {
            return Err(etl_error!(
                ErrorKind::StateRollbackError,
                "Previous table state not found",
                "No previous state available to roll back to for this table"
            ));
        };
        sqlx::query("DELETE FROM etl_table_state WHERE id = ?1")
            .bind(current)
            .execute(&mut *tx)
            .await
            .map_err(&failed)?;
        let restored: String = sqlx::query_scalar(
            "UPDATE etl_table_state SET is_current = 1, updated_at = ?2 WHERE id = ?1 \
             RETURNING state",
        )
        .bind(prev)
        .bind(now_micros())
        .fetch_one(&mut *tx)
        .await
        .map_err(&failed)?;
        let restored = decode_state(&restored)?;
        self.commit(tx).await?;

        Arc::make_mut(&mut inner.table_states).insert(table_id, restored.clone());
        inner.usable = true;
        Ok(restored)
    }

    async fn get_replication_checkpoint(
        &self,
        worker_type: WorkerType,
    ) -> EtlResult<Option<PgLsn>> {
        let inner = self.lock_cache().await?;
        Ok(inner.checkpoints.get(&worker_type).copied())
    }

    /// Stores the larger of `checkpoint_lsn` and the stored checkpoint, and returns it.
    async fn upsert_replication_checkpoint(
        &self,
        worker_type: WorkerType,
        checkpoint_lsn: PgLsn,
    ) -> EtlResult<PgLsn> {
        let mut inner = self.lock_cache().await?;
        let failed = query_failed("Replication checkpoint storage failed");
        let (worker, table) = worker_key(worker_type);

        inner.usable = false;
        let mut tx = self.begin().await?;
        let stored: Option<i64> = sqlx::query_scalar(
            "SELECT lsn FROM etl_replication_checkpoint \
             WHERE pipeline = ?1 AND worker = ?2 AND table_id = ?3",
        )
        .bind(&self.pipeline)
        .bind(worker)
        .bind(table)
        .fetch_optional(&mut *tx)
        .await
        .map_err(&failed)?;
        let stored = stored.map(lsn);
        let persisted = stored.map_or(checkpoint_lsn, |stored| stored.max(checkpoint_lsn));
        if stored != Some(persisted) {
            sqlx::query(
                "INSERT INTO etl_replication_checkpoint (pipeline, worker, table_id, lsn, updated_at) \
                 VALUES (?1, ?2, ?3, ?4, ?5) \
                 ON CONFLICT (pipeline, worker, table_id) \
                 DO UPDATE SET lsn = excluded.lsn, updated_at = excluded.updated_at",
            )
            .bind(&self.pipeline)
            .bind(worker)
            .bind(table)
            .bind(lsn_param(persisted))
            .bind(now_micros())
            .execute(&mut *tx)
            .await
            .map_err(&failed)?;
        }
        self.commit(tx).await?;

        inner.checkpoints.insert(worker_type, persisted);
        inner.usable = true;
        Ok(persisted)
    }

    async fn delete_replication_checkpoint(&self, worker_type: WorkerType) -> EtlResult<()> {
        let mut inner = self.lock_cache().await?;

        inner.usable = false;
        let mut tx = self.begin().await?;
        delete_checkpoint(&mut tx, &self.pipeline, worker_type).await?;
        self.commit(tx).await?;

        inner.checkpoints.remove(&worker_type);
        inner.usable = true;
        Ok(())
    }

    async fn get_destination_table_metadata(
        &self,
        table_id: TableId,
    ) -> EtlResult<Option<DestinationTableMetadata>> {
        let inner = self.lock_cache().await?;
        Ok(inner.metadata.get(&table_id).cloned())
    }

    /// Stores `metadata` whole (an upsert), then caches it.
    async fn store_destination_table_metadata(
        &self,
        table_id: TableId,
        metadata: DestinationTableMetadata,
    ) -> EtlResult<()> {
        let mut inner = self.lock_cache().await?;
        let (status, previous_snapshot, previous_mask) = match metadata.table_schema() {
            DestinationTableSchema::Creating { .. } => ("creating", None, None),
            DestinationTableSchema::Applying {
                previous_snapshot_id,
                previous_replication_mask,
                ..
            } => (
                "applying",
                Some(previous_snapshot_id.to_string()),
                Some(previous_replication_mask.to_bytes()),
            ),
            DestinationTableSchema::Applied { .. } => ("applied", None, None),
        };

        inner.usable = false;
        let mut tx = self.begin().await?;
        sqlx::query(
            "INSERT INTO etl_destination_metadata (pipeline, table_id, destination_table_id, \
             schema_status, snapshot_id, replication_mask, previous_snapshot_id, \
             previous_replication_mask, updated_at) \
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9) \
             ON CONFLICT (pipeline, table_id) DO UPDATE SET \
             destination_table_id = excluded.destination_table_id, \
             schema_status = excluded.schema_status, snapshot_id = excluded.snapshot_id, \
             replication_mask = excluded.replication_mask, \
             previous_snapshot_id = excluded.previous_snapshot_id, \
             previous_replication_mask = excluded.previous_replication_mask, \
             updated_at = excluded.updated_at",
        )
        .bind(&self.pipeline)
        .bind(table_param(table_id))
        .bind(metadata.table_id())
        .bind(status)
        .bind(metadata.snapshot_id().to_string())
        .bind(metadata.replication_mask().to_bytes())
        .bind(previous_snapshot)
        .bind(previous_mask)
        .bind(now_micros())
        .execute(&mut *tx)
        .await
        .map_err(query_failed("Destination table metadata storage failed"))?;
        self.commit(tx).await?;

        inner.metadata.insert(table_id, metadata);
        inner.usable = true;
        Ok(())
    }
}

impl TableStateLifecycleStore for SqliteStateStore {
    async fn apply_table_state_operation(&self, operation: TableStateOperation) -> EtlResult<()> {
        let mut inner = self.lock_cache().await?;
        match operation {
            TableStateOperation::PrepareForCopy { table_id } => {
                let worker = WorkerType::TableSync { table_id };
                inner.usable = false;
                let mut tx = self.begin().await?;
                delete_metadata(&mut tx, &self.pipeline, table_id).await?;
                delete_checkpoint(&mut tx, &self.pipeline, worker).await?;
                self.commit(tx).await?;

                inner.checkpoints.remove(&worker);
                inner.metadata.remove(&table_id);
                inner.usable = true;
            }
            TableStateOperation::ResetForResync => {
                let init = encode_state(&TableState::Init)?;
                let tables = inner.table_states.keys().copied().collect::<Vec<_>>();
                inner.usable = false;
                let mut tx = self.begin().await?;
                let now = now_micros();
                for table in &tables {
                    push_state(&mut tx, &self.pipeline, *table, &init, now).await?;
                }
                delete_checkpoint(&mut tx, &self.pipeline, WorkerType::Apply).await?;
                self.commit(tx).await?;

                let states = Arc::make_mut(&mut inner.table_states);
                for table in tables {
                    states.insert(table, TableState::Init);
                }
                inner.checkpoints.remove(&WorkerType::Apply);
                inner.usable = true;
            }
            TableStateOperation::Delete { table_id } => {
                let worker = WorkerType::TableSync { table_id };
                inner.usable = false;
                let mut tx = self.begin().await?;
                delete_metadata(&mut tx, &self.pipeline, table_id).await?;
                sqlx::query("DELETE FROM etl_table_state WHERE pipeline = ?1 AND table_id = ?2")
                    .bind(&self.pipeline)
                    .bind(table_param(table_id))
                    .execute(&mut *tx)
                    .await
                    .map_err(query_failed("Table state deletion failed"))?;
                delete_checkpoint(&mut tx, &self.pipeline, worker).await?;
                self.commit(tx).await?;

                Arc::make_mut(&mut inner.table_states).remove(&table_id);
                inner.checkpoints.remove(&worker);
                inner.metadata.remove(&table_id);
                inner.usable = true;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use etl::destination::DestinationTableMetadata;
    use etl::error::{ErrorKind, EtlResult, Retryability};
    use etl::etl_error;
    use etl::schema::{PgLsn, ReplicationMask, SnapshotId, TableId};
    use etl::store::{
        CachedStore, MemoryStore, StateStore, TableRetryPolicy, TableState,
        TableStateLifecycleStore, TableStateOperation, WorkerType,
    };
    use tempfile::TempDir;
    use walle_log_sqlite::{OpenOptions, SqliteDb, SqliteUrl, migrations};

    use super::{CommitSeam, SqliteStateStore};

    /// Opens (creating and migrating) the system DB in `dir`.
    async fn open(dir: &TempDir) -> SqliteDb {
        let url = SqliteUrl {
            path: dir.path().join("walle.db"),
        };
        let db = SqliteDb::open(
            &url,
            OpenOptions {
                create: true,
                readers: 2,
            },
        )
        .await
        .expect("open the system DB");
        migrations::apply(&db).await.expect("migrate");
        db
    }

    /// A fresh system DB and the store of pipeline `p` on it.
    async fn fresh() -> (TempDir, SqliteDb, SqliteStateStore) {
        let dir = tempfile::tempdir().expect("temp dir");
        let db = open(&dir).await;
        let store = SqliteStateStore::new(db.clone(), "p".into());
        (dir, db, store)
    }

    /// The store of pipeline `p` on the file in `dir`, reopened from scratch.
    async fn reopened(dir: &TempDir) -> SqliteStateStore {
        let store = SqliteStateStore::new(open(dir).await, "p".into());
        store.load_cache().await.expect("load");
        store
    }

    fn t(id: u32) -> TableId {
        TableId::new(id)
    }

    fn errored(reason: &str) -> TableState {
        TableState::Errored {
            reason: reason.into(),
            solution: Some("fix it".into()),
            retry_policy: TableRetryPolicy::TimedRetry {
                next_retry: chrono::DateTime::from_timestamp(1_800_000_000, 123_000_000)
                    .expect("time"),
            },
            // What a state restored from storage carries (etl compares errors by kind).
            source_err: etl_error!(ErrorKind::Unknown, "restored"),
        }
    }

    fn sync_done(lsn: u64) -> TableState {
        TableState::SyncDone {
            lsn: PgLsn::from(lsn),
            table_decoding_state: None,
        }
    }

    fn creating(name: &str) -> DestinationTableMetadata {
        DestinationTableMetadata::new_creating(
            name.into(),
            SnapshotId::initial(),
            ReplicationMask::from_bytes(vec![1, 1]),
        )
    }

    fn applying(name: &str) -> DestinationTableMetadata {
        DestinationTableMetadata::new_applied(
            name.into(),
            SnapshotId::new(PgLsn::from(10), PgLsn::from(11)),
            ReplicationMask::from_bytes(vec![1, 0, 1]),
        )
        .with_schema_change(
            SnapshotId::new(PgLsn::from(20), PgLsn::from(u64::MAX)),
            ReplicationMask::from_bytes(vec![1, 1, 1]),
        )
        .expect("applying")
    }

    fn applied(name: &str) -> DestinationTableMetadata {
        creating(name).to_applied()
    }

    async fn states(store: &impl StateStore) -> BTreeMap<TableId, TableState> {
        (*store.get_table_states().await.expect("states")).clone()
    }

    #[tokio::test]
    async fn table_states_round_trip_and_survive_reopen() {
        let (dir, db, store) = fresh().await;
        let written = BTreeMap::from([
            (t(1), TableState::Init),
            (t(2), TableState::DataSync),
            (t(3), TableState::FinishedCopy),
            (t(4), sync_done(0x16_B374_D848)),
            (t(5), TableState::Ready),
            (t(6), errored("boom")),
        ]);
        store
            .update_table_states(written.clone().into_iter().collect())
            .await
            .expect("update");
        store
            .upsert_replication_checkpoint(WorkerType::Apply, PgLsn::from(42))
            .await
            .expect("checkpoint");
        store
            .store_destination_table_metadata(t(5), applying("dest_5"))
            .await
            .expect("metadata");
        assert_eq!(states(&store).await, written);
        assert_eq!(
            store.get_table_state(t(6)).await.expect("state"),
            Some(errored("boom"))
        );
        assert_eq!(store.get_table_state(t(9)).await.expect("state"), None);

        // In-memory states cannot be persisted, as with etl's Postgres store; nothing changes.
        let refused = store
            .update_table_states(vec![
                (t(1), TableState::Ready),
                (
                    t(2),
                    TableState::SyncWait {
                        lsn: PgLsn::from(1),
                    },
                ),
            ])
            .await
            .expect_err("in-memory state");
        assert_eq!(refused.kind(), ErrorKind::InvalidState);
        assert_eq!(states(&store).await, written);

        drop(store);
        db.writer().close().await;
        db.reader().close().await;
        drop(db);
        let store = reopened(&dir).await;
        assert_eq!(states(&store).await, written);
        assert_eq!(
            store
                .get_replication_checkpoint(WorkerType::Apply)
                .await
                .expect("checkpoint"),
            Some(PgLsn::from(42))
        );
        assert_eq!(
            store
                .get_destination_table_metadata(t(5))
                .await
                .expect("metadata"),
            Some(applying("dest_5"))
        );
    }

    #[tokio::test]
    async fn rollback_restores_previous_state() {
        let (dir, _db, store) = fresh().await;
        for state in [TableState::Init, TableState::DataSync, TableState::Ready] {
            store.update_table_state(t(1), state).await.expect("update");
        }
        store
            .update_table_state(t(2), TableState::Ready)
            .await
            .expect("update");

        let restored = store.rollback_table_state(t(1)).await.expect("rollback");
        assert_eq!(restored, TableState::DataSync);
        assert_eq!(
            store.get_table_state(t(1)).await.expect("state"),
            Some(TableState::DataSync)
        );
        assert_eq!(
            store.rollback_table_state(t(1)).await.expect("rollback"),
            TableState::Init
        );
        // No earlier state: an error, and the state stays.
        let err = store.rollback_table_state(t(1)).await.expect_err("none");
        assert_eq!(err.kind(), ErrorKind::StateRollbackError);
        assert_eq!(
            store.get_table_state(t(1)).await.expect("state"),
            Some(TableState::Init)
        );
        // An unknown table, and another table's state, are untouched.
        let err = store.rollback_table_state(t(9)).await.expect_err("unknown");
        assert_eq!(err.kind(), ErrorKind::StateRollbackError);
        assert_eq!(
            store.get_table_state(t(2)).await.expect("state"),
            Some(TableState::Ready)
        );

        // The history is durable: after a reopen a rollback still finds it.
        store
            .update_table_state(t(1), TableState::Ready)
            .await
            .expect("update");
        let store = reopened(&dir).await;
        assert_eq!(
            store.rollback_table_state(t(1)).await.expect("rollback"),
            TableState::Init
        );
        let store = reopened(&dir).await;
        assert_eq!(
            store.get_table_state(t(1)).await.expect("state"),
            Some(TableState::Init)
        );
    }

    #[tokio::test]
    async fn checkpoint_upsert_get_delete_per_worker_type() {
        let (dir, _db, store) = fresh().await;
        let apply = WorkerType::Apply;
        let sync1 = WorkerType::TableSync { table_id: t(1) };
        let sync2 = WorkerType::TableSync { table_id: t(2) };
        for worker in [apply, sync1, sync2] {
            assert_eq!(
                store.get_replication_checkpoint(worker).await.expect("get"),
                None
            );
        }

        let put = |worker, lsn: u64| {
            let store = store.clone();
            async move {
                store
                    .upsert_replication_checkpoint(worker, PgLsn::from(lsn))
                    .await
                    .expect("upsert")
            }
        };
        assert_eq!(put(apply, 100).await, PgLsn::from(100));
        assert_eq!(put(sync1, 7).await, PgLsn::from(7));
        assert_eq!(put(sync2, 9).await, PgLsn::from(9));
        // Monotonic: a lower LSN returns the stored one.
        assert_eq!(put(apply, 50).await, PgLsn::from(100));
        assert_eq!(put(apply, 150).await, PgLsn::from(150));
        // LSNs above i64::MAX compare as u64.
        assert_eq!(put(sync2, u64::MAX - 1).await, PgLsn::from(u64::MAX - 1));
        assert_eq!(put(sync2, 10).await, PgLsn::from(u64::MAX - 1));

        store
            .delete_replication_checkpoint(sync1)
            .await
            .expect("delete");
        assert_eq!(
            store.get_replication_checkpoint(sync1).await.expect("get"),
            None
        );
        // Deleting a missing checkpoint is not an error.
        store
            .delete_replication_checkpoint(sync1)
            .await
            .expect("delete again");

        let store = reopened(&dir).await;
        assert_eq!(
            store.get_replication_checkpoint(apply).await.expect("get"),
            Some(PgLsn::from(150))
        );
        assert_eq!(
            store.get_replication_checkpoint(sync1).await.expect("get"),
            None
        );
        assert_eq!(
            store.get_replication_checkpoint(sync2).await.expect("get"),
            Some(PgLsn::from(u64::MAX - 1))
        );
    }

    #[tokio::test]
    async fn reset_for_resync_resets_all_and_drops_checkpoints() {
        let (dir, _db, store) = fresh().await;
        store
            .update_table_states(vec![(t(1), TableState::Ready), (t(2), errored("e"))])
            .await
            .expect("update");
        store
            .upsert_replication_checkpoint(WorkerType::Apply, PgLsn::from(5))
            .await
            .expect("checkpoint");
        let sync1 = WorkerType::TableSync { table_id: t(1) };
        store
            .upsert_replication_checkpoint(sync1, PgLsn::from(3))
            .await
            .expect("checkpoint");
        store
            .store_destination_table_metadata(t(1), applied("d1"))
            .await
            .expect("metadata");

        store.reset_table_states_for_resync().await.expect("reset");

        let check = async |store: &SqliteStateStore| {
            assert_eq!(
                states(store).await,
                BTreeMap::from([(t(1), TableState::Init), (t(2), TableState::Init)])
            );
            // The apply checkpoint goes (the slot lineage is replaced); as in etl, table-sync
            // progress and destination metadata stay so each table sync can clean up.
            assert_eq!(
                store
                    .get_replication_checkpoint(WorkerType::Apply)
                    .await
                    .expect("get"),
                None
            );
            assert_eq!(
                store.get_replication_checkpoint(sync1).await.expect("get"),
                Some(PgLsn::from(3))
            );
            assert_eq!(
                store
                    .get_destination_table_metadata(t(1))
                    .await
                    .expect("metadata"),
                Some(applied("d1"))
            );
        };
        check(&store).await;
        let store = reopened(&dir).await;
        check(&store).await;
        // The replaced states are history a rollback restores.
        assert_eq!(
            store.rollback_table_state(t(2)).await.expect("rollback"),
            errored("e")
        );
    }

    #[tokio::test]
    async fn delete_table_state_removes_everything_for_the_table() {
        let (dir, _db, store) = fresh().await;
        for table in [t(1), t(2)] {
            store
                .update_table_state(table, TableState::Init)
                .await
                .expect("update");
            store
                .update_table_state(table, TableState::Ready)
                .await
                .expect("update");
            store
                .upsert_replication_checkpoint(
                    WorkerType::TableSync { table_id: table },
                    PgLsn::from(8),
                )
                .await
                .expect("checkpoint");
            store
                .store_destination_table_metadata(table, applied("d"))
                .await
                .expect("metadata");
        }
        store
            .upsert_replication_checkpoint(WorkerType::Apply, PgLsn::from(9))
            .await
            .expect("checkpoint");

        store.delete_table_state(t(1)).await.expect("delete");

        let check = async |store: &SqliteStateStore| {
            assert_eq!(
                states(store).await,
                BTreeMap::from([(t(2), TableState::Ready)])
            );
            assert_eq!(
                store
                    .get_replication_checkpoint(WorkerType::TableSync { table_id: t(1) })
                    .await
                    .expect("get"),
                None
            );
            assert_eq!(
                store
                    .get_destination_table_metadata(t(1))
                    .await
                    .expect("get"),
                None
            );
            assert_eq!(
                store
                    .get_replication_checkpoint(WorkerType::TableSync { table_id: t(2) })
                    .await
                    .expect("get"),
                Some(PgLsn::from(8))
            );
            assert_eq!(
                store
                    .get_replication_checkpoint(WorkerType::Apply)
                    .await
                    .expect("get"),
                Some(PgLsn::from(9))
            );
            assert_eq!(
                store
                    .get_destination_table_metadata(t(2))
                    .await
                    .expect("get"),
                Some(applied("d"))
            );
        };
        check(&store).await;
        let store = reopened(&dir).await;
        check(&store).await;
        // The history went with it.
        let err = store.rollback_table_state(t(1)).await.expect_err("gone");
        assert_eq!(err.kind(), ErrorKind::StateRollbackError);
    }

    #[tokio::test]
    async fn pipelines_are_isolated() {
        let (dir, db, a) = fresh().await;
        let b = SqliteStateStore::new(db.clone(), "q".into());
        a.update_table_state(t(1), TableState::Ready)
            .await
            .expect("update");
        a.upsert_replication_checkpoint(WorkerType::Apply, PgLsn::from(10))
            .await
            .expect("checkpoint");
        a.store_destination_table_metadata(t(1), applied("a1"))
            .await
            .expect("metadata");
        b.update_table_state(t(1), TableState::DataSync)
            .await
            .expect("update");
        b.update_table_state(t(2), TableState::Init)
            .await
            .expect("update");

        a.reset_table_states_for_resync().await.expect("reset");
        b.delete_table_state(t(1)).await.expect("delete");

        let a = reopened(&dir).await;
        let b = SqliteStateStore::new(db, "q".into());
        assert_eq!(states(&a).await, BTreeMap::from([(t(1), TableState::Init)]));
        assert_eq!(states(&b).await, BTreeMap::from([(t(2), TableState::Init)]));
        assert_eq!(
            b.get_replication_checkpoint(WorkerType::Apply)
                .await
                .expect("get"),
            None
        );
        assert_eq!(
            b.get_destination_table_metadata(t(1)).await.expect("get"),
            None
        );
        assert_eq!(
            a.get_destination_table_metadata(t(1)).await.expect("get"),
            Some(applied("a1"))
        );
        // `a`'s table 1 keeps its history; `b`'s went with the delete.
        assert_eq!(
            a.rollback_table_state(t(1)).await.expect("rollback"),
            TableState::Ready
        );
        assert!(b.rollback_table_state(t(1)).await.is_err());
    }

    /// A write cancelled with its COMMIT in flight leaves the cache unusable; the reload that
    /// follows must wait for that COMMIT and cache what it wrote. A reload read on the reader pool
    /// takes its snapshot before the commit lands and caches the old state.
    #[tokio::test]
    async fn reload_after_a_cancelled_write_waits_for_its_commit() {
        use std::sync::Arc;
        use std::time::Duration;
        use tokio::sync::{Notify, oneshot};

        let (dir, db, store) = fresh().await;
        store
            .update_table_state(t(1), TableState::Init)
            .await
            .expect("update");

        let issued = Arc::new(Notify::new());
        let (open, gate) = oneshot::channel();
        store.arm_commit_seam(CommitSeam {
            issued: Arc::clone(&issued),
            gate,
        });
        let write = tokio::spawn({
            let store = store.clone();
            async move { store.update_table_state(t(1), TableState::Ready).await }
        });
        // The COMMIT is issued; cancel the write before it completes.
        issued.notified().await;
        write.abort();
        assert!(write.await.expect_err("cancelled").is_cancelled());

        // The next read reloads the cache. While the COMMIT is held it must not finish; a
        // reader-pool reload finishes within the window, with the old state.
        let mut read = tokio::spawn({
            let store = store.clone();
            async move { states(&store).await }
        });
        let early = tokio::time::timeout(Duration::from_millis(300), &mut read).await;
        open.send(()).expect("open the gate");
        let seen = match early {
            Ok(seen) => seen.expect("read"),
            Err(_) => read.await.expect("read"),
        };
        // The in-flight commit has landed once the writer is free again.
        drop(db.writer().acquire().await.expect("writer"));

        let on_disk = states(&reopened(&dir).await).await;
        assert_eq!(on_disk, BTreeMap::from([(t(1), TableState::Ready)]));
        assert_eq!(
            seen, on_disk,
            "the reload cached a snapshot from before the commit"
        );
        // Later reads come from that cache.
        assert_eq!(states(&store).await, on_disk);
    }

    /// One call of the scripted sequence.
    #[derive(Clone, Debug)]
    enum Op {
        Update(Vec<(u32, TableState)>),
        Rollback(u32),
        Upsert(WorkerType, u64),
        DeleteCheckpoint(WorkerType),
        Metadata(u32, DestinationTableMetadata),
        Lifecycle(TableStateOperation),
        LoadCache,
    }

    /// The outcome of one call: its value, or only that it failed (errors' texts differ).
    #[derive(Debug, PartialEq)]
    enum Outcome {
        Unit,
        State(TableState),
        Lsn(PgLsn),
        Failed(ErrorKind),
    }

    async fn run<S>(store: &S, op: Op) -> Outcome
    where
        S: StateStore + TableStateLifecycleStore + Sync,
    {
        fn unit(result: EtlResult<()>) -> Outcome {
            result.map_or_else(|e| Outcome::Failed(e.kind()), |()| Outcome::Unit)
        }
        match op {
            Op::Update(updates) => unit(
                store
                    .update_table_states(updates.into_iter().map(|(id, s)| (t(id), s)).collect())
                    .await,
            ),
            Op::Rollback(id) => store
                .rollback_table_state(t(id))
                .await
                .map_or_else(|e| Outcome::Failed(e.kind()), Outcome::State),
            Op::Upsert(worker, lsn) => store
                .upsert_replication_checkpoint(worker, PgLsn::from(lsn))
                .await
                .map_or_else(|e| Outcome::Failed(e.kind()), Outcome::Lsn),
            Op::DeleteCheckpoint(worker) => unit(store.delete_replication_checkpoint(worker).await),
            Op::Metadata(id, metadata) => unit(
                store
                    .store_destination_table_metadata(t(id), metadata)
                    .await,
            ),
            Op::Lifecycle(operation) => unit(store.apply_table_state_operation(operation).await),
            Op::LoadCache => unit(store.load_cache().await),
        }
    }

    /// Everything the stores can be asked about the tables and workers of the script.
    #[derive(Debug, PartialEq)]
    struct Observed {
        states: BTreeMap<TableId, TableState>,
        per_table: Vec<Option<TableState>>,
        checkpoints: Vec<Option<PgLsn>>,
        metadata: Vec<Option<DestinationTableMetadata>>,
    }

    async fn observe<S: StateStore + Sync>(store: &S) -> Observed {
        let tables = [1, 2, 3, 4];
        let mut workers = vec![WorkerType::Apply];
        workers.extend(tables.map(|id| WorkerType::TableSync { table_id: t(id) }));
        let mut observed = Observed {
            states: states(store).await,
            per_table: Vec::new(),
            checkpoints: Vec::new(),
            metadata: Vec::new(),
        };
        for id in tables {
            observed
                .per_table
                .push(store.get_table_state(t(id)).await.expect("state"));
            observed.metadata.push(
                store
                    .get_destination_table_metadata(t(id))
                    .await
                    .expect("metadata"),
            );
        }
        for worker in workers {
            observed.checkpoints.push(
                store
                    .get_replication_checkpoint(worker)
                    .await
                    .expect("checkpoint"),
            );
        }
        observed
    }

    #[tokio::test]
    async fn matches_memory_store_on_a_scripted_sequence() {
        use Op::*;
        use TableStateOperation::{Delete, PrepareForCopy, ResetForResync};
        let apply = WorkerType::Apply;
        let sync = |id| WorkerType::TableSync { table_id: t(id) };
        let script = vec![
            Rollback(1),
            Update(vec![(1, TableState::Init), (2, TableState::Init)]),
            Update(vec![(1, TableState::DataSync), (3, TableState::Init)]),
            Update(vec![(1, TableState::FinishedCopy), (1, sync_done(77))]),
            Upsert(sync(1), 70),
            Upsert(sync(1), 60),
            Upsert(apply, 1_000),
            Metadata(1, creating("d1")),
            Metadata(2, applied("d2")),
            Metadata(2, applying("d2")),
            Metadata(3, applied("d3")),
            Update(vec![(1, TableState::Ready), (2, errored("bad"))]),
            Rollback(2),
            Rollback(2),
            Update(vec![(2, TableState::Ready)]),
            LoadCache,
            Lifecycle(PrepareForCopy { table_id: t(1) }),
            Upsert(sync(2), 5),
            Upsert(sync(3), 6),
            Lifecycle(ResetForResync),
            Rollback(1),
            Rollback(1),
            Upsert(apply, 10),
            Lifecycle(Delete { table_id: t(2) }),
            Rollback(2),
            DeleteCheckpoint(sync(3)),
            DeleteCheckpoint(sync(4)),
            DeleteCheckpoint(apply),
            Update(vec![(4, errored("late")), (2, TableState::Init)]),
            Lifecycle(Delete { table_id: t(4) }),
            Lifecycle(PrepareForCopy { table_id: t(9) }),
            Lifecycle(Delete { table_id: t(9) }),
            Upsert(apply, u64::MAX),
            Upsert(apply, 3),
            LoadCache,
            Lifecycle(ResetForResync),
            Rollback(3),
        ];

        let (dir, _db, sqlite) = fresh().await;
        let memory = MemoryStore::new();
        for (step, op) in script.into_iter().enumerate() {
            let expected = run(&memory, op.clone()).await;
            let got = run(&sqlite, op.clone()).await;
            assert_eq!(got, expected, "step {step}: {op:?}");
            let expected = observe(&memory).await;
            assert_eq!(observe(&sqlite).await, expected, "step {step}: {op:?}");
            // What is on disk matches too, not just the cache.
            assert_eq!(
                observe(&reopened(&dir).await).await,
                expected,
                "step {step} after reopen: {op:?}"
            );
        }
    }

    /// A database error with SQLite result code `code`, as sqlx reports it.
    #[derive(Debug)]
    struct Coded(i32);

    impl std::fmt::Display for Coded {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "sqlite error {}", self.0)
        }
    }

    impl std::error::Error for Coded {}

    impl sqlx::error::DatabaseError for Coded {
        fn message(&self) -> &str {
            "coded"
        }
        fn code(&self) -> Option<std::borrow::Cow<'_, str>> {
            Some(self.0.to_string().into())
        }
        fn as_error(&self) -> &(dyn std::error::Error + Send + Sync + 'static) {
            self
        }
        fn as_error_mut(&mut self) -> &mut (dyn std::error::Error + Send + Sync + 'static) {
            self
        }
        fn into_error(self: Box<Self>) -> Box<dyn std::error::Error + Send + Sync + 'static> {
            self
        }
        fn kind(&self) -> sqlx::error::ErrorKind {
            sqlx::error::ErrorKind::Other
        }
    }

    /// The kind and retryability `query_failed` gives `error`.
    fn classified(error: sqlx::Error) -> (ErrorKind, Retryability) {
        let error = super::query_failed("test")(error);
        (error.kind(), error.retryability())
    }

    fn coded(code: i32) -> sqlx::Error {
        sqlx::Error::Database(Box::new(Coded(code)))
    }

    /// E10: `SQLITE_BUSY`, plain and extended (`BUSY_RECOVERY` 261, `BUSY_SNAPSHOT` 517), is
    /// etl's retryable `SourceLockTimeout`.
    #[test]
    fn busy_is_a_retryable_lock_timeout() {
        for code in [5, 261, 517] {
            assert_eq!(
                classified(coded(code)),
                (ErrorKind::SourceLockTimeout, Retryability::Retryable),
                "code {code}"
            );
        }
    }

    /// E10: `SQLITE_LOCKED`, plain and extended (`LOCKED_SHAREDCACHE` 262), is etl's retryable
    /// `SourceLockTimeout`.
    #[test]
    fn locked_is_a_retryable_lock_timeout() {
        for code in [6, 262] {
            assert_eq!(
                classified(coded(code)),
                (ErrorKind::SourceLockTimeout, Retryability::Retryable),
                "code {code}"
            );
        }
    }

    /// E10: the writer pool's acquire timing out is etl's retryable `SourceConnectionFailed`.
    #[test]
    fn pool_timeout_is_a_retryable_connection_failure() {
        assert_eq!(
            classified(sqlx::Error::PoolTimedOut),
            (ErrorKind::SourceConnectionFailed, Retryability::Retryable)
        );
    }

    /// E10: an I/O error, from sqlx or as `SQLITE_IOERR` (plain and extended, `IOERR_READ` 266,
    /// `IOERR_FSYNC` 1034), is a `SourceIoError` marked retryable.
    #[test]
    fn io_errors_are_retryable() {
        for error in [
            sqlx::Error::Io(std::io::Error::other("disk")),
            coded(10),
            coded(266),
            coded(1034),
        ] {
            assert_eq!(
                classified(error),
                (ErrorKind::SourceIoError, Retryability::Retryable)
            );
        }
    }

    /// E10: real query and logic errors stay `SourceQueryFailed`, which etl does not retry: a
    /// generic SQL error (1), a constraint (19, `CONSTRAINT_UNIQUE` 2067), a corrupt or foreign
    /// file (11, 26), a missing row, a decode error and a closed pool.
    #[test]
    fn query_and_logic_errors_stay_permanent() {
        for error in [
            coded(1),
            coded(19),
            coded(2067),
            coded(11),
            coded(26),
            sqlx::Error::RowNotFound,
            sqlx::Error::ColumnNotFound("lsn".into()),
            sqlx::Error::PoolClosed,
        ] {
            let shown = error.to_string();
            assert_eq!(
                classified(error),
                (ErrorKind::SourceQueryFailed, Retryability::Permanent),
                "{shown}"
            );
        }
    }

    /// E10 end to end: another connection (an operator command beside `walle run`) holds the
    /// write lock past the 5 s busy timeout. The checkpoint write fails with a retryable
    /// `SourceLockTimeout`, which etl retries; once the holder commits, the same write succeeds
    /// and the cache matches the file.
    #[tokio::test]
    async fn a_held_write_lock_is_a_retryable_error_then_succeeds() {
        use sqlx::Connection as _;
        let (dir, db, store) = fresh().await;
        store.load_cache().await.expect("load");
        let mut holder =
            sqlx::SqliteConnection::connect(&format!("sqlite://{}", db.path().display()))
                .await
                .expect("connect the holder");
        sqlx::query("BEGIN IMMEDIATE")
            .execute(&mut holder)
            .await
            .expect("take the write lock");

        let error = store
            .upsert_replication_checkpoint(WorkerType::Apply, PgLsn::from(7))
            .await
            .expect_err("the write lock is held");
        assert_eq!(error.kind(), ErrorKind::SourceLockTimeout, "{error}");
        assert_eq!(error.retryability(), Retryability::Retryable, "{error}");

        sqlx::query("COMMIT")
            .execute(&mut holder)
            .await
            .expect("release the write lock");
        assert_eq!(
            store
                .upsert_replication_checkpoint(WorkerType::Apply, PgLsn::from(7))
                .await
                .expect("the retry succeeds"),
            PgLsn::from(7)
        );
        assert_eq!(
            store
                .get_replication_checkpoint(WorkerType::Apply)
                .await
                .expect("get"),
            Some(PgLsn::from(7))
        );
        assert_eq!(
            reopened(&dir)
                .await
                .get_replication_checkpoint(WorkerType::Apply)
                .await
                .expect("get"),
            Some(PgLsn::from(7)),
            "the cache matches the file"
        );
    }
}
