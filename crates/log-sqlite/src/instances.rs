//! `InstanceRegistry` on SQLite (table `instances`, migration `0003_stores.sql`), ported from
//! `PgInstances`.
//!
//! `last_seen` and the listing's clock are the process clock (unix microseconds); the id is the
//! hyphenated uuid, `roles` and `report` JSON text. In-process writes serialize on the single
//! writer, and `BEGIN IMMEDIATE` serializes against another process on the file.

use std::time::Duration;

use async_trait::async_trait;
use sqlx::sqlite::SqliteRow;
use sqlx::{Row, SqliteConnection};
use uuid::Uuid;
use walle_core::instances::{
    Instance, InstanceError, InstanceListing, InstanceRegistry, InstanceReport,
};

use crate::db::SqliteDb;
use crate::log::{BEGIN, now_micros};

/// SQLite-backed `InstanceRegistry`.
#[derive(Clone, Debug)]
pub struct SqliteInstances {
    db: SqliteDb,
}

impl SqliteInstances {
    /// Use an open, migrated system DB.
    pub fn new(db: SqliteDb) -> Self {
        SqliteInstances { db }
    }

    /// Upserts `i` unless `conflict` finds one among the listed instances, in one `BEGIN
    /// IMMEDIATE` transaction: the write lock is taken before the listing is read, so two
    /// processes registering at once are serialized and the second one's listing holds the first
    /// one's row. Returns what `conflict` found, and writes nothing, when it found something.
    pub async fn register_exclusive<C>(
        &self,
        i: &Instance,
        conflict: impl FnOnce(&InstanceListing) -> Option<C>,
    ) -> Result<Option<C>, InstanceError> {
        let mut tx = self.db.writer().begin_with(BEGIN).await.map_err(backend)?;
        let listing = list_in(&mut tx).await?;
        if let Some(found) = conflict(&listing) {
            // Dropping the transaction rolls it back; nothing was written.
            return Ok(Some(found));
        }
        upsert(&mut tx, i).await?;
        tx.commit().await.map_err(backend)?;
        Ok(None)
    }
}

fn backend(e: impl std::error::Error + Send + Sync + 'static) -> InstanceError {
    InstanceError::Backend(Box::new(e))
}

fn micros(d: Duration) -> i64 {
    i64::try_from(d.as_micros()).unwrap_or(i64::MAX)
}

fn instance_row(row: &SqliteRow) -> Result<Instance, InstanceError> {
    let id: String = row.try_get("id").map_err(backend)?;
    let roles: String = row.try_get("roles").map_err(backend)?;
    let report: String = row.try_get("report").map_err(backend)?;
    Ok(Instance {
        id: Uuid::parse_str(&id).map_err(backend)?,
        hostname: row.try_get("hostname").map_err(backend)?,
        version: row.try_get("version").map_err(backend)?,
        roles: serde_json::from_str(&roles).map_err(backend)?,
        started_at: row.try_get("started_at").map_err(backend)?,
        last_seen: row.try_get("last_seen").map_err(backend)?,
        config_digest: row.try_get("config_digest").map_err(backend)?,
        report: serde_json::from_str::<InstanceReport>(&report).map_err(backend)?,
    })
}

/// Inserts or replaces the row of `i.id`, stamping `last_seen` with the process clock.
async fn upsert(conn: &mut SqliteConnection, i: &Instance) -> Result<(), InstanceError> {
    sqlx::query(
        "INSERT INTO instances \
             (id, hostname, version, roles, started_at, last_seen, config_digest, report) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8) \
         ON CONFLICT (id) DO UPDATE SET \
             hostname = excluded.hostname, version = excluded.version, \
             roles = excluded.roles, started_at = excluded.started_at, \
             last_seen = excluded.last_seen, config_digest = excluded.config_digest, \
             report = excluded.report",
    )
    .bind(i.id.to_string())
    .bind(&i.hostname)
    .bind(&i.version)
    .bind(serde_json::to_string(&i.roles).map_err(backend)?)
    .bind(i.started_at)
    .bind(now_micros())
    .bind(&i.config_digest)
    .bind(serde_json::to_string(&i.report).map_err(backend)?)
    .execute(conn)
    .await
    .map_err(backend)?;
    Ok(())
}

/// Every instance, then the process clock, on `conn`. The rows are read first, then the clock,
/// so the clock is never older than a row's `last_seen` (stamped before its commit).
async fn list_in(conn: &mut SqliteConnection) -> Result<InstanceListing, InstanceError> {
    let instances = sqlx::query(
        "SELECT id, hostname, version, roles, started_at, last_seen, config_digest, report \
         FROM instances ORDER BY id",
    )
    .fetch_all(&mut *conn)
    .await
    .map_err(backend)?
    .iter()
    .map(instance_row)
    .collect::<Result<_, _>>()?;
    Ok(InstanceListing {
        now: now_micros(),
        instances,
    })
}

#[async_trait]
impl InstanceRegistry for SqliteInstances {
    async fn heartbeat(&self, i: &Instance) -> Result<(), InstanceError> {
        let mut tx = self.db.writer().begin_with(BEGIN).await.map_err(backend)?;
        upsert(&mut tx, i).await?;
        tx.commit().await.map_err(backend)
    }

    async fn remove(&self, id: Uuid) -> Result<(), InstanceError> {
        let mut tx = self.db.writer().begin_with(BEGIN).await.map_err(backend)?;
        sqlx::query("DELETE FROM instances WHERE id = ?1")
            .bind(id.to_string())
            .execute(&mut *tx)
            .await
            .map_err(backend)?;
        tx.commit().await.map_err(backend)
    }

    async fn list(&self) -> Result<InstanceListing, InstanceError> {
        let mut conn = self.db.reader().acquire().await.map_err(backend)?;
        list_in(&mut conn).await
    }

    async fn prune(&self, stale_for: Duration) -> Result<u64, InstanceError> {
        let mut tx = self.db.writer().begin_with(BEGIN).await.map_err(backend)?;
        let deleted = sqlx::query("DELETE FROM instances WHERE last_seen < ?1")
            .bind(now_micros().saturating_sub(micros(stale_for)))
            .execute(&mut *tx)
            .await
            .map_err(backend)?;
        tx.commit().await.map_err(backend)?;
        Ok(deleted.rows_affected())
    }
}
