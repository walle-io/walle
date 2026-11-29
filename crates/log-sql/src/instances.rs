//! `InstanceRegistry` on Postgres, in schema `walle` of walle's system DB (table
//! `walle.instances`, migration `0011_instances.sql`).
//!
//! `last_seen` is stamped by the database (`now()`); times travel as unix microseconds and the
//! id as text, cast to `uuid`.

use std::time::Duration;

use async_trait::async_trait;
use sqlx::postgres::{PgPool, PgRow};
use sqlx::types::Json;
use sqlx::{Connection, Row};
use uuid::Uuid;
use walle_core::instances::{
    Instance, InstanceError, InstanceListing, InstanceRegistry, InstanceReport,
};

use crate::postgres::migrate;

/// Postgres-backed `InstanceRegistry`.
pub struct PgInstances {
    pool: PgPool,
}

impl PgInstances {
    /// Use an existing pool and apply walle's migrations if they are not applied yet. The
    /// pool's connections are left unchanged.
    pub async fn from_pool(pool: PgPool) -> Result<PgInstances, InstanceError> {
        // Migrating changes the connection's search_path, so it must not go back to the pool.
        let mut conn = pool.acquire().await.map_err(backend)?.detach();
        migrate(&mut conn, None).await.map_err(backend)?;
        conn.close().await.map_err(backend)?;
        Ok(PgInstances { pool })
    }
}

fn backend(e: impl std::error::Error + Send + Sync + 'static) -> InstanceError {
    InstanceError::Backend(Box::new(e))
}

fn micros(d: Duration) -> i64 {
    i64::try_from(d.as_micros()).unwrap_or(i64::MAX)
}

fn instance_row(row: &PgRow) -> Result<Instance, InstanceError> {
    let id: String = row.try_get("id").map_err(backend)?;
    let report: Json<InstanceReport> = row.try_get("report").map_err(backend)?;
    Ok(Instance {
        id: Uuid::parse_str(&id).map_err(backend)?,
        hostname: row.try_get("hostname").map_err(backend)?,
        version: row.try_get("version").map_err(backend)?,
        roles: row.try_get("roles").map_err(backend)?,
        started_at: row.try_get("started_at").map_err(backend)?,
        last_seen: row.try_get("last_seen").map_err(backend)?,
        config_digest: row.try_get("config_digest").map_err(backend)?,
        report: report.0,
    })
}

#[async_trait]
impl InstanceRegistry for PgInstances {
    async fn heartbeat(&self, i: &Instance) -> Result<(), InstanceError> {
        sqlx::query(
            "INSERT INTO walle.instances \
                 (id, hostname, version, roles, started_at, last_seen, config_digest, report) \
             VALUES ($1::uuid, $2, $3, $4, \
                     'epoch'::timestamptz + $5 * interval '1 microsecond', now(), $6, $7) \
             ON CONFLICT (id) DO UPDATE SET \
                 hostname = excluded.hostname, version = excluded.version, \
                 roles = excluded.roles, started_at = excluded.started_at, \
                 last_seen = excluded.last_seen, config_digest = excluded.config_digest, \
                 report = excluded.report",
        )
        .bind(i.id.to_string())
        .bind(&i.hostname)
        .bind(&i.version)
        .bind(&i.roles)
        .bind(i.started_at)
        .bind(&i.config_digest)
        .bind(Json(&i.report))
        .execute(&self.pool)
        .await
        .map_err(backend)?;
        Ok(())
    }

    async fn remove(&self, id: Uuid) -> Result<(), InstanceError> {
        sqlx::query("DELETE FROM walle.instances WHERE id = $1::uuid")
            .bind(id.to_string())
            .execute(&self.pool)
            .await
            .map_err(backend)?;
        Ok(())
    }

    async fn list(&self) -> Result<InstanceListing, InstanceError> {
        // The rows first, then the clock: under READ COMMITTED each statement sees what was
        // committed before it started, and a heartbeat's `last_seen` (its own `now()`) precedes
        // its commit, so `clock_timestamp()` read afterwards is never older than a row read.
        // (`now()` would be the transaction's start, which a later-committed row can pass.)
        let mut tx = self.pool.begin().await.map_err(backend)?;
        let instances = sqlx::query(
            "SELECT id::text AS id, hostname, version, roles, \
                    (extract(epoch FROM started_at) * 1000000)::int8 AS started_at, \
                    (extract(epoch FROM last_seen) * 1000000)::int8 AS last_seen, \
                    config_digest, report \
             FROM walle.instances ORDER BY id",
        )
        .fetch_all(&mut *tx)
        .await
        .map_err(backend)?
        .iter()
        .map(instance_row)
        .collect::<Result<_, _>>()?;
        let now: i64 =
            sqlx::query_scalar("SELECT (extract(epoch FROM clock_timestamp()) * 1000000)::int8")
                .fetch_one(&mut *tx)
                .await
                .map_err(backend)?;
        tx.commit().await.map_err(backend)?;
        Ok(InstanceListing { now, instances })
    }

    async fn prune(&self, stale_for: Duration) -> Result<u64, InstanceError> {
        let deleted = sqlx::query(
            "DELETE FROM walle.instances \
             WHERE last_seen < now() - $1 * interval '1 microsecond'",
        )
        .bind(micros(stale_for))
        .execute(&self.pool)
        .await
        .map_err(backend)?;
        Ok(deleted.rows_affected())
    }
}
