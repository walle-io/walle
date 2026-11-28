//! `SchemaRegistry` on Postgres, in schema `walle` of walle's system DB (table `walle.schemas`,
//! migration `0005_schemas.sql`).
//!
//! **Concurrency.** `register` runs in one transaction that first takes a transaction-scoped
//! advisory lock on the table (`hashtext('walle.schemas:' || source_id || '.' || namespace || '.'
//! || table_name)`), so registrations of one table are serialised: each sees the versions the
//! previous one committed, and two different column lists never compute the same `max + 1` (no
//! primary-key violation). Hash collisions only serialise unrelated tables. Registering a column
//! list that already exists keeps its version and `first_position`, and raises `last_position`
//! (migration `0007_schemas_last_position.sql`) to the registration's position when that is
//! greater. Positions compare as bytes, the order of [`Position`].
//!
//! `created_at` is unix microseconds from the system clock at registration. `forget` sets
//! `forgotten` (migration `0006_schemas_forgotten.sql`): the row leaves the history but keeps its
//! version number.

use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use bytes::Bytes;
use sqlx::postgres::{PgPool, PgPoolOptions, PgRow};
use sqlx::types::Json;
use sqlx::{Connection, Row};
use walle_core::schema::{
    Column, NewSchema, Registered, SchemaError, SchemaRegistry, TableSchema, fingerprint,
};
use walle_core::{Position, SourceId};

use crate::postgres::migrate;

/// Postgres-backed `SchemaRegistry`. Safe to share between tasks and processes: registrations of
/// one table are serialised (see the module docs).
pub struct PgSchemaRegistry {
    pool: PgPool,
}

impl PgSchemaRegistry {
    /// Connect to the system DB at `url` and apply walle's migrations (schema `walle`).
    pub async fn connect(url: &str) -> Result<PgSchemaRegistry, SchemaError> {
        let pool = PgPoolOptions::new().connect(url).await.map_err(backend)?;
        PgSchemaRegistry::from_pool(pool).await
    }

    /// Use an existing pool (e.g. [`PgLog::read_pool`](crate::PgLog::read_pool)) and apply walle's
    /// migrations if they are not applied yet. The pool's connections are left unchanged.
    pub async fn from_pool(pool: PgPool) -> Result<PgSchemaRegistry, SchemaError> {
        // Migrating changes the connection's search_path, so it must not go back to the pool.
        let mut conn = pool.acquire().await.map_err(backend)?.detach();
        migrate(&mut conn, None).await.map_err(backend)?;
        conn.close().await.map_err(backend)?;
        Ok(PgSchemaRegistry { pool })
    }
}

fn backend(e: impl std::error::Error + Send + Sync + 'static) -> SchemaError {
    SchemaError::Backend(Box::new(e))
}

fn now_micros() -> Result<i64, SchemaError> {
    let micros = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(backend)?
        .as_micros();
    i64::try_from(micros).map_err(|_| SchemaError::Backend("clock beyond i64 microseconds".into()))
}

/// The columns `table_schema` decodes.
macro_rules! columns {
    () => {
        "source_id, namespace, table_name, version, columns, first_position, last_position"
    };
}

fn table_schema(row: &PgRow) -> Result<TableSchema, SchemaError> {
    let version: i32 = row.try_get("version").map_err(backend)?;
    let columns: Json<Vec<Column>> = row.try_get("columns").map_err(backend)?;
    let first_position: Vec<u8> = row.try_get("first_position").map_err(backend)?;
    let last_position: Vec<u8> = row.try_get("last_position").map_err(backend)?;
    Ok(TableSchema {
        source_id: SourceId(row.try_get("source_id").map_err(backend)?),
        namespace: row.try_get("namespace").map_err(backend)?,
        table: row.try_get("table_name").map_err(backend)?,
        version: u32::try_from(version).map_err(|_| {
            SchemaError::Backend(format!("negative schema version {version}").into())
        })?,
        columns: columns.0,
        first_position: Position::from_bytes(Bytes::from(first_position)),
        last_position: Position::from_bytes(Bytes::from(last_position)),
    })
}

#[async_trait]
impl SchemaRegistry for PgSchemaRegistry {
    async fn register(&self, schema: NewSchema) -> Result<Registered, SchemaError> {
        let print = fingerprint(&schema.columns);
        let created_at = now_micros()?;
        let mut tx = self.pool.begin().await.map_err(backend)?;
        sqlx::query(
            "SELECT pg_advisory_xact_lock(hashtext( \
                 'walle.schemas:' || $1::text || '.' || $2::text || '.' || $3::text))",
        )
        .bind(&schema.source_id.0)
        .bind(&schema.namespace)
        .bind(&schema.table)
        .execute(&mut *tx)
        .await
        .map_err(backend)?;
        let inserted = sqlx::query(
            "INSERT INTO walle.schemas \
                 (source_id, namespace, table_name, version, fingerprint, columns, \
                  first_position, last_position, created_at) \
             SELECT $1::text, $2::text, $3::text, coalesce(max(version), 0) + 1, $4, $5, $6, $6, \
                    $7 \
             FROM walle.schemas \
             WHERE source_id = $1 AND namespace = $2 AND table_name = $3 \
             ON CONFLICT (source_id, namespace, table_name, fingerprint) DO UPDATE \
                 SET forgotten = false, first_position = EXCLUDED.first_position, \
                     last_position = EXCLUDED.first_position \
                 WHERE walle.schemas.forgotten",
        )
        .bind(&schema.source_id.0)
        .bind(&schema.namespace)
        .bind(&schema.table)
        .bind(&print[..])
        .bind(Json(&schema.columns))
        .bind(schema.first_position.as_bytes())
        .bind(created_at)
        .execute(&mut *tx)
        .await
        .map_err(backend)?;
        // A repeat sighting: raise `last_position` (a no-op for a row the insert just wrote).
        let version: i32 = sqlx::query_scalar(
            "UPDATE walle.schemas SET last_position = greatest(last_position, $5) \
             WHERE source_id = $1 AND namespace = $2 AND table_name = $3 AND fingerprint = $4 \
             RETURNING version",
        )
        .bind(&schema.source_id.0)
        .bind(&schema.namespace)
        .bind(&schema.table)
        .bind(&print[..])
        .bind(schema.first_position.as_bytes())
        .fetch_one(&mut *tx)
        .await
        .map_err(backend)?;
        tx.commit().await.map_err(backend)?;
        // The statement affects a row when it inserted a version or revived a forgotten one.
        let version = u32::try_from(version).map_err(|_| {
            SchemaError::Backend(format!("negative schema version {version}").into())
        })?;
        Ok(Registered {
            version,
            created: inserted.rows_affected() > 0,
        })
    }

    async fn get(
        &self,
        source: &SourceId,
        namespace: &str,
        table: &str,
        version: u32,
    ) -> Result<Option<Arc<TableSchema>>, SchemaError> {
        let Ok(version) = i32::try_from(version) else {
            return Ok(None); // beyond int: never registered
        };
        let row = sqlx::query(concat!(
            "SELECT ",
            columns!(),
            " FROM walle.schemas \
             WHERE source_id = $1 AND namespace = $2 AND table_name = $3 AND version = $4"
        ))
        .bind(&source.0)
        .bind(namespace)
        .bind(table)
        .bind(version)
        .fetch_optional(&self.pool)
        .await
        .map_err(backend)?;
        row.as_ref()
            .map(table_schema)
            .transpose()
            .map(|s| s.map(Arc::new))
    }

    async fn history(&self, source: &SourceId) -> Result<Vec<TableSchema>, SchemaError> {
        let rows = sqlx::query(concat!(
            "SELECT ",
            columns!(),
            " FROM walle.schemas WHERE source_id = $1 AND NOT forgotten \
             ORDER BY namespace, table_name, version"
        ))
        .bind(&source.0)
        .fetch_all(&self.pool)
        .await
        .map_err(backend)?;
        rows.iter().map(table_schema).collect()
    }

    async fn forget(
        &self,
        source: &SourceId,
        namespace: &str,
        table: &str,
    ) -> Result<u64, SchemaError> {
        let done = sqlx::query(
            "UPDATE walle.schemas SET forgotten = true \
             WHERE source_id = $1 AND namespace = $2 AND table_name = $3 AND NOT forgotten",
        )
        .bind(&source.0)
        .bind(namespace)
        .bind(table)
        .execute(&self.pool)
        .await
        .map_err(backend)?;
        Ok(done.rows_affected())
    }
}
