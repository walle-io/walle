//! `SchemaRegistry` on SQLite (table `schemas`, migration `0003_stores.sql`), ported from
//! `PgSchemaRegistry`.
//!
//! **Concurrency.** `register` is one `BEGIN IMMEDIATE` transaction on the single writer, so
//! registrations are serialized (the Postgres per-table advisory lock): each sees the versions
//! the previous one committed, and two different column lists never compute the same `max + 1`.
//! Registering a column list that already exists keeps its version and `first_position`, and
//! raises `last_position` to the registration's position when that is greater. Positions are
//! BLOBs and compare bytewise, the order of [`Position`]. `forget` sets `forgotten`: the row
//! leaves the history but keeps its version number.

use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use sqlx::Row;
use sqlx::sqlite::SqliteRow;
use walle_core::schema::{
    Column, NewSchema, Registered, SchemaError, SchemaRegistry, TableSchema, fingerprint,
};
use walle_core::{Position, SourceId};

use crate::db::SqliteDb;
use crate::log::{BEGIN, now_micros};

/// SQLite-backed `SchemaRegistry`.
#[derive(Clone, Debug)]
pub struct SqliteSchemaRegistry {
    db: SqliteDb,
}

impl SqliteSchemaRegistry {
    /// Use an open, migrated system DB.
    pub fn new(db: SqliteDb) -> Self {
        SqliteSchemaRegistry { db }
    }
}

fn backend(e: impl std::error::Error + Send + Sync + 'static) -> SchemaError {
    SchemaError::Backend(Box::new(e))
}

/// The columns `table_schema` decodes.
macro_rules! columns {
    () => {
        "source_id, namespace, table_name, version, columns, first_position, last_position"
    };
}

fn table_schema(row: &SqliteRow) -> Result<TableSchema, SchemaError> {
    let version: i64 = row.try_get("version").map_err(backend)?;
    let columns: String = row.try_get("columns").map_err(backend)?;
    let first_position: Vec<u8> = row.try_get("first_position").map_err(backend)?;
    let last_position: Vec<u8> = row.try_get("last_position").map_err(backend)?;
    Ok(TableSchema {
        source_id: SourceId(row.try_get("source_id").map_err(backend)?),
        namespace: row.try_get("namespace").map_err(backend)?,
        table: row.try_get("table_name").map_err(backend)?,
        version: u32::try_from(version)
            .map_err(|_| SchemaError::Backend(format!("schema version {version}").into()))?,
        columns: serde_json::from_str::<Vec<Column>>(&columns).map_err(backend)?,
        first_position: Position::from_bytes(Bytes::from(first_position)),
        last_position: Position::from_bytes(Bytes::from(last_position)),
    })
}

#[async_trait]
impl SchemaRegistry for SqliteSchemaRegistry {
    async fn register(&self, schema: NewSchema) -> Result<Registered, SchemaError> {
        let print = fingerprint(&schema.columns);
        let columns = serde_json::to_string(&schema.columns).map_err(backend)?;
        let mut tx = self.db.writer().begin_with(BEGIN).await.map_err(backend)?;
        let inserted = sqlx::query(
            "INSERT INTO schemas \
                 (source_id, namespace, table_name, version, fingerprint, columns, \
                  first_position, last_position, created_at) \
             SELECT ?1, ?2, ?3, coalesce(max(version), 0) + 1, ?4, ?5, ?6, ?6, ?7 \
             FROM schemas \
             WHERE source_id = ?1 AND namespace = ?2 AND table_name = ?3 \
             ON CONFLICT (source_id, namespace, table_name, fingerprint) DO UPDATE \
                 SET forgotten = 0, first_position = excluded.first_position, \
                     last_position = excluded.first_position \
                 WHERE schemas.forgotten",
        )
        .bind(&schema.source_id.0)
        .bind(&schema.namespace)
        .bind(&schema.table)
        .bind(&print[..])
        .bind(columns)
        .bind(schema.first_position.as_bytes())
        .bind(now_micros())
        .execute(&mut *tx)
        .await
        .map_err(backend)?;
        // A repeat sighting: raise `last_position` (a no-op for a row the insert just wrote).
        let version: i64 = sqlx::query_scalar(
            "UPDATE schemas SET last_position = max(last_position, ?5) \
             WHERE source_id = ?1 AND namespace = ?2 AND table_name = ?3 AND fingerprint = ?4 \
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
        // The insert affects a row when it wrote a version or revived a forgotten one.
        let version = u32::try_from(version)
            .map_err(|_| SchemaError::Backend(format!("schema version {version}").into()))?;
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
        let row = sqlx::query(concat!(
            "SELECT ",
            columns!(),
            " FROM schemas \
             WHERE source_id = ?1 AND namespace = ?2 AND table_name = ?3 AND version = ?4"
        ))
        .bind(&source.0)
        .bind(namespace)
        .bind(table)
        .bind(i64::from(version))
        .fetch_optional(self.db.reader())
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
            " FROM schemas WHERE source_id = ?1 AND NOT forgotten \
             ORDER BY namespace, table_name, version"
        ))
        .bind(&source.0)
        .fetch_all(self.db.reader())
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
        let mut tx = self.db.writer().begin_with(BEGIN).await.map_err(backend)?;
        let done = sqlx::query(
            "UPDATE schemas SET forgotten = 1 \
             WHERE source_id = ?1 AND namespace = ?2 AND table_name = ?3 AND NOT forgotten",
        )
        .bind(&source.0)
        .bind(namespace)
        .bind(table)
        .execute(&mut *tx)
        .await
        .map_err(backend)?;
        tx.commit().await.map_err(backend)?;
        Ok(done.rows_affected())
    }
}
