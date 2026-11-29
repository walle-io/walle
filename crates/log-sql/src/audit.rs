//! `AuditStore` on Postgres, in schema `walle` of walle's system DB (table `walle.audit`,
//! migration `0010_audit.sql`).
//!
//! `at` and `finished_at` are stamped by the database (`now()`) and read back as unix
//! microseconds. `source_addr` travels as text and is cast to `inet`. A `finish` is one
//! `UPDATE … WHERE result = 'started'`, so an event is finished at most once.

use std::net::IpAddr;

use async_trait::async_trait;
use sqlx::postgres::{PgPool, PgRow};
use sqlx::types::Json;
use sqlx::{Connection, Row};
use walle_core::audit::{
    AuditError, AuditEvent, AuditFilter, AuditResult, AuditStore, NewAuditEvent,
};

use crate::postgres::migrate;

/// The `audit` columns `event_row` decodes, with the timestamps as unix microseconds and the
/// address as text.
macro_rules! columns {
    () => {
        "id, \
         (extract(epoch FROM at) * 1000000)::int8 AS at, \
         (extract(epoch FROM finished_at) * 1000000)::int8 AS finished_at, \
         actor, actor_kind, action, resource, request_id, host(source_addr) AS source_addr, \
         params, result, status, detail"
    };
}

/// Postgres-backed `AuditStore`.
pub struct PgAudit {
    pool: PgPool,
}

impl PgAudit {
    /// Use an existing pool (the API's) and apply walle's migrations if they are not applied
    /// yet. The pool's connections are left unchanged.
    pub async fn from_pool(pool: PgPool) -> Result<PgAudit, AuditError> {
        // Migrating changes the connection's search_path, so it must not go back to the pool.
        let mut conn = pool.acquire().await.map_err(backend)?.detach();
        migrate(&mut conn, None).await.map_err(backend)?;
        conn.close().await.map_err(backend)?;
        Ok(PgAudit { pool })
    }

    async fn insert(
        &self,
        e: NewAuditEvent,
        result: AuditResult,
        status: Option<i16>,
        detail: Option<&str>,
    ) -> Result<i64, AuditError> {
        sqlx::query_scalar(
            "INSERT INTO walle.audit \
                 (actor, actor_kind, action, resource, request_id, source_addr, params, result, \
                  status, detail) \
             VALUES ($1, $2, $3, $4, $5, $6::inet, $7, $8, $9, $10) \
             RETURNING id",
        )
        .bind(&e.actor)
        .bind(&e.actor_kind)
        .bind(&e.action)
        .bind(&e.resource)
        .bind(&e.request_id)
        .bind(e.source_addr.to_string())
        .bind(Json(&e.params))
        .bind(result.as_str())
        .bind(status)
        .bind(detail)
        .fetch_one(&self.pool)
        .await
        .map_err(backend)
    }
}

fn backend(e: impl std::error::Error + Send + Sync + 'static) -> AuditError {
    AuditError::Backend(Box::new(e))
}

fn corrupt(message: String) -> AuditError {
    AuditError::Backend(message.into())
}

/// HTTP statuses are below 1000; a value outside `i16` is stored as `NULL` rather than wrapped.
fn status_column(status: u16) -> Option<i16> {
    i16::try_from(status).ok()
}

fn event_row(row: &PgRow) -> Result<AuditEvent, AuditError> {
    let result: String = row.try_get("result").map_err(backend)?;
    let addr: String = row.try_get("source_addr").map_err(backend)?;
    let status: Option<i16> = row.try_get("status").map_err(backend)?;
    let params: Json<serde_json::Value> = row.try_get("params").map_err(backend)?;
    Ok(AuditEvent {
        id: row.try_get("id").map_err(backend)?,
        at: row.try_get("at").map_err(backend)?,
        finished_at: row.try_get("finished_at").map_err(backend)?,
        actor: row.try_get("actor").map_err(backend)?,
        actor_kind: row.try_get("actor_kind").map_err(backend)?,
        action: row.try_get("action").map_err(backend)?,
        resource: row.try_get("resource").map_err(backend)?,
        request_id: row.try_get("request_id").map_err(backend)?,
        source_addr: addr
            .parse::<IpAddr>()
            .map_err(|_| corrupt(format!("audit source_addr {addr:?} is not an address")))?,
        params: params.0,
        result: AuditResult::parse(&result)
            .ok_or_else(|| corrupt(format!("unknown audit result {result:?}")))?,
        status: status.map(|s| u16::try_from(s).unwrap_or(0)),
        detail: row.try_get("detail").map_err(backend)?,
    })
}

#[async_trait]
impl AuditStore for PgAudit {
    async fn begin(&self, e: NewAuditEvent) -> Result<i64, AuditError> {
        self.insert(e, AuditResult::Started, None, None).await
    }

    async fn finish(
        &self,
        id: i64,
        result: AuditResult,
        status: u16,
        detail: Option<&str>,
    ) -> Result<(), AuditError> {
        let updated = sqlx::query(
            "UPDATE walle.audit \
             SET result = $2, status = $3, detail = $4, finished_at = greatest(now(), at) \
             WHERE id = $1 AND result = 'started'",
        )
        .bind(id)
        .bind(result.as_str())
        .bind(status_column(status))
        .bind(detail)
        .execute(&self.pool)
        .await
        .map_err(backend)?;
        match updated.rows_affected() {
            0 => Err(AuditError::NotFound(id)),
            _ => Ok(()),
        }
    }

    async fn record_denied(&self, e: NewAuditEvent, detail: &str) -> Result<i64, AuditError> {
        self.insert(e, AuditResult::Denied, status_column(403), Some(detail))
            .await
    }

    async fn list(&self, f: AuditFilter) -> Result<Vec<AuditEvent>, AuditError> {
        sqlx::query(concat!(
            "SELECT ",
            columns!(),
            " FROM walle.audit \
             WHERE ($1::int8 IS NULL OR id < $1) \
               AND ($2::text IS NULL OR actor = $2) \
               AND ($3::text IS NULL OR action = $3) \
             ORDER BY id DESC \
             LIMIT $4"
        ))
        .bind(f.after)
        .bind(f.actor.as_deref())
        .bind(f.action.as_deref())
        .bind(i64::try_from(f.limit).unwrap_or(i64::MAX))
        .fetch_all(&self.pool)
        .await
        .map_err(backend)?
        .iter()
        .map(event_row)
        .collect()
    }

    async fn prune(&self, before: i64) -> Result<u64, AuditError> {
        let deleted = sqlx::query(
            "DELETE FROM walle.audit \
             WHERE at < 'epoch'::timestamptz + $1 * interval '1 microsecond'",
        )
        .bind(before)
        .execute(&self.pool)
        .await
        .map_err(backend)?;
        Ok(deleted.rows_affected())
    }
}
