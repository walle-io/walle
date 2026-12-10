//! `AuditStore` on SQLite (table `audit`, migration `0003_stores.sql`), ported from `PgAudit`.
//!
//! `at` and `finished_at` are stamped by the process clock (unix microseconds); `source_addr` is
//! stored as text and `params` as JSON text. A `finish` is one `UPDATE … WHERE result =
//! 'started'`, so an event is finished at most once. Every write is one `BEGIN IMMEDIATE`
//! transaction on the single writer.

use std::net::IpAddr;

use async_trait::async_trait;
use sqlx::Row;
use sqlx::sqlite::SqliteRow;
use walle_core::audit::{
    AuditError, AuditEvent, AuditFilter, AuditResult, AuditStore, NewAuditEvent,
};

use crate::db::SqliteDb;
use crate::log::{BEGIN, now_micros};

/// SQLite-backed `AuditStore`.
#[derive(Clone, Debug)]
pub struct SqliteAudit {
    db: SqliteDb,
}

impl SqliteAudit {
    /// Use an open, migrated system DB.
    pub fn new(db: SqliteDb) -> Self {
        SqliteAudit { db }
    }

    async fn insert(
        &self,
        e: NewAuditEvent,
        result: AuditResult,
        status: Option<i16>,
        detail: Option<&str>,
    ) -> Result<i64, AuditError> {
        let params = serde_json::to_string(&e.params).map_err(backend)?;
        let mut tx = self.db.writer().begin_with(BEGIN).await.map_err(backend)?;
        let id = sqlx::query_scalar(
            "INSERT INTO audit \
                 (at, actor, actor_kind, action, resource, request_id, source_addr, params, \
                  result, status, detail) \
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11) \
             RETURNING id",
        )
        .bind(now_micros())
        .bind(&e.actor)
        .bind(&e.actor_kind)
        .bind(&e.action)
        .bind(&e.resource)
        .bind(&e.request_id)
        .bind(e.source_addr.to_string())
        .bind(params)
        .bind(result.as_str())
        .bind(status)
        .bind(detail)
        .fetch_one(&mut *tx)
        .await
        .map_err(backend)?;
        tx.commit().await.map_err(backend)?;
        Ok(id)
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

fn event_row(row: &SqliteRow) -> Result<AuditEvent, AuditError> {
    let result: String = row.try_get("result").map_err(backend)?;
    let addr: String = row.try_get("source_addr").map_err(backend)?;
    let status: Option<i64> = row.try_get("status").map_err(backend)?;
    let params: String = row.try_get("params").map_err(backend)?;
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
        params: serde_json::from_str(&params).map_err(backend)?,
        result: AuditResult::parse(&result)
            .ok_or_else(|| corrupt(format!("unknown audit result {result:?}")))?,
        status: status.map(|s| u16::try_from(s).unwrap_or(0)),
        detail: row.try_get("detail").map_err(backend)?,
    })
}

#[async_trait]
impl AuditStore for SqliteAudit {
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
        let mut tx = self.db.writer().begin_with(BEGIN).await.map_err(backend)?;
        // `max(?, at)`: the clock may step back between the two stamps.
        let updated = sqlx::query(
            "UPDATE audit \
             SET result = ?2, status = ?3, detail = ?4, finished_at = max(?5, at) \
             WHERE id = ?1 AND result = 'started'",
        )
        .bind(id)
        .bind(result.as_str())
        .bind(status_column(status))
        .bind(detail)
        .bind(now_micros())
        .execute(&mut *tx)
        .await
        .map_err(backend)?;
        tx.commit().await.map_err(backend)?;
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
        sqlx::query(
            "SELECT id, at, finished_at, actor, actor_kind, action, resource, request_id, \
                    source_addr, params, result, status, detail \
             FROM audit \
             WHERE (?1 IS NULL OR id < ?1) \
               AND (?2 IS NULL OR actor = ?2) \
               AND (?3 IS NULL OR action = ?3) \
             ORDER BY id DESC \
             LIMIT ?4",
        )
        .bind(f.after)
        .bind(f.actor.as_deref())
        .bind(f.action.as_deref())
        .bind(i64::try_from(f.limit).unwrap_or(i64::MAX))
        .fetch_all(self.db.reader())
        .await
        .map_err(backend)?
        .iter()
        .map(event_row)
        .collect()
    }

    async fn prune(&self, before: i64) -> Result<u64, AuditError> {
        let mut tx = self.db.writer().begin_with(BEGIN).await.map_err(backend)?;
        let deleted = sqlx::query("DELETE FROM audit WHERE at < ?1")
            .bind(before)
            .execute(&mut *tx)
            .await
            .map_err(backend)?;
        tx.commit().await.map_err(backend)?;
        Ok(deleted.rows_affected())
    }
}
