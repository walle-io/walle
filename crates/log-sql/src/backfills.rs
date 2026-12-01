//! `BackfillStore` on Postgres, in schema `walle` of walle's system DB (tables `walle.backfills`
//! and `walle.initial_snapshots`, sequence `walle.backfill_ids`, migration `0008_backfills.sql`).
//!
//! Every transition is one `UPDATE … WHERE state = ANY(allowed) RETURNING`, so a transition and a
//! competing one (a `cancel` against a `chunk_done`) are serialised by the row lock and exactly
//! one wins; the loser re-tests its `WHERE` against the committed row. When the `UPDATE` matches
//! nothing, a follow-up `SELECT` tells a missing backfill from a refused transition.
//! `create_initial` is one transaction: the marker insert (`ON CONFLICT DO NOTHING`) decides, and
//! two concurrent callers of one key serialise on the marker row.
//!
//! Timestamps are read from the process clock (unix microseconds), never from the database.

use std::time::{SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use sqlx::postgres::{PgPool, PgPoolOptions, PgRow};
use sqlx::types::Json;
use sqlx::{Connection, Row};
use walle_core::SourceId;
use walle_core::backfill::{
    Backfill, BackfillError, BackfillState, BackfillStore, ChunkDone, NewBackfill,
};
use walle_core::log::WriterLease;

use crate::postgres::migrate;

/// The `backfills` columns `backfill_row` decodes (`table_name` is aliased to `table`).
macro_rules! columns {
    () => {
        "id, source_id, namespace, table_name, filter, pipelines, initial, state, cursor, rows, \
         chunks, evicted, estimated_rows, error, created_at, updated_at, finished_at"
    };
}

const INSERT: &str = concat!(
    "WITH n AS (SELECT nextval('walle.backfill_ids') AS n) \
     INSERT INTO walle.backfills \
         (seq, id, source_id, namespace, table_name, filter, pipelines, initial, state, \
          created_at, updated_at) \
     SELECT n, 'bf-' || n, $1, $2, $3, $4, $5, $6, 'pending', $7, $7 FROM n \
     RETURNING ",
    columns!()
);

/// Postgres-backed `BackfillStore`.
pub struct PgBackfills {
    pool: PgPool,
}

impl PgBackfills {
    /// Connect to the system DB at `url` and apply walle's migrations (schema `walle`).
    pub async fn connect(url: &str) -> Result<PgBackfills, BackfillError> {
        let pool = PgPoolOptions::new().connect(url).await.map_err(backend)?;
        PgBackfills::from_pool(pool).await
    }

    /// Use an existing pool (e.g. [`PgLog::read_pool`](crate::PgLog::read_pool)) and apply walle's
    /// migrations if they are not applied yet. The pool's connections are left unchanged.
    pub async fn from_pool(pool: PgPool) -> Result<PgBackfills, BackfillError> {
        // Migrating changes the connection's search_path, so it must not go back to the pool.
        let mut conn = pool.acquire().await.map_err(backend)?.detach();
        migrate(&mut conn, None).await.map_err(backend)?;
        conn.close().await.map_err(backend)?;
        Ok(PgBackfills { pool })
    }

    /// The row after an `UPDATE` matched nothing: `NotFound`, or `InvalidTransition` from the
    /// state the row is in now.
    async fn refused(&self, id: &str, to: BackfillState) -> BackfillError {
        match sqlx::query_scalar::<_, String>("SELECT state FROM walle.backfills WHERE id = $1")
            .bind(id)
            .fetch_optional(&self.pool)
            .await
        {
            Ok(None) => BackfillError::NotFound(id.into()),
            Ok(Some(text)) => match state(&text) {
                Ok(from) => BackfillError::InvalidTransition {
                    id: id.into(),
                    from,
                    to,
                },
                Err(e) => e,
            },
            Err(e) => backend(e),
        }
    }
}

fn backend(e: impl std::error::Error + Send + Sync + 'static) -> BackfillError {
    BackfillError::Backend(Box::new(e))
}

fn now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_micros()).unwrap_or(i64::MAX))
}

/// Counts beyond `i64::MAX` are beyond anything stored; clamping keeps them correct.
fn clamp(n: u64) -> i64 {
    i64::try_from(n).unwrap_or(i64::MAX)
}

fn state_text(state: BackfillState) -> &'static str {
    match state {
        BackfillState::Pending => "pending",
        BackfillState::Running => "running",
        BackfillState::Completed => "completed",
        BackfillState::Cancelled => "cancelled",
        BackfillState::Failed => "failed",
    }
}

fn state(text: &str) -> Result<BackfillState, BackfillError> {
    match text {
        "pending" => Ok(BackfillState::Pending),
        "running" => Ok(BackfillState::Running),
        "completed" => Ok(BackfillState::Completed),
        "cancelled" => Ok(BackfillState::Cancelled),
        "failed" => Ok(BackfillState::Failed),
        other => Err(BackfillError::Backend(
            format!("unknown backfill state {other:?}").into(),
        )),
    }
}

fn texts(states: &[BackfillState]) -> Vec<String> {
    states.iter().map(|s| state_text(*s).to_string()).collect()
}

fn backfill_row(row: &PgRow) -> Result<Backfill, BackfillError> {
    let text: String = row.try_get("state").map_err(backend)?;
    let cursor: Option<Json<Vec<Option<String>>>> = row.try_get("cursor").map_err(backend)?;
    // Counts are written from u64 clamped to i64::MAX and only ever added, so they are >= 0.
    let count = |name: &str| -> Result<u64, BackfillError> {
        let n: i64 = row.try_get(name).map_err(backend)?;
        Ok(u64::try_from(n).unwrap_or(0))
    };
    let estimated: Option<i64> = row.try_get("estimated_rows").map_err(backend)?;
    Ok(Backfill {
        id: row.try_get("id").map_err(backend)?,
        source_id: SourceId(row.try_get("source_id").map_err(backend)?),
        namespace: row.try_get("namespace").map_err(backend)?,
        table: row.try_get("table_name").map_err(backend)?,
        filter: row.try_get("filter").map_err(backend)?,
        pipelines: row.try_get("pipelines").map_err(backend)?,
        initial: row.try_get("initial").map_err(backend)?,
        state: state(&text)?,
        cursor: cursor.map(|c| c.0),
        rows: count("rows")?,
        chunks: count("chunks")?,
        evicted: count("evicted")?,
        estimated_rows: estimated.map(|n| u64::try_from(n).unwrap_or(0)),
        error: row.try_get("error").map_err(backend)?,
        created_at: row.try_get("created_at").map_err(backend)?,
        updated_at: row.try_get("updated_at").map_err(backend)?,
        finished_at: row.try_get("finished_at").map_err(backend)?,
    })
}

fn insert_query<'q>(
    new: &'q NewBackfill,
    at: i64,
) -> sqlx::query::Query<'q, sqlx::Postgres, sqlx::postgres::PgArguments> {
    sqlx::query(INSERT)
        .bind(&new.source_id.0)
        .bind(&new.namespace)
        .bind(&new.table)
        .bind(&new.filter)
        .bind(&new.pipelines)
        .bind(&new.initial)
        .bind(at)
}

#[async_trait]
impl BackfillStore for PgBackfills {
    async fn create(&self, new: NewBackfill) -> Result<Backfill, BackfillError> {
        let row = insert_query(&new, now())
            .fetch_one(&self.pool)
            .await
            .map_err(backend)?;
        backfill_row(&row)
    }

    async fn create_initial(
        &self,
        source: &SourceId,
        initial: &str,
        pipelines: Option<Vec<String>>,
        tables: Vec<(String, String)>,
    ) -> Result<Vec<Backfill>, BackfillError> {
        let at = now();
        let mut tx = self.pool.begin().await.map_err(backend)?;
        let marker = sqlx::query(
            "INSERT INTO walle.initial_snapshots (source_id, initial_key, created_at) \
             VALUES ($1, $2, $3) ON CONFLICT DO NOTHING",
        )
        .bind(&source.0)
        .bind(initial)
        .bind(at)
        .execute(&mut *tx)
        .await
        .map_err(backend)?;
        if marker.rows_affected() == 0 {
            return Ok(Vec::new());
        }
        let mut created = Vec::with_capacity(tables.len());
        for (namespace, table) in tables {
            let new = NewBackfill {
                source_id: source.clone(),
                namespace,
                table,
                filter: None,
                pipelines: pipelines.clone(),
                initial: Some(initial.to_string()),
            };
            let row = insert_query(&new, at)
                .fetch_one(&mut *tx)
                .await
                .map_err(backend)?;
            created.push(backfill_row(&row)?);
        }
        tx.commit().await.map_err(backend)?;
        Ok(created)
    }

    async fn get(&self, id: &str) -> Result<Option<Backfill>, BackfillError> {
        sqlx::query(concat!(
            "SELECT ",
            columns!(),
            " FROM walle.backfills WHERE id = $1"
        ))
        .bind(id)
        .fetch_optional(&self.pool)
        .await
        .map_err(backend)?
        .as_ref()
        .map(backfill_row)
        .transpose()
    }

    async fn list(
        &self,
        source: Option<&SourceId>,
        states: &[BackfillState],
    ) -> Result<Vec<Backfill>, BackfillError> {
        sqlx::query(concat!(
            "SELECT ",
            columns!(),
            " FROM walle.backfills \
             WHERE ($1::text IS NULL OR source_id = $1) \
               AND (cardinality($2::text[]) = 0 OR state = ANY($2)) \
             ORDER BY seq"
        ))
        .bind(source.map(|s| s.0.as_str()))
        .bind(texts(states))
        .fetch_all(&self.pool)
        .await
        .map_err(backend)?
        .iter()
        .map(backfill_row)
        .collect()
    }

    async fn start(
        &self,
        id: &str,
        estimated_rows: Option<u64>,
    ) -> Result<Backfill, BackfillError> {
        let row = sqlx::query(concat!(
            "UPDATE walle.backfills \
             SET state = 'running', estimated_rows = COALESCE($2, estimated_rows), updated_at = $3 \
             WHERE id = $1 AND state = ANY(ARRAY['pending', 'running']) \
             RETURNING ",
            columns!()
        ))
        .bind(id)
        .bind(estimated_rows.map(clamp))
        .bind(now())
        .fetch_optional(&self.pool)
        .await
        .map_err(backend)?;
        match row {
            Some(row) => backfill_row(&row),
            None => Err(self.refused(id, BackfillState::Running).await),
        }
    }

    async fn chunk_done(&self, id: &str, done: ChunkDone) -> Result<Backfill, BackfillError> {
        let at = now();
        let to = if done.last {
            BackfillState::Completed
        } else {
            BackfillState::Running
        };
        let row = sqlx::query(concat!(
            "UPDATE walle.backfills \
             SET cursor = $2, rows = rows + $3, evicted = evicted + $4, chunks = chunks + 1, \
                 state = $5, updated_at = $6, error = NULL, \
                 finished_at = CASE WHEN $5 = 'completed' THEN $6 ELSE finished_at END \
             WHERE id = $1 AND state = 'running' \
             RETURNING ",
            columns!()
        ))
        .bind(id)
        .bind(Json(&done.cursor))
        .bind(clamp(done.rows))
        .bind(clamp(done.evicted))
        .bind(state_text(to))
        .bind(at)
        .fetch_optional(&self.pool)
        .await
        .map_err(backend)?;
        match row {
            Some(row) => backfill_row(&row),
            None => Err(self.refused(id, to).await),
        }
    }

    async fn note_error(&self, id: &str, error: &str) -> Result<Backfill, BackfillError> {
        let row = sqlx::query(concat!(
            "UPDATE walle.backfills SET error = $2, updated_at = $3 \
             WHERE id = $1 AND state = ANY(ARRAY['pending', 'running']) \
             RETURNING ",
            columns!()
        ))
        .bind(id)
        .bind(error)
        .bind(now())
        .fetch_optional(&self.pool)
        .await
        .map_err(backend)?;
        match row {
            Some(row) => backfill_row(&row),
            None => Err(self.refused(id, BackfillState::Running).await),
        }
    }

    async fn fail(
        &self,
        id: &str,
        error: &str,
        fence: Option<&WriterLease>,
    ) -> Result<Backfill, BackfillError> {
        let at = now();
        let row = match fence {
            None => {
                sqlx::query(concat!(
                    "UPDATE walle.backfills \
                     SET state = 'failed', error = $2, updated_at = $3, finished_at = $3 \
                     WHERE id = $1 AND state = ANY(ARRAY['pending', 'running']) \
                     RETURNING ",
                    columns!()
                ))
                .bind(id)
                .bind(error)
                .bind(at)
                .fetch_optional(&self.pool)
                .await
            }
            Some(fence) => {
                let epoch = i64::try_from(fence.epoch).map_err(|_| {
                    BackfillError::Backend(format!("epoch {} exceeds i64", fence.epoch).into())
                })?;
                sqlx::query(concat!(
                    "UPDATE walle.backfills \
                     SET state = 'failed', error = $2, updated_at = $3, finished_at = $3 \
                     WHERE id = $1 AND state = ANY(ARRAY['pending', 'running']) \
                     AND COALESCE((SELECT epoch FROM walle.writer_epochs WHERE writer = $4), 0) \
                         <= $5 \
                     RETURNING ",
                    columns!()
                ))
                .bind(id)
                .bind(error)
                .bind(at)
                .bind(&fence.writer)
                .bind(epoch)
                .fetch_optional(&self.pool)
                .await
            }
        }
        .map_err(backend)?;
        match row {
            Some(row) => backfill_row(&row),
            None => match (fence, self.refused(id, BackfillState::Failed).await) {
                // Still Pending/Running: the fence refused it.
                (Some(fence), BackfillError::InvalidTransition { from, .. })
                    if !from.is_terminal() =>
                {
                    Err(BackfillError::Fenced {
                        id: id.into(),
                        writer: fence.writer.clone(),
                        epoch: fence.epoch,
                    })
                }
                (_, other) => Err(other),
            },
        }
    }

    async fn cancel(&self, id: &str) -> Result<Backfill, BackfillError> {
        let at = now();
        let row = sqlx::query(concat!(
            "UPDATE walle.backfills \
             SET state = 'cancelled', updated_at = $2, finished_at = $2 \
             WHERE id = $1 AND state = ANY(ARRAY['pending', 'running']) \
             RETURNING ",
            columns!()
        ))
        .bind(id)
        .bind(at)
        .fetch_optional(&self.pool)
        .await
        .map_err(backend)?;
        match row {
            Some(row) => backfill_row(&row),
            None => Err(self.refused(id, BackfillState::Cancelled).await),
        }
    }
}
