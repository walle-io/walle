//! `BackfillStore` on Postgres, in schema `walle` of walle's system DB (tables `walle.backfills`
//! `walle.backfill_ranges`, `walle.initial_snapshots` and `walle.backfill_throttle`, sequence
//! `walle.backfill_ids`, migrations `0008_backfills.sql`, `0018_backfill_ranges.sql` and
//! `0019_backfill_throttle.sql`).
//!
//! Every transition is one `UPDATE … WHERE state = ANY(allowed) RETURNING`, so a transition and a
//! competing one (a `cancel` against a `chunk_done`) are serialised by the row lock and exactly
//! one wins; the loser re-tests its `WHERE` against the committed row. When the `UPDATE` matches
//! nothing, a follow-up `SELECT` tells a missing backfill from a refused transition.
//! `create_initial` is one transaction: the marker insert (`ON CONFLICT DO NOTHING`) decides, and
//! two concurrent callers of one key serialise on the marker row. `start` and `chunk_done` are
//! transactions that lock the backfill row first, so they serialise with each other and with
//! `cancel`.
//!
//! **Fencing.** A fenced write (`start`, `chunk_done`, `record_key`, `note_error`, `fail`,
//! `record_throttle`) is a transaction of its own that first writes, and so locks, its
//! `walle.backfills` (or `walle.backfill_throttle`) row, and only then reads its writer's row of
//! `walle.writer_epochs`, in a second statement. A newer epoch there rolls everything back. Why no
//! write of an older leader lands after a newer one took the backfill over:
//!
//! - A new leader commits its epoch first (`PgLog`'s bump, awaited before its backfill manager
//!   starts), and then takes each backfill over with `start`, which locks the backfill row and
//!   reads the ranges in later statements.
//! - If the old write reads the epoch before that commit, it holds the row by then and keeps it to
//!   its own commit. The new leader's `start` comes later, waits for the row, and reads what the
//!   old write left.
//! - Otherwise it reads the new epoch, however long it waited for the row, and is refused.
//!
//! The order and the second statement both matter. Under READ COMMITTED (asked for explicitly) a
//! statement that waited for a row re-tests its `WHERE` against the new version of that row only: a
//! subquery on `writer_epochs` in it still answers from the snapshot taken before the wait. The
//! epoch row is not locked, so a write never delays a takeover's bump.
//!
//! Such a transaction holds its row across client round trips, so a process that freezes or loses
//! its network inside one would keep a new leader waiting. The server ends its session, and with
//! it the transaction, after 2 s without a statement (`BEGIN_FENCED`). The process sees that as a
//! failed statement ([`BackfillError::Backend`]), which its manager retries like any other.
//!
//! `walle.backfill_ranges.filenode` (migration 0018) is unused: it was for page-range backfills
//! of tables without a key, which were dropped before release. It stays NULL.
//!
//! Timestamps are read from the process clock (unix microseconds), never from the database.

use std::collections::HashMap;
use std::time::{SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use sqlx::postgres::{PgPool, PgPoolOptions, PgRow};
use sqlx::types::Json;
use sqlx::{Connection, PgConnection, PgExecutor, Postgres, Row, Transaction};
use walle_core::SourceId;
use walle_core::backfill::{
    Backfill, BackfillError, BackfillState, BackfillStore, ChunkDone, FollowUp, KeySource,
    NewBackfill, RangeSpec, RangeState, StartPlan, ThrottleMode, ThrottleView, push_gave_up_keys,
    single_range_cursor,
};
use walle_core::log::WriterLease;

use crate::postgres::migrate;

/// Starts a write that may be fenced (module docs, "Fencing"): READ COMMITTED whatever the
/// database's default, and ended by the server after 2 s without a statement.
///
/// Why 2 s: a member renews its lease at least three times per `lease_ttl`, and `lease_ttl` is 3 s
/// or more, so a leader that renewed on time and freezes has 2 s of its lease or more left. Its row
/// is then free before another process can take the source over. If its renewals were late, the new
/// leader waits for it 2 s at most. A round trip that takes longer costs the write, which is
/// retried.
const BEGIN_FENCED: &str = "BEGIN ISOLATION LEVEL READ COMMITTED; \
     SET LOCAL idle_in_transaction_session_timeout = '2s'";

/// The `backfills` columns `backfill_row` decodes (`table_name` is aliased to `table`). The
/// legacy `cursor` column is not read: the cursor comes from the ranges.
macro_rules! columns {
    () => {
        "id, source_id, namespace, table_name, filter, pipelines, initial, state, rows, \
         chunks, evicted, estimated_rows, error, created_at, updated_at, finished_at, key, \
         parallelism, key_source, key_columns, gave_up, gave_up_keys"
    };
}

/// The `backfill_ranges` columns `range_row` decodes.
macro_rules! range_columns {
    () => {
        "backfill_id, range_no, lo, hi, cursor, exhausted, followups, rows, chunks, evicted, \
         gave_up"
    };
}

const INSERT: &str = concat!(
    "WITH n AS (SELECT nextval('walle.backfill_ids') AS n) \
     INSERT INTO walle.backfills \
         (seq, id, source_id, namespace, table_name, filter, pipelines, initial, state, \
          created_at, updated_at, key, parallelism) \
     SELECT n, 'bf-' || n, $1, $2, $3, $4, $5, $6, 'pending', $7, $7, $8, $9 FROM n \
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

    /// A transaction for a write that may be fenced (module docs, "Fencing").
    async fn begin(&self) -> Result<Transaction<'static, Postgres>, BackfillError> {
        self.pool.begin_with(BEGIN_FENCED).await.map_err(backend)
    }

    /// Run a transition of backfill `id` to `to`: `update`, an `UPDATE … RETURNING` of
    /// [`columns!`], in a transaction. The updated backfill with its ranges, or, when it matched
    /// nothing, the error [`refused`](Self::refused) gives. `Fenced`, with nothing changed, when
    /// `fence` is out of date.
    async fn transition(
        &self,
        id: &str,
        to: BackfillState,
        fence: Option<&WriterLease>,
        update: sqlx::query::Query<'_, Postgres, sqlx::postgres::PgArguments>,
    ) -> Result<Backfill, BackfillError> {
        let mut tx = self.begin().await?;
        let row = update.fetch_optional(&mut *tx).await.map_err(backend)?;
        let Some(row) = row else {
            drop(tx);
            return Err(self.refused(id, to).await);
        };
        // Dropping `tx` rolls the update back.
        check_fence(&mut tx, id, fence).await?;
        let updated = with_range(&mut *tx, &row).await?;
        tx.commit().await.map_err(backend)?;
        Ok(updated)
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

/// `Fenced` once a newer epoch than `fence`'s is recorded for its writer. Called in the
/// transaction it guards, after the statement that locked the row that transaction writes (module
/// docs, "Fencing"); the caller drops (rolls back) the transaction on an error.
async fn check_fence(
    conn: &mut PgConnection,
    id: &str,
    fence: Option<&WriterLease>,
) -> Result<(), BackfillError> {
    let Some(fence) = fence else {
        return Ok(());
    };
    let recorded: Option<i64> =
        sqlx::query_scalar("SELECT epoch FROM walle.writer_epochs WHERE writer = $1")
            .bind(&fence.writer)
            .fetch_optional(conn)
            .await
            .map_err(backend)?;
    // Epochs are written from u64, so they are >= 0.
    if recorded.is_some_and(|epoch| u64::try_from(epoch).unwrap_or(0) > fence.epoch) {
        return Err(BackfillError::Fenced {
            id: id.into(),
            writer: fence.writer.clone(),
            epoch: fence.epoch,
        });
    }
    Ok(())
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
    // Counts are written from u64 clamped to i64::MAX and only ever added, so they are >= 0.
    let count = |name: &str| -> Result<u64, BackfillError> {
        let n: i64 = row.try_get(name).map_err(backend)?;
        Ok(u64::try_from(n).unwrap_or(0))
    };
    let estimated: Option<i64> = row.try_get("estimated_rows").map_err(backend)?;
    let parallelism: Option<i32> = row.try_get("parallelism").map_err(backend)?;
    let key_source: Option<String> = row.try_get("key_source").map_err(backend)?;
    Ok(Backfill {
        id: row.try_get("id").map_err(backend)?,
        source_id: SourceId(row.try_get("source_id").map_err(backend)?),
        namespace: row.try_get("namespace").map_err(backend)?,
        table: row.try_get("table_name").map_err(backend)?,
        filter: row.try_get("filter").map_err(backend)?,
        pipelines: row.try_get("pipelines").map_err(backend)?,
        initial: row.try_get("initial").map_err(backend)?,
        state: state(&text)?,
        // The ranges and the cursor are attached by `with_ranges`.
        cursor: None,
        key: row.try_get("key").map_err(backend)?,
        parallelism: parallelism.map(|n| u32::try_from(n).unwrap_or(0)),
        key_source: key_source
            .map(|text| {
                KeySource::parse(&text).ok_or_else(|| {
                    BackfillError::Backend(format!("unknown key source {text:?}").into())
                })
            })
            .transpose()?,
        key_columns: row.try_get("key_columns").map_err(backend)?,
        ranges: Vec::new(),
        gave_up: count("gave_up")?,
        gave_up_keys: row
            .try_get::<Json<Vec<Vec<Option<String>>>>, _>("gave_up_keys")
            .map_err(backend)?
            .0,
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

fn range_row(row: &PgRow) -> Result<(String, RangeState), BackfillError> {
    let count = |name: &str| -> Result<u64, BackfillError> {
        let n: i64 = row.try_get(name).map_err(backend)?;
        Ok(u64::try_from(n).unwrap_or(0))
    };
    let no: i32 = row.try_get("range_no").map_err(backend)?;
    let cursor: Option<Json<Vec<Option<String>>>> = row.try_get("cursor").map_err(backend)?;
    let followups: Json<Vec<FollowUp>> = row.try_get("followups").map_err(backend)?;
    Ok((
        row.try_get("backfill_id").map_err(backend)?,
        RangeState {
            spec: RangeSpec {
                no: u32::try_from(no).unwrap_or(0),
                lo: row.try_get("lo").map_err(backend)?,
                hi: row.try_get("hi").map_err(backend)?,
            },
            cursor: cursor.map(|c| c.0),
            exhausted: row.try_get("exhausted").map_err(backend)?,
            followups: followups.0,
            rows: count("rows")?,
            chunks: count("chunks")?,
            evicted: count("evicted")?,
            gave_up: count("gave_up")?,
        },
    ))
}

/// Decode `rows` and attach each backfill's ranges (read in one query) and its cursor.
async fn with_ranges(
    db: impl PgExecutor<'_>,
    rows: &[PgRow],
) -> Result<Vec<Backfill>, BackfillError> {
    let mut backfills = rows
        .iter()
        .map(backfill_row)
        .collect::<Result<Vec<_>, _>>()?;
    if backfills.is_empty() {
        return Ok(backfills);
    }
    let ids: Vec<&str> = backfills.iter().map(|b| b.id.as_str()).collect();
    let ranges = sqlx::query(concat!(
        "SELECT ",
        range_columns!(),
        " FROM walle.backfill_ranges WHERE backfill_id = ANY($1) ORDER BY backfill_id, range_no"
    ))
    .bind(&ids)
    .fetch_all(db)
    .await
    .map_err(backend)?;
    let mut by_id: HashMap<String, Vec<RangeState>> = HashMap::new();
    for row in &ranges {
        let (id, range) = range_row(row)?;
        by_id.entry(id).or_default().push(range);
    }
    for b in &mut backfills {
        b.ranges = by_id.remove(&b.id).unwrap_or_default();
        b.cursor = single_range_cursor(&b.ranges);
    }
    Ok(backfills)
}

async fn with_range(db: impl PgExecutor<'_>, row: &PgRow) -> Result<Backfill, BackfillError> {
    Ok(with_ranges(db, std::slice::from_ref(row)).await?.remove(0))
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
        .bind(&new.key)
        .bind(new.parallelism.map(clamp_u32))
}

fn clamp_u32(n: u32) -> i32 {
    i32::try_from(n).unwrap_or(i32::MAX)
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
                key: None,
                parallelism: None,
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
        let row = sqlx::query(concat!(
            "SELECT ",
            columns!(),
            " FROM walle.backfills WHERE id = $1"
        ))
        .bind(id)
        .fetch_optional(&self.pool)
        .await
        .map_err(backend)?;
        match row {
            Some(row) => Ok(Some(with_range(&self.pool, &row).await?)),
            None => Ok(None),
        }
    }

    async fn list(
        &self,
        source: Option<&SourceId>,
        states: &[BackfillState],
    ) -> Result<Vec<Backfill>, BackfillError> {
        let rows = sqlx::query(concat!(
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
        .map_err(backend)?;
        with_ranges(&self.pool, &rows).await
    }

    async fn start(
        &self,
        id: &str,
        estimated_rows: Option<u64>,
        plan: StartPlan,
        fence: Option<&WriterLease>,
    ) -> Result<Backfill, BackfillError> {
        if plan.ranges.is_empty() {
            return Err(BackfillError::EmptyPlan(id.to_owned()));
        }
        let mut tx = self.begin().await?;
        // The row lock serialises concurrent starts: the first writer's plan is the only one
        // that finds no ranges.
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
        .fetch_optional(&mut *tx)
        .await
        .map_err(backend)?;
        if row.is_none() {
            drop(tx);
            return Err(self.refused(id, BackfillState::Running).await);
        }
        // Dropping `tx` rolls the update back.
        check_fence(&mut tx, id, fence).await?;
        // All or nothing: the plan is recorded only when the backfill has no ranges yet.
        let has_ranges: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM walle.backfill_ranges WHERE backfill_id = $1)",
        )
        .bind(id)
        .fetch_one(&mut *tx)
        .await
        .map_err(backend)?;
        if !has_ranges {
            for range in &plan.ranges {
                sqlx::query(
                    "INSERT INTO walle.backfill_ranges (backfill_id, range_no, lo, hi) \
                     VALUES ($1, $2, $3, $4)",
                )
                .bind(id)
                .bind(i32::try_from(range.no).map_err(backend)?)
                .bind(&range.lo)
                .bind(&range.hi)
                .execute(&mut *tx)
                .await
                .map_err(backend)?;
            }
            let columns = (!plan.key_columns.is_empty()).then_some(&plan.key_columns);
            sqlx::query(
                "UPDATE walle.backfills SET key_source = $2, key_columns = $3 WHERE id = $1",
            )
            .bind(id)
            .bind(plan.key_source.as_str())
            .bind(columns)
            .execute(&mut *tx)
            .await
            .map_err(backend)?;
        }
        let row = sqlx::query(concat!(
            "SELECT ",
            columns!(),
            " FROM walle.backfills WHERE id = $1"
        ))
        .bind(id)
        .fetch_one(&mut *tx)
        .await
        .map_err(backend)?;
        let started = with_range(&mut *tx, &row).await?;
        tx.commit().await.map_err(backend)?;
        Ok(started)
    }

    async fn chunk_done(
        &self,
        id: &str,
        range: u32,
        done: ChunkDone,
        fence: Option<&WriterLease>,
    ) -> Result<Backfill, BackfillError> {
        let at = now();
        let to = if done.last {
            BackfillState::Completed
        } else {
            BackfillState::Running
        };
        let range_no = i32::try_from(range).map_err(backend)?;
        let mut tx = self.begin().await?;
        // Lock the backfill row first: a competing `cancel` or `chunk_done`, and a new leader's
        // `start`, wait here and re-test the state.
        let locked = sqlx::query(
            "UPDATE walle.backfills SET updated_at = $2, error = NULL \
             WHERE id = $1 AND state = 'running' RETURNING gave_up_keys",
        )
        .bind(id)
        .bind(at)
        .fetch_optional(&mut *tx)
        .await
        .map_err(backend)?;
        let Some(locked) = locked else {
            drop(tx);
            return Err(self.refused(id, to).await);
        };
        // Only now that the row is locked; dropping `tx` rolls the update back.
        check_fence(&mut tx, id, fence).await?;
        let mut kept: Vec<Vec<Option<String>>> = locked
            .try_get::<Json<_>, _>("gave_up_keys")
            .map_err(backend)?
            .0;
        let row = sqlx::query(concat!(
            "SELECT ",
            range_columns!(),
            " FROM walle.backfill_ranges WHERE backfill_id = $1 AND range_no = $2 FOR UPDATE"
        ))
        .bind(id)
        .bind(range_no)
        .fetch_optional(&mut *tx)
        .await
        .map_err(backend)?;
        let Some(row) = row else {
            return Err(BackfillError::NotFound(format!("{id} range {range}")));
        };
        let (_, mut state) = range_row(&row)?;
        let gave_up = state.apply(&done);
        push_gave_up_keys(&mut kept, gave_up.keys);
        sqlx::query(
            "UPDATE walle.backfill_ranges \
             SET cursor = $3, exhausted = $4, followups = $5, rows = $6, chunks = $7, \
                 evicted = $8, gave_up = $9 \
             WHERE backfill_id = $1 AND range_no = $2",
        )
        .bind(id)
        .bind(range_no)
        .bind(state.cursor.as_ref().map(Json))
        .bind(state.exhausted)
        .bind(Json(&state.followups))
        .bind(clamp(state.rows))
        .bind(clamp(state.chunks))
        .bind(clamp(state.evicted))
        .bind(clamp(state.gave_up))
        .execute(&mut *tx)
        .await
        .map_err(backend)?;
        let row = sqlx::query(concat!(
            "UPDATE walle.backfills \
             SET rows = rows + $2, evicted = evicted + $3, chunks = chunks + 1, \
                 gave_up = gave_up + $4, gave_up_keys = $6, \
                 state = CASE WHEN (SELECT bool_and(exhausted AND followups = '[]'::jsonb) \
                                    FROM walle.backfill_ranges WHERE backfill_id = $1) \
                              THEN 'completed' ELSE state END, \
                 finished_at = CASE WHEN (SELECT bool_and(exhausted AND followups = '[]'::jsonb) \
                                          FROM walle.backfill_ranges WHERE backfill_id = $1) \
                                    THEN $5 ELSE finished_at END \
             WHERE id = $1 \
             RETURNING ",
            columns!()
        ))
        .bind(id)
        .bind(clamp(done.rows))
        .bind(clamp(done.evicted))
        .bind(clamp(gave_up.count))
        .bind(at)
        .bind(Json(&kept))
        .fetch_one(&mut *tx)
        .await
        .map_err(backend)?;
        let updated = with_range(&mut *tx, &row).await?;
        tx.commit().await.map_err(backend)?;
        Ok(updated)
    }

    async fn record_key(
        &self,
        id: &str,
        key_source: KeySource,
        key_columns: Vec<String>,
        fence: Option<&WriterLease>,
    ) -> Result<Backfill, BackfillError> {
        // Only the first resolution is recorded: a set key is left alone.
        let update = sqlx::query(concat!(
            "UPDATE walle.backfills \
             SET key_source = CASE WHEN key_columns IS NULL AND cardinality($3::text[]) > 0 \
                                   THEN $2 ELSE key_source END, \
                 key_columns = CASE WHEN key_columns IS NULL AND cardinality($3::text[]) > 0 \
                                    THEN $3 ELSE key_columns END, \
                 updated_at = CASE WHEN key_columns IS NULL AND cardinality($3::text[]) > 0 \
                                   THEN $4 ELSE updated_at END \
             WHERE id = $1 AND state = ANY(ARRAY['pending', 'running']) \
             RETURNING ",
            columns!()
        ))
        .bind(id)
        .bind(key_source.as_str())
        .bind(&key_columns)
        .bind(now());
        self.transition(id, BackfillState::Running, fence, update)
            .await
    }

    async fn note_error(
        &self,
        id: &str,
        error: &str,
        fence: Option<&WriterLease>,
    ) -> Result<Backfill, BackfillError> {
        let update = sqlx::query(concat!(
            "UPDATE walle.backfills SET error = $2, updated_at = $3 \
             WHERE id = $1 AND state = ANY(ARRAY['pending', 'running']) \
             RETURNING ",
            columns!()
        ))
        .bind(id)
        .bind(error)
        .bind(now());
        self.transition(id, BackfillState::Running, fence, update)
            .await
    }

    async fn fail(
        &self,
        id: &str,
        error: &str,
        fence: Option<&WriterLease>,
    ) -> Result<Backfill, BackfillError> {
        self.transition(
            id,
            BackfillState::Failed,
            fence,
            sqlx::query(concat!(
                "UPDATE walle.backfills \
                 SET state = 'failed', error = $2, updated_at = $3, finished_at = $3 \
                 WHERE id = $1 AND state = ANY(ARRAY['pending', 'running']) \
                 RETURNING ",
                columns!()
            ))
            .bind(id)
            .bind(error)
            .bind(now()),
        )
        .await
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
            Some(row) => with_range(&self.pool, &row).await,
            None => Err(self.refused(id, BackfillState::Cancelled).await),
        }
    }

    async fn record_throttle(
        &self,
        source: &SourceId,
        view: &ThrottleView,
        fence: Option<&WriterLease>,
    ) -> Result<(), BackfillError> {
        let mut tx = self.begin().await?;
        // The `WHERE` leaves an unchanged row (and its `updated_at`) alone, but locks it.
        sqlx::query(
            "INSERT INTO walle.backfill_throttle AS t \
                 (source_id, state, reasons, \"limit\", max, updated_at) \
             VALUES ($1, $2, $3, $4, $5, $6) \
             ON CONFLICT (source_id) DO UPDATE \
             SET state = excluded.state, reasons = excluded.reasons, \
                 \"limit\" = excluded.\"limit\", max = excluded.max, \
                 updated_at = excluded.updated_at \
             WHERE (t.state, t.reasons, t.\"limit\", t.max) \
                   IS DISTINCT FROM \
                   (excluded.state, excluded.reasons, excluded.\"limit\", excluded.max)",
        )
        .bind(&source.0)
        .bind(view.state.as_str())
        .bind(&view.reasons)
        .bind(clamp_u32(view.limit))
        .bind(clamp_u32(view.max))
        .bind(now())
        .execute(&mut *tx)
        .await
        .map_err(backend)?;
        // Dropping `tx` rolls the write back.
        check_fence(&mut tx, &source.0, fence).await?;
        tx.commit().await.map_err(backend)
    }

    async fn throttle(&self, source: &SourceId) -> Result<Option<ThrottleView>, BackfillError> {
        let row: Option<(String, Vec<String>, i32, i32, i64)> = sqlx::query_as(
            "SELECT state, reasons, \"limit\", max, updated_at FROM walle.backfill_throttle \
             WHERE source_id = $1",
        )
        .bind(&source.0)
        .fetch_optional(&self.pool)
        .await
        .map_err(backend)?;
        row.map(|(state, reasons, limit, max, updated_at)| {
            let state = ThrottleMode::parse(&state).ok_or_else(|| {
                BackfillError::Backend(format!("unknown throttle state {state:?}").into())
            })?;
            Ok(ThrottleView {
                state,
                reasons,
                limit: u32::try_from(limit).unwrap_or(0),
                max: u32::try_from(max).unwrap_or(0),
                updated_at,
            })
        })
        .transpose()
    }
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, Instant};

    use walle_testkit::pg::PgContainer;

    use super::*;

    /// A process that freezes inside a fenced write, with the backfill's row locked, blocks a new
    /// leader's `start` only until the server ends its session. When it goes on, it gets a
    /// `Backend` error, which the manager retries, and its pool still works.
    #[tokio::test]
    #[ignore = "needs Docker"]
    async fn a_frozen_write_lets_go_of_its_row() {
        let pg = PgContainer::start().await;
        pg.create_db("frozen_write").await;
        let store = PgBackfills::connect(&pg.url("frozen_write")).await.unwrap();
        let new = NewBackfill {
            source_id: SourceId::from("s"),
            namespace: "public".into(),
            table: "t".into(),
            filter: None,
            pipelines: None,
            initial: None,
            key: None,
            parallelism: None,
        };
        let b = store.create(new).await.unwrap();
        let mut frozen = store.begin().await.unwrap();
        sqlx::query("UPDATE walle.backfills SET error = 'frozen' WHERE id = $1")
            .bind(&b.id)
            .execute(&mut *frozen)
            .await
            .unwrap();

        let plan = StartPlan {
            key_source: KeySource::PrimaryKey,
            key_columns: Vec::new(),
            ranges: vec![RangeSpec {
                no: 0,
                lo: None,
                hi: None,
            }],
        };
        let asked = Instant::now();
        let start = store.start(&b.id, None, plan, None);
        let started = tokio::time::timeout(Duration::from_secs(20), start)
            .await
            .expect("the row is let go")
            .unwrap();
        assert!(
            asked.elapsed() >= Duration::from_secs(1),
            "it waited for the row"
        );
        assert_eq!(started.error, None, "the frozen write was rolled back");

        let fence = WriterLease {
            writer: "backfill:s".into(),
            epoch: 4,
        };
        let r = check_fence(&mut frozen, &b.id, Some(&fence)).await;
        assert!(matches!(r, Err(BackfillError::Backend(_))), "{r:?}");
        drop(frozen);
        let noted = store.note_error(&b.id, "again", Some(&fence)).await;
        assert_eq!(noted.unwrap().error.as_deref(), Some("again"));
    }
}
