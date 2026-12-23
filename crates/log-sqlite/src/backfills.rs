//! `BackfillStore` on SQLite (tables `backfills`, `backfill_ranges`, `initial_snapshots` and
//! `backfill_throttle`, migration `0005_parking_backfills.sql`), ported from `PgBackfills`.
//!
//! Every write is one `BEGIN IMMEDIATE` transaction on the single writer, so a transition and a
//! competing one (a `cancel` against a `chunk_done`) are serialized and exactly one wins: each
//! re-tests the state it starts from under the write lock. When a transition's `UPDATE … WHERE
//! state IN (allowed)` matches nothing, a `SELECT` in the same transaction tells a missing
//! backfill from a refused transition. `create_initial` is one transaction: the marker insert
//! (`ON CONFLICT DO NOTHING`) decides. Reads that take several statements (a backfill and its
//! ranges) run in one read transaction, so they see one snapshot.
//!
//! **Ids.** `bf-<n>`, where `n` is the next value of `backfills.seq` (AUTOINCREMENT): computed
//! from `sqlite_sequence` in the insert itself, under the write lock, so an id is never handed
//! out twice, even after the newest backfill's row is gone.
//!
//! Lists and JSON documents (`pipelines`, the key columns, cursors, follow-ups, given-up keys,
//! throttle reasons) are TEXT holding JSON written by `serde_json`, decoded in Rust. Timestamps
//! are read from the process clock (unix microseconds), never from the database.
//!
//! **Fencing.** A fenced write reads its writer's row of `writer_epochs` in its own transaction,
//! under the write lock, and rolls back when a newer epoch is there (`check_fence`). Recording
//! an epoch needs the write lock too, so none is recorded between the check and the commit.

use async_trait::async_trait;
use sqlx::sqlite::SqliteRow;
use sqlx::{Row, Sqlite, SqliteConnection, Transaction};
use walle_core::SourceId;
use walle_core::backfill::{
    Backfill, BackfillError, BackfillState, BackfillStore, ChunkDone, KeySource, NewBackfill,
    RangeSpec, RangeState, StartPlan, ThrottleMode, ThrottleView, push_gave_up_keys,
    single_range_cursor,
};
use walle_core::log::WriterLease;

use crate::db::SqliteDb;
use crate::log::{BEGIN, now_micros};

/// The `backfills` columns `backfill_row` decodes.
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
    "INSERT INTO backfills \
         (seq, id, source_id, namespace, table_name, filter, pipelines, initial, state, \
          created_at, updated_at, key, parallelism) \
     SELECT n, 'bf-' || n, ?1, ?2, ?3, ?4, ?5, ?6, 'pending', ?7, ?7, ?8, ?9 \
     FROM (SELECT max(coalesce((SELECT seq FROM sqlite_sequence WHERE name = 'backfills'), 0), \
                      coalesce((SELECT max(seq) FROM backfills), 0)) + 1 AS n) \
     RETURNING ",
    columns!()
);

const SELECT_ONE: &str = concat!("SELECT ", columns!(), " FROM backfills WHERE id = ?1");

/// SQLite-backed `BackfillStore`.
#[derive(Clone, Debug)]
pub struct SqliteBackfills {
    db: SqliteDb,
}

impl SqliteBackfills {
    /// Use an open, migrated system DB.
    pub fn new(db: SqliteDb) -> Self {
        SqliteBackfills { db }
    }

    async fn write(&self) -> Result<Transaction<'static, Sqlite>, BackfillError> {
        self.db.writer().begin_with(BEGIN).await.map_err(backend)
    }

    /// A read transaction on the reader pool: its statements see one snapshot.
    async fn read(&self) -> Result<Transaction<'static, Sqlite>, BackfillError> {
        self.db.reader().begin().await.map_err(backend)
    }

    /// Run a transition: `update` (an `UPDATE … RETURNING` of [`columns!`] that binds `id` as
    /// `?1`, its own arguments bound by `bind`) in a write transaction. The updated backfill with
    /// its ranges, or, when it matched nothing, the error [`refused`] gives for `to`. `Fenced`,
    /// with nothing changed, when `fence` is out of date.
    async fn transition<'q>(
        &self,
        id: &'q str,
        to: BackfillState,
        fence: Option<&WriterLease>,
        update: &'static str,
        bind: impl FnOnce(
            sqlx::query::Query<'q, Sqlite, sqlx::sqlite::SqliteArguments>,
        ) -> sqlx::query::Query<'q, Sqlite, sqlx::sqlite::SqliteArguments>,
    ) -> Result<Backfill, BackfillError> {
        let mut tx = self.write().await?;
        let row = bind(sqlx::query(update).bind(id))
            .fetch_optional(&mut *tx)
            .await
            .map_err(backend)?;
        let Some(row) = row else {
            return Err(refused(&mut tx, id, to).await);
        };
        // Dropping `tx` rolls the update back.
        check_fence(&mut tx, id, fence).await?;
        let updated = with_range(&mut tx, &row).await?;
        tx.commit().await.map_err(backend)?;
        Ok(updated)
    }
}

fn backend(e: impl std::error::Error + Send + Sync + 'static) -> BackfillError {
    BackfillError::Backend(Box::new(e))
}

/// Counts beyond `i64::MAX` are beyond anything stored; clamping keeps them correct.
fn clamp(n: u64) -> i64 {
    i64::try_from(n).unwrap_or(i64::MAX)
}

fn clamp_u32(n: u32) -> i64 {
    // As on Postgres (an `int` there).
    i64::from(i32::try_from(n).unwrap_or(i32::MAX))
}

/// `value` as JSON text.
macro_rules! json {
    ($value:expr) => {
        serde_json::to_string($value).map_err(backend)
    };
}

/// A JSON column's text decoded.
macro_rules! from_json {
    ($text:expr) => {
        serde_json::from_str($text).map_err(backend)
    };
}

/// A nullable JSON column, read from `row`'s column `name`, decoded.
macro_rules! opt_json {
    ($row:expr, $name:literal) => {
        $row.try_get::<Option<String>, _>($name)
            .map_err(backend)?
            .as_deref()
            .map(|text| serde_json::from_str(text).map_err(backend))
            .transpose()
    };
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

/// `Fenced` once a newer epoch than `fence`'s is recorded for its writer. Called in the write
/// transaction it guards, which the caller drops (rolls back) on an error.
async fn check_fence(
    conn: &mut SqliteConnection,
    id: &str,
    fence: Option<&WriterLease>,
) -> Result<(), BackfillError> {
    let Some(fence) = fence else {
        return Ok(());
    };
    let recorded: Option<i64> =
        sqlx::query_scalar("SELECT epoch FROM writer_epochs WHERE writer = ?1")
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

/// The error for a transition to `to` whose `UPDATE` matched nothing: `NotFound`, or
/// `InvalidTransition` from the state the row is in, read in the same transaction.
async fn refused(conn: &mut SqliteConnection, id: &str, to: BackfillState) -> BackfillError {
    match sqlx::query_scalar::<_, String>("SELECT state FROM backfills WHERE id = ?1")
        .bind(id)
        .fetch_optional(conn)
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

fn backfill_row(row: &SqliteRow) -> Result<Backfill, BackfillError> {
    let text: String = row.try_get("state").map_err(backend)?;
    // Counts are written from u64 clamped to i64::MAX and only ever added, so they are >= 0.
    let count = |name: &str| -> Result<u64, BackfillError> {
        let n: i64 = row.try_get(name).map_err(backend)?;
        Ok(u64::try_from(n).unwrap_or(0))
    };
    let estimated: Option<i64> = row.try_get("estimated_rows").map_err(backend)?;
    let parallelism: Option<i64> = row.try_get("parallelism").map_err(backend)?;
    let key_source: Option<String> = row.try_get("key_source").map_err(backend)?;
    let gave_up_keys: String = row.try_get("gave_up_keys").map_err(backend)?;
    Ok(Backfill {
        id: row.try_get("id").map_err(backend)?,
        source_id: SourceId(row.try_get("source_id").map_err(backend)?),
        namespace: row.try_get("namespace").map_err(backend)?,
        table: row.try_get("table_name").map_err(backend)?,
        filter: row.try_get("filter").map_err(backend)?,
        pipelines: opt_json!(row, "pipelines")?,
        initial: row.try_get("initial").map_err(backend)?,
        state: state(&text)?,
        // The ranges and the cursor are attached by `with_ranges`.
        cursor: None,
        key: opt_json!(row, "key")?,
        parallelism: parallelism.map(|n| u32::try_from(n).unwrap_or(0)),
        key_source: key_source
            .map(|text| {
                KeySource::parse(&text).ok_or_else(|| {
                    BackfillError::Backend(format!("unknown key source {text:?}").into())
                })
            })
            .transpose()?,
        key_columns: opt_json!(row, "key_columns")?,
        ranges: Vec::new(),
        gave_up: count("gave_up")?,
        gave_up_keys: from_json!(&gave_up_keys)?,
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

fn range_row(row: &SqliteRow) -> Result<RangeState, BackfillError> {
    let count = |name: &str| -> Result<u64, BackfillError> {
        let n: i64 = row.try_get(name).map_err(backend)?;
        Ok(u64::try_from(n).unwrap_or(0))
    };
    let no: i64 = row.try_get("range_no").map_err(backend)?;
    let followups: String = row.try_get("followups").map_err(backend)?;
    Ok(RangeState {
        spec: RangeSpec {
            no: u32::try_from(no).unwrap_or(0),
            lo: row.try_get("lo").map_err(backend)?,
            hi: row.try_get("hi").map_err(backend)?,
        },
        cursor: opt_json!(row, "cursor")?,
        exhausted: row.try_get("exhausted").map_err(backend)?,
        followups: from_json!(&followups)?,
        rows: count("rows")?,
        chunks: count("chunks")?,
        evicted: count("evicted")?,
        gave_up: count("gave_up")?,
    })
}

/// Decode `rows` and attach each backfill's ranges and its cursor, read on `conn` (the
/// transaction the rows were read in).
async fn with_ranges(
    conn: &mut SqliteConnection,
    rows: &[SqliteRow],
) -> Result<Vec<Backfill>, BackfillError> {
    let mut backfills = rows
        .iter()
        .map(backfill_row)
        .collect::<Result<Vec<_>, _>>()?;
    for b in &mut backfills {
        let ranges = sqlx::query(concat!(
            "SELECT ",
            range_columns!(),
            " FROM backfill_ranges WHERE backfill_id = ?1 ORDER BY range_no"
        ))
        .bind(&b.id)
        .fetch_all(&mut *conn)
        .await
        .map_err(backend)?;
        b.ranges = ranges.iter().map(range_row).collect::<Result<_, _>>()?;
        b.cursor = single_range_cursor(&b.ranges);
    }
    Ok(backfills)
}

async fn with_range(
    conn: &mut SqliteConnection,
    row: &SqliteRow,
) -> Result<Backfill, BackfillError> {
    Ok(with_ranges(conn, std::slice::from_ref(row))
        .await?
        .remove(0))
}

/// Insert `new` as a Pending backfill with the next id, at `at`.
async fn insert(
    conn: &mut SqliteConnection,
    new: &NewBackfill,
    at: i64,
) -> Result<Backfill, BackfillError> {
    let row = sqlx::query(INSERT)
        .bind(&new.source_id.0)
        .bind(&new.namespace)
        .bind(&new.table)
        .bind(&new.filter)
        .bind(new.pipelines.as_ref().map(|p| json!(p)).transpose()?)
        .bind(&new.initial)
        .bind(at)
        .bind(new.key.as_ref().map(|k| json!(k)).transpose()?)
        .bind(new.parallelism.map(clamp_u32))
        .fetch_one(conn)
        .await
        .map_err(backend)?;
    backfill_row(&row)
}

#[async_trait]
impl BackfillStore for SqliteBackfills {
    async fn create(&self, new: NewBackfill) -> Result<Backfill, BackfillError> {
        let mut tx = self.write().await?;
        let created = insert(&mut tx, &new, now_micros()).await?;
        tx.commit().await.map_err(backend)?;
        Ok(created)
    }

    async fn create_initial(
        &self,
        source: &SourceId,
        initial: &str,
        pipelines: Option<Vec<String>>,
        tables: Vec<(String, String)>,
    ) -> Result<Vec<Backfill>, BackfillError> {
        let at = now_micros();
        let mut tx = self.write().await?;
        let marker = sqlx::query(
            "INSERT INTO initial_snapshots (source_id, initial_key, created_at) \
             VALUES (?1, ?2, ?3) ON CONFLICT DO NOTHING",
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
            created.push(insert(&mut tx, &new, at).await?);
        }
        tx.commit().await.map_err(backend)?;
        Ok(created)
    }

    async fn get(&self, id: &str) -> Result<Option<Backfill>, BackfillError> {
        let mut tx = self.read().await?;
        let row = sqlx::query(SELECT_ONE)
            .bind(id)
            .fetch_optional(&mut *tx)
            .await
            .map_err(backend)?;
        let found = match row {
            Some(row) => Some(with_range(&mut tx, &row).await?),
            None => None,
        };
        tx.commit().await.map_err(backend)?;
        Ok(found)
    }

    async fn list(
        &self,
        source: Option<&SourceId>,
        states: &[BackfillState],
    ) -> Result<Vec<Backfill>, BackfillError> {
        let mut tx = self.read().await?;
        let rows = sqlx::query(concat!(
            "SELECT ",
            columns!(),
            " FROM backfills WHERE (?1 IS NULL OR source_id = ?1) ORDER BY seq"
        ))
        .bind(source.map(|s| s.0.as_str()))
        .fetch_all(&mut *tx)
        .await
        .map_err(backend)?;
        // The state filter is applied here, before the ranges are read.
        let wanted: Vec<&'static str> = states.iter().map(|s| state_text(*s)).collect();
        let rows: Vec<SqliteRow> = rows
            .into_iter()
            .filter(|row| {
                wanted.is_empty()
                    || row
                        .try_get::<String, _>("state")
                        .is_ok_and(|s| wanted.contains(&s.as_str()))
            })
            .collect();
        let listed = with_ranges(&mut tx, &rows).await?;
        tx.commit().await.map_err(backend)?;
        Ok(listed)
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
        let mut tx = self.write().await?;
        let started = sqlx::query(
            "UPDATE backfills \
             SET state = 'running', estimated_rows = coalesce(?2, estimated_rows), \
                 updated_at = ?3 \
             WHERE id = ?1 AND state IN ('pending', 'running')",
        )
        .bind(id)
        .bind(estimated_rows.map(clamp))
        .bind(now_micros())
        .execute(&mut *tx)
        .await
        .map_err(backend)?;
        if started.rows_affected() == 0 {
            return Err(refused(&mut tx, id, BackfillState::Running).await);
        }
        // Dropping `tx` rolls the update back.
        check_fence(&mut tx, id, fence).await?;
        // All or nothing: the plan is recorded only when the backfill has no ranges yet; starts
        // are serialized by the write lock, so the first writer's plan is the only one that
        // finds none.
        let has_ranges: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM backfill_ranges WHERE backfill_id = ?1)",
        )
        .bind(id)
        .fetch_one(&mut *tx)
        .await
        .map_err(backend)?;
        if !has_ranges {
            for range in &plan.ranges {
                sqlx::query(
                    "INSERT INTO backfill_ranges (backfill_id, range_no, lo, hi) \
                     VALUES (?1, ?2, ?3, ?4)",
                )
                .bind(id)
                .bind(i64::from(i32::try_from(range.no).map_err(backend)?))
                .bind(&range.lo)
                .bind(&range.hi)
                .execute(&mut *tx)
                .await
                .map_err(backend)?;
            }
            let columns = (!plan.key_columns.is_empty())
                .then(|| json!(&plan.key_columns))
                .transpose()?;
            sqlx::query("UPDATE backfills SET key_source = ?2, key_columns = ?3 WHERE id = ?1")
                .bind(id)
                .bind(plan.key_source.as_str())
                .bind(columns)
                .execute(&mut *tx)
                .await
                .map_err(backend)?;
        }
        let row = sqlx::query(SELECT_ONE)
            .bind(id)
            .fetch_one(&mut *tx)
            .await
            .map_err(backend)?;
        let started = with_range(&mut tx, &row).await?;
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
        let at = now_micros();
        let to = if done.last {
            BackfillState::Completed
        } else {
            BackfillState::Running
        };
        let range_no = i64::from(i32::try_from(range).map_err(backend)?);
        let mut tx = self.write().await?;
        // Under the write lock: a competing `cancel` or `chunk_done` runs wholly before or after.
        let kept: Option<String> = sqlx::query_scalar(
            "UPDATE backfills SET updated_at = ?2, error = NULL \
             WHERE id = ?1 AND state = 'running' RETURNING gave_up_keys",
        )
        .bind(id)
        .bind(at)
        .fetch_optional(&mut *tx)
        .await
        .map_err(backend)?;
        let Some(kept) = kept else {
            return Err(refused(&mut tx, id, to).await);
        };
        // Dropping `tx` rolls the update back.
        check_fence(&mut tx, id, fence).await?;
        let mut kept: Vec<Vec<Option<String>>> = from_json!(&kept)?;
        let row = sqlx::query(concat!(
            "SELECT ",
            range_columns!(),
            " FROM backfill_ranges WHERE backfill_id = ?1 AND range_no = ?2"
        ))
        .bind(id)
        .bind(range_no)
        .fetch_optional(&mut *tx)
        .await
        .map_err(backend)?;
        let Some(row) = row else {
            // Dropping `tx` rolls back the `updated_at` above.
            return Err(BackfillError::NotFound(format!("{id} range {range}")));
        };
        let mut state = range_row(&row)?;
        let gave_up = state.apply(&done);
        push_gave_up_keys(&mut kept, gave_up.keys);
        sqlx::query(
            "UPDATE backfill_ranges \
             SET cursor = ?3, exhausted = ?4, followups = ?5, rows = ?6, chunks = ?7, \
                 evicted = ?8, gave_up = ?9 \
             WHERE backfill_id = ?1 AND range_no = ?2",
        )
        .bind(id)
        .bind(range_no)
        .bind(state.cursor.as_ref().map(|c| json!(c)).transpose()?)
        .bind(state.exhausted)
        .bind(json!(&state.followups)?)
        .bind(clamp(state.rows))
        .bind(clamp(state.chunks))
        .bind(clamp(state.evicted))
        .bind(clamp(state.gave_up))
        .execute(&mut *tx)
        .await
        .map_err(backend)?;
        // Completed when every range is settled: exhausted, with no follow-ups (`[]` is how
        // serde_json writes an empty list). The range just updated exists, so the set is never
        // empty.
        let settled: bool = sqlx::query_scalar(
            "SELECT NOT EXISTS ( \
                 SELECT 1 FROM backfill_ranges \
                 WHERE backfill_id = ?1 AND NOT (exhausted AND followups = '[]') \
             )",
        )
        .bind(id)
        .fetch_one(&mut *tx)
        .await
        .map_err(backend)?;
        let row = sqlx::query(concat!(
            "UPDATE backfills \
             SET rows = rows + ?2, evicted = evicted + ?3, chunks = chunks + 1, \
                 gave_up = gave_up + ?4, gave_up_keys = ?6, \
                 state = CASE WHEN ?7 THEN 'completed' ELSE state END, \
                 finished_at = CASE WHEN ?7 THEN ?5 ELSE finished_at END \
             WHERE id = ?1 \
             RETURNING ",
            columns!()
        ))
        .bind(id)
        .bind(clamp(done.rows))
        .bind(clamp(done.evicted))
        .bind(clamp(gave_up.count))
        .bind(at)
        .bind(json!(&kept)?)
        .bind(settled)
        .fetch_one(&mut *tx)
        .await
        .map_err(backend)?;
        let updated = with_range(&mut tx, &row).await?;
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
        let has_columns = !key_columns.is_empty();
        let columns = json!(&key_columns)?;
        self.transition(
            id,
            BackfillState::Running,
            fence,
            concat!(
                "UPDATE backfills \
                 SET key_source = CASE WHEN key_columns IS NULL AND ?3 THEN ?2 \
                                       ELSE key_source END, \
                     key_columns = CASE WHEN key_columns IS NULL AND ?3 THEN ?4 \
                                        ELSE key_columns END, \
                     updated_at = CASE WHEN key_columns IS NULL AND ?3 THEN ?5 \
                                       ELSE updated_at END \
                 WHERE id = ?1 AND state IN ('pending', 'running') \
                 RETURNING ",
                columns!()
            ),
            |q| {
                q.bind(key_source.as_str())
                    .bind(has_columns)
                    .bind(columns)
                    .bind(now_micros())
            },
        )
        .await
    }

    async fn note_error(
        &self,
        id: &str,
        error: &str,
        fence: Option<&WriterLease>,
    ) -> Result<Backfill, BackfillError> {
        self.transition(
            id,
            BackfillState::Running,
            fence,
            concat!(
                "UPDATE backfills SET error = ?2, updated_at = ?3 \
                 WHERE id = ?1 AND state IN ('pending', 'running') \
                 RETURNING ",
                columns!()
            ),
            |q| q.bind(error).bind(now_micros()),
        )
        .await
    }

    async fn fail(
        &self,
        id: &str,
        error: &str,
        fence: Option<&WriterLease>,
    ) -> Result<Backfill, BackfillError> {
        let at = now_micros();
        self.transition(
            id,
            BackfillState::Failed,
            fence,
            concat!(
                "UPDATE backfills \
                 SET state = 'failed', error = ?2, updated_at = ?3, finished_at = ?3 \
                 WHERE id = ?1 AND state IN ('pending', 'running') \
                 RETURNING ",
                columns!()
            ),
            |q| q.bind(error).bind(at),
        )
        .await
    }

    async fn cancel(&self, id: &str) -> Result<Backfill, BackfillError> {
        self.transition(
            id,
            BackfillState::Cancelled,
            None,
            concat!(
                "UPDATE backfills \
                 SET state = 'cancelled', updated_at = ?2, finished_at = ?2 \
                 WHERE id = ?1 AND state IN ('pending', 'running') \
                 RETURNING ",
                columns!()
            ),
            |q| q.bind(now_micros()),
        )
        .await
    }

    async fn record_throttle(
        &self,
        source: &SourceId,
        view: &ThrottleView,
        fence: Option<&WriterLease>,
    ) -> Result<(), BackfillError> {
        let reasons = json!(&view.reasons)?;
        let mut tx = self.write().await?;
        check_fence(&mut tx, &source.0, fence).await?;
        // The `WHERE` leaves an unchanged row (and its `updated_at`) alone.
        sqlx::query(
            "INSERT INTO backfill_throttle AS t \
                 (source_id, state, reasons, \"limit\", max, updated_at) \
             VALUES (?1, ?2, ?3, ?4, ?5, ?6) \
             ON CONFLICT (source_id) DO UPDATE \
             SET state = excluded.state, reasons = excluded.reasons, \
                 \"limit\" = excluded.\"limit\", max = excluded.max, \
                 updated_at = excluded.updated_at \
             WHERE t.state IS NOT excluded.state OR t.reasons IS NOT excluded.reasons \
                OR t.\"limit\" IS NOT excluded.\"limit\" OR t.max IS NOT excluded.max",
        )
        .bind(&source.0)
        .bind(view.state.as_str())
        .bind(reasons)
        .bind(clamp_u32(view.limit))
        .bind(clamp_u32(view.max))
        .bind(now_micros())
        .execute(&mut *tx)
        .await
        .map_err(backend)?;
        tx.commit().await.map_err(backend)
    }

    async fn throttle(&self, source: &SourceId) -> Result<Option<ThrottleView>, BackfillError> {
        let row: Option<(String, String, i64, i64, i64)> = sqlx::query_as(
            "SELECT state, reasons, \"limit\", max, updated_at FROM backfill_throttle \
             WHERE source_id = ?1",
        )
        .bind(&source.0)
        .fetch_optional(self.db.reader())
        .await
        .map_err(backend)?;
        row.map(|(state, reasons, limit, max, updated_at)| {
            let state = ThrottleMode::parse(&state).ok_or_else(|| {
                BackfillError::Backend(format!("unknown throttle state {state:?}").into())
            })?;
            Ok(ThrottleView {
                state,
                reasons: from_json!(&reasons)?,
                limit: u32::try_from(limit).unwrap_or(0),
                max: u32::try_from(max).unwrap_or(0),
                updated_at,
            })
        })
        .transpose()
    }
}
