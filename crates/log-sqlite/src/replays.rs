//! `ReplayStore` on SQLite (table `replays`, migration `0009_replays.sql`), and the replays' holds
//! on the log (rows of `consumer_offsets`), ported from `PgReplays`.
//!
//! Every write is one `BEGIN IMMEDIATE` transaction on the single writer. `create` reads the log
//! starts in it, so no trim (a write too) can move them before what it holds is committed; the
//! other changes read the replay's row, check it in Rust ([`Replay::check_open`] and the checks
//! built on it) and update it, so competing ones (a `cancel` against a `finish`) are serialized
//! and exactly one wins. The ones that end a replay delete its group's consumer rows, floors and
//! orphan record in the same transaction. `release_ended` finds the rows written back after that
//! in one write transaction too, so it sees a replay being created with its rows or not at all.
//!
//! **Ids.** [`ReplayId::generate`] of the next value of `replays.seq` (AUTOINCREMENT), computed as
//! `backfills.rs` does.
//!
//! Lists and JSON documents are TEXT holding JSON written by `serde_json`, decoded in Rust.
//! Timestamps are read from the process clock (unix microseconds), never from the database.

use std::collections::HashMap;

use async_trait::async_trait;
use sqlx::sqlite::SqliteRow;
use sqlx::{Row, Sqlite, SqliteConnection, Transaction};
use walle_core::SourceId;
use walle_core::log::{LogError, Offset, SHARED_NAMESPACE};
use walle_core::replay::{
    HOLD_MEMBER, LossReport, NO_LIMIT, Replay, ReplayCounters, ReplayError, ReplayFailure,
    ReplayId, ReplaySpec, ReplayState, ReplayStore, UndecodableKeys, Waiting,
};

use crate::db::SqliteDb;
use crate::log::{BEGIN, epoch_param, now_micros, offset, offset_param};
use crate::namespace::{head_in, stream_start};

/// The `replays` columns `replay_row` decodes.
macro_rules! columns {
    () => {
        "id, pipeline, target, namespace, selection, ranges, tables, keys, rate, state, epoch, \
         delivered, filtered, skipped, counted, undelivered, waiting, error, \
         error_partition, error_offset, created_by, created_at, updated_at, finished_at"
    };
}

/// `$value` as JSON text.
macro_rules! json {
    ($value:expr) => {
        serde_json::to_string($value).map_err(backend)
    };
}

/// `$row`'s JSON column `$name`, decoded.
macro_rules! from_json {
    ($row:expr, $name:literal) => {
        $row.try_get::<String, _>($name)
            .map_err(backend)
            .and_then(|text| serde_json::from_str(&text).map_err(backend))
    };
}

/// The condition that `grp` is a replay's group whose replay is not open: ended, or not there.
macro_rules! ended {
    () => {
        "grp LIKE '%~%' AND NOT EXISTS ( \
             SELECT 1 FROM replays r \
             WHERE r.pipeline || '~' || r.id = grp AND r.state IN ('pending', 'running'))"
    };
}

/// The replays of pipeline `?1` (`NULL`: every one) in one of `?2` (a JSON array; empty: any
/// state), in the order they were created.
const LIST: &str = concat!(
    "SELECT ",
    columns!(),
    " FROM replays \
     WHERE (?1 IS NULL OR pipeline = ?1) \
       AND (json_array_length(?2) = 0 OR state IN (SELECT value FROM json_each(?2))) \
     ORDER BY seq"
);

/// [`LIST`] of states that are all open. It states so, for the partial index `replays_open`.
const LIST_OPEN: &str = concat!(
    "SELECT ",
    columns!(),
    " FROM replays \
     WHERE state IN ('pending', 'running') \
       AND (?1 IS NULL OR pipeline = ?1) AND state IN (SELECT value FROM json_each(?2)) \
     ORDER BY seq"
);

/// SQLite-backed `ReplayStore`.
#[derive(Clone, Debug)]
pub struct SqliteReplays {
    db: SqliteDb,
}

impl SqliteReplays {
    /// Use an open, migrated system DB that holds the log.
    pub fn new(db: SqliteDb) -> Self {
        SqliteReplays { db }
    }

    async fn write(&self) -> Result<Transaction<'static, Sqlite>, ReplayError> {
        self.db.writer().begin_with(BEGIN).await.map_err(backend)
    }

    /// End replay `id` in `to`, if `check` allows it from the state it is in: store the group's
    /// committed offsets as its cursors and delete the group's rows, in the same transaction.
    async fn end(
        &self,
        id: &ReplayId,
        to: ReplayState,
        failure: Option<ReplayFailure>,
        check: impl FnOnce(&Replay, Option<&ReplayFailure>) -> Result<(), ReplayError> + Send,
    ) -> Result<Replay, ReplayError> {
        let mut tx = self.write().await?;
        let mut replay = existing(&mut tx, id).await?;
        check(&replay, failure.as_ref())?;
        let committed: Vec<(i64, i64)> = sqlx::query_as(
            "DELETE FROM consumer_offsets WHERE grp = ?1 RETURNING partition, next_offset",
        )
        .bind(replay.group().0)
        .fetch_all(&mut *tx)
        .await
        .map_err(backend)?;
        for delete in [
            "DELETE FROM log_floors WHERE grp = ?1",
            "DELETE FROM log_orphans WHERE grp = ?1",
        ] {
            sqlx::query(delete)
                .bind(replay.group().0)
                .execute(&mut *tx)
                .await
                .map_err(backend)?;
        }
        let committed: Vec<(u32, Offset)> = committed
            .into_iter()
            .map(|(partition, next)| (partition as u32, offset(next)))
            .collect();
        replay.set_cursors(&committed);
        let (error, error_partition, error_offset) = match &failure {
            Some(failure) => {
                let (error, partition, at) = failure.to_columns();
                (Some(error), partition, at)
            }
            None => (None, None, None),
        };
        let row = sqlx::query(concat!(
            "UPDATE replays \
             SET state = ?2, ranges = ?3, error = ?4, error_partition = ?5, error_offset = ?6, \
                 waiting = NULL, \
                 updated_at = ?7, finished_at = ?7 \
             WHERE id = ?1 RETURNING ",
            columns!()
        ))
        .bind(&id.0)
        .bind(to.as_str())
        .bind(json!(&replay.ranges)?)
        .bind(error)
        .bind(error_partition.map(i64::from))
        .bind(error_offset.map(offset_param))
        .bind(now_micros())
        .fetch_one(&mut *tx)
        .await
        .map_err(backend)?;
        let ended = replay_row(&row)?;
        tx.commit().await.map_err(backend)?;
        Ok(ended)
    }
}

/// Replay `id`, read in the write transaction of `conn`.
async fn existing(conn: &mut SqliteConnection, id: &ReplayId) -> Result<Replay, ReplayError> {
    let row = sqlx::query(SELECT_ONE)
        .bind(&id.0)
        .fetch_optional(conn)
        .await
        .map_err(backend)?;
    row.as_ref()
        .map(replay_row)
        .transpose()?
        .ok_or_else(|| ReplayError::NotFound(id.clone()))
}

const SELECT_ONE: &str = concat!("SELECT ", columns!(), " FROM replays WHERE id = ?1");

/// The `(start, end)` of `namespace`'s stream in each of `partitions` (logical), read in the write
/// transaction of `conn`: no trim moves them until it ends.
async fn streams(
    conn: &mut SqliteConnection,
    namespace: &SourceId,
    partitions: &[u32],
) -> Result<HashMap<u32, (Offset, Offset)>, ReplayError> {
    let row: Option<(i64, i64)> = match namespace.0.as_str() {
        // No source reads as the shared range.
        SHARED_NAMESPACE => None,
        id => sqlx::query_as("SELECT base, partitions FROM log_namespaces WHERE namespace = ?1")
            .bind(id)
            .fetch_optional(&mut *conn)
            .await
            .map_err(backend)?,
    };
    let Some((base, count)) = row else {
        let missing = format!("the log has no namespace {:?}", namespace.0);
        return Err(LogError::Backend(missing.into()).into());
    };
    let mut found = HashMap::with_capacity(partitions.len());
    for &partition in partitions {
        let logical = i64::from(partition);
        if logical >= count {
            return Err(ReplayError::NoSuchPartition(partition));
        }
        let shared_end: i64 =
            sqlx::query_scalar("SELECT end_offset FROM log_legacy WHERE partition = ?1")
                .bind(logical)
                .fetch_one(&mut *conn)
                .await
                .map_err(backend)?;
        let physical = base + logical;
        let start = stream_start(conn, logical, physical, shared_end)
            .await?
            .ok_or_else(|| {
                LogError::Backend(format!("partition {partition} has no log start").into())
            })?;
        let end = head_in(conn, physical).await?;
        found.insert(partition, (offset(start), offset(end)));
    }
    Ok(found)
}

fn backend(e: impl std::error::Error + Send + Sync + 'static) -> ReplayError {
    ReplayError::Backend(Box::new(e))
}

fn corrupt(what: &str, value: &str) -> ReplayError {
    ReplayError::Backend(format!("unknown {what} {value:?}").into())
}

/// Counts beyond `i64::MAX` are beyond anything stored; clamping keeps them correct.
fn clamp(n: u64) -> i64 {
    i64::try_from(n).unwrap_or(i64::MAX)
}

fn replay_row(row: &SqliteRow) -> Result<Replay, ReplayError> {
    // Counts and epochs are written from u64 clamped to i64::MAX, so they are >= 0.
    let count = |name: &str| -> Result<u64, ReplayError> {
        let n: i64 = row.try_get(name).map_err(backend)?;
        Ok(u64::try_from(n).unwrap_or(0))
    };
    let state: String = row.try_get("state").map_err(backend)?;
    let rate: Option<i64> = row.try_get("rate").map_err(backend)?;
    let error: Option<String> = row.try_get("error").map_err(backend)?;
    let error_partition: Option<i64> = row.try_get("error_partition").map_err(backend)?;
    let error_offset: Option<i64> = row.try_get("error_offset").map_err(backend)?;
    let waiting: Option<String> = row.try_get("waiting").map_err(backend)?;
    let keys: String = row.try_get("keys").map_err(backend)?;
    let id: String = row.try_get("id").map_err(backend)?;
    // Row data: neither the value nor serde's error, which can quote it, goes into the message.
    let keys = serde_json::from_str(&keys).map_err(|_| UndecodableKeys);
    Ok(Replay {
        id: ReplayId(id),
        pipeline: row.try_get("pipeline").map_err(backend)?,
        target: row.try_get("target").map_err(backend)?,
        namespace: SourceId(row.try_get("namespace").map_err(backend)?),
        selection: from_json!(row, "selection")?,
        ranges: from_json!(row, "ranges")?,
        tables: from_json!(row, "tables")?,
        keys,
        rate: rate.map(|n| u32::try_from(n).unwrap_or(0)),
        state: ReplayState::parse(&state).ok_or_else(|| corrupt("replay state", &state))?,
        epoch: count("epoch")?,
        counters: ReplayCounters {
            delivered: count("delivered")?,
            filtered: count("filtered")?,
            skipped: count("skipped")?,
        },
        counted: row.try_get("counted").map_err(backend)?,
        undelivered: from_json!(row, "undelivered")?,
        // Only for show: one that does not decode (written by a newer walle) is no reason to
        // refuse the row.
        waiting: waiting.and_then(|text| serde_json::from_str(&text).ok()),
        failure: error.map(|error| {
            ReplayFailure::from_columns(
                error,
                error_partition.map(|p| p as u32),
                error_offset.map(offset),
            )
        }),
        created_by: row.try_get("created_by").map_err(backend)?,
        created_at: row.try_get("created_at").map_err(backend)?,
        updated_at: row.try_get("updated_at").map_err(backend)?,
        finished_at: row.try_get("finished_at").map_err(backend)?,
    })
}

#[async_trait]
impl ReplayStore for SqliteReplays {
    async fn create(
        &self,
        namespace: &SourceId,
        spec: ReplaySpec,
        created_by: Option<&str>,
    ) -> Result<Replay, ReplayError> {
        spec.validate()?;
        let partitions: Vec<u32> = spec.ranges.iter().map(|r| r.partition).collect();
        // Dropping `tx` on an error rolls back: nothing is created, nothing held.
        let mut tx = self.write().await?;
        let streams = streams(&mut tx, namespace, &partitions).await?;
        let ranges = spec.place(|partition| {
            streams
                .get(&partition)
                .copied()
                .ok_or(ReplayError::NoSuchPartition(partition))
        })?;
        let seq: i64 = sqlx::query_scalar(
            "SELECT max(coalesce((SELECT seq FROM sqlite_sequence WHERE name = 'replays'), 0), \
                        coalesce((SELECT max(seq) FROM replays), 0)) + 1",
        )
        .fetch_one(&mut *tx)
        .await
        .map_err(backend)?;
        let row = sqlx::query(concat!(
            "INSERT INTO replays \
                 (seq, id, pipeline, target, namespace, selection, ranges, tables, keys, rate, \
                  state, created_by, created_at, updated_at) \
             VALUES (?11, ?12, ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, 'pending', ?9, ?10, ?10) \
             RETURNING ",
            columns!()
        ))
        .bind(&spec.pipeline)
        .bind(&spec.target)
        .bind(&namespace.0)
        .bind(json!(&spec.selection)?)
        .bind(json!(&ranges)?)
        .bind(json!(&spec.tables)?)
        .bind(json!(&spec.keys)?)
        // As on Postgres (an `int` there).
        .bind(
            spec.rate
                .map(|n| i64::from(i32::try_from(n).unwrap_or(i32::MAX))),
        )
        .bind(created_by)
        .bind(now_micros())
        .bind(seq)
        .bind(ReplayId::generate(seq.unsigned_abs()).0)
        .fetch_one(&mut *tx)
        .await
        .map_err(backend)?;
        let created = replay_row(&row)?;
        let group = created.group();
        for range in &ranges {
            // The id is new, so a row that exists belongs to something else, and this fails.
            sqlx::query(
                "INSERT INTO consumer_offsets \
                     (grp, partition, next_offset, epoch, member, namespace) \
                 VALUES (?1, ?2, ?3, 0, ?4, ?5)",
            )
            .bind(&group.0)
            .bind(i64::from(range.partition))
            .bind(offset_param(range.from))
            .bind(HOLD_MEMBER)
            .bind(&namespace.0)
            .execute(&mut *tx)
            .await
            .map_err(backend)?;
        }
        tx.commit().await.map_err(backend)?;
        Ok(created)
    }

    async fn get(&self, id: &ReplayId) -> Result<Option<Replay>, ReplayError> {
        sqlx::query(SELECT_ONE)
            .bind(&id.0)
            .fetch_optional(self.db.reader())
            .await
            .map_err(backend)?
            .as_ref()
            .map(replay_row)
            .transpose()?
            .map(|replay| replay.check_keys().map(|()| replay))
            .transpose()
    }

    async fn list(
        &self,
        pipeline: Option<&str>,
        states: &[ReplayState],
    ) -> Result<Vec<Replay>, ReplayError> {
        let open = !states.is_empty() && states.iter().all(|s| !s.is_terminal());
        let states: Vec<&str> = states.iter().map(|s| s.as_str()).collect();
        sqlx::query(if open { LIST_OPEN } else { LIST })
            .bind(pipeline)
            .bind(json!(&states)?)
            .fetch_all(self.db.reader())
            .await
            .map_err(backend)?
            .iter()
            .map(replay_row)
            .collect()
    }

    /// The write transaction serialises it with every other claim.
    async fn claim_running(
        &self,
        id: &ReplayId,
        epoch: u64,
        max_running: u32,
    ) -> Result<Replay, ReplayError> {
        let epoch_value = epoch_param(epoch)?;
        let mut tx = self.write().await?;
        let replay = existing(&mut tx, id).await?;
        let running: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM replays WHERE pipeline = ?1 AND state = 'running' AND id <> ?2",
        )
        .bind(&replay.pipeline)
        .bind(&id.0)
        .fetch_one(&mut *tx)
        .await
        .map_err(backend)?;
        replay.check_claim(
            epoch,
            u32::try_from(running).unwrap_or(NO_LIMIT),
            max_running,
        )?;
        let row = sqlx::query(concat!(
            "UPDATE replays SET state = 'running', epoch = ?2, counted = 0, waiting = NULL, \
                 updated_at = ?3 \
             WHERE id = ?1 RETURNING ",
            columns!()
        ))
        .bind(&id.0)
        .bind(epoch_value)
        .bind(now_micros())
        .fetch_one(&mut *tx)
        .await
        .map_err(backend)?;
        let claimed = replay_row(&row)?;
        tx.commit().await.map_err(backend)?;
        Ok(claimed)
    }

    async fn progress(
        &self,
        id: &ReplayId,
        epoch: u64,
        counted: ReplayCounters,
        last: bool,
    ) -> Result<(), ReplayError> {
        let epoch_value = epoch_param(epoch)?;
        let mut tx = self.write().await?;
        let mut replay = existing(&mut tx, id).await?;
        replay.check_progress(epoch)?;
        replay.set_progress(epoch, counted, last);
        sqlx::query(
            "UPDATE replays \
             SET delivered = ?3, filtered = ?4, skipped = ?5, counted = ?7, epoch = ?2, \
                 updated_at = ?6 \
             WHERE id = ?1",
        )
        .bind(&id.0)
        .bind(epoch_value)
        .bind(clamp(replay.counters.delivered))
        .bind(clamp(replay.counters.filtered))
        .bind(clamp(replay.counters.skipped))
        .bind(now_micros())
        .bind(last)
        .execute(&mut *tx)
        .await
        .map_err(backend)?;
        tx.commit().await.map_err(backend)
    }

    async fn set_waiting(
        &self,
        id: &ReplayId,
        epoch: u64,
        waiting: Option<&Waiting>,
    ) -> Result<(), ReplayError> {
        let epoch_value = epoch_param(epoch)?;
        let waiting = waiting.map(serde_json::to_string).transpose();
        let mut tx = self.write().await?;
        existing(&mut tx, id).await?.check_running(epoch)?;
        sqlx::query("UPDATE replays SET waiting = ?3, epoch = ?2, updated_at = ?4 WHERE id = ?1")
            .bind(&id.0)
            .bind(epoch_value)
            .bind(waiting.map_err(backend)?)
            .bind(now_micros())
            .execute(&mut *tx)
            .await
            .map_err(backend)?;
        tx.commit().await.map_err(backend)
    }

    async fn record_losses(
        &self,
        id: &ReplayId,
        epoch: u64,
        report: &LossReport,
    ) -> Result<(), ReplayError> {
        let mut tx = self.write().await?;
        let mut replay = existing(&mut tx, id).await?;
        replay.add_losses(epoch, report);
        sqlx::query("UPDATE replays SET undelivered = ?2, updated_at = ?3 WHERE id = ?1")
            .bind(&id.0)
            .bind(json!(&replay.undelivered)?)
            .bind(now_micros())
            .execute(&mut *tx)
            .await
            .map_err(backend)?;
        tx.commit().await.map_err(backend)
    }

    async fn finish(
        &self,
        id: &ReplayId,
        epoch: u64,
        state: ReplayState,
        failure: Option<ReplayFailure>,
    ) -> Result<Replay, ReplayError> {
        self.end(id, state, failure, |replay, failure| {
            replay.check_finish(epoch, state, failure)
        })
        .await
    }

    async fn fail(&self, id: &ReplayId, failure: ReplayFailure) -> Result<Replay, ReplayError> {
        self.end(id, ReplayState::Failed, Some(failure), |replay, _| {
            replay.check_open(None)
        })
        .await
    }

    async fn cancel(&self, id: &ReplayId) -> Result<Replay, ReplayError> {
        self.end(id, ReplayState::Cancelled, None, |replay, _| {
            replay.check_open(None)
        })
        .await
    }

    /// Looks on the reader pool first, so the writer is taken only when there is something to
    /// delete; the write transaction decides again.
    async fn release_ended(&self) -> Result<Vec<String>, ReplayError> {
        let any: bool = sqlx::query_scalar(concat!(
            "SELECT EXISTS (SELECT 1 FROM consumer_offsets WHERE ",
            ended!(),
            ")"
        ))
        .fetch_one(self.db.reader())
        .await
        .map_err(backend)?;
        if !any {
            return Ok(Vec::new());
        }
        let mut tx = self.write().await?;
        let mut released: Vec<String> = sqlx::query_scalar(concat!(
            "DELETE FROM consumer_offsets WHERE ",
            ended!(),
            " RETURNING grp"
        ))
        .fetch_all(&mut *tx)
        .await
        .map_err(backend)?;
        for delete in [
            concat!("DELETE FROM log_floors WHERE ", ended!()),
            concat!("DELETE FROM log_orphans WHERE ", ended!()),
        ] {
            sqlx::query(delete)
                .execute(&mut *tx)
                .await
                .map_err(backend)?;
        }
        tx.commit().await.map_err(backend)?;
        released.sort_unstable();
        released.dedup();
        Ok(released)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{OpenOptions, SqliteUrl, migrations};

    /// The runner's query, made every second, reads the index of open replays and not the ended
    /// ones, which pile up.
    #[tokio::test]
    async fn open_replays_are_listed_by_their_index() {
        let dir = tempfile::tempdir().unwrap();
        let url = SqliteUrl {
            path: dir.path().join("walle.db"),
        };
        let options = OpenOptions {
            create: true,
            readers: 1,
        };
        let db = SqliteDb::open(&url, options).await.unwrap();
        migrations::apply(&db).await.unwrap();
        let explain = format!("EXPLAIN QUERY PLAN {LIST_OPEN}");
        let plan: Vec<String> = sqlx::query(sqlx::AssertSqlSafe(explain))
            .bind(None::<&str>)
            .bind(r#"["pending","running"]"#)
            .fetch_all(db.reader())
            .await
            .unwrap()
            .iter()
            .map(|row| row.get::<String, _>("detail"))
            .collect();
        let plan = plan.join("\n");
        assert!(plan.contains("USING INDEX replays_open"), "{plan}");
    }
}
