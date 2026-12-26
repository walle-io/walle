//! `ReplayStore` on Postgres, in schema `walle` of walle's system DB (table `walle.replays`,
//! sequence `walle.replay_ids`, migration `0021_replays.sql`), and the replays' holds on the log
//! (rows of `walle.consumer_offsets`).
//!
//! Every call that changes something is one READ COMMITTED transaction. `create` locks the log
//! starts its ranges need before it checks them, so a trim cannot delete what it holds. Every
//! later change locks the replay's row first, checks it in Rust ([`Replay::check_open`] and the
//! checks built on it) and updates it, so competing changes (a `cancel` against a `finish`) are
//! serialised and exactly one wins. The ones that end a replay also take its group's limits lock,
//! before the row, and delete the group's consumer rows, floors and orphan record. `release_ended`
//! deletes what was written back after that. Their locks and order are in the module docs of
//! `postgres.rs` ("Lock order").
//!
//! Those locks are held across client round trips, so every such transaction starts with
//! `BEGIN_BOUNDED` (`postgres.rs`): one whose process freezes, or loses its network, is ended after
//! 2 s without a statement, and the replay can be taken over, cancelled or trimmed past. The
//! process sees a failed statement ([`ReplayError::Backend`]) and nothing of the call is stored.
//!
//! Timestamps are read from the process clock (unix microseconds), never from the database.

use std::collections::HashMap;
use std::time::{SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use sqlx::postgres::{PgPool, PgRow};
use sqlx::types::Json;
use sqlx::{Connection, PgConnection, Postgres, Row, Transaction};
use walle_core::SourceId;
use walle_core::log::{LogError, Offset, SHARED_NAMESPACE};
use walle_core::replay::{
    HOLD_MEMBER, LossReport, NO_LIMIT, Replay, ReplayCounters, ReplayError, ReplayFailure,
    ReplayId, ReplaySpec, ReplayState, ReplayStore, UndecodableKeys, Waiting, replay_group,
};

use crate::namespace::stream_start;
use crate::postgres::{
    BEGIN_BOUNDED, LIMITS_LOCK_CLASS, REPLAY_START_LOCK_CLASS, epoch_param, migrate, offset,
    offset_param,
};

/// The `replays` columns `replay_row` decodes. `keys` is read and written as text: sqlx's `Json`
/// binds as `jsonb`, which rewrites numbers (`1e16`), and a key matches by its number's text.
macro_rules! columns {
    () => {
        "id, pipeline, target, namespace, selection, ranges, tables, keys::text AS keys, rate, \
         state, epoch, delivered, filtered, skipped, counted, undelivered, waiting, error, \
         error_partition, error_offset, created_by, created_at, updated_at, finished_at"
    };
}

/// CTEs `$locked` and `$deleted`: the rows of `$table` (alias `t`, key `$key`) whose `grp` is a
/// replay's group with no open replay (ended, or not there), locked where no other transaction
/// holds them, and their deletion, returning `grp`.
macro_rules! delete_ended {
    ($locked:literal, $deleted:literal, $table:literal, $key:literal) => {
        concat!(
            $locked,
            " AS MATERIALIZED (SELECT ",
            $key,
            " FROM ",
            $table,
            " t WHERE grp LIKE '%~%' AND NOT EXISTS ( \
                 SELECT 1 FROM walle.replays r \
                 WHERE r.id = substring(t.grp FROM '[^~]*$') \
                   AND r.pipeline || '~' || r.id = t.grp AND r.state IN ('pending', 'running')) \
             FOR UPDATE OF t SKIP LOCKED), ",
            $deleted,
            " AS (DELETE FROM ",
            $table,
            " WHERE (",
            $key,
            ") IN (SELECT ",
            $key,
            " FROM ",
            $locked,
            ") RETURNING grp)"
        )
    };
}

/// The replays of pipeline `$1` (`NULL`: every one) in one of `$2` (empty: any state), in the order
/// they were created.
const LIST: &str = concat!(
    "SELECT ",
    columns!(),
    " FROM walle.replays \
     WHERE ($1::text IS NULL OR pipeline = $1) \
       AND (cardinality($2::text[]) = 0 OR state = ANY($2)) \
     ORDER BY seq"
);

/// [`LIST`] of states that are all open. It states so, for the partial index `replays_open`: no
/// plan for `$2` alone can use that.
const LIST_OPEN: &str = concat!(
    "SELECT ",
    columns!(),
    " FROM walle.replays \
     WHERE state IN ('pending', 'running') \
       AND ($1::text IS NULL OR pipeline = $1) AND state = ANY($2::text[]) \
     ORDER BY seq"
);

/// Deletes the leases of replays that have ended and that nobody holds. Every renewal reads every
/// lease row, and there is a new one for each replay. Nothing is lost with a row: an ended replay
/// never runs again, and its epochs are in its record. A row somebody has locked is left for the
/// next time.
///
/// The join is on the id taken out of the lease's name (after `replay:`), so it reads only the
/// replays that have a lease, by their unique index, and not every ended one.
pub(crate) const CLEAR_ENDED_LEASES: &str = "DELETE FROM walle.leases WHERE name IN ( \
         SELECT l.name FROM walle.leases AS l \
         JOIN walle.replays AS r ON r.id = substring(l.name FROM 8) \
         WHERE l.name LIKE 'replay:%' \
           AND r.state NOT IN ('pending', 'running') \
           AND (l.holder IS NULL OR l.expires_at < clock_timestamp()) \
         FOR UPDATE OF l SKIP LOCKED)";

/// Postgres-backed `ReplayStore`.
pub struct PgReplays {
    pool: PgPool,
}

impl PgReplays {
    /// Use an existing pool on the log's system DB (e.g.
    /// [`PgLog::read_pool`](crate::PgLog::read_pool)) and apply walle's migrations if they are
    /// not applied yet. The pool's connections are left unchanged.
    pub async fn from_pool(pool: PgPool) -> Result<PgReplays, ReplayError> {
        // Migrating changes the connection's search_path, so it must not go back to the pool.
        let mut conn = pool.acquire().await.map_err(backend)?.detach();
        migrate(&mut conn, None).await.map_err(backend)?;
        conn.close().await.map_err(backend)?;
        Ok(PgReplays { pool })
    }

    async fn begin(&self) -> Result<Transaction<'static, Postgres>, ReplayError> {
        self.pool.begin_with(BEGIN_BOUNDED).await.map_err(backend)
    }

    /// End replay `id` in `to`, if `check` allows it from the state its (locked) row is in:
    /// store the group's committed offsets as its cursors and delete the group's rows, in the
    /// same transaction.
    async fn end(
        &self,
        id: &ReplayId,
        to: ReplayState,
        failure: Option<ReplayFailure>,
        check: impl FnOnce(&Replay, Option<&ReplayFailure>) -> Result<(), ReplayError> + Send,
    ) -> Result<Replay, ReplayError> {
        let mut tx = self.begin().await?;
        // The group's name, for its lock: a replay's pipeline never changes.
        let pipeline: Option<String> =
            sqlx::query_scalar("SELECT pipeline FROM walle.replays WHERE id = $1")
                .bind(&id.0)
                .fetch_optional(&mut *tx)
                .await
                .map_err(backend)?;
        let Some(pipeline) = pipeline else {
            return Err(ReplayError::NotFound(id.clone()));
        };
        let group = replay_group(&pipeline, id);
        sqlx::query("SELECT pg_advisory_xact_lock($1, hashtext($2))")
            .bind(LIMITS_LOCK_CLASS)
            .bind(&group.0)
            .execute(&mut *tx)
            .await
            .map_err(backend)?;
        let mut replay = locked(&mut tx, id).await?;
        check(&replay, failure.as_ref())?;
        // The latest version of each row: a commit in flight is waited for and counted.
        let committed: Vec<(i32, i64)> = sqlx::query_as(
            "DELETE FROM walle.consumer_offsets WHERE grp = $1 RETURNING partition, next_offset",
        )
        .bind(&group.0)
        .fetch_all(&mut *tx)
        .await
        .map_err(backend)?;
        for delete in [
            "DELETE FROM walle.log_floors WHERE grp = $1",
            "DELETE FROM walle.log_orphans WHERE grp = $1",
        ] {
            sqlx::query(delete)
                .bind(&group.0)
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
            "UPDATE walle.replays \
             SET state = $2, ranges = $3, error = $4, error_partition = $5, error_offset = $6, \
                 waiting = NULL, \
                 updated_at = $7, finished_at = $7 \
             WHERE id = $1 RETURNING ",
            columns!()
        ))
        .bind(&id.0)
        .bind(to.as_str())
        .bind(Json(&replay.ranges))
        .bind(error)
        .bind(error_partition.map(|p| p as i32))
        .bind(error_offset.map(offset_param))
        .bind(now())
        .fetch_one(&mut *tx)
        .await
        .map_err(backend)?;
        let ended = replay_row(&row)?;
        tx.commit().await.map_err(backend)?;
        Ok(ended)
    }
}

/// Replay `id`, its row locked until `tx` ends.
async fn locked(tx: &mut PgConnection, id: &ReplayId) -> Result<Replay, ReplayError> {
    let row = sqlx::query(concat!(
        "SELECT ",
        columns!(),
        " FROM walle.replays WHERE id = $1 FOR UPDATE"
    ))
    .bind(&id.0)
    .fetch_optional(tx)
    .await
    .map_err(backend)?;
    row.as_ref()
        .map(replay_row)
        .transpose()?
        .ok_or_else(|| ReplayError::NotFound(id.clone()))
}

/// Lock the log starts of `partitions` (logical) of `namespace`'s streams and read each stream's
/// `(start, end)`: from here to the end of `tx` no trim moves them.
async fn lock_streams(
    tx: &mut PgConnection,
    namespace: &SourceId,
    partitions: &[u32],
) -> Result<HashMap<u32, (Offset, Offset)>, ReplayError> {
    let row: Option<(i32, i32)> = match namespace.0.as_str() {
        // No source reads as the shared range.
        SHARED_NAMESPACE => None,
        id => {
            sqlx::query_as("SELECT base, partitions FROM walle.log_namespaces WHERE namespace = $1")
                .bind(id)
                .fetch_optional(&mut *tx)
                .await
                .map_err(backend)?
        }
    };
    let Some((base, count)) = row else {
        let missing = format!("the log has no namespace {:?}", namespace.0);
        return Err(LogError::Backend(missing.into()).into());
    };
    let logical = partitions
        .iter()
        .map(|&p| match i32::try_from(p) {
            Ok(p) if p < count => Ok(p),
            _ => Err(ReplayError::NoSuchPartition(p)),
        })
        .collect::<Result<Vec<i32>, _>>()?;
    // Every row in one ascending pass over physical partitions, the shared ones (below every
    // namespace's) first: the locks are taken in the sort's order, and the sort key of a row
    // never changes.
    sqlx::query(
        "SELECT partition FROM walle.log_starts \
         WHERE partition = ANY($1) OR partition - $2 = ANY($1) \
         ORDER BY partition FOR SHARE",
    )
    .bind(&logical)
    .bind(base)
    .execute(&mut *tx)
    .await
    .map_err(backend)?;
    // A new statement, so a new snapshot: it sees what a trim waited for above committed.
    let rows: Vec<(i32, i64, i64)> = sqlx::query_as(concat!(
        "SELECT l.partition, ",
        stream_start!("l.end_offset"),
        ", h.next_offset \
         FROM walle.log_legacy l \
         JOIN walle.log_starts s ON s.partition = l.partition \
         JOIN walle.log_starts n ON n.partition = $2 + l.partition \
         JOIN walle.log_heads h ON h.partition = n.partition \
         WHERE l.partition = ANY($1)"
    ))
    .bind(&logical)
    .bind(base)
    .fetch_all(&mut *tx)
    .await
    .map_err(backend)?;
    Ok(rows
        .into_iter()
        .map(|(partition, start, end)| (partition as u32, (offset(start), offset(end))))
        .collect())
}

fn backend(e: impl std::error::Error + Send + Sync + 'static) -> ReplayError {
    ReplayError::Backend(Box::new(e))
}

fn corrupt(what: &str, value: &str) -> ReplayError {
    ReplayError::Backend(format!("unknown {what} {value:?}").into())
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

fn replay_row(row: &PgRow) -> Result<Replay, ReplayError> {
    // Counts and epochs are written from u64 clamped to i64::MAX, so they are >= 0.
    let count = |name: &str| -> Result<u64, ReplayError> {
        let n: i64 = row.try_get(name).map_err(backend)?;
        Ok(u64::try_from(n).unwrap_or(0))
    };
    let state: String = row.try_get("state").map_err(backend)?;
    let rate: Option<i32> = row.try_get("rate").map_err(backend)?;
    let error: Option<String> = row.try_get("error").map_err(backend)?;
    let error_partition: Option<i32> = row.try_get("error_partition").map_err(backend)?;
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
        selection: row.try_get::<Json<_>, _>("selection").map_err(backend)?.0,
        ranges: row.try_get::<Json<_>, _>("ranges").map_err(backend)?.0,
        tables: row.try_get("tables").map_err(backend)?,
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
        undelivered: row.try_get::<Json<_>, _>("undelivered").map_err(backend)?.0,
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
impl ReplayStore for PgReplays {
    async fn create(
        &self,
        namespace: &SourceId,
        spec: ReplaySpec,
        created_by: Option<&str>,
    ) -> Result<Replay, ReplayError> {
        spec.validate()?;
        let partitions: Vec<u32> = spec.ranges.iter().map(|r| r.partition).collect();
        let mut tx = self.begin().await?;
        let streams = lock_streams(&mut tx, namespace, &partitions).await?;
        let ranges = spec.place(|partition| {
            streams.get(&partition).copied().ok_or_else(|| {
                LogError::Backend(format!("partition {partition} has no log start").into()).into()
            })
        })?;
        let seq: i64 = sqlx::query_scalar("SELECT nextval('walle.replay_ids')")
            .fetch_one(&mut *tx)
            .await
            .map_err(backend)?;
        let row = sqlx::query(concat!(
            "INSERT INTO walle.replays \
                 (seq, id, pipeline, target, namespace, selection, ranges, tables, keys, rate, \
                  state, created_by, created_at, updated_at) \
             VALUES ($11, $12, $1, $2, $3, $4, $5, $6, $7::text::json, $8, 'pending', \
                     $9, $10, $10) \
             RETURNING ",
            columns!()
        ))
        .bind(&spec.pipeline)
        .bind(&spec.target)
        .bind(&namespace.0)
        .bind(Json(&spec.selection))
        .bind(Json(&ranges))
        .bind(&spec.tables)
        .bind(serde_json::to_string(&spec.keys).map_err(backend)?)
        .bind(spec.rate.map(|n| i32::try_from(n).unwrap_or(i32::MAX)))
        .bind(created_by)
        .bind(now())
        .bind(seq)
        .bind(ReplayId::generate(seq.unsigned_abs()).0)
        .fetch_one(&mut *tx)
        .await
        // The database's error can quote the JSON it refused (in its detail and context), and
        // `keys` are row data: keep its message only.
        .map_err(|e| ReplayError::Backend(e.to_string().into()))?;
        let created = replay_row(&row)?;
        // The hold: new rows, as `join` writes them. The id is new, so a row that exists belongs
        // to something else, and the insert fails.
        let (at, from): (Vec<i32>, Vec<i64>) = ranges
            .iter()
            .map(|r| (r.partition as i32, offset_param(r.from)))
            .unzip();
        sqlx::query(
            "INSERT INTO walle.consumer_offsets \
                 (grp, partition, next_offset, epoch, member, namespace) \
             SELECT $1, r.partition, r.at, 0, $4, $5 \
             FROM unnest($2::int[], $3::int8[]) AS r (partition, at)",
        )
        .bind(created.group().0)
        .bind(at)
        .bind(from)
        .bind(HOLD_MEMBER)
        .bind(&namespace.0)
        .execute(&mut *tx)
        .await
        .map_err(backend)?;
        tx.commit().await.map_err(backend)?;
        Ok(created)
    }

    async fn get(&self, id: &ReplayId) -> Result<Option<Replay>, ReplayError> {
        sqlx::query(concat!(
            "SELECT ",
            columns!(),
            " FROM walle.replays WHERE id = $1"
        ))
        .bind(&id.0)
        .fetch_optional(&self.pool)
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
            .bind(states)
            .fetch_all(&self.pool)
            .await
            .map_err(backend)?
            .iter()
            .map(replay_row)
            .collect()
    }

    /// The claims of one pipeline's replays take turns on its start lock, and the count is a
    /// statement of its own after it, so it sees every claim that committed before this one.
    async fn claim_running(
        &self,
        id: &ReplayId,
        epoch: u64,
        max_running: u32,
    ) -> Result<Replay, ReplayError> {
        let epoch_value = epoch_param(epoch)?;
        let mut tx = self.begin().await?;
        // A replay's pipeline never changes.
        sqlx::query(
            "SELECT pg_advisory_xact_lock($1, hashtext(pipeline)) FROM walle.replays WHERE id = $2",
        )
        .bind(REPLAY_START_LOCK_CLASS)
        .bind(&id.0)
        .execute(&mut *tx)
        .await
        .map_err(backend)?;
        let replay = locked(&mut tx, id).await?;
        let running: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM walle.replays \
             WHERE pipeline = $1 AND state = 'running' AND id <> $2",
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
            "UPDATE walle.replays SET state = 'running', epoch = $2, counted = false, waiting = NULL, \
                 updated_at = $3 \
             WHERE id = $1 RETURNING ",
            columns!()
        ))
        .bind(&id.0)
        .bind(epoch_value)
        .bind(now())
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
        let mut tx = self.begin().await?;
        let mut replay = locked(&mut tx, id).await?;
        replay.check_progress(epoch)?;
        replay.set_progress(epoch, counted, last);
        sqlx::query(
            "UPDATE walle.replays \
             SET delivered = $3, filtered = $4, skipped = $5, counted = $7, epoch = $2, \
                 updated_at = $6 \
             WHERE id = $1",
        )
        .bind(&id.0)
        .bind(epoch_value)
        .bind(clamp(replay.counters.delivered))
        .bind(clamp(replay.counters.filtered))
        .bind(clamp(replay.counters.skipped))
        .bind(now())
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
        let mut tx = self.begin().await?;
        locked(&mut tx, id).await?.check_running(epoch)?;
        sqlx::query(
            "UPDATE walle.replays SET waiting = $3, epoch = $2, updated_at = $4 WHERE id = $1",
        )
        .bind(&id.0)
        .bind(epoch_value)
        .bind(waiting.map_err(backend)?)
        .bind(now())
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
        let mut tx = self.begin().await?;
        let mut replay = locked(&mut tx, id).await?;
        replay.add_losses(epoch, report);
        sqlx::query("UPDATE walle.replays SET undelivered = $2, updated_at = $3 WHERE id = $1")
            .bind(&id.0)
            .bind(Json(&replay.undelivered))
            .bind(now())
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

    /// One statement, so one snapshot decides for every table, and it waits for no lock.
    async fn release_ended(&self) -> Result<Vec<String>, ReplayError> {
        sqlx::query_scalar(concat!(
            "WITH ",
            delete_ended!(
                "late",
                "released",
                "walle.consumer_offsets",
                "grp, partition"
            ),
            ", ",
            delete_ended!("floors", "no_floors", "walle.log_floors", "grp, partition"),
            ", ",
            delete_ended!("orphans", "no_orphans", "walle.log_orphans", "grp"),
            " SELECT grp FROM released GROUP BY grp ORDER BY grp COLLATE \"C\""
        ))
        .fetch_all(&self.pool)
        .await
        .map_err(backend)
    }

    async fn clear_ended_leases(&self) -> Result<(), ReplayError> {
        sqlx::query(CLEAR_ENDED_LEASES)
            .execute(&self.pool)
            .await
            .map_err(backend)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use sqlx::AssertSqlSafe;
    use sqlx::postgres::PgPoolOptions;
    use walle_testkit::pg::PgContainer;

    use super::*;

    /// The runners' query uses the index of open replays, also in a plan that does not know its
    /// parameters, which a prepared statement gets after some calls.
    #[tokio::test]
    #[ignore = "needs Docker"]
    async fn open_replays_are_listed_by_their_index() {
        let pg = PgContainer::start().await;
        pg.create_db("open_replays").await;
        // One connection: the settings and the prepared statement are the session's.
        let pool = PgPoolOptions::new()
            .max_connections(1)
            .connect(&pg.url("open_replays"))
            .await
            .unwrap();
        PgReplays::from_pool(pool.clone()).await.unwrap();
        for sql in [
            // What a replay leaves for good, and one that is open.
            "INSERT INTO walle.replays \
                 (seq, id, pipeline, namespace, selection, ranges, state, created_at, updated_at) \
             SELECT n, 'rp-' || n, 'p', 's', '\"offsets\"', '[]', \
                    CASE n WHEN 5000 THEN 'running' ELSE 'completed' END, 0, 0 \
             FROM generate_series(1, 5000) AS n",
            "ANALYZE walle.replays",
            "SET plan_cache_mode = force_generic_plan",
        ] {
            sqlx::query(sql).execute(&pool).await.unwrap();
        }
        let prepare = format!("PREPARE open_replays (text, text[]) AS {LIST_OPEN}");
        sqlx::raw_sql(AssertSqlSafe(prepare))
            .execute(&pool)
            .await
            .unwrap();
        let explain = "EXPLAIN EXECUTE open_replays (NULL, '{pending,running}')";
        let plan: Vec<String> = sqlx::raw_sql(explain)
            .fetch_all(&pool)
            .await
            .unwrap()
            .iter()
            .map(|row| row.get::<String, _>(0))
            .collect();
        let plan = plan.join("\n");
        assert!(plan.contains("replays_open"), "{plan}");
    }
}
