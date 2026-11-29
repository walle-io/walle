//! `ParkingStore` on Postgres, in schema `walle` of walle's system DB (tables `walle.parked` and
//! `walle.discarded`, migrations `0003_parking.sql`, `0004_parked_dead_since.sql` and
//! `0012_parked_error_kind.sql`).
//!
//! Every write is a single statement, so each call is atomic without an explicit transaction:
//! `park` inserts its whole batch with one `INSERT … SELECT FROM unnest(…)`, and every deleting
//! call (`purge_oldest`, `expire_dead`, `remove`) deletes and writes the tombstones in one
//! statement through a data-modifying CTE.
//!
//! Times are `bigint` unix microseconds from the caller; no statement uses the database clock.
//! Rows written by one statement get ascending ids (`parked`) or sequence numbers (`discarded`)
//! in input order, which is what `list`, `purge_oldest` and `tombstones` order by.
//!
//! **Concurrency.** `purge_oldest` and `expire_dead` of one pipeline are serialised by a
//! transaction-scoped advisory lock (`hashtext('walle.parking:' || pipeline)`) taken before the
//! deleting statement, so each sees what the previous one committed and a purge never deletes
//! more than it needs to fit the limits at the time it runs. Hash collisions between pipelines only
//! serialise unrelated purges. Limits are still approximate across concurrent parkers (see
//! [`ParkingStore::purge_oldest`]).

use std::collections::HashSet;

use async_trait::async_trait;
use bytes::Bytes;
use sqlx::postgres::{PgPool, PgPoolOptions, PgRow};
use sqlx::{Connection, Row};
use walle_core::log::Offset;
use walle_core::parking::{
    Blocking, ErrorInfo, ErrorKind, NewParked, ParkError, Parked, ParkedFilter, ParkedId,
    ParkedStats, ParkedStatus, ParkedUsage, ParkingStore, PendingRedelivery, Tombstone,
    change_bytes,
};

use crate::postgres::migrate;

/// The `parked` columns `parked_row` decodes. A macro so queries stay `&'static str` (sqlx
/// requires static SQL).
macro_rules! columns {
    () => {
        "id, pipeline, partition, log_offset, group_key, change, status, attempts, \
         next_attempt_at, last_error, error_kind, error_status, created_at, dead_since, bytes"
    };
}

/// One statement that deletes the `parked` rows matching `condition` and tombstones each, in
/// ascending id order, with reason `$1` at `$2`; it returns the number deleted. `condition` binds
/// from `$3` on.
///
/// `condition` is the DELETE's own WHERE clause, so under READ COMMITTED a row changed by a
/// transaction that commits while the DELETE waits on its lock is re-tested against it
/// (EvalPlanQual); a predicate inside a subquery would not be.
macro_rules! delete_with_tombstones {
    ($condition:literal $(,)?) => {
        concat!(
            "WITH victims AS ( \
                 DELETE FROM walle.parked WHERE ",
            $condition,
            " \
                 RETURNING id, pipeline, partition, log_offset, group_key \
             ), written AS ( \
                 INSERT INTO walle.discarded \
                     (pipeline, partition, log_offset, group_key, reason, at) \
                 SELECT pipeline, partition, log_offset, group_key, $1, $2 \
                 FROM victims ORDER BY id \
                 RETURNING 1 \
             ) \
             SELECT count(*) FROM written"
        )
    };
}

/// Postgres-backed `ParkingStore`. Safe to share between a pipeline's partition tasks: purges and
/// expiries of one pipeline are serialised (see the module docs); usage limits are approximate
/// across concurrent parkers, but a purge never over-deletes.
pub struct PgParking {
    pool: PgPool,
}

impl PgParking {
    /// Connect to the system DB at `url` and apply walle's migrations (schema `walle`).
    pub async fn connect(url: &str) -> Result<PgParking, ParkError> {
        let pool = PgPoolOptions::new().connect(url).await.map_err(backend)?;
        PgParking::from_pool(pool).await
    }

    /// Use an existing pool (e.g. [`PgLog::read_pool`](crate::PgLog::read_pool)) and apply walle's
    /// migrations if they are not applied yet. The pool's connections are left unchanged.
    pub async fn from_pool(pool: PgPool) -> Result<PgParking, ParkError> {
        // Migrating changes the connection's search_path, so it must not go back to the pool.
        let mut conn = pool.acquire().await.map_err(backend)?.detach();
        migrate(&mut conn, None).await.map_err(backend)?;
        conn.close().await.map_err(backend)?;
        Ok(PgParking { pool })
    }
}

fn backend(e: impl std::error::Error + Send + Sync + 'static) -> ParkError {
    ParkError::Backend(Box::new(e))
}

fn offset_param(offset: Offset) -> Result<i64, ParkError> {
    i64::try_from(offset.0)
        .map_err(|_| ParkError::Backend(format!("log offset {} exceeds i64", offset.0).into()))
}

fn epoch_param(epoch: u64) -> Result<i64, ParkError> {
    i64::try_from(epoch)
        .map_err(|_| ParkError::Backend(format!("lease epoch {epoch} exceeds i64").into()))
}

/// Counts and limits beyond `i64::MAX` are beyond anything stored; clamping keeps them correct.
fn clamp(n: impl TryInto<i64>) -> i64 {
    n.try_into().unwrap_or(i64::MAX)
}

fn status_text(status: ParkedStatus) -> &'static str {
    match status {
        ParkedStatus::Retrying => "retrying",
        ParkedStatus::Dead => "dead",
    }
}

fn status(text: &str) -> Result<ParkedStatus, ParkError> {
    match text {
        "retrying" => Ok(ParkedStatus::Retrying),
        "dead" => Ok(ParkedStatus::Dead),
        other => Err(ParkError::Backend(
            format!("unknown parked status {other:?}").into(),
        )),
    }
}

/// The stored `error_kind`: `NULL` for [`ErrorKind::Unknown`].
fn kind_text(kind: ErrorKind) -> Option<&'static str> {
    match kind {
        ErrorKind::Unknown => None,
        kind => Some(kind.as_str()),
    }
}

/// `error_kind` and `error_status` as stored. A status beyond `smallint` (no protocol status
/// walle knows of) is not stored.
fn error_params(info: ErrorInfo) -> (Option<&'static str>, Option<i16>) {
    (
        kind_text(info.kind),
        info.status.and_then(|s| i16::try_from(s).ok()),
    )
}

fn error_info(row: &PgRow) -> Result<ErrorInfo, ParkError> {
    let kind: Option<String> = row.try_get("error_kind").map_err(backend)?;
    let kind = match kind.as_deref() {
        None => ErrorKind::Unknown,
        Some("retryable") => ErrorKind::Retryable,
        Some("fatal") => ErrorKind::Fatal,
        Some("transform") => ErrorKind::Transform,
        Some(other) => {
            return Err(ParkError::Backend(
                format!("unknown parked error kind {other:?}").into(),
            ));
        }
    };
    let status: Option<i16> = row.try_get("error_status").map_err(backend)?;
    Ok(ErrorInfo {
        kind,
        // Only non-negative statuses are written.
        status: status.map(|s| s as u16),
    })
}

fn parked_row(row: &PgRow) -> Result<Parked, ParkError> {
    let change: Vec<u8> = row.try_get("change").map_err(backend)?;
    let group_key: Vec<u8> = row.try_get("group_key").map_err(backend)?;
    let status_text: String = row.try_get("status").map_err(backend)?;
    // Inserts store only u32 partitions/attempts and u64 offsets, so these casts are lossless.
    Ok(Parked {
        id: row.try_get("id").map_err(backend)?,
        pipeline: row.try_get("pipeline").map_err(backend)?,
        partition: row.try_get::<i32, _>("partition").map_err(backend)? as u32,
        log_offset: Offset(row.try_get::<i64, _>("log_offset").map_err(backend)? as u64),
        group_key: Bytes::from(group_key),
        change: serde_json::from_slice(&change).map_err(backend)?,
        status: status(&status_text)?,
        attempts: row.try_get::<i32, _>("attempts").map_err(backend)? as u32,
        next_attempt_at: row.try_get("next_attempt_at").map_err(backend)?,
        last_error: row.try_get("last_error").map_err(backend)?,
        error_info: error_info(row)?,
        created_at: row.try_get("created_at").map_err(backend)?,
        dead_since: row.try_get("dead_since").map_err(backend)?,
        bytes: row.try_get::<i32, _>("bytes").map_err(backend)? as u64,
    })
}

fn tombstone_row(row: &PgRow) -> Result<Tombstone, ParkError> {
    let group_key: Vec<u8> = row.try_get("group_key").map_err(backend)?;
    Ok(Tombstone {
        pipeline: row.try_get("pipeline").map_err(backend)?,
        partition: row.try_get::<i32, _>("partition").map_err(backend)? as u32,
        log_offset: Offset(row.try_get::<i64, _>("log_offset").map_err(backend)? as u64),
        group_key: Bytes::from(group_key),
        reason: row.try_get("reason").map_err(backend)?,
        at: row.try_get("at").map_err(backend)?,
    })
}

impl PgParking {
    /// Run a `delete_with_tombstones!` query in a transaction that first takes the pipeline's
    /// purge lock, so concurrent `purge_oldest`/`expire_dead` calls of one pipeline (e.g. from
    /// several partition tasks) run one after another, each on what the previous one left.
    async fn serialised_delete<'q>(
        &self,
        pipeline: &str,
        query: sqlx::query::QueryScalar<'q, sqlx::Postgres, i64, sqlx::postgres::PgArguments>,
    ) -> Result<u64, ParkError> {
        let mut tx = self.pool.begin().await.map_err(backend)?;
        sqlx::query("SELECT pg_advisory_xact_lock(hashtext('walle.parking:' || $1))")
            .bind(pipeline)
            .execute(&mut *tx)
            .await
            .map_err(backend)?;
        let deleted = query.fetch_one(&mut *tx).await.map_err(backend)?;
        tx.commit().await.map_err(backend)?;
        Ok(deleted as u64)
    }
}

#[async_trait]
impl ParkingStore for PgParking {
    async fn park(
        &self,
        pipeline: &str,
        entries: Vec<NewParked>,
        now: i64,
    ) -> Result<(), ParkError> {
        // Within the batch the first of each (partition, offset) wins; against stored entries,
        // ON CONFLICT keeps the stored one.
        let mut seen = HashSet::new();
        let entries: Vec<NewParked> = entries
            .into_iter()
            .filter(|e| seen.insert((e.partition, e.log_offset)))
            .collect();
        if entries.is_empty() {
            return Ok(());
        }

        let n = entries.len();
        let mut partitions = Vec::with_capacity(n);
        let mut offsets = Vec::with_capacity(n);
        let mut keys = Vec::with_capacity(n);
        let mut changes = Vec::with_capacity(n);
        let mut statuses = Vec::with_capacity(n);
        let mut attempts = Vec::with_capacity(n);
        let mut next_attempts = Vec::with_capacity(n);
        let mut errors = Vec::with_capacity(n);
        let mut kinds = Vec::with_capacity(n);
        let mut error_statuses = Vec::with_capacity(n);
        let mut sizes = Vec::with_capacity(n);
        for e in entries {
            // Partitions and attempts are bound as bigint: values that do not fit the int
            // columns fail the whole statement rather than being truncated.
            partitions.push(i64::from(e.partition));
            offsets.push(offset_param(e.log_offset)?);
            keys.push(e.group_key.to_vec());
            sizes.push(clamp(change_bytes(&e.change)));
            changes.push(serde_json::to_vec(&e.change).map_err(backend)?);
            statuses.push(status_text(e.status));
            attempts.push(i64::from(e.attempts));
            next_attempts.push(e.next_attempt_at);
            errors.push(e.last_error);
            let (kind, status) = error_params(e.error_info);
            kinds.push(kind);
            error_statuses.push(status);
        }

        sqlx::query(
            "INSERT INTO walle.parked (pipeline, partition, log_offset, group_key, change, status, \
                                       attempts, next_attempt_at, last_error, error_kind, \
                                       error_status, created_at, dead_since, bytes) \
             SELECT $1, e.partition, e.log_offset, e.group_key, e.change, e.status, e.attempts, \
                    e.next_attempt_at, e.last_error, e.error_kind, e.error_status, $2, \
                    CASE WHEN e.status = 'dead' THEN $2 END, e.bytes \
             FROM unnest($3::bigint[], $4::bigint[], $5::bytea[], $6::bytea[], $7::text[], \
                         $8::bigint[], $9::bigint[], $10::text[], $11::text[], $12::smallint[], \
                         $13::bigint[]) \
                  WITH ORDINALITY AS e(partition, log_offset, group_key, change, status, attempts, \
                                       next_attempt_at, last_error, error_kind, error_status, \
                                       bytes, ord) \
             ORDER BY e.ord \
             ON CONFLICT (pipeline, partition, log_offset) DO NOTHING",
        )
        .bind(pipeline)
        .bind(now)
        .bind(partitions)
        .bind(offsets)
        .bind(keys)
        .bind(changes)
        .bind(statuses)
        .bind(attempts)
        .bind(next_attempts)
        .bind(errors)
        .bind(kinds)
        .bind(error_statuses)
        .bind(sizes)
        .execute(&self.pool)
        .await
        .map_err(backend)?;
        Ok(())
    }

    async fn any_parked(&self, pipeline: &str, partition: u32) -> Result<bool, ParkError> {
        // One index probe on `parked_by_key`'s (pipeline, partition) prefix.
        sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM walle.parked WHERE pipeline = $1 AND partition = $2)",
        )
        .bind(pipeline)
        .bind(i64::from(partition))
        .fetch_one(&self.pool)
        .await
        .map_err(backend)
    }

    async fn blocked_keys(
        &self,
        pipeline: &str,
        partition: u32,
        keys: &[Bytes],
        blocking: Blocking,
    ) -> Result<Vec<Bytes>, ParkError> {
        if keys.is_empty() {
            return Ok(Vec::new());
        }
        // A key has a head iff it has any entry the head could be.
        let keys: Vec<Vec<u8>> = keys.iter().map(|k| k.to_vec()).collect();
        let rows: Vec<Vec<u8>> = sqlx::query_scalar(
            "SELECT k.key FROM unnest($3::bytea[]) WITH ORDINALITY AS k(key, ord) \
             WHERE EXISTS ( \
                 SELECT 1 FROM walle.parked p \
                 WHERE p.pipeline = $1 AND p.partition = $2 AND p.group_key = k.key \
                   AND ($4 OR p.status = 'retrying') \
             ) \
             ORDER BY k.ord",
        )
        .bind(pipeline)
        .bind(i64::from(partition))
        .bind(keys)
        .bind(blocking == Blocking::DeadBlocks)
        .fetch_all(&self.pool)
        .await
        .map_err(backend)?;
        Ok(rows.into_iter().map(Bytes::from).collect())
    }

    #[allow(clippy::too_many_arguments)]
    async fn due(
        &self,
        pipeline: &str,
        partition: u32,
        now: i64,
        blocking: Blocking,
        max_keys: usize,
        run_len: usize,
        max_total: usize,
    ) -> Result<Vec<Vec<Parked>>, ParkError> {
        if max_keys == 0 || run_len == 0 || max_total == 0 {
            return Ok(Vec::new());
        }
        // Every returned run is non-empty and no run exceeds the budget, so neither more than
        // `max_total` keys nor runs longer than `max_total` can be part of the result.
        let max_keys = max_keys.min(max_total);
        let run_len = run_len.min(max_total);
        // A skip scan on `parked_by_key`: `keys` walks the partition's distinct group keys one
        // index probe each, `heads` probes each key's lowest-offset entry that counts under
        // `blocking`, and only for the first `max_keys` due heads is the run read: the key's
        // first `run_len` counting entries, cut before the first one that is dead or not due.
        // The final `LIMIT $7` is the `max_total` budget: rows come out ordered by (head offset,
        // offset), so it is the greedy cut and nothing beyond it is sent or decoded.
        // No step reads every parked row of the partition.
        const SQL: &str = concat!(
            "WITH RECURSIVE keys(k) AS ( \
                 (SELECT group_key FROM walle.parked \
                  WHERE pipeline = $1 AND partition = $2 ORDER BY group_key LIMIT 1) \
                 UNION ALL \
                 SELECT (SELECT p.group_key FROM walle.parked p \
                         WHERE p.pipeline = $1 AND p.partition = $2 AND p.group_key > keys.k \
                         ORDER BY p.group_key LIMIT 1) \
                 FROM keys WHERE keys.k IS NOT NULL \
             ), heads AS ( \
                 SELECT h.group_key, h.log_offset FROM keys CROSS JOIN LATERAL ( \
                     SELECT p.group_key, p.log_offset, p.status, p.next_attempt_at \
                     FROM walle.parked p \
                     WHERE p.pipeline = $1 AND p.partition = $2 AND p.group_key = keys.k \
                       AND ($4 OR p.status = 'retrying') \
                     ORDER BY p.log_offset LIMIT 1 \
                 ) AS h \
                 WHERE keys.k IS NOT NULL AND h.status = 'retrying' \
                   AND (h.next_attempt_at IS NULL OR h.next_attempt_at <= $3) \
                 ORDER BY h.log_offset LIMIT $5 \
             ) \
             SELECT run.* FROM heads CROSS JOIN LATERAL ( \
                 SELECT * FROM ( \
                     SELECT c.*, bool_or(NOT c.due) OVER ( \
                                     ORDER BY c.log_offset \
                                     ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW \
                                 ) AS stopped \
                     FROM ( \
                         SELECT ",
            columns!(),
            ", status = 'retrying' \
                                AND (next_attempt_at IS NULL OR next_attempt_at <= $3) AS due \
                         FROM walle.parked p \
                         WHERE p.pipeline = $1 AND p.partition = $2 \
                           AND p.group_key = heads.group_key AND ($4 OR p.status = 'retrying') \
                         ORDER BY p.log_offset LIMIT $6 \
                     ) AS c \
                 ) AS r \
                 WHERE NOT r.stopped \
             ) AS run \
             ORDER BY heads.log_offset, run.log_offset LIMIT $7"
        );
        let rows = sqlx::query(SQL)
            .bind(pipeline)
            .bind(i64::from(partition))
            .bind(now)
            .bind(blocking == Blocking::DeadBlocks)
            .bind(clamp(max_keys))
            .bind(clamp(run_len))
            .bind(clamp(max_total))
            .fetch_all(&self.pool)
            .await
            .map_err(backend)?;
        // Rows come grouped by key (ordered by head offset, then offset within the key).
        let mut runs: Vec<Vec<Parked>> = Vec::new();
        for row in &rows {
            let entry = parked_row(row)?;
            match runs.last_mut() {
                Some(run) if run[0].group_key == entry.group_key => run.push(entry),
                _ => runs.push(vec![entry]),
            }
        }
        Ok(runs)
    }

    async fn delivered(&self, id: ParkedId) -> Result<(), ParkError> {
        let done = sqlx::query("DELETE FROM walle.parked WHERE id = $1")
            .bind(id)
            .execute(&self.pool)
            .await
            .map_err(backend)?;
        if done.rows_affected() == 0 {
            return Err(ParkError::NotFound(id));
        }
        Ok(())
    }

    async fn failed(
        &self,
        id: ParkedId,
        status: ParkedStatus,
        attempts: u32,
        next_attempt_at: Option<i64>,
        error: String,
        info: ErrorInfo,
        now: i64,
    ) -> Result<(), ParkError> {
        let (kind, error_status) = error_params(info);
        // The right-hand sides see the row as it was, so an entry already dead keeps its
        // `dead_since`.
        let done = sqlx::query(
            "UPDATE walle.parked \
             SET status = $2, attempts = $3, next_attempt_at = $4, last_error = $5, \
                 error_kind = $7, error_status = $8, \
                 dead_since = CASE WHEN $2 = 'retrying' THEN NULL \
                                   WHEN status = 'dead' THEN dead_since \
                                   ELSE $6 END \
             WHERE id = $1",
        )
        .bind(id)
        .bind(status_text(status))
        .bind(i64::from(attempts))
        .bind(next_attempt_at)
        .bind(error)
        .bind(now)
        .bind(kind)
        .bind(error_status)
        .execute(&self.pool)
        .await
        .map_err(backend)?;
        if done.rows_affected() == 0 {
            return Err(ParkError::NotFound(id));
        }
        Ok(())
    }

    async fn usage(&self, pipeline: &str) -> Result<ParkedUsage, ParkError> {
        let (messages, bytes): (i64, i64) = sqlx::query_as(
            "SELECT count(*), coalesce(sum(bytes), 0)::bigint FROM walle.parked \
             WHERE pipeline = $1",
        )
        .bind(pipeline)
        .fetch_one(&self.pool)
        .await
        .map_err(backend)?;
        Ok(ParkedUsage {
            messages: messages as u64,
            bytes: bytes as u64,
        })
    }

    async fn stats(&self, pipeline: &str) -> Result<ParkedStats, ParkError> {
        let rows: Vec<(String, i64, i64)> = sqlx::query_as(
            "SELECT status, count(*), coalesce(sum(bytes), 0)::bigint FROM walle.parked \
             WHERE pipeline = $1 GROUP BY status",
        )
        .bind(pipeline)
        .fetch_all(&self.pool)
        .await
        .map_err(backend)?;
        let mut stats = ParkedStats::default();
        for (status, messages, bytes) in rows {
            let usage = ParkedUsage {
                messages: messages as u64,
                bytes: bytes as u64,
            };
            match status.as_str() {
                "retrying" => stats.retrying = usage,
                "dead" => stats.dead = usage,
                other => {
                    return Err(ParkError::Backend(
                        format!("unknown parked status {other:?}").into(),
                    ));
                }
            }
        }
        Ok(stats)
    }

    async fn purge_oldest(
        &self,
        pipeline: &str,
        max_messages: u64,
        max_bytes: u64,
        reason: &str,
        now: i64,
    ) -> Result<u64, ParkError> {
        // Walking ids upwards, an entry goes iff the entries from it onwards (itself included)
        // still exceed a limit; those suffix totals only shrink, so the victims are a prefix.
        // The selection is a subquery, so it is not re-tested if a row changes while the DELETE
        // waits on it. That is fine: purging targets any status and the window reads only `id`,
        // `pipeline` and `bytes`, which never change after `park`; concurrent purges and expiries
        // are serialised by the pipeline lock.
        const SQL: &str = delete_with_tombstones!(
            "id IN (SELECT id FROM ( \
                 SELECT id, count(*) OVER newest_first AS messages, \
                        sum(bytes) OVER newest_first AS bytes \
                 FROM walle.parked WHERE pipeline = $3 \
                 WINDOW newest_first AS \
                     (ORDER BY id DESC ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) \
             ) AS suffix \
             WHERE messages > $4 OR bytes > $5)",
        );
        let query = sqlx::query_scalar::<_, i64>(SQL)
            .bind(reason)
            .bind(now)
            .bind(pipeline)
            .bind(clamp(max_messages))
            .bind(clamp(max_bytes));
        self.serialised_delete(pipeline, query).await
    }

    async fn expire_dead(&self, pipeline: &str, before: i64, now: i64) -> Result<u64, ParkError> {
        const SQL: &str =
            delete_with_tombstones!("pipeline = $3 AND status = 'dead' AND dead_since < $4");
        let query = sqlx::query_scalar::<_, i64>(SQL)
            .bind("expired")
            .bind(now)
            .bind(pipeline)
            .bind(before);
        self.serialised_delete(pipeline, query).await
    }

    async fn list(&self, pipeline: &str, filter: ParkedFilter) -> Result<Vec<Parked>, ParkError> {
        const SQL: &str = concat!(
            "SELECT ",
            columns!(),
            " FROM walle.parked \
             WHERE pipeline = $1 \
               AND ($2::text IS NULL OR status = $2) \
               AND ($3::bigint IS NULL OR partition = $3) \
               AND ($5::bigint IS NULL OR id > $5) \
             ORDER BY id \
             LIMIT $4"
        );
        let rows = sqlx::query(SQL)
            .bind(pipeline)
            .bind(filter.status.map(status_text))
            .bind(filter.partition.map(i64::from))
            .bind(clamp(filter.limit))
            .bind(filter.after)
            .fetch_all(&self.pool)
            .await
            .map_err(backend)?;
        rows.iter().map(parked_row).collect()
    }

    async fn get(&self, pipeline: &str, id: ParkedId) -> Result<Option<Parked>, ParkError> {
        const SQL: &str = concat!(
            "SELECT ",
            columns!(),
            " FROM walle.parked WHERE id = $1 AND pipeline = $2"
        );
        let row = sqlx::query(SQL)
            .bind(id)
            .bind(pipeline)
            .fetch_optional(&self.pool)
            .await
            .map_err(backend)?;
        row.as_ref().map(parked_row).transpose()
    }

    async fn retry_now(
        &self,
        pipeline: &str,
        ids: Option<&[ParkedId]>,
        now: i64,
    ) -> Result<u64, ParkError> {
        // `$3` is NULL for "every dead entry".
        let done = sqlx::query(
            "UPDATE walle.parked \
             SET status = 'retrying', attempts = 0, next_attempt_at = $2, dead_since = NULL \
             WHERE pipeline = $1 \
               AND CASE WHEN $3::bigint[] IS NULL THEN status = 'dead' ELSE id = ANY($3) END",
        )
        .bind(pipeline)
        .bind(now)
        .bind(ids)
        .execute(&self.pool)
        .await
        .map_err(backend)?;
        Ok(done.rows_affected())
    }

    async fn remove(
        &self,
        pipeline: &str,
        ids: &[ParkedId],
        reason: &str,
        now: i64,
    ) -> Result<u64, ParkError> {
        const SQL: &str = delete_with_tombstones!("pipeline = $3 AND id = ANY($4)");
        let query = sqlx::query_scalar::<_, i64>(SQL)
            .bind(reason)
            .bind(now)
            .bind(pipeline)
            .bind(ids);
        let deleted: i64 = query.fetch_one(&self.pool).await.map_err(backend)?;
        Ok(deleted as u64)
    }

    async fn remove_where(
        &self,
        pipeline: &str,
        status: Option<ParkedStatus>,
        reason: &str,
        now: i64,
    ) -> Result<u64, ParkError> {
        const SQL: &str =
            delete_with_tombstones!("pipeline = $3 AND ($4::text IS NULL OR status = $4)");
        let query = sqlx::query_scalar::<_, i64>(SQL)
            .bind(reason)
            .bind(now)
            .bind(pipeline)
            .bind(status.map(status_text));
        let deleted: i64 = query.fetch_one(&self.pool).await.map_err(backend)?;
        Ok(deleted as u64)
    }

    async fn tombstone(&self, entries: Vec<Tombstone>) -> Result<(), ParkError> {
        if entries.is_empty() {
            return Ok(());
        }
        let n = entries.len();
        let mut pipelines = Vec::with_capacity(n);
        let mut partitions = Vec::with_capacity(n);
        let mut offsets = Vec::with_capacity(n);
        let mut keys = Vec::with_capacity(n);
        let mut reasons = Vec::with_capacity(n);
        let mut ats = Vec::with_capacity(n);
        for t in entries {
            pipelines.push(t.pipeline);
            partitions.push(i64::from(t.partition));
            offsets.push(offset_param(t.log_offset)?);
            keys.push(t.group_key.to_vec());
            reasons.push(t.reason);
            ats.push(t.at);
        }
        sqlx::query(
            "INSERT INTO walle.discarded (pipeline, partition, log_offset, group_key, reason, at) \
             SELECT t.pipeline, t.partition, t.log_offset, t.group_key, t.reason, t.at \
             FROM unnest($1::text[], $2::bigint[], $3::bigint[], $4::bytea[], $5::text[], \
                         $6::bigint[]) \
                  WITH ORDINALITY AS t(pipeline, partition, log_offset, group_key, reason, at, ord) \
             ORDER BY t.ord",
        )
        .bind(pipelines)
        .bind(partitions)
        .bind(offsets)
        .bind(keys)
        .bind(reasons)
        .bind(ats)
        .execute(&self.pool)
        .await
        .map_err(backend)?;
        Ok(())
    }

    async fn tombstones(&self, pipeline: &str, limit: usize) -> Result<Vec<Tombstone>, ParkError> {
        let rows = sqlx::query(
            "SELECT pipeline, partition, log_offset, group_key, reason, at FROM walle.discarded \
             WHERE pipeline = $1 \
             ORDER BY seq DESC \
             LIMIT $2",
        )
        .bind(pipeline)
        .bind(clamp(limit))
        .fetch_all(&self.pool)
        .await
        .map_err(backend)?;
        rows.iter().map(tombstone_row).collect()
    }

    async fn begin_redelivery(
        &self,
        pipeline: &str,
        partition: u32,
        seq: u64,
        epoch: u64,
        ids: &[ParkedId],
    ) -> Result<(), ParkError> {
        let seq = offset_param(Offset(seq))?;
        let epoch = epoch_param(epoch)?;
        // One statement. On conflict the existing row is locked by DO UPDATE (a no-op write) and
        // returned, so a concurrent begin that commits meanwhile is reported reliably;
        // `xmax = 0` tells a fresh insert from a conflict.
        let (stored, inserted): (i64, bool) = sqlx::query_as(
            "INSERT INTO walle.parked_redelivery (pipeline, partition, seq, epoch, ids) \
             VALUES ($1, $2, $3, $4, $5) \
             ON CONFLICT (pipeline, partition) \
             DO UPDATE SET seq = walle.parked_redelivery.seq \
             RETURNING seq, (xmax = 0) AS inserted",
        )
        .bind(pipeline)
        .bind(i64::from(partition))
        .bind(seq)
        .bind(epoch)
        .bind(ids)
        .fetch_one(&self.pool)
        .await
        .map_err(backend)?;
        let existing = (!inserted).then_some(stored);
        match existing {
            None => Ok(()),
            Some(seq) => Err(ParkError::RedeliveryPending {
                pipeline: pipeline.into(),
                partition,
                seq: seq as u64,
            }),
        }
    }

    async fn pending_redelivery(
        &self,
        pipeline: &str,
        partition: u32,
    ) -> Result<Option<PendingRedelivery>, ParkError> {
        let row: Option<(i64, i64, Vec<i64>)> = sqlx::query_as(
            "SELECT seq, epoch, ids FROM walle.parked_redelivery \
             WHERE pipeline = $1 AND partition = $2",
        )
        .bind(pipeline)
        .bind(i64::from(partition))
        .fetch_optional(&self.pool)
        .await
        .map_err(backend)?;
        Ok(row.map(|(seq, epoch, ids)| PendingRedelivery {
            partition,
            seq: seq as u64,
            epoch: epoch as u64,
            ids,
        }))
    }

    async fn finish_redelivery(
        &self,
        pipeline: &str,
        partition: u32,
        seq: u64,
        epoch: u64,
    ) -> Result<u64, ParkError> {
        let seq = offset_param(Offset(seq))?;
        let epoch = epoch_param(epoch)?;
        // The deletes are in the DELETE's own WHERE, so an id an operator removes concurrently
        // is simply not counted (see `delete_with_tombstones!`).
        let deleted: i64 = sqlx::query_scalar(
            "WITH rec AS ( \
                 DELETE FROM walle.parked_redelivery \
                 WHERE pipeline = $1 AND partition = $2 AND seq = $3 AND epoch = $4 \
                 RETURNING ids \
             ), gone AS ( \
                 DELETE FROM walle.parked \
                 WHERE pipeline = $1 AND partition = $2 \
                   AND id = ANY (SELECT unnest(ids) FROM rec) \
                 RETURNING 1 \
             ) \
             SELECT count(*) FROM gone",
        )
        .bind(pipeline)
        .bind(i64::from(partition))
        .bind(seq)
        .bind(epoch)
        .fetch_one(&self.pool)
        .await
        .map_err(backend)?;
        Ok(deleted as u64)
    }

    async fn abandon_redelivery(
        &self,
        pipeline: &str,
        partition: u32,
        seq: u64,
        epoch: u64,
    ) -> Result<(), ParkError> {
        let seq = offset_param(Offset(seq))?;
        let epoch = epoch_param(epoch)?;
        sqlx::query(
            "DELETE FROM walle.parked_redelivery \
             WHERE pipeline = $1 AND partition = $2 AND seq = $3 AND epoch = $4",
        )
        .bind(pipeline)
        .bind(i64::from(partition))
        .bind(seq)
        .bind(epoch)
        .execute(&self.pool)
        .await
        .map_err(backend)?;
        Ok(())
    }
}
