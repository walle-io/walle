//! `ParkingStore` on SQLite (tables `parked`, `discarded` and `parked_redelivery`, migration
//! `0005_parking_backfills.sql`, index `parked_by_key_status` from `0006_parked_heads.sql`),
//! ported from `PgParking`.
//!
//! Every write is one `BEGIN IMMEDIATE` transaction on the single writer, so each call is atomic
//! (a batch or a delete with its tombstones commits whole or not at all) and calls are serialized,
//! in this process by the one writer connection and against another process on the file by
//! SQLite's write lock. Postgres's single statements (`unnest` batches, data-modifying CTEs)
//! become a few static statements in that transaction: a deleting call first writes the
//! tombstones of the rows it selects, in ascending id order, then deletes the same rows. Reads that
//! take several statements (`blocked_keys`, `due`) run in one read transaction on the reader pool,
//! so they see one snapshot.
//!
//! **Owner fencing.** An owner-fenced write given a fence first reads the fence's
//! `consumer_offsets` row (Task 2's log tables) inside its transaction; a stored epoch above the
//! fence's is `Fenced` and the transaction is rolled back, so nothing is written. `BEGIN
//! IMMEDIATE` holds the write lock from the start, so no claim, join or commit can record a newer
//! epoch between the check and the write's commit: they are writes too, and wait. A missing row is
//! not fenced. Without a fence (operators) the check is skipped.
//!
//! **Concurrency.** `purge_oldest` and `expire_dead` need no pipeline lock: each runs whole in one
//! write transaction, so each sees what the previous one committed and a purge never deletes more
//! than it needs to fit the limits when it runs.
//!
//! Times are unix microseconds from the caller; no statement reads a clock. Ids (`parked`) and
//! sequence numbers (`discarded`) are AUTOINCREMENT and assigned in input order, which is what
//! `list`, `purge_oldest` and `tombstones` order by.

use std::collections::HashSet;

use async_trait::async_trait;
use bytes::Bytes;
use sqlx::sqlite::SqliteRow;
use sqlx::{Row, Sqlite, SqliteConnection, Transaction};
use walle_core::log::Offset;
use walle_core::parking::{
    Blocking, ErrorInfo, ErrorKind, NewParked, OwnerFence, ParkError, Parked, ParkedFilter,
    ParkedId, ParkedStats, ParkedStatus, ParkedUsage, ParkingStore, PendingRedelivery, Tombstone,
    change_bytes,
};

use crate::db::SqliteDb;
use crate::log::BEGIN;

/// The `parked` columns `parked_row` decodes. A macro so queries stay `&'static str`.
macro_rules! columns {
    () => {
        "id, pipeline, partition, log_offset, group_key, change, status, attempts, \
         next_attempt_at, last_error, error_kind, error_status, created_at, dead_since, bytes"
    };
}

/// `due`'s heads: a loose index scan (the port of `PgParking::due`'s skip scan). `keys` walks the
/// partition's distinct group keys, one index seek each on `parked_by_key`; for each key one more
/// seek finds its head, the lowest-offset entry that counts (`$counts` is empty under
/// `DeadBlocks`, or keeps `retrying` entries only under `DeadSkips`, served by
/// `parked_by_key_status` from migration 0006); only due heads are kept, ordered by head offset,
/// at most `?4` of them. No step reads a key's entries beyond its head, so the rows read are one
/// per distinct key (plus the dead entries a `DeadSkips` seek steps over: none, with the status
/// index), never every parked row; the sort is over the heads only. Binds `?1` pipeline, `?2`
/// partition, `?3` now, `?4` max keys.
macro_rules! due_heads {
    ($counts:literal) => {
        concat!(
            "WITH RECURSIVE keys(k) AS ( \
                 SELECT (SELECT group_key FROM parked \
                         WHERE pipeline = ?1 AND partition = ?2 ORDER BY group_key LIMIT 1) \
                 UNION ALL \
                 SELECT (SELECT p.group_key FROM parked p \
                         WHERE p.pipeline = ?1 AND p.partition = ?2 AND p.group_key > keys.k \
                         ORDER BY p.group_key LIMIT 1) \
                 FROM keys WHERE keys.k IS NOT NULL \
             ), heads(id) AS ( \
                 SELECT (SELECT q.id FROM parked q \
                         WHERE q.pipeline = ?1 AND q.partition = ?2 AND q.group_key = keys.k",
            $counts,
            " ORDER BY q.log_offset LIMIT 1) \
                 FROM keys WHERE keys.k IS NOT NULL \
             ) \
             SELECT h.group_key, h.log_offset FROM heads JOIN parked h ON h.id = heads.id \
             WHERE h.status = 'retrying' AND (h.next_attempt_at IS NULL OR h.next_attempt_at <= ?3) \
             ORDER BY h.log_offset LIMIT ?4"
        )
    };
}

/// A head's run: the key's first `?4` entries that count (`$counts` as in [`due_heads!`]), in
/// offset order, by one index range read on `$index` (named, as the planner, without statistics,
/// would otherwise pick `parked_by_key` for `DeadSkips` and step over the key's dead entries).
/// Binds `?1` pipeline, `?2` partition, `?3` group key.
macro_rules! due_run {
    ($index:literal, $counts:literal) => {
        concat!(
            "SELECT ",
            columns!(),
            " FROM parked q INDEXED BY ",
            $index,
            " WHERE q.pipeline = ?1 AND q.partition = ?2 AND q.group_key = ?3",
            $counts,
            " ORDER BY q.log_offset LIMIT ?4"
        )
    };
}

const HEADS_DEAD_BLOCKS: &str = due_heads!("");
const HEADS_DEAD_SKIPS: &str = due_heads!(" AND q.status = 'retrying'");
const RUN_DEAD_BLOCKS: &str = due_run!("parked_by_key", "");
const RUN_DEAD_SKIPS: &str = due_run!("parked_by_key_status", " AND q.status = 'retrying'");

/// The two statements of a delete with tombstones: the first tombstones the `parked` rows matching
/// `condition` in ascending id order, with reason `?1` at `?2`; the second deletes the same rows.
/// `condition` binds from `?3` on; both statements take the same arguments (the delete leaves
/// `?1` and `?2` unused, which SQLite allows for numbered parameters). Run in one write
/// transaction, nothing changes `parked` between them.
macro_rules! delete_with_tombstones {
    ($condition:literal $(,)?) => {
        (
            concat!(
                "INSERT INTO discarded (pipeline, partition, log_offset, group_key, reason, at) \
                 SELECT pipeline, partition, log_offset, group_key, ?1, ?2 FROM parked WHERE ",
                $condition,
                " ORDER BY id"
            ),
            concat!("DELETE FROM parked WHERE ", $condition),
        )
    };
}

/// SQLite-backed `ParkingStore`. Safe to share between a pipeline's partition tasks: every write
/// is serialized on the single writer (module docs).
#[derive(Clone, Debug)]
pub struct SqliteParking {
    db: SqliteDb,
}

impl SqliteParking {
    /// Use an open, migrated system DB.
    pub fn new(db: SqliteDb) -> Self {
        SqliteParking { db }
    }

    /// A write transaction (`BEGIN IMMEDIATE`) that passed `fence`'s check, if any (module docs,
    /// "Owner fencing"). A fenced call returns `Fenced` here, before writing anything.
    async fn write(
        &self,
        fence: Option<&OwnerFence>,
    ) -> Result<Transaction<'static, Sqlite>, ParkError> {
        let mut tx = self.db.writer().begin_with(BEGIN).await.map_err(backend)?;
        if let Some(fence) = fence {
            let current: Option<i64> = sqlx::query_scalar(
                "SELECT epoch FROM consumer_offsets WHERE grp = ?1 AND partition = ?2",
            )
            .bind(&fence.group.0)
            .bind(i64::from(fence.partition))
            .fetch_optional(&mut *tx)
            .await
            .map_err(backend)?;
            check_fence(fence, current)?;
        }
        Ok(tx)
    }

    /// A read transaction on the reader pool: its statements see one snapshot.
    async fn read(&self) -> Result<Transaction<'static, Sqlite>, ParkError> {
        self.db.reader().begin().await.map_err(backend)
    }
}

fn backend(e: impl std::error::Error + Send + Sync + 'static) -> ParkError {
    ParkError::Backend(Box::new(e))
}

/// `Fenced` when the stored epoch `current` is above the fence's; a missing row is not fenced.
fn check_fence(fence: &OwnerFence, current: Option<i64>) -> Result<(), ParkError> {
    // Stored epochs are never negative.
    match current.map(|c| c as u64) {
        Some(current) if current > fence.epoch => Err(ParkError::Fenced {
            group: fence.group.0.clone(),
            partition: fence.partition,
            epoch: fence.epoch,
            current,
        }),
        _ => Ok(()),
    }
}

/// Debug check that `park`/`tombstone` entries belong to the fence's partition.
fn debug_assert_partitions(fence: Option<&OwnerFence>, mut partitions: impl Iterator<Item = u32>) {
    if let Some(fence) = fence {
        debug_assert!(
            partitions.all(|p| p == fence.partition),
            "an owner-fenced write of partition {} holds entries of another partition",
            fence.partition
        );
    }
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

/// `error_kind` and `error_status` as stored. As on Postgres (a `smallint` there), a status
/// beyond `i16` (no protocol status walle knows of) is not stored.
fn error_params(info: ErrorInfo) -> (Option<&'static str>, Option<i64>) {
    (
        kind_text(info.kind),
        info.status
            .and_then(|s| i16::try_from(s).ok())
            .map(i64::from),
    )
}

fn error_info(row: &SqliteRow) -> Result<ErrorInfo, ParkError> {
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
    let status: Option<i64> = row.try_get("error_status").map_err(backend)?;
    Ok(ErrorInfo {
        kind,
        // Only statuses in 0..=i16::MAX are written.
        status: status.map(|s| s as u16),
    })
}

fn parked_row(row: &SqliteRow) -> Result<Parked, ParkError> {
    let change: Vec<u8> = row.try_get("change").map_err(backend)?;
    let group_key: Vec<u8> = row.try_get("group_key").map_err(backend)?;
    let status_text: String = row.try_get("status").map_err(backend)?;
    // Inserts store only u32 partitions/attempts, u64 offsets that fit i64 and non-negative
    // sizes, so these casts are lossless.
    Ok(Parked {
        id: row.try_get("id").map_err(backend)?,
        pipeline: row.try_get("pipeline").map_err(backend)?,
        partition: row.try_get::<i64, _>("partition").map_err(backend)? as u32,
        log_offset: Offset(row.try_get::<i64, _>("log_offset").map_err(backend)? as u64),
        group_key: Bytes::from(group_key),
        change: serde_json::from_slice(&change).map_err(backend)?,
        status: status(&status_text)?,
        attempts: row.try_get::<i64, _>("attempts").map_err(backend)? as u32,
        next_attempt_at: row.try_get("next_attempt_at").map_err(backend)?,
        last_error: row.try_get("last_error").map_err(backend)?,
        error_info: error_info(row)?,
        created_at: row.try_get("created_at").map_err(backend)?,
        dead_since: row.try_get("dead_since").map_err(backend)?,
        bytes: row.try_get::<i64, _>("bytes").map_err(backend)? as u64,
    })
}

fn tombstone_row(row: &SqliteRow) -> Result<Tombstone, ParkError> {
    let group_key: Vec<u8> = row.try_get("group_key").map_err(backend)?;
    Ok(Tombstone {
        pipeline: row.try_get("pipeline").map_err(backend)?,
        partition: row.try_get::<i64, _>("partition").map_err(backend)? as u32,
        log_offset: Offset(row.try_get::<i64, _>("log_offset").map_err(backend)? as u64),
        group_key: Bytes::from(group_key),
        reason: row.try_get("reason").map_err(backend)?,
        at: row.try_get("at").map_err(backend)?,
    })
}

fn is_due(entry: &Parked, now: i64) -> bool {
    entry.status == ParkedStatus::Retrying && entry.next_attempt_at.is_none_or(|at| at <= now)
}

/// Run a [`delete_with_tombstones!`] pair in `tx` with reason `reason` at `now`, then `bind` the
/// condition's own arguments (from `?3`) to each. Returns the number deleted.
async fn delete_tombstoned<'q>(
    tx: &mut SqliteConnection,
    (tombstone, delete): (&'static str, &'static str),
    reason: &'q str,
    now: i64,
    bind: impl Fn(
        sqlx::query::Query<'q, Sqlite, sqlx::sqlite::SqliteArguments>,
    ) -> sqlx::query::Query<'q, Sqlite, sqlx::sqlite::SqliteArguments>,
) -> Result<u64, ParkError> {
    let written = bind(sqlx::query(tombstone).bind(reason).bind(now))
        .execute(&mut *tx)
        .await
        .map_err(backend)?
        .rows_affected();
    let deleted = bind(sqlx::query(delete).bind(reason).bind(now))
        .execute(&mut *tx)
        .await
        .map_err(backend)?
        .rows_affected();
    debug_assert_eq!(written, deleted, "one tombstone per deleted entry");
    Ok(deleted)
}

/// Ids ascending, each once: the order Postgres's single statements tombstone in.
fn sorted_ids(ids: &[ParkedId]) -> Vec<ParkedId> {
    let mut ids = ids.to_vec();
    ids.sort_unstable();
    ids.dedup();
    ids
}

#[async_trait]
impl ParkingStore for SqliteParking {
    async fn park(
        &self,
        pipeline: &str,
        entries: Vec<NewParked>,
        now: i64,
        fence: Option<&OwnerFence>,
    ) -> Result<(), ParkError> {
        debug_assert_partitions(fence, entries.iter().map(|e| e.partition));
        // Within the batch the first of each (partition, offset) wins; against stored entries,
        // ON CONFLICT keeps the stored one.
        let mut seen = HashSet::new();
        let entries: Vec<NewParked> = entries
            .into_iter()
            .filter(|e| seen.insert((e.partition, e.log_offset)))
            .collect();
        // The fence check comes first, even for an empty batch.
        let mut tx = self.write(fence).await?;
        for e in entries {
            // An entry that cannot be stored fails the call; dropping `tx` rolls back the
            // entries already inserted.
            let offset = offset_param(e.log_offset)?;
            let bytes = clamp(change_bytes(&e.change));
            let change = serde_json::to_vec(&e.change).map_err(backend)?;
            let (kind, error_status) = error_params(e.error_info);
            sqlx::query(
                "INSERT INTO parked (pipeline, partition, log_offset, group_key, change, status, \
                                     attempts, next_attempt_at, last_error, error_kind, \
                                     error_status, created_at, dead_since, bytes) \
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, \
                         CASE WHEN ?6 = 'dead' THEN ?12 END, ?13) \
                 ON CONFLICT (pipeline, partition, log_offset) DO NOTHING",
            )
            .bind(pipeline)
            .bind(i64::from(e.partition))
            .bind(offset)
            .bind(e.group_key.as_ref())
            .bind(change)
            .bind(status_text(e.status))
            .bind(i64::from(e.attempts))
            .bind(e.next_attempt_at)
            .bind(e.last_error)
            .bind(kind)
            .bind(error_status)
            .bind(now)
            .bind(bytes)
            .execute(&mut *tx)
            .await
            .map_err(backend)?;
        }
        tx.commit().await.map_err(backend)
    }

    async fn any_parked(&self, pipeline: &str, partition: u32) -> Result<bool, ParkError> {
        // One index probe on `parked_by_key`'s (pipeline, partition) prefix.
        sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM parked WHERE pipeline = ?1 AND partition = ?2)",
        )
        .bind(pipeline)
        .bind(i64::from(partition))
        .fetch_one(self.db.reader())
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
        // A key has a head iff it has any entry the head could be: one index probe per key.
        let mut tx = self.read().await?;
        let mut blocked = Vec::new();
        for key in keys {
            let exists: bool = sqlx::query_scalar(
                "SELECT EXISTS ( \
                     SELECT 1 FROM parked \
                     WHERE pipeline = ?1 AND partition = ?2 AND group_key = ?3 \
                       AND (?4 OR status = 'retrying') \
                 )",
            )
            .bind(pipeline)
            .bind(i64::from(partition))
            .bind(key.as_ref())
            .bind(blocking == Blocking::DeadBlocks)
            .fetch_one(&mut *tx)
            .await
            .map_err(backend)?;
            if exists {
                blocked.push(key.clone());
            }
        }
        tx.commit().await.map_err(backend)?;
        Ok(blocked)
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
        let mut tx = self.read().await?;
        // Each key's head, by the skip scan of `due_heads!`: only due heads count, in head order,
        // `max_keys` of them; heads are picked before the cap.
        let (heads_sql, run_sql) = match blocking {
            Blocking::DeadBlocks => (HEADS_DEAD_BLOCKS, RUN_DEAD_BLOCKS),
            Blocking::DeadSkips => (HEADS_DEAD_SKIPS, RUN_DEAD_SKIPS),
        };
        let heads: Vec<(Vec<u8>, i64)> = sqlx::query_as(heads_sql)
            .bind(pipeline)
            .bind(i64::from(partition))
            .bind(now)
            .bind(clamp(max_keys))
            .fetch_all(&mut *tx)
            .await
            .map_err(backend)?;
        // Each head's run: the key's first counting entries from the head, cut before the first
        // one that is dead or not due, and to what is left of the `max_total` budget, spent in
        // head order. No more than the budget is read or decoded.
        let mut budget = max_total;
        let mut runs = Vec::new();
        for (key, _) in heads {
            if budget == 0 {
                break;
            }
            let rows = sqlx::query(run_sql)
                .bind(pipeline)
                .bind(i64::from(partition))
                .bind(key)
                .bind(clamp(run_len.min(budget)))
                .fetch_all(&mut *tx)
                .await
                .map_err(backend)?;
            let mut run = Vec::with_capacity(rows.len());
            for row in &rows {
                let entry = parked_row(row)?;
                if !is_due(&entry, now) {
                    break;
                }
                run.push(entry);
            }
            // The head is due, so the run is never empty.
            budget -= run.len();
            runs.push(run);
        }
        tx.commit().await.map_err(backend)?;
        Ok(runs)
    }

    async fn delivered(&self, id: ParkedId, fence: Option<&OwnerFence>) -> Result<(), ParkError> {
        let mut tx = self.write(fence).await?;
        let deleted = sqlx::query("DELETE FROM parked WHERE id = ?1")
            .bind(id)
            .execute(&mut *tx)
            .await
            .map_err(backend)?
            .rows_affected();
        if deleted == 0 {
            return Err(ParkError::NotFound(id));
        }
        tx.commit().await.map_err(backend)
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
        fence: Option<&OwnerFence>,
    ) -> Result<(), ParkError> {
        let (kind, error_status) = error_params(info);
        let mut tx = self.write(fence).await?;
        // The right-hand sides see the row as it was, so an entry already dead keeps its
        // `dead_since`.
        let updated = sqlx::query(
            "UPDATE parked \
             SET status = ?2, attempts = ?3, next_attempt_at = ?4, last_error = ?5, \
                 error_kind = ?7, error_status = ?8, \
                 dead_since = CASE WHEN ?2 = 'retrying' THEN NULL \
                                   WHEN status = 'dead' THEN dead_since \
                                   ELSE ?6 END \
             WHERE id = ?1",
        )
        .bind(id)
        .bind(status_text(status))
        .bind(i64::from(attempts))
        .bind(next_attempt_at)
        .bind(error)
        .bind(now)
        .bind(kind)
        .bind(error_status)
        .execute(&mut *tx)
        .await
        .map_err(backend)?
        .rows_affected();
        if updated == 0 {
            return Err(ParkError::NotFound(id));
        }
        tx.commit().await.map_err(backend)
    }

    async fn usage(&self, pipeline: &str) -> Result<ParkedUsage, ParkError> {
        let (messages, bytes): (i64, i64) = sqlx::query_as(
            "SELECT count(*), coalesce(sum(bytes), 0) FROM parked WHERE pipeline = ?1",
        )
        .bind(pipeline)
        .fetch_one(self.db.reader())
        .await
        .map_err(backend)?;
        Ok(ParkedUsage {
            messages: messages as u64,
            bytes: bytes as u64,
        })
    }

    async fn stats(&self, pipeline: &str) -> Result<ParkedStats, ParkError> {
        let rows: Vec<(String, i64, i64)> = sqlx::query_as(
            "SELECT status, count(*), coalesce(sum(bytes), 0) FROM parked \
             WHERE pipeline = ?1 GROUP BY status",
        )
        .bind(pipeline)
        .fetch_all(self.db.reader())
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
        const SQL: (&str, &str) = delete_with_tombstones!(
            "id IN (SELECT id FROM ( \
                 SELECT id, count(*) OVER newest_first AS messages, \
                        sum(bytes) OVER newest_first AS bytes \
                 FROM parked WHERE pipeline = ?3 \
                 WINDOW newest_first AS \
                     (ORDER BY id DESC ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) \
             ) \
             WHERE messages > ?4 OR bytes > ?5)",
        );
        let mut tx = self.write(None).await?;
        let deleted = delete_tombstoned(&mut tx, SQL, reason, now, |q| {
            q.bind(pipeline)
                .bind(clamp(max_messages))
                .bind(clamp(max_bytes))
        })
        .await?;
        tx.commit().await.map_err(backend)?;
        Ok(deleted)
    }

    async fn expire_dead(&self, pipeline: &str, before: i64, now: i64) -> Result<u64, ParkError> {
        const SQL: (&str, &str) =
            delete_with_tombstones!("pipeline = ?3 AND status = 'dead' AND dead_since < ?4");
        let mut tx = self.write(None).await?;
        let deleted = delete_tombstoned(&mut tx, SQL, "expired", now, |q| {
            q.bind(pipeline).bind(before)
        })
        .await?;
        tx.commit().await.map_err(backend)?;
        Ok(deleted)
    }

    async fn list(&self, pipeline: &str, filter: ParkedFilter) -> Result<Vec<Parked>, ParkError> {
        const SQL: &str = concat!(
            "SELECT ",
            columns!(),
            " FROM parked \
             WHERE pipeline = ?1 \
               AND (?2 IS NULL OR status = ?2) \
               AND (?3 IS NULL OR partition = ?3) \
               AND (?5 IS NULL OR id > ?5) \
             ORDER BY id \
             LIMIT ?4"
        );
        let rows = sqlx::query(SQL)
            .bind(pipeline)
            .bind(filter.status.map(status_text))
            .bind(filter.partition.map(i64::from))
            .bind(clamp(filter.limit))
            .bind(filter.after)
            .fetch_all(self.db.reader())
            .await
            .map_err(backend)?;
        rows.iter().map(parked_row).collect()
    }

    async fn get(&self, pipeline: &str, id: ParkedId) -> Result<Option<Parked>, ParkError> {
        const SQL: &str = concat!(
            "SELECT ",
            columns!(),
            " FROM parked WHERE id = ?1 AND pipeline = ?2"
        );
        let row = sqlx::query(SQL)
            .bind(id)
            .bind(pipeline)
            .fetch_optional(self.db.reader())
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
        macro_rules! revive {
            ($which:literal) => {
                concat!(
                    "UPDATE parked \
                     SET status = 'retrying', attempts = 0, next_attempt_at = ?2, \
                         dead_since = NULL \
                     WHERE pipeline = ?1 AND ",
                    $which
                )
            };
        }
        let mut tx = self.write(None).await?;
        let updated = match ids {
            None => sqlx::query(revive!("status = 'dead'"))
                .bind(pipeline)
                .bind(now)
                .execute(&mut *tx)
                .await
                .map_err(backend)?
                .rows_affected(),
            Some(ids) => {
                let mut updated = 0;
                for id in sorted_ids(ids) {
                    updated += sqlx::query(revive!("id = ?3"))
                        .bind(pipeline)
                        .bind(now)
                        .bind(id)
                        .execute(&mut *tx)
                        .await
                        .map_err(backend)?
                        .rows_affected();
                }
                updated
            }
        };
        tx.commit().await.map_err(backend)?;
        Ok(updated)
    }

    async fn remove(
        &self,
        pipeline: &str,
        ids: &[ParkedId],
        reason: &str,
        now: i64,
        fence: Option<&OwnerFence>,
    ) -> Result<u64, ParkError> {
        const SQL: (&str, &str) = delete_with_tombstones!("pipeline = ?3 AND id = ?4");
        let mut tx = self.write(fence).await?;
        let mut deleted = 0;
        for id in sorted_ids(ids) {
            deleted +=
                delete_tombstoned(&mut tx, SQL, reason, now, |q| q.bind(pipeline).bind(id)).await?;
        }
        tx.commit().await.map_err(backend)?;
        Ok(deleted)
    }

    async fn remove_where(
        &self,
        pipeline: &str,
        status: Option<ParkedStatus>,
        reason: &str,
        now: i64,
    ) -> Result<u64, ParkError> {
        const SQL: (&str, &str) =
            delete_with_tombstones!("pipeline = ?3 AND (?4 IS NULL OR status = ?4)");
        let mut tx = self.write(None).await?;
        let deleted = delete_tombstoned(&mut tx, SQL, reason, now, |q| {
            q.bind(pipeline).bind(status.map(status_text))
        })
        .await?;
        tx.commit().await.map_err(backend)?;
        Ok(deleted)
    }

    async fn tombstone(
        &self,
        entries: Vec<Tombstone>,
        fence: Option<&OwnerFence>,
    ) -> Result<(), ParkError> {
        debug_assert_partitions(fence, entries.iter().map(|t| t.partition));
        let mut tx = self.write(fence).await?;
        for t in entries {
            sqlx::query(
                "INSERT INTO discarded (pipeline, partition, log_offset, group_key, reason, at) \
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
            )
            .bind(t.pipeline)
            .bind(i64::from(t.partition))
            .bind(offset_param(t.log_offset)?)
            .bind(t.group_key.to_vec())
            .bind(t.reason)
            .bind(t.at)
            .execute(&mut *tx)
            .await
            .map_err(backend)?;
        }
        tx.commit().await.map_err(backend)
    }

    async fn tombstones(&self, pipeline: &str, limit: usize) -> Result<Vec<Tombstone>, ParkError> {
        let rows = sqlx::query(
            "SELECT pipeline, partition, log_offset, group_key, reason, at FROM discarded \
             WHERE pipeline = ?1 \
             ORDER BY seq DESC \
             LIMIT ?2",
        )
        .bind(pipeline)
        .bind(clamp(limit))
        .fetch_all(self.db.reader())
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
        fence: Option<&OwnerFence>,
    ) -> Result<(), ParkError> {
        let seq = offset_param(Offset(seq))?;
        let epoch = epoch_param(epoch)?;
        let ids = serde_json::to_string(ids).map_err(backend)?;
        let mut tx = self.write(fence).await?;
        // The write lock is held from BEGIN, so a concurrent begin either committed before this
        // read (and is reported) or waits for this one to commit.
        let existing: Option<i64> = sqlx::query_scalar(
            "SELECT seq FROM parked_redelivery WHERE pipeline = ?1 AND partition = ?2",
        )
        .bind(pipeline)
        .bind(i64::from(partition))
        .fetch_optional(&mut *tx)
        .await
        .map_err(backend)?;
        if let Some(seq) = existing {
            return Err(ParkError::RedeliveryPending {
                pipeline: pipeline.into(),
                partition,
                seq: seq as u64,
            });
        }
        sqlx::query(
            "INSERT INTO parked_redelivery (pipeline, partition, seq, epoch, ids) \
             VALUES (?1, ?2, ?3, ?4, ?5)",
        )
        .bind(pipeline)
        .bind(i64::from(partition))
        .bind(seq)
        .bind(epoch)
        .bind(ids)
        .execute(&mut *tx)
        .await
        .map_err(backend)?;
        tx.commit().await.map_err(backend)
    }

    async fn pending_redelivery(
        &self,
        pipeline: &str,
        partition: u32,
    ) -> Result<Option<PendingRedelivery>, ParkError> {
        let row: Option<(i64, i64, String)> = sqlx::query_as(
            "SELECT seq, epoch, ids FROM parked_redelivery \
             WHERE pipeline = ?1 AND partition = ?2",
        )
        .bind(pipeline)
        .bind(i64::from(partition))
        .fetch_optional(self.db.reader())
        .await
        .map_err(backend)?;
        row.map(|(seq, epoch, ids)| {
            Ok(PendingRedelivery {
                partition,
                seq: seq as u64,
                epoch: epoch as u64,
                ids: serde_json::from_str(&ids).map_err(backend)?,
            })
        })
        .transpose()
    }

    async fn finish_redelivery(
        &self,
        pipeline: &str,
        partition: u32,
        seq: u64,
        epoch: u64,
        fence: Option<&OwnerFence>,
    ) -> Result<u64, ParkError> {
        let seq = offset_param(Offset(seq))?;
        let epoch = epoch_param(epoch)?;
        let mut tx = self.write(fence).await?;
        let ids: Option<String> = sqlx::query_scalar(
            "DELETE FROM parked_redelivery \
             WHERE pipeline = ?1 AND partition = ?2 AND seq = ?3 AND epoch = ?4 \
             RETURNING ids",
        )
        .bind(pipeline)
        .bind(i64::from(partition))
        .bind(seq)
        .bind(epoch)
        .fetch_optional(&mut *tx)
        .await
        .map_err(backend)?;
        let Some(ids) = ids else {
            // No record of this (seq, epoch): nothing changes.
            return Ok(0);
        };
        let ids: Vec<ParkedId> = serde_json::from_str(&ids).map_err(backend)?;
        // Ids an operator removed meanwhile are simply not counted.
        let mut deleted = 0;
        for id in sorted_ids(&ids) {
            deleted += sqlx::query(
                "DELETE FROM parked WHERE pipeline = ?1 AND partition = ?2 AND id = ?3",
            )
            .bind(pipeline)
            .bind(i64::from(partition))
            .bind(id)
            .execute(&mut *tx)
            .await
            .map_err(backend)?
            .rows_affected();
        }
        tx.commit().await.map_err(backend)?;
        Ok(deleted)
    }

    async fn abandon_redelivery(
        &self,
        pipeline: &str,
        partition: u32,
        seq: u64,
        epoch: u64,
        fence: Option<&OwnerFence>,
    ) -> Result<(), ParkError> {
        let seq = offset_param(Offset(seq))?;
        let epoch = epoch_param(epoch)?;
        let mut tx = self.write(fence).await?;
        sqlx::query(
            "DELETE FROM parked_redelivery \
             WHERE pipeline = ?1 AND partition = ?2 AND seq = ?3 AND epoch = ?4",
        )
        .bind(pipeline)
        .bind(i64::from(partition))
        .bind(seq)
        .bind(epoch)
        .execute(&mut *tx)
        .await
        .map_err(backend)?;
        tx.commit().await.map_err(backend)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::OpenOptions;
    use crate::url::SqliteUrl;

    /// The `detail` lines of `EXPLAIN QUERY PLAN` for `sql` (bound with placeholder values).
    async fn plan(db: &SqliteDb, sql: &'static str, args: usize) -> Vec<String> {
        let mut query = sqlx::query(sqlx::AssertSqlSafe(format!("EXPLAIN QUERY PLAN {sql}")));
        for _ in 0..args {
            query = query.bind(0_i64);
        }
        query
            .fetch_all(db.reader())
            .await
            .unwrap()
            .iter()
            .map(|row| row.get::<String, _>("detail"))
            .collect()
    }

    /// Why `lines` (a query plan) could read more than one row per key, or `None`. Allowed: the
    /// scans of the recursive CTE's constant row and of its rows (one per distinct key); index
    /// or rowid seeks, where a seek on the partition prefix only (or a key range of it) must be a
    /// scalar subquery's (`ORDER BY group_key LIMIT 1`: one row); and a sort for the outer ORDER
    /// BY of the heads.
    fn wide_read(lines: &[String]) -> Option<String> {
        let mut previous = "";
        for line in lines {
            if line.starts_with("SCAN ") && line != "SCAN CONSTANT ROW" && line != "SCAN keys" {
                return Some(format!("a full scan: {line}"));
            }
            if line.starts_with("SEARCH ") {
                let seek = line.contains(" USING INDEX ")
                    || line.contains(" USING COVERING INDEX ")
                    || line.contains(" USING INTEGER PRIMARY KEY ");
                if !seek {
                    return Some(format!("not an index seek: {line}"));
                }
                let prefix_only = line.ends_with("(pipeline=? AND partition=?)")
                    || line.ends_with("(pipeline=? AND partition=? AND group_key>?)");
                if prefix_only && !previous.contains("SCALAR SUBQUERY") {
                    return Some(format!("reads the whole partition: {line}"));
                }
            }
            if line.contains("TEMP B-TREE") && line != "USE TEMP B-TREE FOR ORDER BY" {
                return Some(format!("a temporary B-tree over parked rows: {line}"));
            }
            previous = line;
        }
        None
    }

    /// `due`'s queries read `parked` by index seeks, one row per distinct key for the heads (the
    /// only sort is the heads' ORDER BY), and one key's range for a run. Plans are fixed by the
    /// schema here (no ANALYZE statistics), so this holds whatever the table holds. The previous
    /// aggregate over the whole partition is rejected by the same check.
    #[tokio::test]
    async fn due_reads_parked_by_index_seeks_only() {
        let dir = tempfile::tempdir().unwrap();
        let url = SqliteUrl {
            path: dir.path().join("walle.db"),
        };
        let db = SqliteDb::open(
            &url,
            OpenOptions {
                create: true,
                readers: 1,
            },
        )
        .await
        .unwrap();
        crate::migrations::apply(&db).await.unwrap();
        for (sql, index) in [
            (HEADS_DEAD_BLOCKS, "parked_by_key"),
            (HEADS_DEAD_SKIPS, "parked_by_key_status"),
            (RUN_DEAD_BLOCKS, "parked_by_key"),
            (RUN_DEAD_SKIPS, "parked_by_key_status"),
        ] {
            let lines = plan(&db, sql, 4).await;
            assert_eq!(wide_read(&lines), None, "{lines:#?}");
            assert!(
                lines.iter().any(|l| l.contains(&format!("INDEX {index} "))),
                "{index} unused: {lines:#?}"
            );
            if sql.starts_with("SELECT") {
                assert!(
                    !lines.iter().any(|l| l.contains("TEMP B-TREE")),
                    "a run is read in index order: {lines:#?}"
                );
            }
        }
        // The negative control: the aggregate this replaced read every row of the partition.
        let aggregate = plan(
            &db,
            "SELECT group_key, head FROM ( \
                 SELECT group_key, min(log_offset) AS head, status, next_attempt_at \
                 FROM parked \
                 WHERE pipeline = ?1 AND partition = ?2 AND (?4 OR status = 'retrying') \
                 GROUP BY group_key \
             ) \
             WHERE status = 'retrying' AND (next_attempt_at IS NULL OR next_attempt_at <= ?3) \
             ORDER BY head LIMIT ?5",
            5,
        )
        .await;
        assert!(wide_read(&aggregate).is_some(), "{aggregate:#?}");
    }
}
