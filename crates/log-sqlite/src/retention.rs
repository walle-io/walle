//! `LogRetention` for [`SqliteLog`]: usage, trims, floors, discards, orphans and the vacuum, in
//! the tables of migrations `0002_log.sql` (`log_starts`, `log_floors`, the byte accounting) and
//! `0004_retention.sql` (`log_orphans`, `log_discards`), and the `audit` table of
//! `0003_stores.sql`. Ported from `walle-log-sql`'s retention for `PgLog`; this module says only
//! what differs.
//!
//! # Locks
//!
//! Every write (a trim, a floor raise, a skip, a forget, an orphan mark, the incremental vacuum)
//! is one `BEGIN IMMEDIATE` transaction on the single writer (S5), so it is serialized against
//! every other write of this process (the writer pool has one connection) and of another process
//! on the file (SQLite's write lock, waited for up to the busy timeout). The Postgres advisory
//! locks map onto that:
//!
//! - The *trim lock* (`trim`), the *limits lock* (`raise_floors`) and the *vacuum lock*
//!   (`vacuum`) are try-locks on Postgres, there to keep two processes off one partition or
//!   group. On SQLite they are **always acquired**: `trim` and `raise_floors` never return
//!   `None` and `vacuum` never returns `false`. A second process's write waits for the first to
//!   commit and then runs against what it left (a trim finds the batches already gone and
//!   deletes nothing; a raise to a floor already stored does nothing), which is what the
//!   Postgres skip protects.
//! - `forget_group`'s blocking wait for the limits lock is the transaction itself: no floor raise
//!   can run between its reads and its deletes.
//! - A join or claim and a trim are both write transactions, so a join either commits before the
//!   trim reads what the groups need (and holds the partition) or runs after it and joins at the
//!   new log start, as the Postgres `log_starts` row locks arrange.
//!
//! Unlike on Postgres, a trim in flight holds up an append (one writer). So one `trim` call is a
//! run of short transactions, each of at most [`CHUNK_BATCHES`] batches or [`CHUNK_BYTES`]
//! payload bytes, with the writer released between them: an append waits for one chunk at most,
//! never for the whole call (whose `max_batches`, the janitor's `retention.batch`, can be
//! thousands of batches after an outage).
//!
//! Reads (`usage`, `oldest_batches`, `discards`, `orphans`, `discarded_entries`,
//! `physical_bytes`) use the reader pool; the ones of several statements share one read
//! transaction, so they see one snapshot.
//!
//! # Space
//!
//! A trim deletes rows; SQLite puts their pages on the free list, where later appends reuse
//! them. [`vacuum`](LogRetention::vacuum) gives free pages back to the file system with `PRAGMA
//! incremental_vacuum(N)` (the database is created with `auto_vacuum = INCREMENTAL`). Like a trim,
//! it is a run of short write transactions, each freeing at most [`CHUNK_BYTES`] of pages, with
//! the writer released between them, so an append waits for one step at most, never for the
//! whole free list (which a trim after an outage can make large). Then the `-wal` file: a
//! `PRAGMA wal_checkpoint(PASSIVE)`, which never waits for readers or writers, writes the
//! shorter database back; only when it copied every frame does a `wal_checkpoint(TRUNCATE)`
//! empty the `-wal` file, and that one runs with the busy timeout at 0 (restored right after), so
//! it gives up at once instead of holding new writers back while it waits for a reader or another
//! process. Whatever a checkpoint leaves waits for the next vacuum.
//! [`physical_bytes`](LogRetention::physical_bytes) is the database's `page_count * page_size`
//! plus the `-wal` file's size: what the system DB takes on disk, not only the batches.

use std::collections::BTreeSet;
use std::time::Duration;

use async_trait::async_trait;
use sqlx::{Sqlite, SqliteConnection, Transaction};
use walle_core::log::{LogError, Offset, SHARED_NAMESPACE};
use walle_core::parking::OwnerFence;
use walle_core::retention::{
    BatchSpan, Discard, DiscardKind, FORGET_GROUP_ACTION, FloorRaise, ForgetBy, GroupUsage,
    LimitKind, LogRetention, LogUsage, PartitionUsage, ReplayHold, Trimmed, UnconsumedBound,
    is_replay_group,
};

use crate::db::BUSY_TIMEOUT;
use crate::log::{BEGIN, SqliteLog, backend, now_micros, offset, offset_param};

/// The start of the first batch of physical partition `$p` from `g.m` on: the one containing it
/// (the last starting at or before it, if it ends after it), else the first starting after it;
/// NULL when there is none. Each is one primary key probe. Batches below the log start are gone
/// (a trim deletes them in the transaction that moves the start), so no lower bound is needed.
macro_rules! first_batch {
    ($p:literal) => {
        concat!(
            "coalesce( \
                 (SELECT CASE WHEN end_offset > g.m THEN start_offset END FROM log_batches \
                  WHERE partition = ",
            $p,
            " AND start_offset <= g.m \
                  ORDER BY start_offset DESC LIMIT 1), \
                 (SELECT start_offset FROM log_batches \
                  WHERE partition = ",
            $p,
            " AND start_offset > g.m \
                  ORDER BY start_offset LIMIT 1))"
        )
    };
}

/// One row per `(group, partition)` with a committed offset matching `$cond` (on
/// `consumer_offsets c`), measured on the group's stream from `m = max(committed, floor)`
/// (decision N2), as a [`GroupRow`]. The stream is the shared partition below `E_i`
/// (`log_legacy`, always 0 on SQLite), then the namespace's physical partition; a row with no
/// namespace reads the shared partition only. The backlog's first batch is the stream's first
/// from `m`: in the shared segment while `m < E_i`, else in the namespace's; shared offsets are
/// all below the namespace's, so the shared candidate wins when there is one. Namespace bytes
/// continue the shared range's, so the head's `next_byte` less that batch's `start_byte` counts
/// both segments.
macro_rules! group_usage {
    ($cond:literal) => {
        concat!(
            "WITH g AS ( \
                 SELECT c.grp, c.partition AS lp, c.namespace, c.next_offset AS committed, \
                        f.floor_offset AS floor, \
                        coalesce(n.base, 0) + c.partition AS phys, \
                        max(c.next_offset, coalesce(f.floor_offset, 0)) AS m, \
                        coalesce(l.end_offset, 0) AS e \
                 FROM consumer_offsets c \
                 LEFT JOIN log_namespaces n ON n.namespace = c.namespace \
                 LEFT JOIN log_legacy l ON l.partition = c.partition \
                 LEFT JOIN log_floors f ON f.grp = c.grp AND f.partition = c.partition \
                 WHERE ",
            $cond,
            " ), fb AS ( \
                 SELECT g.*, h.next_offset AS head, h.next_byte AS head_byte, \
                        CASE WHEN g.m < g.e OR g.phys = g.lp THEN ",
            first_batch!("g.lp"),
            " END AS first_shared, \
                        CASE WHEN g.phys <> g.lp THEN ",
            first_batch!("g.phys"),
            " END AS first_ns \
                 FROM g JOIN log_heads h ON h.partition = g.phys \
             ) \
             SELECT fb.grp, fb.lp, fb.namespace, fb.committed, fb.floor, \
                    max(fb.head - fb.m, 0) AS entries, \
                    max(min(fb.head, fb.e) - fb.m, 0) AS shared_entries, \
                    coalesce(fb.head_byte - coalesce(bs.start_byte, bn.start_byte), 0) AS bytes, \
                    coalesce(bs.created_at, bn.created_at) AS oldest \
             FROM fb \
             LEFT JOIN log_batches bs ON bs.partition = fb.lp AND bs.start_offset = fb.first_shared \
             LEFT JOIN log_batches bn ON bn.partition = fb.phys AND bn.start_offset = fb.first_ns \
             ORDER BY fb.grp, fb.lp"
        )
    };
}

/// A row of [`group_usage!`]: group, logical partition, namespace, committed, floor, entries,
/// shared entries, bytes, oldest.
type GroupRow = (
    String,
    i64,
    Option<String>,
    i64,
    Option<i64>,
    i64,
    i64,
    i64,
    Option<i64>,
);

/// A row of [`PARTITION_USAGE`]: physical partition, namespace, start, head, bytes, oldest.
type PartitionRow = (i64, String, i64, i64, i64, Option<i64>);

/// Every physical partition with its namespace, log start, head and retained bytes and oldest
/// batch (the first at or above the start), in partition order.
const PARTITION_USAGE: &str = "SELECT h.partition, n.namespace, s.start_offset, h.next_offset, \
            coalesce(h.next_byte - b.start_byte, 0), b.created_at \
     FROM log_heads h \
     JOIN log_starts s ON s.partition = h.partition \
     JOIN log_namespaces n ON h.partition >= n.base AND h.partition < n.base + n.partitions \
     LEFT JOIN log_batches b ON b.partition = h.partition AND b.start_offset = ( \
         SELECT start_offset FROM log_batches \
         WHERE partition = h.partition AND start_offset >= s.start_offset \
         ORDER BY start_offset LIMIT 1) \
     ORDER BY h.partition";

/// What each replay group alone holds ([`ReplayHold`]), a row per consumer row of one: group,
/// logical partition, namespace, entries, bytes. `?1` is `keep` and `?2` the time before which a
/// batch is past it, in microseconds.
///
/// `seg` lists the two segments of each row's stream. In each, `first` is the batch the replay
/// needs first: the one containing `max(cursor, log start)`, NULL when the segment ends before it.
/// `need` is where the pipelines' groups reading the segment are, by the rule of a trim (none: the
/// head, or 0 in the shared range, which a trim then keeps), and `past` the batch containing it,
/// or the head. `runs` are the segments where the replay holds something before `past`. `search`
/// finds where each ends: at `past`, or with a `keep` at the first batch before it that is
/// younger, by a binary search over the offsets ([`ReplayHold`] says what it finds when append
/// times are out of order). Every step probes the batch containing the middle and leaves at most
/// half the offsets, so the statement reads some tens of batches per consumer row whatever the
/// replay holds; the `CROSS JOIN` makes SQLite probe instead of scanning. Batches are gap-free, so
/// offsets and `start_byte`s at the two ends count what is between.
const REPLAY_HOLDS: &str = "\
    WITH RECURSIVE seg AS ( \
        SELECT r.grp, r.partition AS lp, r.namespace, r.next_offset AS cursor, k.shared, \
               CASE WHEN k.shared THEN r.partition ELSE n.base + r.partition END AS p \
        FROM consumer_offsets r \
        JOIN log_namespaces n ON n.namespace = r.namespace \
        CROSS JOIN (SELECT 1 AS shared UNION ALL SELECT 0) k \
        WHERE r.grp LIKE '%~%' \
    ), needs AS ( \
        SELECT seg.*, max(seg.cursor, s.start_offset) AS at, \
               h.next_offset AS head, h.next_byte AS head_byte, \
               coalesce( \
                   (SELECT min(max(c.next_offset, coalesce(f.floor_offset, 0))) \
                    FROM consumer_offsets c \
                    LEFT JOIN log_floors f ON f.grp = c.grp AND f.partition = c.partition \
                    WHERE c.partition = seg.lp AND c.grp NOT LIKE '%~%' \
                      AND (seg.shared OR c.namespace IS NULL OR c.namespace = seg.namespace)), \
                   CASE WHEN seg.shared THEN 0 ELSE h.next_offset END) AS need \
        FROM seg \
        JOIN log_heads h ON h.partition = seg.p \
        JOIN log_starts s ON s.partition = seg.p \
    ), firsts AS ( \
        SELECT needs.*, \
               (SELECT CASE WHEN end_offset > needs.at THEN start_offset END FROM log_batches \
                WHERE partition = needs.p AND start_offset <= needs.at \
                ORDER BY start_offset DESC LIMIT 1) AS first \
        FROM needs \
    ), runs AS MATERIALIZED ( \
        SELECT * FROM ( \
            SELECT firsts.*, \
                   coalesce((SELECT CASE WHEN end_offset > firsts.need THEN start_offset END \
                             FROM log_batches \
                             WHERE partition = firsts.p AND start_offset <= firsts.need \
                             ORDER BY start_offset DESC LIMIT 1), firsts.head) AS past \
            FROM firsts) \
        WHERE need > first \
    ), search (grp, lp, p, lo, hi) AS ( \
        SELECT grp, lp, p, CASE WHEN ?1 > 0 THEN first ELSE past END, past FROM runs \
        UNION ALL \
        SELECT s.grp, s.lp, s.p, \
               CASE WHEN mid.created_at > ?2 THEN s.lo ELSE mid.end_offset END, \
               CASE WHEN mid.created_at > ?2 THEN mid.start_offset ELSE s.hi END \
        FROM search s \
        CROSS JOIN log_batches mid \
        WHERE s.lo < s.hi AND mid.partition = s.p AND mid.start_offset = ( \
            SELECT start_offset FROM log_batches \
            WHERE partition = s.p AND start_offset <= (s.lo + s.hi) / 2 \
            ORDER BY start_offset DESC LIMIT 1) \
    ), held AS ( \
        SELECT runs.grp, runs.lp, s.hi - runs.first AS entries, \
               coalesce(e.start_byte, runs.head_byte) - b.start_byte AS bytes \
        FROM runs \
        JOIN search s ON s.grp = runs.grp AND s.lp = runs.lp AND s.p = runs.p AND s.lo = s.hi \
        JOIN log_batches b ON b.partition = runs.p AND b.start_offset = runs.first \
        LEFT JOIN log_batches e ON e.partition = runs.p AND e.start_offset = s.hi \
    ) \
    SELECT r.grp, r.partition, r.namespace, \
           coalesce(sum(held.entries), 0), coalesce(sum(held.bytes), 0) \
    FROM consumer_offsets r \
    LEFT JOIN held ON held.grp = r.grp AND held.lp = r.partition \
    WHERE r.grp LIKE '%~%' AND r.namespace IS NOT NULL \
    GROUP BY r.grp, r.partition, r.namespace \
    ORDER BY r.grp, r.partition";

/// A `log_discards` row as [`discard_row`] decodes it.
type DiscardRow = (
    i64,
    String,
    Option<String>,
    i64,
    i64,
    i64,
    i64,
    String,
    String,
    i64,
);

fn discard_row(row: DiscardRow) -> Result<(i64, Discard), LogError> {
    let (seq, pipeline, namespace, partition, from, to, entries, kind, reason, at) = row;
    let corrupt = |what: &str, value: &str| {
        LogError::Backend(format!("log_discards row {seq}: unknown {what} {value:?}").into())
    };
    Ok((
        seq,
        Discard {
            pipeline,
            namespace,
            partition: partition as u32,
            from: offset(from),
            to: offset(to),
            entries: entries as u64,
            kind: DiscardKind::parse(&kind).ok_or_else(|| corrupt("kind", &kind))?,
            reason: LimitKind::parse(&reason).ok_or_else(|| corrupt("reason", &reason))?,
            at,
        },
    ))
}

/// Insert a discard (`?1..?9`: pipeline, partition, from, to, entries, kind, reason, namespace,
/// at), returning a [`DiscardRow`]. A NULL namespace records the namespace of the pipeline's
/// consumer row in the partition, if any.
const INSERT_DISCARD: &str = "INSERT INTO log_discards \
         (pipeline, partition, from_offset, to_offset, entries, kind, reason, namespace, at) \
     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, coalesce(?8, \
         (SELECT namespace FROM consumer_offsets WHERE grp = ?1 AND partition = ?2)), ?9) \
     RETURNING seq, pipeline, namespace, partition, from_offset, to_offset, entries, kind, \
               reason, at";

/// One discard, as [`INSERT_DISCARD`] takes it.
struct NewDiscard<'a> {
    pipeline: &'a str,
    partition: i64,
    from: i64,
    to: i64,
    entries: i64,
    kind: DiscardKind,
    reason: LimitKind,
    namespace: Option<&'a str>,
}

/// Move physical partition `p`'s log start to `start` and record what the trim deleted
/// (`walle_core::log::Deleted`), for replays of a time range: `newest` is its newest append time.
///
/// If the start before was not a `recorded` one, an older version had moved it, and what that
/// deleted was appended by now, read while this holds the writer. That time never moves back, and
/// is not below `newest`: where the clock was set back, those are what is known of the times it
/// had before.
async fn record_trim(
    conn: &mut SqliteConnection,
    p: i64,
    start: i64,
    newest: Option<i64>,
    recorded: bool,
) -> Result<(), LogError> {
    sqlx::query(
        "UPDATE log_starts \
         SET start_offset = ?2, trimmed_to = ?2, \
             trimmed_newest_us = coalesce(max(trimmed_newest_us, ?3), ?3, trimmed_newest_us), \
             trimmed_unrecorded_us = CASE WHEN ?4 THEN trimmed_unrecorded_us \
                 ELSE max(coalesce(trimmed_unrecorded_us, ?5), coalesce(?3, ?5), ?5) END \
         WHERE partition = ?1",
    )
    .bind(p)
    .bind(start)
    .bind(newest)
    .bind(recorded)
    .bind(now_micros())
    .execute(conn)
    .await
    .map_err(backend)?;
    Ok(())
}

async fn insert_discard(
    conn: &mut SqliteConnection,
    d: NewDiscard<'_>,
) -> Result<Discard, LogError> {
    let row: DiscardRow = sqlx::query_as(INSERT_DISCARD)
        .bind(d.pipeline)
        .bind(d.partition)
        .bind(d.from)
        .bind(d.to)
        .bind(d.entries)
        .bind(d.kind.as_str())
        .bind(d.reason.as_str())
        .bind(d.namespace)
        .bind(now_micros())
        .fetch_one(conn)
        .await
        .map_err(backend)?;
    Ok(discard_row(row)?.1)
}

fn count(value: u32) -> i64 {
    i64::from(value)
}

fn group_usage(row: GroupRow) -> GroupUsage {
    let (group, partition, namespace, committed, floor, entries, shared_entries, bytes, oldest) =
        row;
    GroupUsage {
        group,
        namespace,
        partition: partition as u32,
        committed: offset(committed),
        floor: floor.map(offset),
        entries: entries as u64,
        shared_entries: shared_entries as u64,
        bytes: bytes as u64,
        oldest,
    }
}

/// At most this many batches are deleted in one trim transaction: a trim holds the single
/// writer, so an append waits for one chunk at most, never for a whole `trim` call (the janitor
/// passes `retention.batch`, 5000 by default, and a batch can hold thousands of changes).
pub(crate) const CHUNK_BATCHES: u32 = 256;

/// At most this many payload bytes (16 MiB) are deleted in one trim transaction, so a chunk of
/// large batches holds the writer as briefly as [`CHUNK_BATCHES`] small ones. A chunk always takes
/// at least one batch, however large, so a trim makes progress.
pub(crate) const CHUNK_BYTES: i64 = 16 * 1024 * 1024;

/// How much one trim transaction may delete: [`CHUNK_BATCHES`] and [`CHUNK_BYTES`], smaller in
/// tests.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Chunk {
    pub(crate) batches: u32,
    pub(crate) bytes: i64,
}

impl Chunk {
    pub(crate) const DEFAULT: Chunk = Chunk {
        batches: CHUNK_BATCHES,
        bytes: CHUNK_BYTES,
    };
}

/// Pages one vacuum step frees: [`CHUNK_BYTES`] worth (at least one page).
pub(crate) fn vacuum_step_pages(page_size: i64) -> u32 {
    u32::try_from((CHUNK_BYTES / page_size.max(1)).max(1)).unwrap_or(u32::MAX)
}

/// `SQLITE_BUSY` or `SQLITE_LOCKED`, extended codes included.
fn is_busy(error: &sqlx::Error) -> bool {
    error
        .as_database_error()
        .and_then(|e| e.code())
        .and_then(|code| code.parse::<i32>().ok())
        .is_some_and(|code| matches!(code & 0xff, 5 | 6))
}

/// Called between two chunks of a trim, with the writer released: a test seam.
pub(crate) type BetweenChunks<'a> =
    &'a mut (dyn FnMut() -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>> + Send);

/// What one trim transaction did.
struct Trimmed1 {
    namespace: String,
    batches: i64,
    entries: i64,
    bytes: i64,
    /// The log start after it.
    start: i64,
    discard: Option<Discard>,
}

/// Fold a chunk's discard into the call's: one range from the first chunk's `from` to the last
/// chunk's `to`, its entries summed, stamped with the last chunk's time.
fn fold_discard(total: Option<Discard>, chunk: Discard) -> Discard {
    match total {
        None => chunk,
        Some(total) => Discard {
            from: total.from,
            entries: total.entries + chunk.entries,
            ..chunk
        },
    }
}

impl SqliteLog {
    async fn write(&self) -> Result<Transaction<'static, Sqlite>, LogError> {
        self.inner
            .db
            .writer()
            .begin_with(BEGIN)
            .await
            .map_err(backend)
    }

    /// [`trim`](LogRetention::trim) as a run of write transactions, each deleting at most
    /// `chunk` (and the call at most `max_batches` batches in all), with the writer released
    /// between them (and `between` called there, if given). Each transaction is a whole trim: it
    /// reads the log start and what the groups need again (a join, commit, forget or append may
    /// have committed since the last), deletes a run of batches from the start, moves the start
    /// past them and records its own discard, so a crash between two leaves a consistent log a
    /// later trim resumes from. The call ends at the first transaction that deletes nothing, or
    /// when `max_batches` are deleted. The returned totals add up every transaction's, and its
    /// discard spans them ([`fold_discard`]).
    pub(crate) async fn trim_in_chunks(
        &self,
        physical: u32,
        keep: Duration,
        max_batches: u32,
        unconsumed: Option<UnconsumedBound>,
        chunk: Chunk,
        mut between: Option<BetweenChunks<'_>>,
    ) -> Result<Trimmed, LogError> {
        let mut total: Option<Trimmed> = None;
        let mut left = max_batches;
        loop {
            let limit = Chunk {
                batches: left.min(chunk.batches.max(1)),
                bytes: chunk.bytes,
            };
            let done = self.trim_once(physical, keep, limit, unconsumed).await?;
            let deleted = done.batches;
            let t = total.get_or_insert_with(|| Trimmed {
                namespace: done.namespace.clone(),
                partition: physical,
                batches: 0,
                entries: 0,
                bytes: 0,
                start: offset(done.start),
                discard: None,
            });
            t.batches += deleted as u64;
            t.entries += done.entries as u64;
            t.bytes += done.bytes as u64;
            t.start = offset(done.start);
            if let Some(discard) = done.discard {
                t.discard = Some(fold_discard(t.discard.take(), discard));
            }
            left = left.saturating_sub(u32::try_from(deleted).unwrap_or(u32::MAX));
            if deleted == 0 || left == 0 {
                break;
            }
            // The writer is free here: a waiting append takes it before the next chunk.
            if let Some(between) = between.as_mut() {
                between().await;
            }
            tokio::task::yield_now().await;
        }
        Ok(total.expect("the loop runs at least once"))
    }

    /// `PRAGMA incremental_vacuum(pages)` as a run of write transactions, each freeing at most
    /// `pages` free pages, with the writer released between them (and `between` called there, if
    /// given), until the free list is empty. Each transaction reads `freelist_count` first, so a
    /// page freed meanwhile by a trim is taken too and an empty free list ends the run without a
    /// write. Returns how many transactions freed pages.
    pub(crate) async fn vacuum_in_steps(
        &self,
        pages: u32,
        mut between: Option<BetweenChunks<'_>>,
    ) -> Result<u64, LogError> {
        let pages = pages.max(1);
        let step = format!("PRAGMA incremental_vacuum({pages})");
        let mut steps = 0;
        loop {
            let mut tx = self.write().await?;
            let free: i64 = sqlx::query_scalar("PRAGMA freelist_count")
                .fetch_one(&mut *tx)
                .await
                .map_err(backend)?;
            if free == 0 {
                tx.commit().await.map_err(backend)?;
                return Ok(steps);
            }
            // Frees one page per step of the statement; `execute` steps it to the end.
            sqlx::query(sqlx::AssertSqlSafe(step.as_str()))
                .execute(&mut *tx)
                .await
                .map_err(backend)?;
            tx.commit().await.map_err(backend)?;
            steps += 1;
            if free <= i64::from(pages) {
                return Ok(steps);
            }
            // The writer is free here: a waiting append takes it before the next step.
            if let Some(between) = between.as_mut() {
                between().await;
            }
            tokio::task::yield_now().await;
        }
    }

    /// The vacuum's WAL checkpoint, on the writer connection (a checkpoint cannot run inside a
    /// transaction): `PASSIVE`, which never waits; then, only if it copied every frame,
    /// `TRUNCATE` with the busy timeout at 0, so it empties the `-wal` file when nothing reads
    /// from it and otherwise gives up at once (it would hold new writers back while it waited).
    /// The busy timeout is restored before the connection goes back to the pool; if that fails,
    /// the connection is closed instead and the pool opens a new one with the fixed settings.
    async fn checkpoint(&self) -> Result<(), LogError> {
        let mut conn = self.inner.db.writer().acquire().await.map_err(backend)?;
        let (busy, frames, copied): (i64, i64, i64) =
            sqlx::query_as("PRAGMA wal_checkpoint(PASSIVE)")
                .fetch_one(&mut *conn)
                .await
                .map_err(backend)?;
        if busy != 0 || frames != copied {
            tracing::debug!(
                frames,
                copied,
                "the WAL checkpoint after the vacuum was held up by a reader or a writer; the \
                 next vacuum resumes it"
            );
            return Ok(());
        }
        sqlx::query("PRAGMA busy_timeout = 0")
            .execute(&mut *conn)
            .await
            .map_err(backend)?;
        let truncated: Result<(i64, i64, i64), sqlx::Error> =
            sqlx::query_as("PRAGMA wal_checkpoint(TRUNCATE)")
                .fetch_one(&mut *conn)
                .await;
        let restore = format!("PRAGMA busy_timeout = {}", BUSY_TIMEOUT.as_millis());
        if let Err(error) = sqlx::query(sqlx::AssertSqlSafe(restore))
            .execute(&mut *conn)
            .await
        {
            tracing::warn!(%error, "restoring the writer's busy timeout failed; reconnecting");
            conn.close_on_drop();
        }
        match truncated {
            Ok((0, _, _)) => {}
            Ok((_, frames, copied)) => tracing::debug!(
                frames,
                copied,
                "the -wal file is in use by a reader; the next vacuum empties it"
            ),
            Err(error) if is_busy(&error) => tracing::debug!(
                %error,
                "the -wal file is in use by a reader; the next vacuum empties it"
            ),
            Err(error) => return Err(backend(error)),
        }
        Ok(())
    }

    /// One trim transaction (`trim_in_chunks`): the log start (and the partition's namespace),
    /// what every group reading the partition needs, the run of trimmable batches from the start
    /// within `limit`, their deletion and the start's move, and with an `unconsumed` bound the
    /// discard it records.
    async fn trim_once(
        &self,
        physical: u32,
        keep: Duration,
        limit: Chunk,
        unconsumed: Option<UnconsumedBound>,
    ) -> Result<Trimmed1, LogError> {
        let p = i64::from(physical);
        let per_namespace = self.inner.partitions;
        let logical = i64::from(physical % per_namespace);
        let shared = physical < per_namespace;
        let mut tx = self.write().await?;
        // Whether the start is the recorded one, or without a record the one the partition was
        // created at (0, or `E_i` for a namespace's). Another was left by an older version, which
        // records nothing.
        let row: Option<(i64, String, bool)> = sqlx::query_as(
            "SELECT s.start_offset, n.namespace, \
                    coalesce(s.start_offset = coalesce(s.trimmed_to, CASE WHEN ?3 THEN 0 ELSE \
                        (SELECT end_offset FROM log_legacy WHERE partition = ?2) END), 0) \
             FROM log_starts s \
             JOIN log_namespaces n ON n.base = ?1 - ?2 \
             WHERE s.partition = ?1",
        )
        .bind(p)
        .bind(logical)
        .bind(shared)
        .fetch_optional(&mut *tx)
        .await
        .map_err(backend)?;
        let Some((start, namespace, recorded)) = row else {
            return Err(LogError::Backend(
                format!("partition {physical} has no log start").into(),
            ));
        };
        // Decision N6: a shared partition is bounded by every group of its logical partition, a
        // namespace's by its own groups and the groups that have no namespace yet.
        let needed: Option<i64> = sqlx::query_scalar(
            "SELECT min(max(c.next_offset, coalesce(f.floor_offset, 0))) \
             FROM consumer_offsets c \
             LEFT JOIN log_floors f ON f.grp = c.grp AND f.partition = c.partition \
             LEFT JOIN log_namespaces n ON n.namespace = c.namespace \
             WHERE c.partition = ?2 \
               AND (?3 OR c.namespace IS NULL OR n.base + c.partition = ?1)",
        )
        .bind(p)
        .bind(logical)
        .bind(shared)
        .fetch_one(&mut *tx)
        .await
        .map_err(backend)?;
        // Decision N8: a partition no group bounds keeps everything unless the caller bounds it.
        let unconsumed = unconsumed.filter(|_| needed.is_none());
        let needed = needed.unwrap_or_else(|| unconsumed.map_or(start, |b| offset_param(b.to)));
        // At most `limit.batches` batches from the start that end at or before `needed`, in
        // offset order, while their payloads add up to at most `limit.bytes` (the first always
        // counts); with `keep`, only the run of them from the start appended at least `keep` ago
        // (`created_at` is not ordered by offset, so a younger batch stops the run).
        let keep_micros = i64::try_from(keep.as_micros()).unwrap_or(i64::MAX);
        let hi: Option<i64> = sqlx::query_scalar(
            "SELECT max(end_offset) FROM ( \
                 SELECT end_offset, \
                        min(CASE WHEN ?4 = 0 OR created_at <= ?5 THEN 1 ELSE 0 END) \
                            OVER w AS old, \
                        sum(len) OVER w AS upto, \
                        row_number() OVER w AS n \
                 FROM (SELECT start_offset, end_offset, created_at, length(payload) AS len \
                       FROM log_batches \
                       WHERE partition = ?1 AND start_offset >= ?2 AND start_offset < ?3 \
                         AND end_offset <= ?3 \
                       ORDER BY start_offset LIMIT ?6) \
                 WINDOW w AS (ORDER BY start_offset) \
             ) WHERE old = 1 AND (n = 1 OR upto <= ?7)",
        )
        .bind(p)
        .bind(start)
        .bind(needed)
        .bind(keep_micros)
        .bind(now_micros().saturating_sub(keep_micros))
        .bind(count(limit.batches))
        .bind(limit.bytes)
        .fetch_one(&mut *tx)
        .await
        .map_err(backend)?;
        let Some(hi) = hi else {
            // Nothing may be deleted here for long, so an unrecorded start is recorded now. Once:
            // then it is the recorded one.
            if !recorded {
                record_trim(&mut tx, p, start, None, recorded).await?;
            }
            tx.commit().await.map_err(backend)?;
            return Ok(Trimmed1 {
                namespace,
                batches: 0,
                entries: 0,
                bytes: 0,
                start,
                discard: None,
            });
        };
        // Delete them and move the log start past them.
        let (batches, entries, bytes, newest): (i64, i64, i64, Option<i64>) = sqlx::query_as(
            "SELECT count(*), coalesce(sum(end_offset - start_offset), 0), \
                    coalesce(sum(length(payload)), 0), max(created_at) \
             FROM log_batches \
             WHERE partition = ?1 AND start_offset >= ?2 AND start_offset < ?3 \
               AND end_offset <= ?3",
        )
        .bind(p)
        .bind(start)
        .bind(hi)
        .fetch_one(&mut *tx)
        .await
        .map_err(backend)?;
        sqlx::query(
            "DELETE FROM log_batches \
             WHERE partition = ?1 AND start_offset >= ?2 AND start_offset < ?3 \
               AND end_offset <= ?3",
        )
        .bind(p)
        .bind(start)
        .bind(hi)
        .execute(&mut *tx)
        .await
        .map_err(backend)?;
        record_trim(&mut tx, p, hi, newest, recorded).await?;
        // A trim the caller's bound made records what it gave up in this transaction, so no
        // crash can delete the entries without the record (decision N8).
        let mut discard = None;
        if let Some(bound) = unconsumed
            && entries > 0
        {
            discard = Some(
                insert_discard(
                    &mut tx,
                    NewDiscard {
                        pipeline: "",
                        partition: logical,
                        from: hi - entries,
                        to: hi,
                        entries,
                        kind: DiscardKind::FloorRaised,
                        reason: bound.reason,
                        namespace: Some(namespace.as_str()),
                    },
                )
                .await?,
            );
        }
        tx.commit().await.map_err(backend)?;
        Ok(Trimmed1 {
            namespace,
            batches,
            entries,
            bytes,
            start: hi,
            discard,
        })
    }
}

#[async_trait]
impl LogRetention for SqliteLog {
    /// Two statements in one read transaction (one snapshot): the partitions, then the groups;
    /// `now` is the process clock.
    async fn usage(&self) -> Result<LogUsage, LogError> {
        let mut tx = self.inner.db.reader().begin().await.map_err(backend)?;
        let partitions: Vec<PartitionRow> = sqlx::query_as(PARTITION_USAGE)
            .fetch_all(&mut *tx)
            .await
            .map_err(backend)?;
        let groups: Vec<GroupRow> = sqlx::query_as(group_usage!("true"))
            .fetch_all(&mut *tx)
            .await
            .map_err(backend)?;
        tx.commit().await.map_err(backend)?;
        let per_namespace = self.inner.partitions;
        Ok(LogUsage {
            now: now_micros(),
            partitions: partitions
                .into_iter()
                .map(
                    |(physical, namespace, start, end, bytes, oldest)| PartitionUsage {
                        namespace,
                        partition: physical as u32 % per_namespace,
                        physical: physical as u32,
                        start: offset(start),
                        end: offset(end),
                        bytes: bytes as u64,
                        oldest,
                    },
                )
                .collect(),
            groups: groups.into_iter().map(group_usage).collect(),
        })
    }

    /// One statement, one snapshot.
    async fn replay_holds(&self, keep: Duration) -> Result<Vec<ReplayHold>, LogError> {
        let keep_micros = i64::try_from(keep.as_micros()).unwrap_or(i64::MAX);
        let rows: Vec<(String, i64, String, i64, i64)> = sqlx::query_as(REPLAY_HOLDS)
            .bind(keep_micros)
            .bind(now_micros().saturating_sub(keep_micros))
            .fetch_all(self.inner.db.reader())
            .await
            .map_err(backend)?;
        Ok(rows
            .into_iter()
            .map(|(group, partition, namespace, entries, bytes)| ReplayHold {
                group,
                namespace,
                partition: partition as u32,
                entries: entries as u64,
                bytes: bytes as u64,
            })
            .collect())
    }

    /// Short write transactions of at most [`CHUNK_BATCHES`] batches or [`CHUNK_BYTES`] payload
    /// bytes each (see [`SqliteLog::trim_in_chunks`]). The trim lock is always acquired (module
    /// docs, "Locks").
    async fn trim(
        &self,
        physical: u32,
        keep: Duration,
        max_batches: u32,
        unconsumed: Option<UnconsumedBound>,
    ) -> Result<Option<Trimmed>, LogError> {
        self.trim_in_chunks(
            physical,
            keep,
            max_batches,
            unconsumed,
            Chunk::DEFAULT,
            None,
        )
        .await
        .map(Some)
    }

    /// The stream's segments are the shared partition `partition` and, for a namespace, its
    /// physical partition `base + partition`; each is probed from the batch containing `from`
    /// (or the first after it), in one read transaction. Shared offsets are all below the
    /// namespace's, so the shared segment's batches come first.
    async fn oldest_batches(
        &self,
        namespace: &str,
        partition: u32,
        from: Offset,
        limit: u32,
    ) -> Result<Vec<BatchSpan>, LogError> {
        let p = self.inner.check(partition)?;
        let mut tx = self.inner.db.reader().begin().await.map_err(backend)?;
        let mut segments = vec![p];
        if namespace != SHARED_NAMESPACE {
            let base: Option<i64> =
                sqlx::query_scalar("SELECT base FROM log_namespaces WHERE namespace = ?1")
                    .bind(namespace)
                    .fetch_optional(&mut *tx)
                    .await
                    .map_err(backend)?;
            let base = base.ok_or_else(|| {
                LogError::Backend(format!("the log has no namespace {namespace:?}").into())
            })?;
            segments.push(base + p);
        }
        let limit = usize::try_from(limit).unwrap_or(usize::MAX);
        let mut spans = Vec::new();
        for segment in segments {
            if spans.len() >= limit {
                break;
            }
            let rows: Vec<(i64, i64, i64, i64)> = sqlx::query_as(
                "SELECT start_offset, end_offset, length(payload), created_at FROM log_batches \
                 WHERE partition = ?1 AND start_offset >= coalesce( \
                     (SELECT CASE WHEN end_offset > ?2 THEN start_offset END FROM log_batches \
                      WHERE partition = ?1 AND start_offset <= ?2 \
                      ORDER BY start_offset DESC LIMIT 1), ?2) \
                 ORDER BY start_offset LIMIT ?3",
            )
            .bind(segment)
            .bind(offset_param(from))
            .bind(i64::try_from(limit - spans.len()).unwrap_or(i64::MAX))
            .fetch_all(&mut *tx)
            .await
            .map_err(backend)?;
            spans.extend(
                rows.into_iter()
                    .map(|(start, end, bytes, created_at)| BatchSpan {
                        start: offset(start),
                        end: offset(end),
                        bytes: bytes as u64,
                        created_at,
                    }),
            );
        }
        tx.commit().await.map_err(backend)?;
        Ok(spans)
    }

    /// One write transaction; the limits lock is always acquired (module docs, "Locks").
    async fn raise_floors(
        &self,
        group: &str,
        raises: &[FloorRaise],
    ) -> Result<Option<Vec<Discard>>, LogError> {
        // A replay never skips.
        if is_replay_group(group).is_some() {
            return Ok(Some(Vec::new()));
        }
        let partitions = raises
            .iter()
            .map(|r| self.inner.check(r.partition))
            .collect::<Result<Vec<_>, _>>()?;
        let mut tx = self.write().await?;
        let mut written = Vec::new();
        for (raise, p) in raises.iter().zip(partitions) {
            let to = offset_param(raise.to);
            let (committed, floor): (Option<i64>, Option<i64>) = sqlx::query_as(
                "SELECT (SELECT next_offset FROM consumer_offsets \
                         WHERE grp = ?1 AND partition = ?2), \
                        (SELECT floor_offset FROM log_floors \
                         WHERE grp = ?1 AND partition = ?2)",
            )
            .bind(group)
            .bind(p)
            .fetch_one(&mut *tx)
            .await
            .map_err(backend)?;
            if floor.is_some_and(|floor| floor >= to) {
                continue;
            }
            sqlx::query(
                "INSERT INTO log_floors (grp, partition, floor_offset, raised_at, reason) \
                 VALUES (?1, ?2, ?3, ?4, ?5) \
                 ON CONFLICT (grp, partition) DO UPDATE \
                   SET floor_offset = excluded.floor_offset, raised_at = excluded.raised_at, \
                       reason = excluded.reason \
                   WHERE log_floors.floor_offset < excluded.floor_offset",
            )
            .bind(group)
            .bind(p)
            .bind(to)
            .bind(now_micros())
            .bind(raise.reason.as_str())
            .execute(&mut *tx)
            .await
            .map_err(backend)?;
            let from = committed.unwrap_or(0).max(floor.unwrap_or(0));
            if to <= from {
                continue;
            }
            written.push(
                insert_discard(
                    &mut tx,
                    NewDiscard {
                        pipeline: group,
                        partition: p,
                        from,
                        to,
                        entries: to - from,
                        kind: DiscardKind::FloorRaised,
                        reason: raise.reason,
                        namespace: None,
                    },
                )
                .await?,
            );
        }
        tx.commit().await.map_err(backend)?;
        Ok(Some(written))
    }

    /// One write transaction: the fence's check (with `Some`) and the insert.
    async fn record_skip(
        &self,
        discard: &Discard,
        fence: Option<&OwnerFence>,
    ) -> Result<(), LogError> {
        let p = self.inner.check(discard.partition)?;
        let mut tx = self.write().await?;
        if let Some(fence) = fence {
            let current: Option<i64> = sqlx::query_scalar(
                "SELECT epoch FROM consumer_offsets WHERE grp = ?1 AND partition = ?2",
            )
            .bind(&fence.group.0)
            .bind(i64::from(fence.partition))
            .fetch_optional(&mut *tx)
            .await
            .map_err(backend)?;
            // Stored epochs are never negative; a fence epoch beyond i64 is above all of them.
            if let Some(current) = current
                .map(|c| c as u64)
                .filter(|current| *current > fence.epoch)
            {
                return Err(LogError::ConsumerFenced {
                    group: fence.group.0.clone(),
                    partition: fence.partition,
                    member: String::new(),
                    epoch: fence.epoch,
                    current,
                });
            }
        }
        insert_discard(
            &mut tx,
            NewDiscard {
                pipeline: &discard.pipeline,
                partition: p,
                from: offset_param(discard.from),
                to: offset_param(discard.to),
                entries: i64::try_from(discard.entries).unwrap_or(i64::MAX),
                kind: discard.kind,
                reason: discard.reason,
                namespace: discard.namespace.as_deref(),
            },
        )
        .await?;
        tx.commit().await.map_err(backend)
    }

    async fn discards(
        &self,
        pipeline: &str,
        after_seq: Option<i64>,
        limit: u32,
    ) -> Result<Vec<(i64, Discard)>, LogError> {
        sqlx::query_as::<_, DiscardRow>(
            "SELECT seq, pipeline, namespace, partition, from_offset, to_offset, entries, kind, \
                    reason, at \
             FROM log_discards \
             WHERE pipeline = ?1 AND (?2 IS NULL OR seq > ?2) \
             ORDER BY seq LIMIT ?3",
        )
        .bind(pipeline)
        .bind(after_seq)
        .bind(count(limit))
        .fetch_all(self.inner.db.reader())
        .await
        .map_err(backend)?
        .into_iter()
        .map(discard_row)
        .collect()
    }

    /// One write transaction: what the group held, the deletes and the audit record (as
    /// `SqliteAudit` stores a finished event: stamped by the process clock, the address as
    /// text). No floor raise can run in between (module docs, "Locks").
    async fn forget_group(&self, group: &str, by: ForgetBy) -> Result<u32, LogError> {
        let mut tx = self.write().await?;
        let held: Vec<GroupRow> = sqlx::query_as(group_usage!("c.grp = ?1"))
            .bind(group)
            .fetch_all(&mut *tx)
            .await
            .map_err(backend)?;
        let (entries, bytes) = held
            .into_iter()
            .map(group_usage)
            .fold((0u64, 0u64), |(e, b), g| (e + g.entries, b + g.bytes));
        let rows = sqlx::query("DELETE FROM consumer_offsets WHERE grp = ?1")
            .bind(group)
            .execute(&mut *tx)
            .await
            .map_err(backend)?
            .rows_affected();
        for table in [
            "DELETE FROM log_floors WHERE grp = ?1",
            "DELETE FROM log_orphans WHERE grp = ?1",
        ] {
            sqlx::query(table)
                .bind(group)
                .execute(&mut *tx)
                .await
                .map_err(backend)?;
        }
        // A janitor whose peer forgot the group first forgets nothing and audits nothing.
        if rows == 0 && by == ForgetBy::Grace {
            tx.commit().await.map_err(backend)?;
            return Ok(0);
        }
        let params = serde_json::json!({ "entries": entries, "bytes": bytes }).to_string();
        sqlx::query(
            "INSERT INTO audit \
                 (at, finished_at, actor, actor_kind, action, resource, request_id, source_addr, \
                  params, result) \
             VALUES (?1, ?1, ?2, ?3, ?4, ?5, ?6, '127.0.0.1', ?7, 'ok')",
        )
        .bind(now_micros())
        .bind(by.actor())
        .bind(by.actor_kind())
        .bind(FORGET_GROUP_ACTION)
        .bind(format!("pipeline:{group}"))
        .bind(uuid::Uuid::now_v7().to_string())
        .bind(params)
        .execute(&mut *tx)
        .await
        .map_err(backend)?;
        tx.commit().await.map_err(backend)?;
        Ok(u32::try_from(rows).unwrap_or(u32::MAX))
    }

    async fn mark_orphans(
        &self,
        orphans: &BTreeSet<String>,
        configured: &BTreeSet<String>,
    ) -> Result<Vec<(String, i64)>, LogError> {
        let now = now_micros();
        let mut tx = self.write().await?;
        for group in orphans {
            sqlx::query(
                "INSERT INTO log_orphans (grp, first_seen) VALUES (?1, ?2) \
                 ON CONFLICT (grp) DO NOTHING",
            )
            .bind(group)
            .bind(now)
            .execute(&mut *tx)
            .await
            .map_err(backend)?;
        }
        for group in configured {
            sqlx::query("DELETE FROM log_orphans WHERE grp = ?1")
                .bind(group)
                .execute(&mut *tx)
                .await
                .map_err(backend)?;
        }
        let seen: Vec<(String, i64)> =
            sqlx::query_as("SELECT grp, first_seen FROM log_orphans ORDER BY grp")
                .fetch_all(&mut *tx)
                .await
                .map_err(backend)?;
        tx.commit().await.map_err(backend)?;
        Ok(seen
            .into_iter()
            .filter(|(group, _)| orphans.contains(group))
            .collect())
    }

    /// [`SqliteLog::vacuum_in_steps`] with steps of [`CHUNK_BYTES`] of pages, then
    /// [`SqliteLog::checkpoint`] (module docs, "Space"). The vacuum lock is always acquired
    /// (module docs, "Locks"), so this is always `true`.
    async fn vacuum(&self) -> Result<bool, LogError> {
        let page_size: i64 = sqlx::query_scalar("PRAGMA page_size")
            .fetch_one(self.inner.db.reader())
            .await
            .map_err(backend)?;
        self.vacuum_in_steps(vacuum_step_pages(page_size), None)
            .await?;
        self.checkpoint().await?;
        Ok(true)
    }

    async fn orphans(&self) -> Result<Vec<(String, i64)>, LogError> {
        sqlx::query_as("SELECT grp, first_seen FROM log_orphans ORDER BY grp")
            .fetch_all(self.inner.db.reader())
            .await
            .map_err(backend)
    }

    async fn discarded_entries(&self, pipeline: &str) -> Result<u64, LogError> {
        let entries: i64 = sqlx::query_scalar(
            "SELECT coalesce(sum(entries), 0) FROM log_discards \
             WHERE pipeline = ?1 AND kind = 'skipped'",
        )
        .bind(pipeline)
        .fetch_one(self.inner.db.reader())
        .await
        .map_err(backend)?;
        Ok(u64::try_from(entries).unwrap_or(0))
    }

    /// The database's pages (`page_count * page_size`) plus the `-wal` file's size on disk.
    async fn physical_bytes(&self) -> Result<u64, LogError> {
        let pages: i64 = sqlx::query_scalar(
            "SELECT page_count * page_size FROM pragma_page_count(), pragma_page_size()",
        )
        .fetch_one(self.inner.db.reader())
        .await
        .map_err(backend)?;
        let mut wal = self.inner.db.path().as_os_str().to_owned();
        wal.push("-wal");
        let wal = match std::fs::metadata(&wal) {
            Ok(meta) => meta.len(),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => 0,
            Err(e) => return Err(backend(e)),
        };
        Ok(u64::try_from(pages).unwrap_or(0).saturating_add(wal))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

    use tokio::sync::Notify;
    use tokio::time::Instant;
    use walle_core::SourceId;
    use walle_core::log::{ConsumerGroup, ConsumerLease, LogNamespaces, LogStore, WriterLease};

    use super::*;
    use crate::db::{OpenOptions, SqliteDb};
    use crate::migrations;
    use crate::url::SqliteUrl;

    /// Everything in one transaction, as before chunking.
    const WHOLE: Chunk = Chunk {
        batches: u32::MAX,
        bytes: i64::MAX,
    };

    async fn fresh(partitions: u32) -> (tempfile::TempDir, SqliteLog) {
        let dir = tempfile::tempdir().unwrap();
        let url = SqliteUrl {
            path: dir.path().join("walle.db"),
        };
        let db = SqliteDb::open(
            &url,
            OpenOptions {
                create: true,
                readers: 4,
            },
        )
        .await
        .unwrap();
        migrations::apply(&db).await.unwrap();
        (dir, SqliteLog::open(db, partitions).await.unwrap())
    }

    fn writer() -> WriterLease {
        WriterLease {
            writer: "reader:src".into(),
            epoch: 1,
        }
    }

    fn consumer() -> ConsumerLease {
        ConsumerLease {
            member: "m".into(),
            epoch: 1,
        }
    }

    /// `batches` batches of `size` changes appended to `view`'s partition 0.
    async fn fill(view: &dyn LogStore, batches: u64, size: u64, lsn: &mut u64) {
        for _ in 0..batches {
            let changes = (0..size)
                .map(|i| walle_testkit::change("src", *lsn + i, (*lsn + i) as i64))
                .collect();
            *lsn += size;
            view.append(&writer(), 0, changes).await.unwrap();
        }
    }

    async fn physical(log: &SqliteLog, namespace: &str) -> u32 {
        log.namespaces()
            .await
            .unwrap()
            .into_iter()
            .find(|ns| ns.id == namespace)
            .unwrap()
            .physical(0)
    }

    /// The trim of a log with a group committed at 50 (of 100 entries in batches of 5), in
    /// chunks of `chunk`, at most `max` batches.
    async fn bounded_by_a_group(chunk: Chunk, max: u32) -> (Trimmed, LogUsage) {
        let (_dir, log) = fresh(1).await;
        let view = log.open(&SourceId::from("src")).await.unwrap();
        let mut lsn = 1;
        fill(&*view, 20, 5, &mut lsn).await;
        let g = ConsumerGroup("g".into());
        view.join(&g, &consumer(), 0).await.unwrap();
        view.commit(&g, &consumer(), 0, Offset(50)).await.unwrap();
        let p = physical(&log, "src").await;
        let trimmed = log
            .trim_in_chunks(p, Duration::ZERO, max, None, chunk, None)
            .await
            .unwrap();
        let mut usage = log.usage().await.unwrap();
        for part in &mut usage.partitions {
            part.oldest = None;
        }
        for group in &mut usage.groups {
            group.oldest = None;
        }
        usage.now = 0;
        (trimmed, usage)
    }

    /// A trim in several chunks ends where the one-transaction trim does, with the same totals:
    /// chunked by batch count, by bytes (one batch a chunk), and bounded by `max_batches` across
    /// chunks.
    #[tokio::test]
    async fn chunked_trim_matches_one_transaction() {
        let (whole, whole_usage) = bounded_by_a_group(WHOLE, u32::MAX).await;
        assert_eq!(
            (whole.batches, whole.entries, whole.start),
            (10, 50, Offset(50))
        );
        for chunk in [
            Chunk {
                batches: 3,
                bytes: i64::MAX,
            },
            Chunk {
                batches: u32::MAX,
                bytes: 1,
            },
        ] {
            let (trimmed, usage) = bounded_by_a_group(chunk, u32::MAX).await;
            assert_eq!(trimmed, whole, "{chunk:?}");
            assert_eq!(usage, whole_usage, "{chunk:?}");
        }
        let (whole, _) = bounded_by_a_group(WHOLE, 7).await;
        let (chunked, usage) = bounded_by_a_group(
            Chunk {
                batches: 3,
                bytes: i64::MAX,
            },
            7,
        )
        .await;
        assert_eq!((chunked.batches, chunked.start), (7, Offset(35)));
        assert_eq!(chunked, whole);
        assert_eq!(usage.partitions[1].start, Offset(35));
    }

    /// An `unconsumed`-bounded trim in chunks records one discard per chunk, which together
    /// cover what the one-transaction trim's single discard does; the returned discard spans
    /// them.
    #[tokio::test]
    async fn chunked_unconsumed_trim_records_a_discard_per_chunk() {
        let bound = UnconsumedBound {
            to: Offset(42),
            reason: LimitKind::Bytes,
        };
        let mut results = Vec::new();
        for chunk in [
            WHOLE,
            Chunk {
                batches: 2,
                bytes: i64::MAX,
            },
        ] {
            let (_dir, log) = fresh(1).await;
            let view = log.open(&SourceId::from("src")).await.unwrap();
            let mut lsn = 1;
            fill(&*view, 20, 5, &mut lsn).await;
            let p = physical(&log, "src").await;
            let mut trimmed = log
                .trim_in_chunks(p, Duration::ZERO, u32::MAX, Some(bound), chunk, None)
                .await
                .unwrap();
            trimmed.discard.as_mut().unwrap().at = 0;
            let rows = log.discards("", None, 100).await.unwrap();
            let start = log.usage().await.unwrap().partitions[1].start;
            results.push((trimmed, rows, start));
        }
        let (whole, whole_rows, whole_start) = &results[0];
        let (chunked, rows, start) = &results[1];
        assert_eq!((whole.batches, whole.start), (8, Offset(40)));
        assert_eq!(chunked, whole);
        assert_eq!(start, whole_start);
        assert_eq!(whole_rows.len(), 1);
        assert_eq!(rows.len(), 4, "{rows:?}");
        // Contiguous, in order, adding up to the single record.
        let mut next = whole_rows[0].1.from;
        for (_, d) in rows {
            assert_eq!(d.from, next, "{rows:?}");
            assert_eq!(d.entries, d.to.0 - d.from.0);
            assert_eq!(d.namespace.as_deref(), Some("src"));
            next = d.to;
        }
        assert_eq!(next, whole_rows[0].1.to);
    }

    /// The database's free pages.
    async fn free_pages(log: &SqliteLog) -> i64 {
        sqlx::query_scalar("PRAGMA freelist_count")
            .fetch_one(log.inner.db.reader())
            .await
            .unwrap()
    }

    /// E9: the vacuum is a run of short write transactions, as the trim is. A free list of many
    /// steps' worth is given back in steps of `STEP` pages, and an append loop running beside it
    /// commits between every two steps (the seam waits for one) with no append waiting long. One
    /// transaction for the whole free list never reaches the seam.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn appends_commit_while_a_large_vacuum_runs() {
        const STEP: u32 = 8;
        let (_dir, log) = fresh(1).await;
        let log = Arc::new(log);
        let view = log.open(&SourceId::from("src")).await.unwrap();
        let mut lsn = 1;
        fill(&*view, 300, 20, &mut lsn).await;
        let g = ConsumerGroup("g".into());
        view.join(&g, &consumer(), 0).await.unwrap();
        view.commit(&g, &consumer(), 0, Offset(6000)).await.unwrap();
        let p = physical(&log, "src").await;
        let trimmed = log
            .trim_in_chunks(p, Duration::ZERO, u32::MAX, None, Chunk::DEFAULT, None)
            .await
            .unwrap();
        assert_eq!(trimmed.batches, 300);
        let free = free_pages(&log).await;
        assert!(
            free >= 20 * i64::from(STEP),
            "only {free} free pages: too few steps to test"
        );

        let appended = Arc::new(AtomicU64::new(0));
        let notify = Arc::new(Notify::new());
        let stop = Arc::new(AtomicBool::new(false));
        let appender = {
            let (view, appended, notify, stop) = (
                Arc::clone(&view),
                Arc::clone(&appended),
                Arc::clone(&notify),
                Arc::clone(&stop),
            );
            tokio::spawn(async move {
                let mut slowest = Duration::ZERO;
                while !stop.load(Ordering::Relaxed) {
                    let started = Instant::now();
                    fill(&*view, 1, 1, &mut lsn).await;
                    slowest = slowest.max(started.elapsed());
                    appended.fetch_add(1, Ordering::SeqCst);
                    notify.notify_waiters();
                }
                slowest
            })
        };

        let seams = Arc::new(AtomicU64::new(0));
        let mut between = {
            let (appended, notify, seams) = (
                Arc::clone(&appended),
                Arc::clone(&notify),
                Arc::clone(&seams),
            );
            move || -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>> {
                let (appended, notify, seams) = (
                    Arc::clone(&appended),
                    Arc::clone(&notify),
                    Arc::clone(&seams),
                );
                Box::pin(async move {
                    seams.fetch_add(1, Ordering::SeqCst);
                    let before = appended.load(Ordering::SeqCst);
                    tokio::time::timeout(Duration::from_secs(5), async {
                        while appended.load(Ordering::SeqCst) <= before {
                            let waiting = notify.notified();
                            if appended.load(Ordering::SeqCst) > before {
                                break;
                            }
                            waiting.await;
                        }
                    })
                    .await
                    .expect("an append commits between two vacuum steps");
                })
            }
        };
        let steps = log.vacuum_in_steps(STEP, Some(&mut between)).await.unwrap();
        let during = appended.load(Ordering::SeqCst);
        stop.store(true, Ordering::Relaxed);
        let slowest = appender.await.unwrap();

        let seams = seams.load(Ordering::SeqCst);
        assert!(steps >= 10, "{steps} vacuum steps for {free} free pages");
        assert!(seams + 1 >= steps, "{seams} pauses in {steps} steps");
        assert!(
            during >= seams,
            "{during} appends committed during the vacuum"
        );
        assert!(
            slowest < Duration::from_secs(5),
            "an append waited {slowest:?}"
        );
        assert_eq!(free_pages(&log).await, 0, "the free list is given back");
        eprintln!(
            "{free} free pages, {steps} steps, {during} appends during the vacuum, slowest \
             {slowest:?}"
        );
    }

    /// The `-wal` file's size on disk.
    fn wal_bytes(log: &SqliteLog) -> u64 {
        let mut wal = log.inner.db.path().as_os_str().to_owned();
        wal.push("-wal");
        std::fs::metadata(std::path::Path::new(&wal)).map_or(0, |m| m.len())
    }

    /// E9: the vacuum's checkpoint never waits for a reader. With a read transaction open, the
    /// vacuum returns at once (a `TRUNCATE` checkpoint would wait up to the 5 s busy timeout for
    /// it, holding new writers back) and leaves the `-wal` file; the next vacuum, with the reader
    /// gone, empties it.
    #[tokio::test]
    async fn vacuum_checkpoint_does_not_wait_for_a_reader() {
        let (_dir, log) = fresh(1).await;
        let view = log.open(&SourceId::from("src")).await.unwrap();
        let mut lsn = 1;
        fill(&*view, 100, 20, &mut lsn).await;
        let g = ConsumerGroup("g".into());
        view.join(&g, &consumer(), 0).await.unwrap();
        view.commit(&g, &consumer(), 0, Offset(2000)).await.unwrap();
        let p = physical(&log, "src").await;
        log.trim_in_chunks(p, Duration::ZERO, u32::MAX, None, Chunk::DEFAULT, None)
            .await
            .unwrap();
        assert!(free_pages(&log).await > 0);

        let mut reader = log.inner.db.reader().begin().await.unwrap();
        let _: i64 = sqlx::query_scalar("SELECT count(*) FROM log_batches")
            .fetch_one(&mut *reader)
            .await
            .unwrap();
        let started = Instant::now();
        assert!(log.vacuum().await.unwrap());
        let took = started.elapsed();
        assert!(
            took < Duration::from_millis(2500),
            "the vacuum took {took:?}"
        );
        assert_eq!(free_pages(&log).await, 0);
        assert!(
            wal_bytes(&log) > 0,
            "the -wal file was emptied under a reader"
        );
        reader.rollback().await.unwrap();

        assert!(log.vacuum().await.unwrap());
        assert_eq!(wal_bytes(&log), 0, "the next vacuum empties the -wal file");
    }

    /// Appends interleave with a trim of many chunks: between two chunks the writer is free, and
    /// an append loop running beside the trim commits there (the seam waits for one) without
    /// any append waiting a second. One transaction for the whole trim never reaches the seam.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn appends_commit_while_a_large_trim_runs() {
        let (_dir, log) = fresh(1).await;
        let log = Arc::new(log);
        let view = log.open(&SourceId::from("src")).await.unwrap();
        let mut lsn = 1;
        fill(&*view, 60, 20, &mut lsn).await;
        let g = ConsumerGroup("g".into());
        view.join(&g, &consumer(), 0).await.unwrap();
        view.commit(&g, &consumer(), 0, Offset(1200)).await.unwrap();
        let p = physical(&log, "src").await;

        let appended = Arc::new(AtomicU64::new(0));
        let notify = Arc::new(Notify::new());
        let stop = Arc::new(AtomicBool::new(false));
        let appender = {
            let (view, appended, notify, stop) = (
                Arc::clone(&view),
                Arc::clone(&appended),
                Arc::clone(&notify),
                Arc::clone(&stop),
            );
            tokio::spawn(async move {
                let mut slowest = Duration::ZERO;
                while !stop.load(Ordering::Relaxed) {
                    let started = Instant::now();
                    fill(&*view, 1, 1, &mut lsn).await;
                    slowest = slowest.max(started.elapsed());
                    appended.fetch_add(1, Ordering::SeqCst);
                    notify.notify_waiters();
                }
                slowest
            })
        };

        let seams = Arc::new(AtomicU64::new(0));
        let mut between = {
            let (appended, notify, seams) = (
                Arc::clone(&appended),
                Arc::clone(&notify),
                Arc::clone(&seams),
            );
            move || -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>> {
                let (appended, notify, seams) = (
                    Arc::clone(&appended),
                    Arc::clone(&notify),
                    Arc::clone(&seams),
                );
                Box::pin(async move {
                    seams.fetch_add(1, Ordering::SeqCst);
                    let before = appended.load(Ordering::SeqCst);
                    tokio::time::timeout(Duration::from_secs(5), async {
                        while appended.load(Ordering::SeqCst) <= before {
                            let waiting = notify.notified();
                            if appended.load(Ordering::SeqCst) > before {
                                break;
                            }
                            waiting.await;
                        }
                    })
                    .await
                    .expect("an append commits between two chunks");
                })
            }
        };
        let chunk = Chunk {
            batches: 4,
            bytes: i64::MAX,
        };
        let trimmed = log
            .trim_in_chunks(p, Duration::ZERO, u32::MAX, None, chunk, Some(&mut between))
            .await
            .unwrap();
        let during = appended.load(Ordering::SeqCst);
        stop.store(true, Ordering::Relaxed);
        let slowest = appender.await.unwrap();

        assert_eq!((trimmed.batches, trimmed.start), (60, Offset(1200)));
        let seams = seams.load(Ordering::SeqCst);
        assert!(seams >= 14, "{seams} pauses between chunks");
        assert!(
            during >= seams,
            "{during} appends committed during the trim"
        );
        assert!(
            slowest < Duration::from_secs(1),
            "an append waited {slowest:?}"
        );
        eprintln!(
            "{seams} chunk boundaries, {during} appends during the trim, slowest {slowest:?}"
        );
    }

    /// The work of measuring what a replay holds grows with the logarithm of the log, not with
    /// what the replay holds: 32 times the batches cost less than twice the steps.
    #[tokio::test]
    async fn replay_holds_read_few_batches() {
        const HOUR: i64 = 3_600_000_000;
        let mut steps = Vec::new();
        for n in [500_i64, 16_000] {
            let (_dir, log) = fresh(1).await;
            let view = log.open(&SourceId::from("src")).await.unwrap();
            let lease = ConsumerLease {
                member: "m".into(),
                epoch: 1,
            };
            // Physical partition 1, one batch of one byte a minute, the last one now.
            for statement in [
                "WITH RECURSIVE i (i) AS (SELECT 0 UNION ALL SELECT i + 1 FROM i WHERE i + 1 < ?1) \
                 INSERT INTO log_batches \
                     (partition, start_offset, end_offset, start_byte, payload, created_at) \
                 SELECT 1, i, i + 1, i, x'00', ?2 - (?1 - 1 - i) * 60000000 FROM i",
                "UPDATE log_heads SET next_offset = ?1, next_byte = ?1 WHERE partition = 1 AND ?2",
            ] {
                sqlx::query(statement)
                    .bind(n)
                    .bind(now_micros())
                    .execute(log.inner.db.writer())
                    .await
                    .unwrap();
            }
            for (group, at) in [("p", n), ("p~rp-1", 0)] {
                let group = ConsumerGroup(group.into());
                let at = Offset(at as u64);
                view.join_at(&group, &lease, 0, at).await.unwrap();
            }
            let held = log.replay_holds(Duration::from_secs(3600)).await.unwrap();
            let expected = (n - 60) as u64;
            assert!(held[0].entries.abs_diff(expected) <= 1, "{held:?}");
            assert_eq!(held[0].bytes, held[0].entries);

            let count = Arc::new(AtomicU64::new(0));
            let mut conn = log.inner.db.reader().acquire().await.unwrap();
            let counted = Arc::clone(&count);
            conn.lock_handle()
                .await
                .unwrap()
                .set_progress_handler(1, move || {
                    counted.fetch_add(1, Ordering::Relaxed);
                    true
                });
            sqlx::query(REPLAY_HOLDS)
                .bind(HOUR)
                .bind(now_micros() - HOUR)
                .fetch_all(&mut *conn)
                .await
                .unwrap();
            conn.lock_handle().await.unwrap().remove_progress_handler();
            steps.push(count.load(Ordering::Relaxed));
        }
        assert!(steps[0] > 0 && steps[1] < 2 * steps[0], "{steps:?}");
    }
}
