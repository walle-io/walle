//! `LogRetention` for [`PgLog`]: usage, trims, floors, discards, orphans and `VACUUM`, in schema
//! `walle` of the system DB (tables of migrations 0001 and 0015, and `walle.audit`). Locks and
//! their order are in the module docs of `postgres.rs` ("Lock order", "Retention").
//!
//! Every statement runs on the read pool. Times are read back as unix microseconds of the
//! database's clock.

use std::collections::BTreeSet;
use std::future::Future;
use std::time::Duration;

use async_trait::async_trait;
use sqlx::Transaction;
use sqlx::pool::PoolConnection;
use sqlx::postgres::Postgres;
use sqlx::types::Json;
use tokio::sync::oneshot;
use walle_core::log::{LogError, Offset, SHARED_NAMESPACE};
use walle_core::parking::OwnerFence;
use walle_core::retention::{
    BatchSpan, Discard, DiscardKind, FORGET_GROUP_ACTION, FloorRaise, ForgetBy, GroupUsage,
    LimitKind, LogRetention, LogUsage, PartitionUsage, ReplayHold, Trimmed, UnconsumedBound,
    is_replay_group,
};

use crate::postgres::{
    BEGIN, LIMITS_LOCK_CLASS, PgLog, TRIM_LOCK_CLASS, VACUUM_LOCK_CLASS, backend, fenced_by,
    offset, offset_param,
};

/// `timestamptz` column `$t` as unix microseconds.
macro_rules! micros {
    ($t:literal) => {
        concat!("(extract(epoch FROM ", $t, ") * 1000000)::int8")
    };
}

/// The first batch of physical partition `$p` from `m.m` on: the one containing it (the last
/// starting at or before it, if it ends after it), else the first starting after it, as
/// `(start_offset, start_byte, created_at)`. Both are one index probe bounded below by `$lo` (the
/// partition's log start, as the trim is), so neither scans what lies between the log start and
/// `m.m` nor walks dead index entries left of the start. `$when` gates both probes.
macro_rules! first_batch {
    ($p:literal, $lo:literal, $when:literal) => {
        concat!(
            "(SELECT start_offset, start_byte, created_at FROM ( \
                 SELECT start_offset, end_offset, start_byte, created_at \
                 FROM walle.log_batches \
                 WHERE ",
            $when,
            " AND partition = ",
            $p,
            " AND start_offset >= ",
            $lo,
            " \
                   AND start_offset <= m.m \
                 ORDER BY start_offset DESC LIMIT 1) containing \
             WHERE containing.end_offset > m.m) \
             UNION ALL \
             (SELECT start_offset, start_byte, created_at FROM walle.log_batches \
              WHERE ",
            $when,
            " AND partition = ",
            $p,
            " AND start_offset >= ",
            $lo,
            " \
                AND start_offset > m.m \
              ORDER BY start_offset LIMIT 1)"
        )
    };
}

/// One row per `(group, partition)` with a committed offset matching `$cond`, measured on the
/// group's stream from `m = max(committed, floor)` (decision N2): `grp, partition, namespace,
/// committed, floor, entries, shared_entries, bytes, oldest`. The stream is the shared partition
/// below `E_i` (`log_legacy`), then the namespace's physical partition; a row with no namespace
/// reads the shared partition only. Entries count to the stream's head, `shared_entries` the part
/// below `E_i`. The backlog's first batch is the stream's first from `m`: in the shared segment
/// while `m < E_i`, else in the namespace's. Namespace bytes continue the shared range's, so the
/// head's `next_byte` less that batch's `start_byte` counts both segments.
macro_rules! group_usage {
    ($cond:literal) => {
        concat!(
            "SELECT c.grp, c.partition, c.namespace, c.next_offset AS committed, \
                    f.floor_offset AS floor, \
                    GREATEST(h.next_offset - m.m, 0) AS entries, \
                    GREATEST(LEAST(h.next_offset, m.e) - m.m, 0) AS shared_entries, \
                    COALESCE(h.next_byte - first.start_byte, 0) AS bytes, ",
            micros!("first.created_at"),
            " AS oldest \
             FROM walle.consumer_offsets c \
             LEFT JOIN walle.log_namespaces n ON n.namespace = c.namespace \
             CROSS JOIN LATERAL (SELECT COALESCE(n.base, 0) + c.partition AS p) phys \
             JOIN walle.log_heads h ON h.partition = phys.p \
             LEFT JOIN walle.log_legacy l ON l.partition = c.partition \
             LEFT JOIN walle.log_floors f ON f.grp = c.grp AND f.partition = c.partition \
             LEFT JOIN walle.log_starts ss ON ss.partition = c.partition \
             LEFT JOIN walle.log_starts s ON s.partition = phys.p \
             CROSS JOIN LATERAL (SELECT GREATEST(c.next_offset, COALESCE(f.floor_offset, 0)) AS m, \
                                        COALESCE(l.end_offset, 0) AS e, \
                                        COALESCE(ss.start_offset, 0) AS shared_lo, \
                                        COALESCE(s.start_offset, 0) AS lo) m \
             LEFT JOIN LATERAL ( \
                 SELECT start_byte, created_at FROM (",
            first_batch!("c.partition", "m.shared_lo", "(m.m < m.e OR phys.p = c.partition)"),
            " UNION ALL ",
            first_batch!("phys.p", "m.lo", "phys.p <> c.partition"),
            " ) candidates ORDER BY start_offset LIMIT 1 \
             ) first ON true \
             WHERE ",
            $cond
        )
    };
}

/// What each replay group alone holds ([`ReplayHold`]), a row per consumer row of one: group,
/// logical partition, namespace, entries, bytes. `$1` is `keep` in microseconds.
///
/// `seg` is each of the two segments of a row's stream. In it, `first` is the batch the replay
/// needs first: the one containing `max(cursor, log start)`, none when the segment ends before it.
/// `needed` is where the pipelines' groups reading the segment are, by the rule of a trim (none:
/// the head, or 0 in the shared range, which a trim then keeps), and `past` the batch containing
/// it, or the head. `stop` is where the run from `first` ends: at `past`, or with a `keep` at the
/// first batch before it that is younger. That one is found by a binary search over the offsets
/// ([`ReplayHold`] says what it finds when append times are out of order): every step probes the
/// batch containing the middle and leaves at most half the offsets, so the statement reads some
/// tens of batches per consumer row whatever the replay holds. Batches are gap-free, so the
/// offsets and `start_byte`s at the two ends count what is between.
pub(crate) const REPLAY_HOLDS: &str = "\
    SELECT r.grp, r.partition, r.namespace, \
           COALESCE(sum(held.entries), 0)::int8, COALESCE(sum(held.bytes), 0)::int8 \
    FROM walle.consumer_offsets r \
    JOIN walle.log_namespaces n ON n.namespace = r.namespace \
    CROSS JOIN LATERAL ( \
        VALUES (r.partition, true), (n.base + r.partition, false)) AS seg (p, shared) \
    LEFT JOIN LATERAL ( \
        SELECT stop.start_offset - first.start_offset AS entries, \
               stop.start_byte - first.start_byte AS bytes \
        FROM walle.log_heads h \
        JOIN walle.log_starts s ON s.partition = h.partition \
        CROSS JOIN LATERAL ( \
            SELECT COALESCE(min(GREATEST(c.next_offset, COALESCE(f.floor_offset, 0))), \
                            CASE WHEN seg.shared THEN 0 ELSE h.next_offset END) AS pos \
            FROM walle.consumer_offsets c \
            LEFT JOIN walle.log_floors f ON f.grp = c.grp AND f.partition = c.partition \
            WHERE c.partition = r.partition AND c.grp NOT LIKE '%~%' \
              AND (seg.shared OR c.namespace IS NULL OR c.namespace = r.namespace)) needed \
        CROSS JOIN LATERAL ( \
            SELECT start_offset, end_offset, start_byte FROM walle.log_batches \
            WHERE partition = seg.p AND start_offset >= s.start_offset \
              AND start_offset <= GREATEST(r.next_offset, s.start_offset) \
            ORDER BY start_offset DESC LIMIT 1) first \
        CROSS JOIN LATERAL ( \
            SELECT start_offset, start_byte FROM ( \
                (SELECT start_offset, start_byte FROM ( \
                     SELECT start_offset, end_offset, start_byte FROM walle.log_batches \
                     WHERE partition = seg.p AND start_offset >= first.start_offset \
                       AND start_offset <= needed.pos \
                     ORDER BY start_offset DESC LIMIT 1) containing \
                 WHERE containing.end_offset > needed.pos) \
                UNION ALL \
                SELECT h.next_offset, h.next_byte) ends \
            ORDER BY start_offset LIMIT 1) past \
        CROSS JOIN LATERAL ( \
            WITH RECURSIVE search (lo, hi, hi_byte) AS ( \
                SELECT first.start_offset, past.start_offset, past.start_byte \
                UNION ALL \
                SELECT CASE WHEN mid.young THEN s.lo ELSE mid.end_offset END, \
                       CASE WHEN mid.young THEN mid.start_offset ELSE s.hi END, \
                       CASE WHEN mid.young THEN mid.start_byte ELSE s.hi_byte END \
                FROM search s \
                CROSS JOIN LATERAL ( \
                    SELECT start_offset, end_offset, start_byte, \
                           created_at > now() - $1 * interval '1 microsecond' AS young \
                    FROM walle.log_batches \
                    WHERE partition = seg.p AND start_offset >= s.lo \
                      AND start_offset <= (s.lo + s.hi) / 2 \
                    ORDER BY start_offset DESC LIMIT 1) mid \
                WHERE $1 > 0 AND s.lo < s.hi) \
            SELECT hi AS start_offset, hi_byte AS start_byte FROM search \
            ORDER BY hi - lo LIMIT 1) stop \
        WHERE h.partition = seg.p AND first.end_offset > r.next_offset \
          AND needed.pos > first.start_offset \
    ) held ON true \
    WHERE r.grp LIKE '%~%' \
    GROUP BY r.grp, r.partition, r.namespace \
    ORDER BY r.grp COLLATE \"C\", r.partition";

/// A row of [`PgLog::usage`]'s statement: kind 0 is a partition (`a` its start, `b` its end),
/// kind 1 a group (`a` committed, `b` floor).
type UsageRow = (
    i32,
    i32,
    Option<String>,
    Option<String>,
    i64,
    Option<i64>,
    i64,
    i64,
    i64,
    Option<i64>,
    i64,
);

/// A `log_discards` row as [`discard_row`] decodes it.
type DiscardRow = (
    i64,
    String,
    Option<String>,
    i32,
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

/// Insert a discard (`$1..$8`: pipeline, partition, from, to, entries, kind, reason,
/// namespace), returning a [`DiscardRow`]. A NULL namespace records the namespace of the
/// pipeline's consumer row in the partition, if any.
const INSERT_DISCARD: &str = concat!(
    "INSERT INTO walle.log_discards \
         (pipeline, partition, from_offset, to_offset, entries, kind, reason, namespace) \
     VALUES ($1, $2, $3, $4, $5, $6, $7, COALESCE($8::text, \
         (SELECT namespace FROM walle.consumer_offsets WHERE grp = $1 AND partition = $2))) \
     RETURNING seq, pipeline, namespace, partition, from_offset, to_offset, entries, kind, \
               reason, ",
    micros!("at")
);

/// A pipeline's discards after a sequence number, oldest first, as [`DiscardRow`]s.
const SELECT_DISCARDS: &str = concat!(
    "SELECT seq, pipeline, namespace, partition, from_offset, to_offset, entries, kind, reason, ",
    micros!("at"),
    " FROM walle.log_discards \
     WHERE pipeline = $1 AND ($2::int8 IS NULL OR seq > $2) \
     ORDER BY seq LIMIT $3"
);

fn count(value: u32) -> i64 {
    i64::from(value)
}

/// A pooled connection that holds the vacuum lock: closed instead of returned to the pool unless
/// [`release`](Self::release)d, so a lock it may still hold (an unlock that failed, a cancelled
/// `vacuum`) ends with its session.
struct VacuumConnection(Option<PoolConnection<Postgres>>);

impl VacuumConnection {
    fn conn(&mut self) -> &mut PoolConnection<Postgres> {
        self.0.as_mut().expect("held until released or dropped")
    }

    /// Return the connection to the pool: it holds no lock.
    fn release(mut self) {
        self.0.take();
    }
}

impl Drop for VacuumConnection {
    fn drop(&mut self) {
        if let Some(conn) = self.0.take() {
            // Dropping the detached connection closes its socket, which ends the session.
            drop(conn.detach());
        }
    }
}

/// Move physical partition `p`'s log start to `start` and record what the trim deleted
/// (`walle_core::log::Deleted`), for replays of a time range: `newest` is its newest append time.
///
/// If the start before was not a `recorded` one, an older version had moved it, and what that
/// deleted was appended by now, by a clock read under this trim's locks. That time never moves
/// back, and is not below `newest`: where the clock was set back, those are what is known of the
/// times it had before.
async fn record_trim(
    tx: &mut Transaction<'_, Postgres>,
    p: i32,
    start: i64,
    newest: Option<i64>,
    recorded: bool,
) -> Result<(), LogError> {
    sqlx::query(concat!(
        "UPDATE walle.log_starts \
         SET start_offset = $2, trimmed_to = $2, \
             trimmed_newest_us = GREATEST(trimmed_newest_us, $3), \
             trimmed_unrecorded_us = CASE WHEN $4 THEN trimmed_unrecorded_us \
                 ELSE GREATEST(trimmed_unrecorded_us, $3, ",
        micros!("clock_timestamp()"),
        ") END \
         WHERE partition = $1"
    ))
    .bind(p)
    .bind(start)
    .bind(newest)
    .bind(recorded)
    .execute(&mut **tx)
    .await
    .map_err(backend)?;
    Ok(())
}

impl PgLog {
    /// [`trim`](LogRetention::trim) (with no `unconsumed_to`) holding its transaction open: once
    /// it has deleted and moved the log start, it sends on `held` and waits for `release` before
    /// committing. A test hook for showing what a trim in flight does (and does not) block.
    #[doc(hidden)]
    pub async fn trim_holding(
        &self,
        partition: u32,
        keep: Duration,
        max_batches: u32,
        held: oneshot::Sender<()>,
        release: impl Future<Output = ()> + Send,
    ) -> Result<Option<Trimmed>, LogError> {
        self.trim_with(partition, keep, max_batches, None, Some((held, release)))
            .await
    }

    /// The trim (module docs of `postgres.rs`, "Retention"), in one READ COMMITTED transaction:
    /// the trim lock, then the `log_starts` rows (a namespace partition's shared one first,
    /// shared, as a join takes them), then the groups' needs, never a `log_heads` row.
    /// `partition` is physical.
    async fn trim_with<F: Future<Output = ()> + Send>(
        &self,
        partition: u32,
        keep: Duration,
        max_batches: u32,
        unconsumed: Option<UnconsumedBound>,
        hold: Option<(oneshot::Sender<()>, F)>,
    ) -> Result<Option<Trimmed>, LogError> {
        let p = i32::try_from(partition).map_err(|_| LogError::NoSuchPartition(partition))?;
        let per_namespace = self.inner.partitions;
        // `connect` bounds the count by `i32::MAX`.
        let logical = (partition % per_namespace) as i32;
        let shared = partition < per_namespace;
        let mut tx = self.read_pool().begin_with(BEGIN).await.map_err(backend)?;
        // 1. One trim of a partition at a time; another process's trim is skipped, not awaited.
        let locked: bool = sqlx::query_scalar("SELECT pg_try_advisory_xact_lock($1, $2)")
            .bind(TRIM_LOCK_CLASS)
            .bind(p)
            .fetch_one(&mut *tx)
            .await
            .map_err(backend)?;
        if !locked {
            tx.rollback().await.map_err(backend)?;
            return Ok(None);
        }
        // 2. The log start, locked: a join (FOR SHARE) either committed before this, and its
        // group is read below, or waits for this transaction and then joins at the new start.
        // A namespace partition's shared row is locked first (shared), in the order a join or
        // claim locks the two, so no cycle forms with them.
        if !shared {
            sqlx::query("SELECT 1 FROM walle.log_starts WHERE partition = $1 FOR SHARE")
                .bind(logical)
                .execute(&mut *tx)
                .await
                .map_err(backend)?;
        }
        // Whether the start is the recorded one, or without a record the one the partition was
        // created at (0, or `E_i` for a namespace's). Another was left by an older version, which
        // records nothing.
        let row: Option<(i64, String, bool)> = sqlx::query_as(
            "SELECT s.start_offset, n.namespace, \
                    COALESCE(s.start_offset = COALESCE(s.trimmed_to, CASE WHEN $3 THEN 0 ELSE \
                        (SELECT end_offset FROM walle.log_legacy WHERE partition = $2) END), false) \
             FROM walle.log_starts s \
             JOIN walle.log_namespaces n ON n.base = $1 - $2 \
             WHERE s.partition = $1 FOR UPDATE OF s",
        )
        .bind(p)
        .bind(logical)
        .bind(shared)
        .fetch_optional(&mut *tx)
        .await
        .map_err(backend)?;
        let Some((start, namespace, recorded)) = row else {
            return Err(LogError::Backend(
                format!("partition {partition} has no log start").into(),
            ));
        };
        // 3. What every group still needs, read after the lock (READ COMMITTED: this statement's
        // snapshot includes every join that committed before the lock was granted). Decision N6:
        // a shared partition is bounded by every group of its logical partition (each one's
        // stream holds it; a position past `E_i` lets it go to its end, which no batch passes),
        // a namespace's by its own groups and the groups that have no namespace yet (a group
        // still below `E_i` holds it at its start).
        let needed: Option<i64> = sqlx::query_scalar(
            "SELECT min(GREATEST(c.next_offset, COALESCE(f.floor_offset, 0))) \
             FROM walle.consumer_offsets c \
             LEFT JOIN walle.log_floors f ON f.grp = c.grp AND f.partition = c.partition \
             LEFT JOIN walle.log_namespaces n ON n.namespace = c.namespace \
             WHERE c.partition = $2 \
               AND ($3 OR c.namespace IS NULL OR n.base + c.partition = $1)",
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
        // 4 and 5. At most `max_batches` batches from the start that end at or before `needed`,
        // in offset order (bounded on both sides by the primary key, so dead index entries left
        // of the start are not rescanned); with `keep`, only the run of them from the start
        // appended at least `keep` ago (`created_at` is the appending transaction's start, so it
        // is not ordered by offset, and a younger batch stops the run).
        let keep_micros = i64::try_from(keep.as_micros()).unwrap_or(i64::MAX);
        let hi: Option<i64> = sqlx::query_scalar(
            "SELECT max(end_offset) FROM ( \
                 SELECT end_offset, \
                        bool_and($4 = 0 OR created_at <= now() - $4 * interval '1 microsecond') \
                            OVER (ORDER BY start_offset) AS old \
                 FROM (SELECT start_offset, end_offset, created_at FROM walle.log_batches \
                       WHERE partition = $1 AND start_offset >= $2 AND start_offset < $3 \
                         AND end_offset <= $3 \
                       ORDER BY start_offset LIMIT $5) candidates \
             ) run WHERE old",
        )
        .bind(p)
        .bind(start)
        .bind(needed)
        .bind(keep_micros)
        .bind(count(max_batches))
        .fetch_one(&mut *tx)
        .await
        .map_err(backend)?;
        let mut trimmed = Trimmed {
            namespace,
            partition,
            batches: 0,
            entries: 0,
            bytes: 0,
            start: offset(start),
            discard: None,
        };
        let Some(hi) = hi else {
            // Nothing may ever be deleted here again (the shared range, once it is empty), so an
            // unrecorded start is recorded now. Once: then it is the recorded one.
            if !recorded {
                record_trim(&mut tx, p, start, None, recorded).await?;
            }
            tx.commit().await.map_err(backend)?;
            return Ok(Some(trimmed));
        };
        // 6. Delete them and move the log start past them.
        let (batches, entries, bytes, newest): (i64, i64, i64, Option<i64>) =
            sqlx::query_as(concat!(
                "WITH deleted AS ( \
                 DELETE FROM walle.log_batches \
                 WHERE partition = $1 AND start_offset >= $2 AND start_offset < $3 \
                   AND end_offset <= $3 \
                 RETURNING end_offset - start_offset AS entries, octet_length(payload) AS bytes, \
                           created_at) \
             SELECT count(*), COALESCE(sum(entries), 0)::int8, COALESCE(sum(bytes), 0)::int8, ",
                micros!("max(created_at)"),
                " FROM deleted"
            ))
            .bind(p)
            .bind(start)
            .bind(hi)
            .fetch_one(&mut *tx)
            .await
            .map_err(backend)?;
        record_trim(&mut tx, p, hi, newest, recorded).await?;
        // 7. A trim the caller's bound made records what it gave up in this transaction, so no
        // crash can delete the entries without the record (decision N8).
        if let Some(bound) = unconsumed
            && entries > 0
        {
            let row: DiscardRow = sqlx::query_as(INSERT_DISCARD)
                .bind("")
                .bind(logical)
                .bind(hi - entries)
                .bind(hi)
                .bind(entries)
                .bind(DiscardKind::FloorRaised.as_str())
                .bind(bound.reason.as_str())
                .bind(Some(trimmed.namespace.as_str()))
                .fetch_one(&mut *tx)
                .await
                .map_err(backend)?;
            trimmed.discard = Some(discard_row(row)?.1);
        }
        if let Some((held, release)) = hold {
            let _ = held.send(());
            release.await;
        }
        tx.commit().await.map_err(backend)?;
        trimmed.batches = batches as u64;
        trimmed.entries = entries as u64;
        trimmed.bytes = bytes as u64;
        trimmed.start = offset(hi);
        Ok(Some(trimmed))
    }
}

#[async_trait]
impl LogRetention for PgLog {
    /// One statement (one round trip, one snapshot): a row per physical partition and a row per
    /// `(group, logical partition)`, each carrying the database's `now()`.
    async fn usage(&self) -> Result<LogUsage, LogError> {
        let rows: Vec<UsageRow> = sqlx::query_as(concat!(
            "WITH groups AS (",
            group_usage!("true"),
            ") \
             SELECT * FROM ( \
             SELECT 0 AS kind, h.partition, NULL::text AS grp, n.namespace AS ns, \
                    s.start_offset AS a, \
                    h.next_offset AS b, h.next_offset - s.start_offset AS entries, \
                    0::int8 AS shared_entries, \
                    COALESCE(h.next_byte - first.start_byte, 0) AS bytes, ",
            micros!("first.created_at"),
            " AS oldest, ",
            micros!("now()"),
            " AS now \
             FROM walle.log_heads h \
             JOIN walle.log_starts s ON s.partition = h.partition \
             JOIN walle.log_namespaces n \
               ON h.partition >= n.base AND h.partition < n.base + n.partitions \
             LEFT JOIN LATERAL ( \
                 SELECT start_byte, created_at FROM walle.log_batches \
                 WHERE partition = h.partition AND start_offset >= s.start_offset \
                 ORDER BY start_offset LIMIT 1 \
             ) first ON true \
             UNION ALL \
             SELECT 1, partition, grp, namespace, committed, floor, entries, shared_entries, bytes, \
                    oldest, ",
            micros!("now()"),
            " FROM groups \
             ) usage ORDER BY kind, grp COLLATE \"C\", partition"
        ))
        .fetch_all(self.read_pool())
        .await
        .map_err(backend)?;
        let mut usage = LogUsage {
            now: rows.first().map_or(0, |row| row.10),
            partitions: Vec::new(),
            groups: Vec::new(),
        };
        let per_namespace = self.inner.partitions;
        for (kind, partition, group, namespace, a, b, entries, shared_entries, bytes, oldest, _) in
            rows
        {
            let partition = partition as u32;
            match (kind, group) {
                (0, _) => usage.partitions.push(PartitionUsage {
                    namespace: namespace.unwrap_or_default(),
                    partition: partition % per_namespace,
                    physical: partition,
                    start: offset(a),
                    end: offset(b.unwrap_or(a)),
                    bytes: bytes as u64,
                    oldest,
                }),
                (_, Some(group)) => usage.groups.push(GroupUsage {
                    group,
                    namespace,
                    partition,
                    committed: offset(a),
                    floor: b.map(offset),
                    entries: entries as u64,
                    shared_entries: shared_entries as u64,
                    bytes: bytes as u64,
                    oldest,
                }),
                (_, None) => {}
            }
        }
        Ok(usage)
    }

    /// One statement, one snapshot.
    async fn replay_holds(&self, keep: Duration) -> Result<Vec<ReplayHold>, LogError> {
        let keep_micros = i64::try_from(keep.as_micros()).unwrap_or(i64::MAX);
        let rows: Vec<(String, i32, String, i64, i64)> = sqlx::query_as(REPLAY_HOLDS)
            .bind(keep_micros)
            .fetch_all(self.read_pool())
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

    async fn trim(
        &self,
        physical: u32,
        keep: Duration,
        max_batches: u32,
        unconsumed: Option<UnconsumedBound>,
    ) -> Result<Option<Trimmed>, LogError> {
        self.trim_with(
            physical,
            keep,
            max_batches,
            unconsumed,
            None::<(oneshot::Sender<()>, std::future::Ready<()>)>,
        )
        .await
    }

    /// The stream's segments are the shared partition `partition` and, for a namespace, its
    /// physical partition `base + partition`; each is probed from the batch containing `from` (or
    /// the first after it), bounded below by its log start. Shared offsets are all below the
    /// namespace's, so one ordering lists the stream.
    async fn oldest_batches(
        &self,
        namespace: &str,
        partition: u32,
        from: Offset,
        limit: u32,
    ) -> Result<Vec<BatchSpan>, LogError> {
        let p = self.check(partition)?;
        let base: Option<i32> = if namespace == SHARED_NAMESPACE {
            None
        } else {
            let base: Option<i32> =
                sqlx::query_scalar("SELECT base FROM walle.log_namespaces WHERE namespace = $1")
                    .bind(namespace)
                    .fetch_optional(self.read_pool())
                    .await
                    .map_err(backend)?;
            Some(base.ok_or_else(|| {
                LogError::Backend(format!("the log has no namespace {namespace:?}").into())
            })?)
        };
        let rows: Vec<(i64, i64, i32, i64)> = sqlx::query_as(concat!(
            "SELECT b.start_offset, b.end_offset, octet_length(b.payload), ",
            micros!("b.created_at"),
            " FROM (SELECT $1::int AS p UNION ALL SELECT $4::int + $1 WHERE $4::int IS NOT NULL) seg \
             CROSS JOIN LATERAL (SELECT COALESCE( \
                 (SELECT start_offset FROM walle.log_starts WHERE partition = seg.p), 0) AS lo) s \
             CROSS JOIN LATERAL ( \
                 SELECT start_offset, end_offset, payload, created_at FROM walle.log_batches \
                 WHERE partition = seg.p AND start_offset >= GREATEST(COALESCE( \
                     (SELECT start_offset FROM ( \
                          SELECT start_offset, end_offset FROM walle.log_batches \
                          WHERE partition = seg.p AND start_offset >= s.lo AND start_offset <= $2 \
                          ORDER BY start_offset DESC LIMIT 1) containing \
                      WHERE containing.end_offset > $2), $2), s.lo) \
                 ORDER BY start_offset LIMIT $3) b \
             ORDER BY b.start_offset LIMIT $3"
        ))
        .bind(p)
        .bind(offset_param(from))
        .bind(count(limit))
        .bind(base)
        .fetch_all(self.read_pool())
        .await
        .map_err(backend)?;
        Ok(rows
            .into_iter()
            .map(|(start, end, bytes, created_at)| BatchSpan {
                start: offset(start),
                end: offset(end),
                bytes: bytes as u64,
                created_at,
            })
            .collect())
    }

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
            .map(|r| self.check(r.partition))
            .collect::<Result<Vec<_>, _>>()?;
        let mut tx = self.read_pool().begin_with(BEGIN).await.map_err(backend)?;
        let locked: bool = sqlx::query_scalar("SELECT pg_try_advisory_xact_lock($1, hashtext($2))")
            .bind(LIMITS_LOCK_CLASS)
            .bind(group)
            .fetch_one(&mut *tx)
            .await
            .map_err(backend)?;
        if !locked {
            tx.rollback().await.map_err(backend)?;
            return Ok(None);
        }
        let mut written = Vec::new();
        for (raise, p) in raises.iter().zip(partitions) {
            let to = offset_param(raise.to);
            // The floor's row is written only under the limits lock, so it is stable here.
            let (committed, floor): (Option<i64>, Option<i64>) = sqlx::query_as(
                "SELECT (SELECT next_offset FROM walle.consumer_offsets \
                         WHERE grp = $1 AND partition = $2), \
                        (SELECT floor_offset FROM walle.log_floors \
                         WHERE grp = $1 AND partition = $2)",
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
                "INSERT INTO walle.log_floors (grp, partition, floor_offset, reason) \
                 VALUES ($1, $2, $3, $4) \
                 ON CONFLICT (grp, partition) DO UPDATE \
                   SET floor_offset = EXCLUDED.floor_offset, raised_at = now(), \
                       reason = EXCLUDED.reason \
                   WHERE log_floors.floor_offset < EXCLUDED.floor_offset",
            )
            .bind(group)
            .bind(p)
            .bind(to)
            .bind(raise.reason.as_str())
            .execute(&mut *tx)
            .await
            .map_err(backend)?;
            let from = committed.unwrap_or(0).max(floor.unwrap_or(0));
            if to <= from {
                continue;
            }
            let row: DiscardRow = sqlx::query_as(INSERT_DISCARD)
                .bind(group)
                .bind(p)
                .bind(from)
                .bind(to)
                .bind(to - from)
                .bind(DiscardKind::FloorRaised.as_str())
                .bind(raise.reason.as_str())
                .bind(None::<&str>)
                .fetch_one(&mut *tx)
                .await
                .map_err(backend)?;
            written.push(discard_row(row)?.1);
        }
        tx.commit().await.map_err(backend)?;
        Ok(Some(written))
    }

    async fn record_skip(
        &self,
        discard: &Discard,
        fence: Option<&OwnerFence>,
    ) -> Result<(), LogError> {
        let p = self.check(discard.partition)?;
        let entries = i64::try_from(discard.entries).unwrap_or(i64::MAX);
        let insert = sqlx::query_as::<_, DiscardRow>(INSERT_DISCARD)
            .bind(&discard.pipeline)
            .bind(p)
            .bind(offset_param(discard.from))
            .bind(offset_param(discard.to))
            .bind(entries)
            .bind(discard.kind.as_str())
            .bind(discard.reason.as_str())
            .bind(discard.namespace.as_deref());
        let Some(fence) = fence else {
            insert.fetch_one(self.read_pool()).await.map_err(backend)?;
            return Ok(());
        };
        // Owner-fenced (`postgres.rs` module docs, "Owner fencing"): the check, holding the
        // fence's row shared, and the insert share one transaction. Skips are rare, so this
        // write keeps the two statements rather than folding the check into the insert.
        let mut tx = self.read_pool().begin_with(BEGIN).await.map_err(backend)?;
        if let Some(current) = fenced_by(&mut tx, fence).await.map_err(LogError::Backend)? {
            return Err(LogError::ConsumerFenced {
                group: fence.group.0.clone(),
                partition: fence.partition,
                member: String::new(),
                epoch: fence.epoch,
                current,
            });
        }
        insert.fetch_one(&mut *tx).await.map_err(backend)?;
        tx.commit().await.map_err(backend)?;
        Ok(())
    }

    async fn discards(
        &self,
        pipeline: &str,
        after_seq: Option<i64>,
        limit: u32,
    ) -> Result<Vec<(i64, Discard)>, LogError> {
        sqlx::query_as::<_, DiscardRow>(SELECT_DISCARDS)
            .bind(pipeline)
            .bind(after_seq)
            .bind(count(limit))
            .fetch_all(self.read_pool())
            .await
            .map_err(backend)?
            .into_iter()
            .map(discard_row)
            .collect()
    }

    async fn forget_group(&self, group: &str, by: ForgetBy) -> Result<u32, LogError> {
        let mut tx = self.read_pool().begin_with(BEGIN).await.map_err(backend)?;
        // Waits for a floor raise of the group in flight, so none recreates a floor after this.
        sqlx::query("SELECT pg_advisory_xact_lock($1, hashtext($2))")
            .bind(LIMITS_LOCK_CLASS)
            .bind(group)
            .execute(&mut *tx)
            .await
            .map_err(backend)?;
        let (entries, bytes): (i64, i64) = sqlx::query_as(concat!(
            "SELECT COALESCE(sum(entries), 0)::int8, COALESCE(sum(bytes), 0)::int8 FROM (",
            group_usage!("c.grp = $1"),
            ") held"
        ))
        .bind(group)
        .fetch_one(&mut *tx)
        .await
        .map_err(backend)?;
        let rows = sqlx::query("DELETE FROM walle.consumer_offsets WHERE grp = $1")
            .bind(group)
            .execute(&mut *tx)
            .await
            .map_err(backend)?
            .rows_affected();
        sqlx::query("DELETE FROM walle.log_floors WHERE grp = $1")
            .bind(group)
            .execute(&mut *tx)
            .await
            .map_err(backend)?;
        sqlx::query("DELETE FROM walle.log_orphans WHERE grp = $1")
            .bind(group)
            .execute(&mut *tx)
            .await
            .map_err(backend)?;
        // A janitor whose peer forgot the group first forgets nothing and audits nothing.
        if rows == 0 && by == ForgetBy::Grace {
            tx.commit().await.map_err(backend)?;
            return Ok(0);
        }
        // As `PgAudit` stores a finished event: stamped by the database, the address as inet.
        sqlx::query(
            "INSERT INTO walle.audit \
                 (actor, actor_kind, action, resource, request_id, source_addr, params, result, \
                  finished_at) \
             VALUES ($1, $2, $3, $4, $5, '127.0.0.1'::inet, $6, 'ok', now())",
        )
        .bind(by.actor())
        .bind(by.actor_kind())
        .bind(FORGET_GROUP_ACTION)
        .bind(format!("pipeline:{group}"))
        .bind(uuid::Uuid::now_v7().to_string())
        .bind(Json(
            serde_json::json!({ "entries": entries, "bytes": bytes }),
        ))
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
        let orphans: Vec<&str> = orphans.iter().map(String::as_str).collect();
        let configured: Vec<&str> = configured.iter().map(String::as_str).collect();
        let mut tx = self.read_pool().begin_with(BEGIN).await.map_err(backend)?;
        sqlx::query(
            "INSERT INTO walle.log_orphans (grp) SELECT unnest($1::text[]) \
             ON CONFLICT (grp) DO NOTHING",
        )
        .bind(&orphans)
        .execute(&mut *tx)
        .await
        .map_err(backend)?;
        sqlx::query("DELETE FROM walle.log_orphans WHERE grp = ANY($1::text[])")
            .bind(&configured)
            .execute(&mut *tx)
            .await
            .map_err(backend)?;
        let seen: Vec<(String, i64)> = sqlx::query_as(concat!(
            "SELECT grp, ",
            micros!("first_seen"),
            " FROM walle.log_orphans WHERE grp = ANY($1::text[]) ORDER BY grp COLLATE \"C\""
        ))
        .bind(&orphans)
        .fetch_all(&mut *tx)
        .await
        .map_err(backend)?;
        tx.commit().await.map_err(backend)?;
        Ok(seen)
    }

    async fn orphans(&self) -> Result<Vec<(String, i64)>, LogError> {
        sqlx::query_as(concat!(
            "SELECT grp, ",
            micros!("first_seen"),
            " FROM walle.log_orphans ORDER BY grp COLLATE \"C\""
        ))
        .fetch_all(self.read_pool())
        .await
        .map_err(backend)
    }

    async fn discarded_entries(&self, pipeline: &str) -> Result<u64, LogError> {
        let entries: i64 = sqlx::query_scalar(
            "SELECT COALESCE(sum(entries), 0)::int8 FROM walle.log_discards \
             WHERE pipeline = $1 AND kind = 'skipped'",
        )
        .bind(pipeline)
        .fetch_one(self.read_pool())
        .await
        .map_err(backend)?;
        Ok(u64::try_from(entries).unwrap_or(0))
    }

    async fn physical_bytes(&self) -> Result<u64, LogError> {
        let bytes: i64 =
            sqlx::query_scalar("SELECT pg_total_relation_size('walle.log_batches')::int8")
                .fetch_one(self.read_pool())
                .await
                .map_err(backend)?;
        Ok(u64::try_from(bytes).unwrap_or(0))
    }

    /// `VACUUM` cannot run in a transaction block, so it runs on one pooled connection in
    /// autocommit, sent as a simple query (`raw_sql`, no prepared statement and no implicit
    /// `BEGIN`), between a session advisory try-lock and its unlock. A connection whose unlock
    /// did not complete is closed rather than returned to the pool.
    async fn vacuum(&self) -> Result<bool, LogError> {
        let mut conn = VacuumConnection(Some(self.read_pool().acquire().await.map_err(backend)?));
        let locked: bool = sqlx::query_scalar("SELECT pg_try_advisory_lock($1)")
            .bind(VACUUM_LOCK_CLASS)
            .fetch_one(&mut **conn.conn())
            .await
            .map_err(backend)?;
        if !locked {
            conn.release();
            return Ok(false);
        }
        let vacuumed = sqlx::raw_sql("VACUUM (SKIP_LOCKED) walle.log_batches")
            .execute(&mut **conn.conn())
            .await;
        let unlocked: bool = sqlx::query_scalar("SELECT pg_advisory_unlock($1)")
            .bind(VACUUM_LOCK_CLASS)
            .fetch_one(&mut **conn.conn())
            .await
            .map_err(backend)?;
        if unlocked {
            conn.release();
        }
        vacuumed.map_err(backend)?;
        Ok(true)
    }
}
