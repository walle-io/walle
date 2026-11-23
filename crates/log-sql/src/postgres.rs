//! `LogStore` on Postgres, in schema `walle` of walle's system DB.
//!
//! # Concurrency design
//!
//! **Offsets and visibility.** An append reads its partition's head with
//! `SELECT next_offset FROM log_heads ... FOR UPDATE`, which takes the head row lock and holds it
//! until the transaction ends, then allocates `[head, head + n)` and stores the new head. A
//! concurrent append to the same partition blocks on that lock until the first commits (it then
//! reads the updated row and allocates after it) or aborts (it then allocates the same offsets
//! the aborted one would have had). So batches of a partition commit in offset order, and the head
//! row and its batch row commit atomically: the set of committed batches is always a gap-free
//! prefix `[0, head)`, and a reader can never observe offset N+1 committed while offset N is not.
//!
//! **Lock order.** An append locks, in this order and only these: (1) its `writer_epochs` row,
//! (2) its partition's `log_heads` row, (3) its `(writer, partition)` `writer_positions` row.
//! Every append acquires them in the same order, so appends cannot deadlock with each other.
//! Commits lock only their `consumer_offsets` row and read `log_heads` without locking, so they
//! cannot take part in a cycle with appends either.
//!
//! **Fencing.** The writer-epoch upsert only moves the epoch forward and locks the writer's row
//! until commit. A stale writer's append therefore either commits before the new epoch is recorded
//! or is rejected, never interleaved after it. A consequence: all appends of one writer serialize
//! on that row, across partitions.
//!
//! **Replay dedupe.** The `writer_positions` row is read under lock 3, the batch filtered against
//! it, and the row upserted in the same transaction as the batch insert, so the dedupe state and
//! the log can never disagree after a crash. A batch whose every change is skipped commits only
//! the epoch update; it moves no head and sends no notification. The row lock only makes
//! concurrent appends of one `(writer, partition)` safe, not correct: the later-committing one is
//! filtered against the earlier one's position, so a lower position is skipped. Per the
//! `LogStore::append` contract, a writer's appends to a partition must be sequential. An append
//! that skips anything logs a warning, at most once a minute per `(writer, partition)`
//! ([`ReplayWarnings`]): skips that keep coming mean the source's positions went backwards.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use sqlx::migrate::Migrator;
use sqlx::postgres::{PgListener, PgPool, PgPoolOptions};
use sqlx::{Connection, PgConnection};
use tokio::sync::Notify;
use tokio::task::JoinHandle;
use tokio::time::Instant;
use walle_core::log::{
    ConsumerGroup, ConsumerLease, LogEntry, LogError, LogStore, Offset, OffsetRange,
    ReplayWarnings, WriterLease,
};
use walle_core::{Change, Position};

/// `LISTEN`/`NOTIFY` channel; the payload is the partition number.
const CHANNEL: &str = "walle_log";
/// Serializes schema creation and `log_meta` initialization between concurrent `connect`s.
const INIT_LOCK_KEY: i64 = 0x7761_6c6c_655f_6c6f; // "walle_lo"
/// `wait_for` re-checks `end()` at least this often in case a notification was missed (e.g.
/// while the listener reconnected).
const FALLBACK_POLL: Duration = Duration::from_secs(1);

/// Postgres-backed `LogStore`.
pub struct PgLog {
    pool: PgPool,
    partitions: u32,
    wakeups: Arc<[Notify]>,
    listener: JoinHandle<()>,
    replay_warnings: ReplayWarnings,
}

impl PgLog {
    /// Connect to the system DB at `url`, apply the log's migrations (schema `walle`) and open or
    /// create a log with `partitions` partitions.
    ///
    /// Errors if `partitions` is 0 or the existing log was created with a different count.
    pub async fn connect(url: &str, partitions: u32) -> Result<PgLog, LogError> {
        if partitions == 0 {
            return Err(LogError::Backend(
                "a log needs at least one partition".into(),
            ));
        }
        let count = i32::try_from(partitions)
            .map_err(|_| LogError::Backend(format!("too many partitions: {partitions}").into()))?;

        let mut conn = PgConnection::connect(url).await.map_err(backend)?;
        migrate(&mut conn).await.map_err(backend)?;
        conn.close().await.map_err(backend)?;
        let pool = PgPoolOptions::new().connect(url).await.map_err(backend)?;
        init_meta(&pool, count).await?;

        // Listen before returning so no append made after `connect` goes unnoticed.
        let mut listener = PgListener::connect(url).await.map_err(backend)?;
        listener.listen(CHANNEL).await.map_err(backend)?;
        let wakeups: Arc<[Notify]> = (0..partitions).map(|_| Notify::new()).collect();
        let listener = tokio::spawn(fan_out(listener, Arc::clone(&wakeups)));

        Ok(PgLog {
            pool,
            partitions,
            wakeups,
            listener,
            replay_warnings: ReplayWarnings::default(),
        })
    }

    /// The connection pool, e.g. to share with [`PgParking::from_pool`](crate::PgParking::from_pool).
    pub fn pool(&self) -> &PgPool {
        &self.pool
    }

    fn check(&self, partition: u32) -> Result<i32, LogError> {
        if partition < self.partitions {
            // `connect` bounds `partitions` by `i32::MAX`.
            Ok(partition as i32)
        } else {
            Err(LogError::NoSuchPartition(partition))
        }
    }

    async fn head(&self, partition: i32) -> Result<i64, LogError> {
        sqlx::query_scalar("SELECT next_offset FROM walle.log_heads WHERE partition = $1")
            .bind(partition)
            .fetch_one(&self.pool)
            .await
            .map_err(backend)
    }
}

impl Drop for PgLog {
    fn drop(&mut self) {
        self.listener.abort();
    }
}

fn backend(e: impl std::error::Error + Send + Sync + 'static) -> LogError {
    LogError::Backend(Box::new(e))
}

fn epoch_param(epoch: u64) -> Result<i64, LogError> {
    i64::try_from(epoch).map_err(|_| LogError::Backend(format!("epoch {epoch} exceeds i64").into()))
}

/// Offsets beyond `i64::MAX` are beyond any stored offset; clamping keeps comparisons correct.
fn offset_param(offset: Offset) -> i64 {
    i64::try_from(offset.0).unwrap_or(i64::MAX)
}

fn offset(value: i64) -> Offset {
    Offset(value as u64)
}

/// Apply walle's embedded migrations (the log's and the parking store's) on `conn` with
/// `search_path = walle`, which also keeps sqlx's `_sqlx_migrations` table in `walle`, away from
/// other migration sets in the same database. Idempotent; leaves `conn`'s `search_path` changed,
/// so `conn` must not be returned to a pool afterwards.
pub(crate) async fn migrate(conn: &mut PgConnection) -> Result<(), sqlx::Error> {
    sqlx::query("SET client_min_messages = warning")
        .execute(&mut *conn)
        .await?;
    let mut tx = conn.begin().await?;
    sqlx::query("SELECT pg_advisory_xact_lock($1)")
        .bind(INIT_LOCK_KEY)
        .execute(&mut *tx)
        .await?;
    sqlx::query("CREATE SCHEMA IF NOT EXISTS walle")
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    sqlx::query("SET search_path = walle")
        .execute(&mut *conn)
        .await?;
    let migrator: Migrator = sqlx::migrate!("./migrations");
    migrator.run_direct(None, conn, false).await?;
    Ok(())
}

/// Record the partition count and create the head rows, or check them against an existing log.
async fn init_meta(pool: &PgPool, partitions: i32) -> Result<(), LogError> {
    let mut tx = pool.begin().await.map_err(backend)?;
    sqlx::query("SELECT pg_advisory_xact_lock($1)")
        .bind(INIT_LOCK_KEY)
        .execute(&mut *tx)
        .await
        .map_err(backend)?;
    let existing: Option<i32> = sqlx::query_scalar("SELECT partitions FROM walle.log_meta")
        .fetch_optional(&mut *tx)
        .await
        .map_err(backend)?;
    match existing {
        Some(existing) if existing != partitions => {
            return Err(LogError::Backend(
                format!("log was created with {existing} partitions, not {partitions}").into(),
            ));
        }
        Some(_) => {}
        None => {
            sqlx::query("INSERT INTO walle.log_meta (partitions) VALUES ($1)")
                .bind(partitions)
                .execute(&mut *tx)
                .await
                .map_err(backend)?;
            sqlx::query(
                "INSERT INTO walle.log_heads (partition, next_offset) \
                 SELECT p, 0 FROM generate_series(0, $1 - 1) AS p",
            )
            .bind(partitions)
            .execute(&mut *tx)
            .await
            .map_err(backend)?;
        }
    }
    tx.commit().await.map_err(backend)
}

/// Turn `NOTIFY walle_log, '<partition>'` into wakeups of that partition's waiters.
async fn fan_out(mut listener: PgListener, wakeups: Arc<[Notify]>) {
    loop {
        match listener.recv().await {
            Ok(notification) => {
                if let Some(wakeup) = notification
                    .payload()
                    .parse::<usize>()
                    .ok()
                    .and_then(|p| wakeups.get(p))
                {
                    wakeup.notify_waiters();
                }
            }
            Err(e) => {
                // `recv` reconnects on the next call; notifications sent meanwhile are lost, so
                // wake everyone to re-check (and `wait_for` polls as a fallback anyway).
                tracing::warn!(error = %e, "walle log listener error; reconnecting");
                wakeups.iter().for_each(Notify::notify_waiters);
                tokio::time::sleep(FALLBACK_POLL).await;
            }
        }
    }
}

/// A `writer_positions` row: the last appended position and the idempotency keys appended at it.
type Dedupe = (Vec<u8>, Vec<Vec<u8>>);

/// Changes an append skipped as replayed: how many, and the position of the first.
struct Skipped {
    count: usize,
    first: Vec<u8>,
}

/// What [`skip_replayed`] made of a batch.
struct Replay {
    /// The changes to append.
    kept: Vec<Change>,
    /// The `writer_positions` state to store after appending them; `None` when nothing is kept.
    state: Option<Dedupe>,
    /// `None` when nothing was skipped.
    skipped: Option<Skipped>,
}

/// The changes of `batch` not already appended according to `last`, the writer's stored
/// `(position, keys)` for the partition (see `LogStore::append`), with the state to store after
/// appending them and what was skipped. Positions compare as raw bytes, which is `Position`'s
/// order.
fn skip_replayed(last: Option<Dedupe>, batch: Vec<Change>) -> Replay {
    let mut state = last;
    let mut kept = Vec::new();
    let mut skipped: Option<Skipped> = None;
    for change in batch {
        let position = change.position.as_bytes();
        let key = change.idempotency_key().to_vec();
        let replayed = match &mut state {
            Some((last, _)) if position < last.as_slice() => true,
            Some((last, keys)) if position == last.as_slice() => {
                let seen = keys.contains(&key);
                if !seen {
                    keys.push(key);
                }
                seen
            }
            _ => {
                state = Some((position.to_vec(), vec![key]));
                false
            }
        };
        if replayed {
            match &mut skipped {
                Some(s) => s.count += 1,
                None => {
                    skipped = Some(Skipped {
                        count: 1,
                        first: position.to_vec(),
                    })
                }
            }
            continue;
        }
        kept.push(change);
    }
    Replay {
        state: state.filter(|_| !kept.is_empty()),
        kept,
        skipped,
    }
}

/// A raw stored position, for logging.
fn position_text(bytes: &[u8]) -> String {
    Position::from_bytes(Bytes::copy_from_slice(bytes)).to_string()
}

#[async_trait]
impl LogStore for PgLog {
    fn partitions(&self) -> u32 {
        self.partitions
    }

    async fn append(
        &self,
        lease: &WriterLease,
        partition: u32,
        batch: Vec<Change>,
    ) -> Result<OffsetRange, LogError> {
        let p = self.check(partition)?;
        let epoch = epoch_param(lease.epoch)?;

        let mut tx = self.pool.begin().await.map_err(backend)?;

        // Lock 1 of 3: the writer's epoch row (see module docs for the lock order). The row is
        // locked even when the WHERE rejects the update, so `current` below is stable.
        let accepted: Option<i64> = sqlx::query_scalar(
            "INSERT INTO walle.writer_epochs AS w (writer, epoch) VALUES ($1, $2) \
             ON CONFLICT (writer) DO UPDATE SET epoch = EXCLUDED.epoch \
             WHERE w.epoch <= EXCLUDED.epoch \
             RETURNING epoch",
        )
        .bind(&lease.writer)
        .bind(epoch)
        .fetch_optional(&mut *tx)
        .await
        .map_err(backend)?;
        if accepted.is_none() {
            let current: i64 =
                sqlx::query_scalar("SELECT epoch FROM walle.writer_epochs WHERE writer = $1")
                    .bind(&lease.writer)
                    .fetch_one(&mut *tx)
                    .await
                    .map_err(backend)?;
            // Dropping `tx` rolls back; nothing was written.
            return Err(LogError::Fenced {
                writer: lease.writer.clone(),
                epoch: lease.epoch,
                current: current as u64,
            });
        }

        if batch.is_empty() {
            let next: i64 =
                sqlx::query_scalar("SELECT next_offset FROM walle.log_heads WHERE partition = $1")
                    .bind(p)
                    .fetch_one(&mut *tx)
                    .await
                    .map_err(backend)?;
            tx.commit().await.map_err(backend)?;
            return Ok(OffsetRange {
                start: offset(next),
                end: offset(next),
            });
        }

        // Lock 2 of 3: the partition head, held until commit (see module docs).
        let head: i64 = sqlx::query_scalar(
            "SELECT next_offset FROM walle.log_heads WHERE partition = $1 FOR UPDATE",
        )
        .bind(p)
        .fetch_one(&mut *tx)
        .await
        .map_err(backend)?;

        // Lock 3 of 3: the writer's dedupe state for this partition (absent on its first append).
        let last: Option<Dedupe> = sqlx::query_as(
            "SELECT position, keys FROM walle.writer_positions \
             WHERE writer = $1 AND partition = $2 FOR UPDATE",
        )
        .bind(&lease.writer)
        .bind(p)
        .fetch_optional(&mut *tx)
        .await
        .map_err(backend)?;
        let stored = last.as_ref().map(|(position, _)| position_text(position));
        let replay = skip_replayed(last, batch);
        if let Some(skipped) = &replay.skipped
            && self
                .replay_warnings
                .should_warn(&lease.writer, partition, std::time::Instant::now())
        {
            tracing::warn!(
                writer = %lease.writer,
                partition,
                skipped = skipped.count,
                stored_position = stored.as_deref().unwrap_or("none"),
                first_skipped = %position_text(&skipped.first),
                "append skipped changes at or below the writer's stored position as replayed; \
                 if the source's positions went backwards (point-in-time restore, standby \
                 promotion, another cluster), these changes are lost: see README, Known limitations"
            );
        }
        let (kept, Some((position, keys))) = (replay.kept, replay.state) else {
            // Every change was already appended. Committing keeps the epoch update.
            tx.commit().await.map_err(backend)?;
            return Ok(OffsetRange {
                start: offset(head),
                end: offset(head),
            });
        };

        let start = head;
        let end = head + kept.len() as i64;
        let payload = serde_json::to_vec(&kept).map_err(backend)?;
        sqlx::query("UPDATE walle.log_heads SET next_offset = $2 WHERE partition = $1")
            .bind(p)
            .bind(end)
            .execute(&mut *tx)
            .await
            .map_err(backend)?;
        sqlx::query(
            "INSERT INTO walle.log_batches (partition, start_offset, end_offset, payload) \
             VALUES ($1, $2, $3, $4)",
        )
        .bind(p)
        .bind(start)
        .bind(end)
        .bind(payload)
        .execute(&mut *tx)
        .await
        .map_err(backend)?;
        sqlx::query(
            "INSERT INTO walle.writer_positions (writer, partition, position, keys) \
             VALUES ($1, $2, $3, $4) \
             ON CONFLICT (writer, partition) \
             DO UPDATE SET position = EXCLUDED.position, keys = EXCLUDED.keys",
        )
        .bind(&lease.writer)
        .bind(p)
        .bind(position)
        .bind(keys)
        .execute(&mut *tx)
        .await
        .map_err(backend)?;
        // Delivered to listeners only once the transaction commits.
        sqlx::query("SELECT pg_notify($1, $2)")
            .bind(CHANNEL)
            .bind(partition.to_string())
            .execute(&mut *tx)
            .await
            .map_err(backend)?;
        tx.commit().await.map_err(backend)?;

        Ok(OffsetRange {
            start: offset(start),
            end: offset(end),
        })
    }

    async fn read(
        &self,
        partition: u32,
        from: Offset,
        max: usize,
    ) -> Result<Vec<LogEntry>, LogError> {
        let p = self.check(partition)?;
        let end = self.head(p).await?;
        let from_param = offset_param(from);
        if from_param > end {
            return Err(LogError::OffsetOutOfRange {
                partition,
                offset: from.0,
            });
        }
        if max == 0 || from_param == end {
            return Ok(Vec::new());
        }
        let upper = from_param.saturating_add(i64::try_from(max).unwrap_or(i64::MAX));
        // Batches overlapping [from, from + max): the one containing `from` (the last starting at
        // or before it) onwards, so the primary key bounds the scan on both sides.
        let rows: Vec<(i64, Vec<u8>)> = sqlx::query_as(
            "SELECT start_offset, payload FROM walle.log_batches \
             WHERE partition = $1 \
               AND start_offset >= COALESCE( \
                   (SELECT start_offset FROM walle.log_batches \
                    WHERE partition = $1 AND start_offset <= $2 \
                    ORDER BY start_offset DESC LIMIT 1), 0) \
               AND start_offset < $3 \
               AND end_offset > $2 \
             ORDER BY start_offset",
        )
        .bind(p)
        .bind(from_param)
        .bind(upper)
        .fetch_all(&self.pool)
        .await
        .map_err(backend)?;

        let mut entries = Vec::new();
        for (start, payload) in rows {
            let changes: Vec<Change> = serde_json::from_slice(&payload).map_err(backend)?;
            for (i, change) in changes.into_iter().enumerate() {
                let at = Offset(start as u64 + i as u64);
                if at < from {
                    continue;
                }
                if entries.len() == max {
                    return Ok(entries);
                }
                entries.push(LogEntry { offset: at, change });
            }
        }
        Ok(entries)
    }

    async fn end(&self, partition: u32) -> Result<Offset, LogError> {
        let p = self.check(partition)?;
        Ok(offset(self.head(p).await?))
    }

    async fn wait_for(
        &self,
        partition: u32,
        after: Offset,
        timeout: Duration,
    ) -> Result<bool, LogError> {
        let p = self.check(partition)?;
        let deadline = Instant::now() + timeout;
        loop {
            // Register before checking so a notification between check and await is not missed.
            let notified = self.wakeups[partition as usize].notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if offset(self.head(p).await?) > after {
                return Ok(true);
            }
            let now = Instant::now();
            if now >= deadline {
                return Ok(false);
            }
            let _ = tokio::time::timeout((deadline - now).min(FALLBACK_POLL), notified).await;
        }
    }

    async fn commit(
        &self,
        group: &ConsumerGroup,
        lease: &ConsumerLease,
        partition: u32,
        next: Offset,
    ) -> Result<(), LogError> {
        let p = self.check(partition)?;
        let epoch = epoch_param(lease.epoch)?;
        let next_param = offset_param(next);
        loop {
            // One statement enforces every rule; the epoch is recorded only if the commit applies.
            // ON CONFLICT checks the latest committed row version (and locks it), so concurrent
            // commits cannot slip a stale epoch or a regression past each other.
            let applied: Option<i32> = sqlx::query_scalar(
                "WITH head AS (SELECT next_offset FROM walle.log_heads WHERE partition = $2) \
                 INSERT INTO walle.consumer_offsets AS c (grp, partition, next_offset, epoch, member) \
                 SELECT $1, $2, $3, $4, $5 FROM head WHERE $3 <= head.next_offset \
                 ON CONFLICT (grp, partition) DO UPDATE \
                   SET next_offset = EXCLUDED.next_offset, epoch = EXCLUDED.epoch, member = EXCLUDED.member \
                   WHERE c.epoch <= EXCLUDED.epoch AND c.next_offset <= EXCLUDED.next_offset \
                 RETURNING 1",
            )
            .bind(&group.0)
            .bind(p)
            .bind(next_param)
            .bind(epoch)
            .bind(&lease.member)
            .fetch_optional(&self.pool)
            .await
            .map_err(backend)?;
            if applied.is_some() {
                return Ok(());
            }

            // Rejected: find out why, in the trait's documented order. Epochs and committed
            // offsets only grow, so a fencing or regression reason seen here is still true. If no
            // reason holds any more, the log grew past `next` since the attempt: try again.
            let (end, current, committed): (i64, Option<i64>, Option<i64>) = sqlx::query_as(
                "SELECT (SELECT next_offset FROM walle.log_heads WHERE partition = $2), \
                        c.epoch, c.next_offset \
                 FROM (SELECT 1) AS one \
                 LEFT JOIN walle.consumer_offsets AS c ON c.grp = $1 AND c.partition = $2",
            )
            .bind(&group.0)
            .bind(p)
            .fetch_one(&self.pool)
            .await
            .map_err(backend)?;
            if let Some(current) = current
                && epoch < current
            {
                return Err(LogError::ConsumerFenced {
                    group: group.0.clone(),
                    partition,
                    member: lease.member.clone(),
                    epoch: lease.epoch,
                    current: current as u64,
                });
            }
            if let Some(committed) = committed
                && next_param < committed
            {
                return Err(LogError::CommitRegression {
                    group: group.0.clone(),
                    partition,
                    committed: committed as u64,
                    next: next.0,
                });
            }
            if next_param > end {
                return Err(LogError::OffsetOutOfRange {
                    partition,
                    offset: next.0,
                });
            }
        }
    }

    async fn committed(
        &self,
        group: &ConsumerGroup,
        partition: u32,
    ) -> Result<Option<Offset>, LogError> {
        let p = self.check(partition)?;
        let committed: Option<i64> = sqlx::query_scalar(
            "SELECT next_offset FROM walle.consumer_offsets WHERE grp = $1 AND partition = $2",
        )
        .bind(&group.0)
        .bind(p)
        .fetch_optional(&self.pool)
        .await
        .map_err(backend)?;
        Ok(committed.map(offset))
    }
}

#[cfg(test)]
mod tests {
    use walle_testkit::change;

    use super::*;

    /// A change at `(lsn, 0)` of table `table`: same position, distinct idempotency key per table.
    fn at(lsn: u64, table: &str) -> Change {
        Change {
            table: table.into(),
            ..change("s", lsn, 1)
        }
    }

    fn bytes(lsn: u64) -> Vec<u8> {
        Position::postgres(lsn, 0).as_bytes().to_vec()
    }

    #[test]
    fn skip_replayed_reports_what_it_skipped() {
        let stored: Dedupe = (bytes(5), vec![at(5, "a").idempotency_key().to_vec()]);
        let batch = vec![at(3, "a"), at(5, "a"), at(5, "b"), at(7, "a"), at(7, "a")];
        let replay = skip_replayed(Some(stored.clone()), batch);
        let kept: Vec<_> = replay.kept.iter().map(|c| c.table.clone()).collect();
        assert_eq!(kept, vec!["b", "a"]);
        let skipped = replay.skipped.expect("skipped some");
        assert_eq!(skipped.count, 3);
        assert_eq!(skipped.first, bytes(3));
        assert_eq!(replay.state.expect("state").0, bytes(7));

        // Nothing skipped: nothing to warn about.
        let fresh = skip_replayed(Some(stored.clone()), vec![at(9, "a")]);
        assert!(fresh.skipped.is_none());
        assert_eq!(fresh.kept.len(), 1);
        // Everything skipped: nothing to append or store.
        let replay = skip_replayed(Some(stored), vec![at(1, "a")]);
        assert!(replay.kept.is_empty() && replay.state.is_none());
        assert_eq!(replay.skipped.expect("skipped").count, 1);
    }
}
