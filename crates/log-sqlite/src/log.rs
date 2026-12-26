//! The log on SQLite: [`SqliteLog`] (`LogNamespaces`) and its views,
//! [`SqliteNamespace`](crate::namespace::SqliteNamespace) (`LogStore`). Ported from
//! `walle-log-sql`'s `PgLog` (see its module docs for the design); this module says only what
//! differs.
//!
//! # Concurrency design
//!
//! **One writer.** Every write (an append, a commit, a join or claim, a namespace's creation, the
//! log's initialization) is one `BEGIN IMMEDIATE` transaction on the [`SqliteDb`]'s single writer
//! connection (S5). `BEGIN IMMEDIATE` takes SQLite's write lock before the first read, so a write
//! transaction's reads and writes cannot interleave with another writer's, in this process (the
//! pool has one connection) or another (the lock, waited for up to the busy timeout). That
//! replaces every Postgres row lock and advisory lock of `PgLog`:
//!
//! - *Offsets.* An append reads its physical partition's head, allocates `[head, head + n)` and
//!   stores the new head and the batch in one transaction, so the committed batches of a
//!   partition are always a gap-free prefix `[start, head)`, and a reader (WAL: each statement
//!   sees one committed snapshot) never sees offset N+1 without offset N.
//! - *Fencing.* The append's first statement reads the writer's `writer_epochs` row: higher than
//!   the lease is `Fenced` (the transaction rolls back, writing nothing); lower or missing is
//!   raised to the lease's epoch in the same transaction. No epoch can be recorded between the
//!   check and the commit, so a stale writer's append either commits before a newer epoch is
//!   recorded or is rejected. Unlike Postgres's separate bump, the epoch is recorded only if the
//!   append commits.
//! - *Replay dedupe.* The `writer_positions` row is read, the batch filtered against it, and the
//!   row upserted in the append's transaction, so the dedupe state and the log always agree.
//! - *Commits, joins (at the log start or a given offset) and claims* read the consumer row and the
//!   head (or log starts) and decide in Rust, in the order the trait documents, then write, in one
//!   transaction: nothing can change in between, so there is no retry loop.
//!
//! Reads (`read`, `end`, `committed`, `floor`, `namespaces`) use the reader pool; WAL readers
//! never block the writer and are never blocked by it.
//!
//! **Wakeups.** After an append commits something it signals its physical partition on the
//! database's in-process [`Notifier`](crate::Notifier) (never before the commit, so a woken
//! waiter always finds the data). `wait_for` subscribes before it first reads the head, then
//! waits for a signal, re-reading the head at least every [`FALLBACK_POLL`]: an append from
//! another process (a CLI command beside `walle run`) sends no signal here, and is seen at the
//! next poll.
//!
//! **Namespaces.** As on Postgres (physical and logical partitions, slots never reused), except
//! that the shared range at base 0 is always empty: its `log_legacy` ends are 0, so every view's
//! `shared_end` is `Offset(0)` and its streams are its own partitions only.

use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use walle_core::log::{AppendObserver, LogError, LogId, Offset, ReplayWarnings, SHARED_NAMESPACE};
use walle_core::{Change, Position};

use crate::db::SqliteDb;

/// `wait_for` re-reads the head at least this often, so an append it was not signalled for (one
/// from another process on the same file) is seen. The same interval as the Postgres log's.
pub const FALLBACK_POLL: Duration = Duration::from_secs(1);

/// Every write transaction starts with this (S5).
pub(crate) const BEGIN: &str = "BEGIN IMMEDIATE";

/// SQLite-backed log: the root of its namespaces
/// ([`LogNamespaces`](walle_core::log::LogNamespaces)), whose views
/// ([`SqliteNamespace`](crate::namespace::SqliteNamespace)) are the `LogStore`s.
#[derive(Clone)]
pub struct SqliteLog {
    pub(crate) inner: Arc<Inner>,
    /// Handed to every view opened afterwards.
    pub(crate) observer: Option<Arc<dyn AppendObserver>>,
}

/// What a [`SqliteLog`] and its views share.
pub(crate) struct Inner {
    pub(crate) db: SqliteDb,
    /// Logical partitions per namespace.
    pub(crate) partitions: u32,
    pub(crate) replay_warnings: ReplayWarnings,
    /// The log's durable identity (migration 0008), read once: it never changes.
    pub(crate) log_id: LogId,
}

impl SqliteLog {
    /// Open the log in `db`, creating it with `partitions` partitions per namespace on first use.
    /// Never migrates: run [`migrations::apply`](crate::migrations::apply) first.
    ///
    /// Errors if `partitions` is 0 or the existing log was created with a different count.
    pub async fn open(db: SqliteDb, partitions: u32) -> Result<SqliteLog, LogError> {
        if partitions == 0 {
            return Err(LogError::Backend(
                "a log needs at least one partition".into(),
            ));
        }
        let count = i32::try_from(partitions)
            .map_err(|_| LogError::Backend(format!("too many partitions: {partitions}").into()))?;
        init_meta(&db, i64::from(count)).await?;
        let log_id = read_log_id(&db).await?;
        Ok(SqliteLog {
            inner: Arc::new(Inner {
                db,
                partitions,
                replay_warnings: ReplayWarnings::default(),
                log_id,
            }),
            observer: None,
        })
    }

    /// Report the time each append spends in each
    /// [`AppendPhase`](walle_core::log::AppendPhase) to `observer`, for every view opened
    /// afterwards. Without one, appends take no timings.
    pub fn with_observer(mut self, observer: Arc<dyn AppendObserver>) -> Self {
        self.observer = Some(observer);
        self
    }

    /// The system DB this log lives in.
    pub fn db(&self) -> &SqliteDb {
        &self.inner.db
    }
}

impl Inner {
    /// `partition` as a logical partition number: below the per-namespace count.
    pub(crate) fn check(&self, partition: u32) -> Result<i64, LogError> {
        if partition < self.partitions {
            Ok(i64::from(partition))
        } else {
            Err(LogError::NoSuchPartition(partition))
        }
    }

    /// The head of physical partition `partition`.
    pub(crate) async fn head(&self, partition: i64) -> Result<i64, LogError> {
        sqlx::query_scalar("SELECT next_offset FROM log_heads WHERE partition = ?1")
            .bind(partition)
            .fetch_optional(self.db.reader())
            .await
            .map_err(backend)?
            .ok_or_else(|| no_head(partition))
    }
}

/// Record the partition count and create the shared range (its head, start and `log_legacy` rows
/// at 0, and its `log_namespaces` row), or check the count against an existing log.
async fn init_meta(db: &SqliteDb, partitions: i64) -> Result<(), LogError> {
    let existing: Option<i64> = sqlx::query_scalar("SELECT partitions FROM log_meta")
        .fetch_optional(db.reader())
        .await
        .map_err(backend)?;
    if let Some(existing) = existing {
        return check_count(existing, partitions);
    }
    let mut tx = db.writer().begin_with(BEGIN).await.map_err(backend)?;
    // Another handle on the file may have created it since the read above.
    let existing: Option<i64> = sqlx::query_scalar("SELECT partitions FROM log_meta")
        .fetch_optional(&mut *tx)
        .await
        .map_err(backend)?;
    if let Some(existing) = existing {
        return check_count(existing, partitions);
    }
    sqlx::query("INSERT INTO log_meta (id, partitions) VALUES (1, ?1)")
        .bind(partitions)
        .execute(&mut *tx)
        .await
        .map_err(backend)?;
    for table in [
        "INSERT INTO log_heads (partition, next_offset, next_byte) SELECT p, 0, 0 FROM p",
        "INSERT INTO log_starts (partition, start_offset) SELECT p, 0 FROM p",
        "INSERT INTO log_legacy (partition, end_offset, end_byte) SELECT p, 0, 0 FROM p",
    ] {
        // `p`: the shared range's partitions `0..partitions`.
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "WITH RECURSIVE p(p) AS (SELECT 0 UNION ALL SELECT p + 1 FROM p WHERE p + 1 < ?1) \
             {table}"
        )))
        .bind(partitions)
        .execute(&mut *tx)
        .await
        .map_err(backend)?;
    }
    sqlx::query(
        "INSERT INTO log_namespaces (namespace, slot, base, partitions, created_at) \
         VALUES (?1, 0, 0, ?2, ?3)",
    )
    .bind(SHARED_NAMESPACE)
    .bind(partitions)
    .bind(now_micros())
    .execute(&mut *tx)
    .await
    .map_err(backend)?;
    tx.commit().await.map_err(backend)
}

/// The log's identity, through the reader pool (migration 0008 wrote it; opening writes nothing).
async fn read_log_id(db: &SqliteDb) -> Result<LogId, LogError> {
    let stored: Option<String> = sqlx::query_scalar("SELECT log_id FROM walle_meta WHERE id = 1")
        .fetch_one(db.reader())
        .await
        .map_err(backend)?;
    stored
        .and_then(|id| id.parse::<LogId>().ok())
        .ok_or_else(|| {
            LogError::Backend(
                format!(
                    "system DB {}: walle_meta.log_id is missing or not a UUID; the file is damaged",
                    db.path().display()
                )
                .into(),
            )
        })
}

fn check_count(existing: i64, partitions: i64) -> Result<(), LogError> {
    if existing == partitions {
        Ok(())
    } else {
        Err(LogError::Backend(
            format!("log was created with {existing} partitions, not {partitions}").into(),
        ))
    }
}

/// The highest epoch recorded in `writer_epochs`, `consumer_offsets` and `replays`, `0` when all
/// are empty: the floor a `single` process's epoch must exceed (as
/// `walle_log_sql::max_recorded_epoch`).
pub async fn max_recorded_epoch(db: &SqliteDb) -> Result<u64, LogError> {
    let max: i64 = sqlx::query_scalar(
        "SELECT max( \
             coalesce((SELECT max(epoch) FROM writer_epochs), 0), \
             coalesce((SELECT max(epoch) FROM consumer_offsets), 0), \
             coalesce((SELECT max(epoch) FROM replays), 0))",
    )
    .fetch_one(db.reader())
    .await
    .map_err(backend)?;
    Ok(u64::try_from(max).unwrap_or(0))
}

/// The process clock as unix microseconds (the translation of `DEFAULT now()`).
pub(crate) fn now_micros() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_micros()).unwrap_or(i64::MAX))
}

pub(crate) fn backend(e: impl std::error::Error + Send + Sync + 'static) -> LogError {
    LogError::Backend(Box::new(e))
}

pub(crate) fn no_head(partition: i64) -> LogError {
    LogError::Backend(format!("partition {partition} has no log head").into())
}

pub(crate) fn epoch_param(epoch: u64) -> Result<i64, LogError> {
    i64::try_from(epoch).map_err(|_| LogError::Backend(format!("epoch {epoch} exceeds i64").into()))
}

/// Offsets beyond `i64::MAX` are beyond any stored offset; clamping keeps comparisons correct.
pub(crate) fn offset_param(offset: Offset) -> i64 {
    i64::try_from(offset.0).unwrap_or(i64::MAX)
}

pub(crate) fn offset(value: i64) -> Offset {
    Offset(value as u64)
}

/// A `writer_positions` row: the last appended position and the idempotency keys appended at it.
pub(crate) type Dedupe = (Vec<u8>, Vec<Vec<u8>>);

/// Changes an append skipped as replayed: how many, and the position of the first.
pub(crate) struct Skipped {
    pub(crate) count: usize,
    pub(crate) first: Vec<u8>,
}

/// What [`skip_replayed`] made of a batch.
pub(crate) struct Replay {
    /// The changes to append.
    pub(crate) kept: Vec<Change>,
    /// The `writer_positions` state to store after appending them; `None` when nothing is kept.
    pub(crate) state: Option<Dedupe>,
    /// `None` when nothing was skipped.
    pub(crate) skipped: Option<Skipped>,
}

/// The changes of `batch` not already appended according to `last`, the writer's stored
/// `(position, keys)` for the partition (see `LogStore::append`), with the state to store after
/// appending them and what was skipped. Positions compare as raw bytes, which is `Position`'s
/// order. The same rule as `walle-log-sql`'s.
pub(crate) fn skip_replayed(last: Option<Dedupe>, batch: Vec<Change>) -> Replay {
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
pub(crate) fn position_text(bytes: &[u8]) -> String {
    Position::from_bytes(Bytes::copy_from_slice(bytes)).to_string()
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

        let fresh = skip_replayed(Some(stored.clone()), vec![at(9, "a")]);
        assert!(fresh.skipped.is_none());
        assert_eq!(fresh.kept.len(), 1);
        let replay = skip_replayed(Some(stored), vec![at(1, "a")]);
        assert!(replay.kept.is_empty() && replay.state.is_none());
        assert_eq!(replay.skipped.expect("skipped").count, 1);
    }

    #[test]
    fn now_is_unix_microseconds() {
        // After 2020-01-01, before 2100-01-01.
        assert!((1_577_836_800_000_000..4_102_444_800_000_000).contains(&now_micros()));
    }
}
