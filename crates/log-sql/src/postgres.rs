//! `LogStore` on Postgres, in schema `walle` of walle's system DB.
//!
//! # Concurrency design
//!
//! **Offsets and visibility.** An append reads its partition's head with
//! `SELECT next_offset, next_byte FROM log_heads ... FOR UPDATE`, which takes the head row lock and
//! holds it until the transaction ends, then allocates `[head, head + n)` and stores the new head. A
//! concurrent append to the same partition blocks on that lock until the first commits (it then
//! reads the updated row and allocates after it) or aborts (it then allocates the same offsets
//! the aborted one would have had). So batches of a partition commit in offset order, and the head
//! row and its batch row commit atomically: the set of committed batches is always a gap-free
//! prefix `[0, head)` (minus what retention trimmed from the front, see "Retention"), and a reader
//! can never observe offset N+1 committed while offset N is not.
//!
//! **Byte accounting.** The head row also holds `next_byte`, the sum of the payload lengths
//! (`octet_length(payload)`) of every batch appended to the partition. Under the same head lock an
//! append writes its batch with `start_byte = next_byte` and adds the payload's length to the
//! head, in the statements it already runs: no new statement and no new lock. So the bytes of the
//! batches from one to the head are `next_byte - start_byte`, gap-free like the offsets.
//! Migration 0015 backfilled both for logs written before it.
//!
//! **Fencing.** A writer's epoch lives in its `writer_epochs` row, which only moves forward. The
//! row is not locked by appends; instead every writer has an advisory lock, `(EPOCH_LOCK_CLASS,
//! hashtext(writer))`:
//!
//! - *Bump.* Before a `PgLog`'s first append of a `(writer, epoch)` it records the epoch in a
//!   transaction of its own: it takes the writer's advisory lock **exclusively**, upserts the row
//!   (`WHERE stored <= new`), commits and caches the epoch as confirmed. If the stored epoch is
//!   higher, the append is `Fenced` instead.
//! - *Append.* Its transaction first takes the writer's advisory lock **shared**, then reads the
//!   stored epoch. Higher than the lease: `Fenced`. Equal: continue. Lower or missing (the cache is
//!   stale, e.g. the row was deleted): roll back, drop the cache entry, bump and retry once.
//!
//! Why a stale writer's append either commits before a new epoch is recorded or is rejected: the
//! bump's exclusive lock waits for every open shared holder, so each append of the old epoch that
//! has already read its epoch commits (or aborts) before the new epoch's row version commits. An
//! append whose shared lock is granted after that commit reads the row with a snapshot taken after
//! it (appends run at READ COMMITTED, which they request explicitly; each statement sees what
//! committed before it started, and Postgres releases locks only after a commit is visible), so it
//! sees the higher epoch. Appends of one writer to different partitions only share the lock, so
//! they no longer serialise on each other. `hashtext` is a 32-bit hash: two writers whose names
//! collide share one advisory lock, so one's bump also waits for the other's in-flight appends.
//! That costs a wait, never correctness.
//!
//! Older walle binaries fenced by upserting the row and holding it to commit. Their upsert does
//! not wait for this version's shared advisory holders, so with old and new binaries writing for
//! one writer a stale append could commit after the new epoch was recorded: an upgrade across
//! this change needs all of a source's writers stopped first (docs site, Known limitations).
//!
//! **Lock order.** An append locks, in this order and only these: (0) its writer's advisory lock,
//! shared, (1) its partition's `log_heads` row, (2) its `(writer, partition)` `writer_positions`
//! row. Every append acquires them in the same order, so appends cannot deadlock with each other.
//! A bump holds only the writer's advisory lock (exclusive) and its `writer_epochs` row, never a
//! head or dedupe row, and runs on its own connection with no append transaction of its caller
//! open (one that finds it must bump rolls back first). A bump waits only for appends that already
//! hold lock 0; those wait only for head and dedupe rows, which no bump holds. Appends queued
//! behind a bump on lock 0 hold no other lock yet, since lock 0 is their first. So there is no
//! cycle. Commits lock only their `consumer_offsets` row and read `log_heads` without locking, so
//! they cannot take part in a cycle either.
//!
//! Retention's statements (`retention.rs`) take no lock an append takes, and none of them waits
//! while holding a lock another of them waits for:
//!
//! - A *join* locks its partition's `log_starts` row (shared). Only a fresh insert also locks
//!   its new `consumer_offsets` row; `ON CONFLICT DO NOTHING` on an existing row locks nothing.
//!   It is one statement, and while it waits for a trim's `log_starts` lock it holds no
//!   `consumer_offsets` row yet.
//! - A *claim* is a join whose `ON CONFLICT DO UPDATE` records its epoch and member on an
//!   existing row (`WHERE consumer_offsets.epoch <= excluded.epoch`), so it locks the group's
//!   `consumer_offsets` row, fresh or existing (a refused update locks it too), while holding its
//!   partition's `log_starts` row shared. It is one statement and takes them in that order:
//!   `log_starts` (shared), then the `consumer_offsets` row. Trims take `log_starts`
//!   exclusively and never lock `consumer_offsets`; commits lock `consumer_offsets` and never
//!   `log_starts`; forgets lock `consumer_offsets` rows after the limits lock and never
//!   `log_starts`; owner-fenced writes (below) hold a `consumer_offsets` row shared and then
//!   parking rows, never `log_starts`. Nothing holds a `consumer_offsets` row while it waits
//!   for `log_starts`, so a claim waiting for either lock closes no cycle.
//! - A *trim* takes, in this order, the partition's trim lock (`TRIM_LOCK_CLASS`, a transaction
//!   try-lock, which never waits), the `log_starts` row (exclusive) and the batch rows it
//!   deletes. It reads `consumer_offsets` and `log_floors` without locking and never touches a
//!   `log_heads` row, so appends and commits never wait for it.
//! - A *floor raise* takes the group's limits lock (`LIMITS_LOCK_CLASS`, a try-lock), then its
//!   `log_floors` rows, and inserts `log_discards` rows. It reads `consumer_offsets` without
//!   locking. Only floor raises and forgets write `log_floors`, both under the limits lock.
//! - A *forget* waits for the group's limits lock first, holding nothing, then locks the group's
//!   `consumer_offsets`, `log_floors` and `log_orphans` rows and inserts its audit row. A commit
//!   or join that meets one of those rows waits for it, holding nothing it waits for in turn.
//! - Marking *orphans* locks `log_orphans` rows only.
//! - *Vacuum* runs outside any transaction on one pooled connection, under a session try-lock
//!   (`VACUUM_LOCK_CLASS`); `VACUUM (SKIP_LOCKED)` takes the table's share-update-exclusive
//!   lock, which no append, read or trim conflicts with, or skips the run.
//!
//! A bump commits on its own, so a new epoch is recorded even if the append that triggered it
//! then fails. That only fences the older epoch sooner, which granting the newer lease allows.
//!
//! **Replay dedupe.** The `writer_positions` row is read under lock 2, the batch filtered against
//! it, and the row upserted in the same transaction as the batch insert, so the dedupe state and
//! the log can never disagree after a crash. A batch whose every change is skipped commits
//! nothing; it moves no head and sends no notification. The row lock only makes
//! concurrent appends of one `(writer, partition)` safe, not correct: the later-committing one is
//! filtered against the earlier one's position, so a lower position is skipped. Per the
//! `LogStore::append` contract, a writer's appends to a partition must be sequential. An append
//! that skips anything logs a warning, at most once a minute per `(writer, partition)`
//! ([`ReplayWarnings`]): skips that keep coming mean the source's positions went backwards.
//!
//! **Retention.** Retention deletes whole batches from the front of a partition. The
//! `log_starts` row of a partition holds its *log start*, the first retained offset (the head
//! when nothing is retained); a trim moves it in the same transaction as its delete, under the
//! row's `FOR UPDATE` lock, and never touches the head row, so appends never wait for trims. The
//! retained batches therefore cover exactly `[start, head)`.
//!
//! - *Reads* need no lock. A read's one statement returns the batch containing `from` (the last
//!   starting at or before it) onwards; with `from` below the head and `max > 0`, a first batch
//!   starting after `from`, or none, means the batch containing `from` was trimmed, and the read is
//!   `Truncated` with that batch's start (or, when no retained batch starts before `from + max`,
//!   the current `log_starts` row, which the trim moved above `from` when it committed). The read's
//!   SQL is unchanged; the gap is detected from its rows.
//! - *Trims* run in one READ COMMITTED transaction: the partition's trim try-lock (another
//!   process trimming it means this one skips), `log_starts ... FOR UPDATE` (the start `s`),
//!   then `F`, the least `max(committed, floor)` over the partition's groups, read from
//!   `consumer_offsets` *after* that lock (no group: `F = s`). It deletes at most `max_batches`
//!   batches with `start_offset >= s` and `end_offset <= F` in offset order (with `keep`, only
//!   the run of them from `s` appended at least `keep` ago) and moves the start to the end of
//!   the last.
//! - *Joins* register a fresh consumer group at the log start in one statement,
//!   `INSERT INTO consumer_offsets ... SELECT ... FROM log_starts ... FOR SHARE ON CONFLICT DO
//!   NOTHING`, then read the stored row (its offset, and its epoch for fencing). The `FOR SHARE`
//!   conflicts with a trim's `FOR UPDATE`: a trim that committed first is seen (the join starts
//!   at its new start), and one that comes later waits for the join's insert to commit and then
//!   counts the new group when it decides how far it may delete. So a trim racing a join never
//!   deletes the offset the join chose. A *claim* runs the same insert (its `ON CONFLICT` only
//!   updates the epoch and member of an existing row, never its offset), so the same holds.
//!
//! **Owner fencing (D14).** An owner-fenced parking write (`parking.rs`) is one autocommit
//! statement whose first CTE, `fence AS MATERIALIZED (SELECT epoch FROM consumer_offsets ...
//! FOR SHARE)`, reads the writer's row, and whose write carries the guard `NOT EXISTS (SELECT 1
//! FROM fence WHERE fence.epoch > <fence epoch>)` in its own WHERE; the statement returns the
//! row's epoch, so the caller tells `Fenced` (the guard wrote nothing) from a no-op. The guard
//! refers to no row of the write, so it is evaluated, and the fence row read and locked, before
//! the write produces or locks any row of its own. `record_skip` (`retention.rs`) does the same
//! in a READ COMMITTED transaction of two statements: [`fenced_by`], then its insert. A missing
//! row is not fenced (every owner joins or claims, which inserts it, before it writes).
//!
//! Why a claim cannot slip in between: the share lock is held to commit and conflicts with the
//! row lock of every commit, fresh join, claim and forget. A claim that committed before the
//! fenced statement's lock is seen (at READ COMMITTED a row lock always lands on the latest
//! committed row version, also when it first waits for an in-flight claim, so the epoch the
//! guard reads is the newest one); a claim that comes later waits until the write has
//! committed, so the write precedes the claim and the new owner, which acts only after its
//! claim, sees it. A stale owner that stalled between its local checks and the write can
//! therefore never land the write after a takeover.
//!
//! Lock order of a fenced write: (1) the `consumer_offsets` row, shared, (2) the rows it writes
//! (`parked`, `discarded`, `parked_redelivery`, or a `log_discards` insert). No path takes them
//! the other way round: commits, joins, claims and forgets touch no parking row or
//! `log_discards`, and purges and expiries (the pipeline's advisory lock, then `parked` rows) and
//! unfenced (operator) writes, which are plain single statements again, read no
//! `consumer_offsets`. Share holders do not conflict with each other. So the waits are: a
//! commit, claim or forget waits for fenced writes, a fenced write waits for the holders of
//! parking rows (other fenced writes, purges, expiries, operator writes), and none of those
//! waits for a lock a commit, claim or forget holds (a forget's limits lock is taken by floor
//! raises and forgets only). No cycle.
//!
//! **Wakeups.** Workers block in `wait_for` on a per-partition [`Notify`], re-checking the head
//! at least every `FALLBACK_POLL` in case a wakeup was missed. An append that committed
//! something wakes them in two ways, both after its commit and outside its transaction:
//!
//! - *In process:* it wakes the partition's waiters of its own `PgLog` directly.
//! - *Other processes:* it adds the partition to a pending set and signals the notifier task,
//!   which owns one dedicated connection (outside both pools, `application_name`
//!   `walle-notifier`). The notifier takes the whole set and sends it as
//!   `SELECT pg_notify('walle_log', '<p>,<p>,...')` in autocommit, split so every payload stays
//!   under `MAX_NOTIFY_PAYLOAD` bytes. Appends that land while a NOTIFY is in flight coalesce
//!   into the next one. Every `PgLog`'s listener (`LISTEN walle_log`) turns a payload into wakeups
//!   of the partitions it names; it also accepts the single-partition payload `"<p>"` that older
//!   walle binaries send (older binaries in turn understand a payload naming one partition only,
//!   so their workers fall back to polling for lists).
//!
//! An append's transaction therefore no longer issues `pg_notify`, so its commit does not take
//! Postgres's database-wide notification queue lock and appends to different partitions commit
//! concurrently. The cost is that the wakeup is no longer atomic with the commit: if the process
//! crashes between the commit and the NOTIFY, or the notifier's statement fails, workers in other
//! processes miss the wakeup and see the batch at their next fallback poll, i.e. at most
//! `FALLBACK_POLL` later. On an error the notifier logs a warning (at most once a minute), drops
//! its connection, waits `FALLBACK_POLL` and reconnects; partitions it had taken are not
//! re-queued, since the fallback poll already covers them. Appends never wait for the notifier.

use std::collections::{BTreeSet, HashMap};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use sqlx::migrate::{MigrateError, Migrator};
use sqlx::postgres::{PgConnectOptions, PgListener, PgPool, PgPoolOptions};
use sqlx::{AssertSqlSafe, Connection, PgConnection};
use tokio::sync::Notify;
use tokio::task::JoinHandle;
use tokio::time::Instant;
use walle_core::log::{
    AppendObserver, AppendPhase, ConsumerGroup, ConsumerLease, Floor, LogEntry, LogError, LogStore,
    Offset, OffsetRange, ReplayWarnings, WriterLease,
};
use walle_core::migrations::MigrationError;
use walle_core::parking::OwnerFence;
use walle_core::retention::LimitKind;
use walle_core::{Change, Position};

use crate::migrations::WALLE_SET;

/// `LISTEN`/`NOTIFY` channel; the payload is a comma-separated list of partition numbers (older
/// walle binaries send a single one).
const CHANNEL: &str = "walle_log";
/// A NOTIFY payload stays under this many bytes (Postgres's limit is 8000); larger sets of
/// partitions are split over several NOTIFYs.
const MAX_NOTIFY_PAYLOAD: usize = 7_900;
/// `application_name` of the notifier's connection (module docs, "Wakeups").
const NOTIFIER_APPLICATION: &str = "walle-notifier";
/// The notifier logs a failure at most this often.
const NOTIFIER_WARNING_INTERVAL: Duration = Duration::from_secs(60);
/// Serializes schema creation and `log_meta` initialization between concurrent `connect`s.
const INIT_LOCK_KEY: i64 = 0x7761_6c6c_655f_6c6f; // "walle_lo"
/// `wait_for` re-checks `end()` at least this often in case a notification was missed (e.g.
/// while the listener reconnected).
const FALLBACK_POLL: Duration = Duration::from_secs(1);
/// First key of a writer's advisory lock (see module docs, "Fencing"); the second is
/// `hashtext(writer)`.
const EPOCH_LOCK_CLASS: i32 = 0x7765_706f; // "wepo"
/// First key of a partition's trim lock, `pg_try_advisory_xact_lock(TRIM_LOCK_CLASS, partition)`
/// (module docs, "Retention"): one trim of a partition at a time across processes.
pub(crate) const TRIM_LOCK_CLASS: i32 = 0x7774_726d; // "wtrm"
/// First key of a consumer group's limits lock, `(LIMITS_LOCK_CLASS, hashtext(group))`: one floor
/// raise (or forget) of a group at a time across processes.
pub(crate) const LIMITS_LOCK_CLASS: i32 = 0x776c_696d; // "wlim"
/// The session-level advisory lock one process holds while it runs `VACUUM` on `log_batches`.
/// Public (hidden) so tests can hold it.
pub const VACUUM_LOCK_CLASS: i64 = 0x7761_6c6c_655f_7661; // "walle_va"
/// Appends and bumps rely on READ COMMITTED (see module docs), whatever the database's default.
pub(crate) const BEGIN: &str = "BEGIN ISOLATION LEVEL READ COMMITTED";

/// The owner-fence check of a write in `tx` (module docs, "Owner fencing"): read the fence's
/// `consumer_offsets` row `FOR SHARE`, which holds it until `tx` ends, so no commit, join or
/// claim records a newer epoch before the write commits. `Some(current)` when the stored epoch
/// is above `fence.epoch` (the write must not apply); `None` when it is not, or there is no row.
/// `tx` must run at READ COMMITTED (see [`BEGIN`]), so the read sees the latest committed epoch.
pub(crate) async fn fenced_by(
    tx: &mut PgConnection,
    fence: &OwnerFence,
) -> Result<Option<u64>, Box<dyn std::error::Error + Send + Sync>> {
    let partition = i32::try_from(fence.partition)?;
    let current: Option<i64> = sqlx::query_scalar(
        "SELECT epoch FROM walle.consumer_offsets WHERE grp = $1 AND partition = $2 FOR SHARE",
    )
    .bind(&fence.group.0)
    .bind(partition)
    .fetch_optional(tx)
    .await?;
    // Stored epochs are never negative; a fence epoch beyond i64 is above all of them.
    Ok(current
        .map(|c| c as u64)
        .filter(|current| *current > fence.epoch))
}

/// Postgres-backed `LogStore`.
pub struct PgLog {
    append_pool: PgPool,
    read_pool: PgPool,
    partitions: u32,
    wakeups: Arc<[Notify]>,
    listener: JoinHandle<()>,
    /// Sends the wakeup NOTIFYs (module docs, "Wakeups").
    notifier: JoinHandle<()>,
    /// Partitions with commits the notifier has not sent yet, and the signal that wakes it.
    pending: Arc<(Mutex<BTreeSet<u32>>, Notify)>,
    replay_warnings: ReplayWarnings,
    observer: Option<Arc<dyn AppendObserver>>,
    /// Writer → the highest epoch this `PgLog` has recorded in `writer_epochs` (by a bump).
    /// Only an optimisation: appends check the stored epoch themselves.
    confirmed: Mutex<HashMap<String, u64>>,
}

/// The two connection pools of a [`PgLog`]. They may be the same pool (clones share connections).
#[derive(Clone)]
pub struct PgLogPools {
    /// Used by `append`.
    pub append: PgPool,
    /// Used by `read`, `end`, `wait_for`, `commit` and `committed`.
    pub read: PgPool,
}

impl PgLog {
    /// Connect to the system DB at `url`, apply the log's migrations (schema `walle`) and open or
    /// create a log with `partitions` partitions. One default-sized pool serves appends and
    /// reads; see [`with_pools`](Self::with_pools) to size them separately.
    ///
    /// Errors if `partitions` is 0 or the existing log was created with a different count.
    pub async fn connect(url: &str, partitions: u32) -> Result<PgLog, LogError> {
        if partitions == 0 {
            return Err(zero_partitions());
        }
        let pool = PgPoolOptions::new().connect(url).await.map_err(backend)?;
        Self::with_pools(
            url,
            partitions,
            PgLogPools {
                append: pool.clone(),
                read: pool,
            },
        )
        .await
    }

    /// Like [`connect`](Self::connect), with `pools` serving appends and reads. Migrations, the
    /// partition check, the notification listener and the notifier use connections of their own,
    /// so lazily
    /// connecting pools (`connect_lazy`) open nothing until their first use.
    pub async fn with_pools(
        url: &str,
        partitions: u32,
        pools: PgLogPools,
    ) -> Result<PgLog, LogError> {
        if partitions == 0 {
            return Err(zero_partitions());
        }
        let count = i32::try_from(partitions)
            .map_err(|_| LogError::Backend(format!("too many partitions: {partitions}").into()))?;

        let mut conn = PgConnection::connect(url).await.map_err(backend)?;
        migrate(&mut conn, None).await.map_err(backend)?;
        init_meta(&mut conn, count).await?;
        conn.close().await.map_err(backend)?;

        // Listen before returning so no append made after `connect` goes unnoticed.
        let mut listener = PgListener::connect(url).await.map_err(backend)?;
        listener.listen(CHANNEL).await.map_err(backend)?;
        let wakeups: Arc<[Notify]> = (0..partitions).map(|_| Notify::new()).collect();
        let listener = tokio::spawn(fan_out(listener, Arc::clone(&wakeups)));

        let notifier_options = url
            .parse::<PgConnectOptions>()
            .map_err(backend)?
            .application_name(NOTIFIER_APPLICATION);
        let notifier_conn = PgConnection::connect_with(&notifier_options)
            .await
            .map_err(backend)?;
        let pending: Arc<(Mutex<BTreeSet<u32>>, Notify)> = Arc::default();
        let notifier = tokio::spawn(notify_loop(
            notifier_options,
            notifier_conn,
            Arc::clone(&pending),
        ));

        Ok(PgLog {
            append_pool: pools.append,
            read_pool: pools.read,
            partitions,
            wakeups,
            listener,
            notifier,
            pending,
            replay_warnings: ReplayWarnings::default(),
            observer: None,
            confirmed: Mutex::new(HashMap::new()),
        })
    }

    /// Report the time each append spends in each [`AppendPhase`] to `observer`. Without one,
    /// appends take no timings.
    pub fn with_observer(mut self, observer: Arc<dyn AppendObserver>) -> Self {
        self.observer = Some(observer);
        self
    }

    /// Report the time since `*since` as `phase` and restart the clock. A no-op without an
    /// observer.
    fn observe(&self, phase: AppendPhase, since: &mut Option<Instant>) {
        if let (Some(observer), Some(started)) = (&self.observer, since.as_mut()) {
            let now = Instant::now();
            observer.phase(phase, now.saturating_duration_since(*started));
            *started = now;
        }
    }

    /// The start of a phase clock: `None` without an observer, so appends read no clock.
    fn clock(&self) -> Option<Instant> {
        self.observer.as_ref().map(|_| Instant::now())
    }

    /// The time since `since`, or zero without a clock.
    fn elapsed(since: Option<Instant>) -> Duration {
        since.map_or(Duration::ZERO, |started| {
            Instant::now().saturating_duration_since(started)
        })
    }

    /// Report `elapsed` as `phase`. A no-op without an observer.
    fn report(&self, phase: AppendPhase, elapsed: Duration) {
        if let Some(observer) = &self.observer {
            observer.phase(phase, elapsed);
        }
    }

    fn confirmed(&self) -> std::sync::MutexGuard<'_, HashMap<String, u64>> {
        // The map holds no invariant a panic could break.
        self.confirmed
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// Whether this `PgLog` has recorded `lease.epoch` for `lease.writer`.
    fn is_confirmed(&self, lease: &WriterLease) -> bool {
        self.confirmed().get(&lease.writer) == Some(&lease.epoch)
    }

    /// Record `lease.epoch` as the writer's epoch in a transaction of its own, under the writer's
    /// exclusive advisory lock, so it commits only once every append holding the lock shared has
    /// ended (module docs, "Fencing"). `Fenced` if a higher epoch is recorded.
    async fn bump(&self, lease: &WriterLease, epoch: i64) -> Result<(), LogError> {
        let mut tx = self.append_pool.begin_with(BEGIN).await.map_err(backend)?;
        sqlx::query("SELECT pg_advisory_xact_lock($1, hashtext($2))")
            .bind(EPOCH_LOCK_CLASS)
            .bind(&lease.writer)
            .execute(&mut *tx)
            .await
            .map_err(backend)?;
        // The row is locked even when the WHERE rejects the update, so `current` below is stable.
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
            return Err(fenced(lease, current));
        }
        tx.commit().await.map_err(backend)?;
        let mut confirmed = self.confirmed();
        let highest = confirmed.entry(lease.writer.clone()).or_insert(lease.epoch);
        *highest = (*highest).max(lease.epoch);
        Ok(())
    }

    /// Begin an append's transaction and check fencing in it (module docs, "Fencing"): the
    /// writer's shared advisory lock (lock 0), then the stored epoch, bumping first when this
    /// `PgLog` has not recorded `lease.epoch`. Reports the `Acquire` and `Fence` phases, the
    /// latter including any bump.
    async fn fenced_tx(
        &self,
        lease: &WriterLease,
        epoch: i64,
    ) -> Result<sqlx::Transaction<'static, sqlx::Postgres>, LogError> {
        let mut acquire = Duration::ZERO;
        let mut fence = Duration::ZERO;
        let mut rebumped = false;
        let result = loop {
            if !self.is_confirmed(lease) {
                let clock = self.clock();
                let bumped = self.bump(lease, epoch).await;
                fence += Self::elapsed(clock);
                if let Err(e) = bumped {
                    break Err(e);
                }
            }

            let clock = self.clock();
            let mut tx = match self.append_pool.begin_with(BEGIN).await {
                Ok(tx) => tx,
                Err(e) => break Err(backend(e)),
            };
            acquire += Self::elapsed(clock);
            let clock = self.clock();
            let stored = async {
                sqlx::query("SELECT pg_advisory_xact_lock_shared($1, hashtext($2))")
                    .bind(EPOCH_LOCK_CLASS)
                    .bind(&lease.writer)
                    .execute(&mut *tx)
                    .await?;
                sqlx::query_scalar::<_, i64>(
                    "SELECT epoch FROM walle.writer_epochs WHERE writer = $1",
                )
                .bind(&lease.writer)
                .fetch_optional(&mut *tx)
                .await
            }
            .await;
            fence += Self::elapsed(clock);
            match stored {
                Err(e) => break Err(backend(e)),
                Ok(Some(current)) if current > epoch => break Err(fenced(lease, current)),
                Ok(Some(current)) if current == epoch => break Ok(tx),
                // Lower or missing: our record is stale. Release the shared lock before bumping
                // (the bump needs it exclusively), then try once more.
                Ok(stored) => {
                    let clock = self.clock();
                    let rolled_back = tx.rollback().await;
                    self.confirmed().remove(&lease.writer);
                    fence += Self::elapsed(clock);
                    if let Err(e) = rolled_back {
                        break Err(backend(e));
                    }
                    if rebumped {
                        break Err(LogError::Backend(
                            format!(
                                "writer {} epoch {} not recorded after bumping it (stored: {stored:?})",
                                lease.writer, lease.epoch
                            )
                            .into(),
                        ));
                    }
                    rebumped = true;
                }
            }
        };
        self.report(AppendPhase::Acquire, acquire);
        self.report(AppendPhase::Fence, fence);
        result
    }

    /// The pool appends use.
    pub fn append_pool(&self) -> &PgPool {
        &self.append_pool
    }

    /// The pool reads, commits and head lookups use, e.g. to share with
    /// [`PgParking::from_pool`](crate::PgParking::from_pool).
    pub fn read_pool(&self) -> &PgPool {
        &self.read_pool
    }

    /// After a commit that appended to `partition`: wake its waiters in this process now, and
    /// queue it for the notifier, which wakes the other processes (module docs, "Wakeups").
    fn wake(&self, partition: u32) {
        if let Some(wakeup) = self.wakeups.get(partition as usize) {
            wakeup.notify_waiters();
        }
        let (queued, signal) = &*self.pending;
        // The set holds no invariant a panic could break.
        queued
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(partition);
        // Stores a permit if the notifier is busy, so it goes round once more.
        signal.notify_one();
    }

    pub(crate) fn check(&self, partition: u32) -> Result<i32, LogError> {
        if partition < self.partitions {
            // `connect` bounds `partitions` by `i32::MAX`.
            Ok(partition as i32)
        } else {
            Err(LogError::NoSuchPartition(partition))
        }
    }

    async fn has_log_start(&self, partition: i32) -> Result<bool, LogError> {
        sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM walle.log_starts WHERE partition = $1)")
            .bind(partition)
            .fetch_one(&self.read_pool)
            .await
            .map_err(backend)
    }

    async fn head(&self, partition: i32) -> Result<i64, LogError> {
        sqlx::query_scalar("SELECT next_offset FROM walle.log_heads WHERE partition = $1")
            .bind(partition)
            .fetch_one(&self.read_pool)
            .await
            .map_err(backend)
    }
}

impl Drop for PgLog {
    fn drop(&mut self) {
        self.listener.abort();
        self.notifier.abort();
    }
}

fn zero_partitions() -> LogError {
    LogError::Backend("a log needs at least one partition".into())
}

pub(crate) fn backend(e: impl std::error::Error + Send + Sync + 'static) -> LogError {
    LogError::Backend(Box::new(e))
}

fn fenced(lease: &WriterLease, current: i64) -> LogError {
    LogError::Fenced {
        writer: lease.writer.clone(),
        epoch: lease.epoch,
        current: current as u64,
    }
}

fn truncated(partition: u32, from: Offset, start: i64) -> LogError {
    LogError::Truncated {
        partition,
        offset: from.0,
        start: start as u64,
    }
}

fn epoch_param(epoch: u64) -> Result<i64, LogError> {
    i64::try_from(epoch).map_err(|_| LogError::Backend(format!("epoch {epoch} exceeds i64").into()))
}

/// Offsets beyond `i64::MAX` are beyond any stored offset; clamping keeps comparisons correct.
pub(crate) fn offset_param(offset: Offset) -> i64 {
    i64::try_from(offset.0).unwrap_or(i64::MAX)
}

pub(crate) fn offset(value: i64) -> Offset {
    Offset(value as u64)
}

/// walle's embedded migrations (the log's, the parking store's, the schema registry's and the
/// backfill store's).
pub(crate) fn migrator() -> Migrator {
    sqlx::migrate!("./migrations")
}

/// Apply walle's embedded migrations on `conn` with `search_path = walle`, which also keeps
/// sqlx's `_sqlx_migrations` table in `walle`, away from other migration sets in the same
/// database. Idempotent; leaves `conn`'s `search_path` changed, so `conn` must not be returned to
/// a pool afterwards.
///
/// With `lock_wait`, every lock wait on `conn` (sqlx's migration lock included) is bounded by it
/// (`lock_timeout`), and a lock wait that runs out outside a migration's own statements is
/// [`MigrationError::LockTimeout`]. A database holding versions this binary does not know, or
/// whose checksums differ, fails with [`MigrationError::NewerThanBinary`] or
/// [`MigrationError::Modified`].
pub(crate) async fn migrate(
    conn: &mut PgConnection,
    lock_wait: Option<Duration>,
) -> Result<(), MigrationError> {
    let timed_out = |e: sqlx::Error| match lock_wait {
        Some(wait) if is_lock_timeout(&e) => MigrationError::LockTimeout(wait),
        _ => MigrationError::Backend(e.to_string()),
    };
    sqlx::query("SET client_min_messages = warning")
        .execute(&mut *conn)
        .await
        .map_err(timed_out)?;
    if let Some(wait) = lock_wait {
        sqlx::query(AssertSqlSafe(format!(
            "SET lock_timeout = '{}ms'",
            wait.as_millis().max(1)
        )))
        .execute(&mut *conn)
        .await
        .map_err(timed_out)?;
    }
    let mut tx = conn.begin().await.map_err(timed_out)?;
    sqlx::query("SELECT pg_advisory_xact_lock($1)")
        .bind(INIT_LOCK_KEY)
        .execute(&mut *tx)
        .await
        .map_err(timed_out)?;
    sqlx::query("CREATE SCHEMA IF NOT EXISTS walle")
        .execute(&mut *tx)
        .await
        .map_err(timed_out)?;
    tx.commit().await.map_err(timed_out)?;
    sqlx::query("SET search_path = walle")
        .execute(&mut *conn)
        .await
        .map_err(timed_out)?;
    migrator()
        .run_direct(None, conn, false)
        .await
        .map_err(|e| match e {
            MigrateError::VersionMissing(version) => MigrationError::NewerThanBinary {
                set: WALLE_SET,
                versions: vec![version],
            },
            MigrateError::VersionMismatch(version) => MigrationError::Modified {
                set: WALLE_SET,
                versions: vec![version],
            },
            MigrateError::Execute(e) => timed_out(e),
            other => MigrationError::Backend(other.to_string()),
        })
}

/// Postgres's `lock_not_available`, raised when `lock_timeout` runs out.
fn is_lock_timeout(e: &sqlx::Error) -> bool {
    e.as_database_error()
        .and_then(|e| e.code())
        .is_some_and(|code| code == "55P03")
}

/// Record the partition count and create the head rows, or check them against an existing log.
async fn init_meta(conn: &mut PgConnection, partitions: i32) -> Result<(), LogError> {
    let mut tx = conn.begin().await.map_err(backend)?;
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
            sqlx::query(
                "INSERT INTO walle.log_starts (partition, start_offset) \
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

/// The partitions a `walle_log` payload names: `"7"` (older walle binaries) or `"3,7,12"`.
/// Entries that are not partition numbers are ignored.
fn parse_partitions(payload: &str) -> Vec<usize> {
    payload
        .split(',')
        .filter_map(|entry| entry.trim().parse().ok())
        .collect()
}

/// `partitions` as comma-separated NOTIFY payloads, each shorter than [`MAX_NOTIFY_PAYLOAD`]
/// bytes, in ascending order. Empty for no partitions.
fn notify_payloads(partitions: &BTreeSet<u32>) -> Vec<String> {
    let mut payloads = Vec::new();
    let mut current = String::new();
    for partition in partitions {
        let entry = partition.to_string();
        if !current.is_empty() && current.len() + 1 + entry.len() >= MAX_NOTIFY_PAYLOAD {
            payloads.push(std::mem::take(&mut current));
        }
        if !current.is_empty() {
            current.push(',');
        }
        current.push_str(&entry);
    }
    if !current.is_empty() {
        payloads.push(current);
    }
    payloads
}

/// Take every partition queued so far and return the NOTIFY payloads for them
/// ([`notify_payloads`]); the set is left empty.
fn take_payloads(queued: &Mutex<BTreeSet<u32>>) -> Vec<String> {
    let taken = std::mem::take(&mut *queued.lock().unwrap_or_else(PoisonError::into_inner));
    notify_payloads(&taken)
}

/// The notifier task (module docs, "Wakeups"): wait for the signal, take every pending
/// partition and NOTIFY them on its own connection in autocommit. On an error, warn (rate
/// limited), drop the connection, wait [`FALLBACK_POLL`] and reconnect; the partitions taken are
/// left to the waiters' fallback poll.
async fn notify_loop(
    options: PgConnectOptions,
    conn: PgConnection,
    pending: Arc<(Mutex<BTreeSet<u32>>, Notify)>,
) {
    let (queued, signal) = &*pending;
    let mut conn = Some(conn);
    let mut warned: Option<Instant> = None;
    let mut warn = |what: &str, e: &sqlx::Error| {
        let now = Instant::now();
        if warned.is_none_or(|at| now.saturating_duration_since(at) >= NOTIFIER_WARNING_INTERVAL) {
            warned = Some(now);
            tracing::warn!(
                error = %e,
                "walle log notifier {what} failed; other processes' workers fall back to \
                 polling every {FALLBACK_POLL:?} until it reconnects"
            );
        }
    };
    loop {
        let mut connection = match conn.take() {
            Some(connection) => connection,
            None => match PgConnection::connect_with(&options).await {
                Ok(connection) => connection,
                Err(e) => {
                    warn("connect", &e);
                    tokio::time::sleep(FALLBACK_POLL).await;
                    continue;
                }
            },
        };
        signal.notified().await;
        let mut failed = None;
        for payload in take_payloads(queued) {
            if let Err(e) = sqlx::query("SELECT pg_notify($1, $2)")
                .bind(CHANNEL)
                .bind(payload)
                .execute(&mut connection)
                .await
            {
                failed = Some(e);
                break;
            }
        }
        match failed {
            None => conn = Some(connection),
            Some(e) => {
                warn("NOTIFY", &e);
                drop(connection);
                tokio::time::sleep(FALLBACK_POLL).await;
            }
        }
    }
}

/// Turn `NOTIFY walle_log, '<partitions>'` into wakeups of those partitions' waiters.
async fn fan_out(mut listener: PgListener, wakeups: Arc<[Notify]>) {
    loop {
        match listener.recv().await {
            Ok(notification) => {
                for p in parse_partitions(notification.payload()) {
                    if let Some(wakeup) = wakeups.get(p) {
                        wakeup.notify_waiters();
                    }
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

        let mut tx = self.fenced_tx(lease, epoch).await?;
        let mut clock = self.clock();

        if batch.is_empty() {
            let next: i64 =
                sqlx::query_scalar("SELECT next_offset FROM walle.log_heads WHERE partition = $1")
                    .bind(p)
                    .fetch_one(&mut *tx)
                    .await
                    .map_err(backend)?;
            tx.commit().await.map_err(backend)?;
            self.observe(AppendPhase::Commit, &mut clock);
            return Ok(OffsetRange {
                start: offset(next),
                end: offset(next),
            });
        }

        // Lock 1: the partition head, held until commit (see module docs).
        let (head, next_byte): (i64, i64) = sqlx::query_as(
            "SELECT next_offset, next_byte FROM walle.log_heads WHERE partition = $1 FOR UPDATE",
        )
        .bind(p)
        .fetch_one(&mut *tx)
        .await
        .map_err(backend)?;

        // Lock 2: the writer's dedupe state for this partition (absent on its first append).
        let last: Option<Dedupe> = sqlx::query_as(
            "SELECT position, keys FROM walle.writer_positions \
             WHERE writer = $1 AND partition = $2 FOR UPDATE",
        )
        .bind(&lease.writer)
        .bind(p)
        .fetch_optional(&mut *tx)
        .await
        .map_err(backend)?;
        self.observe(AppendPhase::Head, &mut clock);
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
                 promotion, another cluster), these changes are lost: see the Known limitations, \
                 https://walle-io.github.io/walle/limitations/#postgres-sources"
            );
        }
        let (kept, Some((position, keys))) = (replay.kept, replay.state) else {
            // Every change was already appended: nothing to write.
            self.observe(AppendPhase::Encode, &mut clock);
            tx.commit().await.map_err(backend)?;
            self.observe(AppendPhase::Commit, &mut clock);
            return Ok(OffsetRange {
                start: offset(head),
                end: offset(head),
            });
        };

        let start = head;
        let end = head + kept.len() as i64;
        let payload = serde_json::to_vec(&kept).map_err(backend)?;
        // `octet_length(payload)`, which the backfill of migration 0015 summed.
        let length = i64::try_from(payload.len()).map_err(backend)?;
        self.observe(AppendPhase::Encode, &mut clock);
        sqlx::query(
            "UPDATE walle.log_heads SET next_offset = $2, next_byte = $3 WHERE partition = $1",
        )
        .bind(p)
        .bind(end)
        .bind(next_byte + length)
        .execute(&mut *tx)
        .await
        .map_err(backend)?;
        sqlx::query(
            "INSERT INTO walle.log_batches (partition, start_offset, end_offset, payload, start_byte) \
             VALUES ($1, $2, $3, $4, $5)",
        )
        .bind(p)
        .bind(start)
        .bind(end)
        .bind(payload)
        .bind(next_byte)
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
        self.observe(AppendPhase::Write, &mut clock);
        tx.commit().await.map_err(backend)?;
        self.observe(AppendPhase::Commit, &mut clock);
        self.wake(partition);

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
        let from_param = offset_param(from);
        let max_param = i64::try_from(max).unwrap_or(i64::MAX);
        let upper = from_param.saturating_add(max_param);
        // One statement: the head and the rows come from one snapshot, so there is no second round
        // trip and no window in which the head moves between them. `head` is one row; the batches
        // are joined only when there is something to read (`from < head`, `max > 0`), so an empty
        // read yields the head alone (`start_offset` and `payload` NULL) and `from > head` is told
        // apart by the head column.
        // Batches overlapping [from, from + max): the one containing `from` (the last starting at
        // or before it) onwards, so the primary key bounds the scan on both sides.
        let rows: Vec<(i64, Option<i64>, Option<Vec<u8>>)> = sqlx::query_as(
            "WITH head AS (SELECT next_offset FROM walle.log_heads WHERE partition = $1) \
             SELECT head.next_offset, b.start_offset, b.payload \
             FROM head LEFT JOIN LATERAL ( \
                 SELECT start_offset, payload FROM walle.log_batches \
                 WHERE partition = $1 \
                   AND start_offset >= COALESCE( \
                       (SELECT start_offset FROM walle.log_batches \
                        WHERE partition = $1 AND start_offset <= $2 \
                        ORDER BY start_offset DESC LIMIT 1), 0) \
                   AND start_offset < $3 \
                   AND end_offset > $2 \
             ) b ON $2 < head.next_offset AND $4 > 0 \
             ORDER BY b.start_offset",
        )
        .bind(p)
        .bind(from_param)
        .bind(upper)
        .bind(max_param)
        .fetch_all(&self.read_pool)
        .await
        .map_err(backend)?;
        let Some(&(end, _, _)) = rows.first() else {
            return Err(LogError::Backend(
                format!("partition {partition} has no log head").into(),
            ));
        };
        if from_param > end {
            return Err(LogError::OffsetOutOfRange {
                partition,
                offset: from.0,
            });
        }
        if from_param < end && max > 0 {
            // Below the head, batches form a gap-free range from the log start (module docs,
            // "Retention"), so the one containing `from` is returned unless it was trimmed.
            match rows.first() {
                Some(&(_, Some(first), _)) if first <= from_param => {}
                Some(&(_, Some(first), _)) => return Err(truncated(partition, from, first)),
                // No retained batch starts below `from + max`: ask the log start, which the trim
                // that deleted the batch containing `from` moved above it (or a later one did).
                _ => {
                    let start: i64 = sqlx::query_scalar(
                        "SELECT start_offset FROM walle.log_starts WHERE partition = $1",
                    )
                    .bind(p)
                    .fetch_one(&self.read_pool)
                    .await
                    .map_err(backend)?;
                    return Err(truncated(partition, from, start));
                }
            }
        }

        let mut entries = Vec::new();
        for (start, payload) in rows
            .into_iter()
            .filter_map(|(_, start, payload)| Some((start?, payload?)))
        {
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
        // Register before the first check so a notification between check and await is not
        // missed.
        let notified = self.wakeups[partition as usize].notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if offset(self.head(p).await?) > after {
            return Ok(true);
        }
        loop {
            let now = Instant::now();
            if now >= deadline {
                return Ok(false);
            }
            // A wakeup (an append in this process, or a NOTIFY from another) means data was
            // committed, so it is reported without asking the head again. It can be spurious for
            // this `after` (another reader consumed it first, a coalesced NOTIFY, or the echo of
            // this process's own NOTIFY arriving after its direct wakeup): the caller then reads
            // an empty batch and waits again. The fallback poll has no wakeup behind
            // it, so it checks the head.
            if tokio::time::timeout((deadline - now).min(FALLBACK_POLL), notified.as_mut())
                .await
                .is_ok()
            {
                return Ok(true);
            }
            // Re-registered before the check, as above.
            notified.set(self.wakeups[partition as usize].notified());
            notified.as_mut().enable();
            if offset(self.head(p).await?) > after {
                return Ok(true);
            }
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
            .fetch_optional(&self.read_pool)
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
            .fetch_one(&self.read_pool)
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
        .fetch_optional(&self.read_pool)
        .await
        .map_err(backend)?;
        Ok(committed.map(offset))
    }

    async fn join(
        &self,
        group: &ConsumerGroup,
        lease: &ConsumerLease,
        partition: u32,
    ) -> Result<Offset, LogError> {
        let p = self.check(partition)?;
        let epoch = epoch_param(lease.epoch)?;
        loop {
            // A fresh group is committed at the log start, read `FOR SHARE` so a trim moving it
            // (which holds the row `FOR UPDATE`) either commits first, and this sees its new
            // start, or waits for this insert to commit, and then counts the group (module docs,
            // "Retention"). An existing row is left as it is.
            let inserted = sqlx::query(
                "INSERT INTO walle.consumer_offsets (grp, partition, next_offset, epoch, member) \
                 SELECT $1, $2, s.start_offset, $3, $4 FROM walle.log_starts s \
                 WHERE s.partition = $2 FOR SHARE \
                 ON CONFLICT (grp, partition) DO NOTHING",
            )
            .bind(&group.0)
            .bind(p)
            .bind(epoch)
            .bind(&lease.member)
            .execute(&self.read_pool)
            .await
            .map_err(backend)?
            .rows_affected();
            let stored: Option<(i64, i64)> = sqlx::query_as(
                "SELECT next_offset, epoch FROM walle.consumer_offsets \
                 WHERE grp = $1 AND partition = $2",
            )
            .bind(&group.0)
            .bind(p)
            .fetch_optional(&self.read_pool)
            .await
            .map_err(backend)?;
            match stored {
                Some((_, current)) if epoch < current => {
                    return Err(LogError::ConsumerFenced {
                        group: group.0.clone(),
                        partition,
                        member: lease.member.clone(),
                        epoch: lease.epoch,
                        current: current as u64,
                    });
                }
                Some((next, _)) => return Ok(offset(next)),
                // Nothing inserted and nothing stored: without a log start the insert selects
                // nothing, and retrying would loop forever.
                None if inserted == 0 && !self.has_log_start(p).await? => {
                    return Err(LogError::Backend(
                        format!("partition {partition} has no log start").into(),
                    ));
                }
                // The group was forgotten between the two statements: join it afresh.
                None => {}
            }
        }
    }

    async fn claim(
        &self,
        group: &ConsumerGroup,
        lease: &ConsumerLease,
        partition: u32,
    ) -> Result<Offset, LogError> {
        let p = self.check(partition)?;
        let epoch = epoch_param(lease.epoch)?;
        loop {
            // `join`'s statement (a fresh group is committed at the log start, read `FOR SHARE`
            // against trims), and on an existing row the epoch and member are recorded unless
            // the stored epoch is higher. The conflicting row is locked either way (module docs,
            // "Lock order"). The offset is never changed.
            let recorded = sqlx::query(
                "INSERT INTO walle.consumer_offsets (grp, partition, next_offset, epoch, member) \
                 SELECT $1, $2, s.start_offset, $3, $4 FROM walle.log_starts s \
                 WHERE s.partition = $2 FOR SHARE \
                 ON CONFLICT (grp, partition) DO UPDATE \
                   SET epoch = excluded.epoch, member = excluded.member \
                   WHERE consumer_offsets.epoch <= excluded.epoch",
            )
            .bind(&group.0)
            .bind(p)
            .bind(epoch)
            .bind(&lease.member)
            .execute(&self.read_pool)
            .await
            .map_err(backend)?
            .rows_affected();
            let stored: Option<(i64, i64)> = sqlx::query_as(
                "SELECT next_offset, epoch FROM walle.consumer_offsets \
                 WHERE grp = $1 AND partition = $2",
            )
            .bind(&group.0)
            .bind(p)
            .fetch_optional(&self.read_pool)
            .await
            .map_err(backend)?;
            match stored {
                // Epochs only grow: refused, or a newer claim committed since.
                Some((_, current)) if epoch < current => {
                    return Err(LogError::ConsumerFenced {
                        group: group.0.clone(),
                        partition,
                        member: lease.member.clone(),
                        epoch: lease.epoch,
                        current: current as u64,
                    });
                }
                // Recorded; an operator's forget-group between the two statements can only have
                // deleted the row, which the read would have shown as `None`.
                Some((next, _)) if recorded > 0 => return Ok(offset(next)),
                // Nothing recorded and not fenced: without a log start the insert selects
                // nothing (so its conflict never fires), and retrying would loop forever.
                _ if recorded == 0 && !self.has_log_start(p).await? => {
                    return Err(LogError::Backend(
                        format!("partition {partition} has no log start").into(),
                    ));
                }
                // The row changed between the two statements (the group was forgotten, and
                // perhaps joined again): claim afresh.
                _ => {}
            }
        }
    }

    async fn floor(
        &self,
        group: &ConsumerGroup,
        partition: u32,
    ) -> Result<Option<Floor>, LogError> {
        let p = self.check(partition)?;
        let floor: Option<(i64, String)> = sqlx::query_as(
            "SELECT floor_offset, reason FROM walle.log_floors WHERE grp = $1 AND partition = $2",
        )
        .bind(&group.0)
        .bind(p)
        .fetch_optional(&self.read_pool)
        .await
        .map_err(backend)?;
        floor
            .map(|(floor, reason)| {
                let reason = LimitKind::parse(&reason).ok_or_else(|| {
                    LogError::Backend(format!("log_floors has an unknown reason {reason:?}").into())
                })?;
                Ok(Floor {
                    offset: offset(floor),
                    reason,
                })
            })
            .transpose()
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

    #[test]
    fn listener_accepts_single_and_list_payloads() {
        // A previous walle sends one partition per NOTIFY; this one sends lists.
        assert_eq!(parse_partitions("7"), vec![7]);
        assert_eq!(parse_partitions("3,7,12"), vec![3, 7, 12]);
        assert_eq!(parse_partitions("x,4"), vec![4]);
        assert_eq!(parse_partitions(""), Vec::<usize>::new());
        assert_eq!(parse_partitions("1,,-2,2"), vec![1, 2]);
    }

    /// Partitions queued before one signal go out as one payload, and the queue is left empty
    /// (the notifier's take step); a second take with nothing queued sends nothing.
    #[test]
    fn take_payloads_coalesces_the_queue_into_one_notify() {
        let queued = Mutex::new(BTreeSet::new());
        for partition in [2, 0, 3, 1, 2] {
            queued.lock().unwrap().insert(partition);
        }
        assert_eq!(take_payloads(&queued), vec!["0,1,2,3".to_owned()]);
        assert!(queued.lock().unwrap().is_empty());
        assert!(take_payloads(&queued).is_empty());
    }

    #[test]
    fn notify_payloads_are_comma_lists_under_the_limit() {
        let few: BTreeSet<u32> = [3, 7, 12].into();
        assert_eq!(notify_payloads(&few), vec!["3,7,12".to_owned()]);
        assert!(notify_payloads(&BTreeSet::new()).is_empty());

        // Enough partitions to overflow one payload: every one is sent exactly once, in order,
        // and no payload reaches the limit.
        let many: BTreeSet<u32> = (0..5_000).collect();
        let payloads = notify_payloads(&many);
        assert!(payloads.len() > 1, "{} payloads", payloads.len());
        assert!(payloads.iter().all(|p| p.len() < MAX_NOTIFY_PAYLOAD));
        let sent: Vec<u32> = payloads
            .iter()
            .flat_map(|p| parse_partitions(p))
            .map(|p| p as u32)
            .collect();
        assert_eq!(sent, many.into_iter().collect::<Vec<_>>());
    }
}
