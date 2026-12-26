//! The log on Postgres, in schema `walle` of walle's system DB: [`PgLog`] (`LogNamespaces`, and
//! retention) and its views, [`PgNamespace`](crate::PgNamespace) (`LogStore`).
//!
//! # Concurrency design
//!
//! **Namespaces (plan 12c, decisions N1, N2, N4).** Each source appends to its own namespace, a
//! block of *physical* partitions `[base, base + N)` of the log tables (`N` is `log.partitions`,
//! the same for every namespace), recorded in `log_namespaces` with `base = slot * N`. Slot 0 is
//! the *shared range*: the partitions `0..N` every source appended to before migration 0017.
//! Slots are allocated monotonically and never reused, so a physical partition always means one
//! namespace. Only `log_heads`, `log_starts` and `log_batches` are keyed by physical partitions;
//! everything else (`consumer_offsets`, `log_floors`, `writer_positions`, `log_discards`, parking
//! rows, lease names) keeps the *logical* partition `0..N` of a view.
//!
//! Logical partition `i` of a view is one stream: the shared partition `i` up to its frozen end
//! `E_i` (`log_legacy`), then the namespace's physical partition `base + i`, which `open` creates
//! with its head at `(E_i, end_byte_i)` and its log start at `E_i`. So offsets are contiguous
//! across the shared end, and one consumer row, one floor and one dedupe row per (group or writer,
//! logical partition) cover both segments. A read returns entries of one segment only: below
//! `E_i` from the shared partition (whose head is `E_i`), from `E_i` on from the namespace's. The
//! stream's start is the shared start while the shared partition still holds entries and the
//! namespace's partition starts at `E_i`, else the namespace's (a namespace trimmed above `E_i`
//! leaves a gap no stream crosses). Nothing appends to the shared range: the `log_heads_frozen`
//! trigger (a `BEFORE UPDATE` row trigger with a constant `WHEN (OLD.partition < N)` clause, so
//! namespace appends never call its function) fails any head update there with SQLSTATE `WL001`,
//! which stops a binary that predates namespaces at its next append. Migration 0017 first locks
//! `log_heads` (`EXCLUSIVE`), so an append of such a binary in flight when it starts commits
//! before `E_i` is recorded, and none can commit between that and the trigger.
//!
//! *Open.* `open` reads the namespace's row; a missing one is created under the initialization
//! advisory lock (`INIT_LOCK_KEY`, transaction level), which serializes concurrent `open`s across
//! processes: the row in the next slot and its `N` head and start rows, in one transaction. A
//! view loads `log_legacy` once; it never changes after 0017.
//!
//! *Consumer namespaces (N9).* `consumer_offsets.namespace` records the namespace a group reads.
//! A join, claim or commit records the view's on a row that has none (a fresh row, or one written
//! before 0017), and all three refuse a row of another namespace (`NamespaceMismatch`), checked after
//! the epoch fence and in the same statement, so a refused call records nothing.
//!
//! **Offsets and visibility.** An append reads its (physical) partition's head with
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
//! shared, (1) its physical partition's `log_heads` row, (2) its `(writer, logical partition)`
//! `writer_positions` row. Every append acquires them in the same order, so appends cannot deadlock with each other.
//! A bump holds only the writer's advisory lock (exclusive) and its `writer_epochs` row, never a
//! head or dedupe row, and runs on its own connection with no append transaction of its caller
//! open (one that finds it must bump rolls back first). A bump waits only for appends that already
//! hold lock 0; those wait only for head and dedupe rows, which no bump holds. Appends queued
//! behind a bump on lock 0 hold no other lock yet, since lock 0 is their first. So there is no
//! cycle. Commits lock only their `consumer_offsets` row and read `log_heads` without locking, so
//! they cannot take part in a cycle either. An `open` that creates a namespace holds the
//! initialization lock and inserts new head and start rows nobody else can hold yet.
//!
//! Retention's statements (`retention.rs`) take no lock an append takes, and none of them waits
//! while holding a lock another of them waits for:
//!
//! - A *join* locks the two `log_starts` rows of its stream (shared): the shared partition's
//!   first, then the namespace's (the order every statement that locks both uses; a CTE makes
//!   the second wait for the first). Its `ON CONFLICT DO UPDATE` records the view's namespace on
//!   an existing row that has none, so it locks the group's `consumer_offsets` row, fresh or
//!   existing (a refused update locks it too), after both `log_starts` rows. It is one
//!   statement, and while it waits for a trim's `log_starts` lock it holds no `consumer_offsets`
//!   row yet.
//! - A *claim* is a join whose `ON CONFLICT DO UPDATE` also records its epoch and member on an
//!   existing row (`WHERE consumer_offsets.epoch <= excluded.epoch` and the namespace matches).
//!   It is one statement and takes its locks in the same order: the two `log_starts` rows
//!   (shared, shared one first), then the `consumer_offsets` row. Trims take `log_starts` rows
//!   in the same order (see below) and never lock `consumer_offsets`; commits lock `consumer_offsets` and never
//!   `log_starts`; forgets lock `consumer_offsets` rows after the limits lock and never
//!   `log_starts`; owner-fenced writes (below) hold a `consumer_offsets` row shared and then
//!   parking rows, never `log_starts`. Nothing holds a `consumer_offsets` row while it waits
//!   for `log_starts`, so a claim waiting for either lock closes no cycle.
//! - A *join at an offset* (`join_at`) is two autocommit statements. The first updates an
//!   existing `consumer_offsets` row only. The second, for a group without one, takes a join's
//!   locks in a join's order (a refused one writes no row). A *claim of an existing row*
//!   (`claim_existing`) locks that row only, and so does a *commit to one* (`commit_existing`).
//! - A replay's *creation* (`replays.rs`) locks the `log_starts` rows of every stream it holds
//!   (shared) in one statement, in ascending order of physical partition, which puts every
//!   shared partition before every namespace's. Only then does it write: its `replays` row and
//!   its group's `consumer_offsets` rows, all new under an id no other transaction has seen, so
//!   it waits for nothing after its last `log_starts` lock. Why no cycle: joins, claims and
//!   trims also take `log_starts` rows in ascending order (the shared partition's, then the
//!   namespace's, at most one of each), so every transaction that waits for one of those rows
//!   holds only lower ones, whichever queue it waits in. What a holder of one may wait for
//!   besides (a join's or claim's `consumer_offsets` row, last) is held by nobody who waits for
//!   a `log_starts` row; a trim's advisory lock is never waited for. Appends and commits take no
//!   `log_starts` row, and no forget does.
//! - A replay's *end* (finish, fail, cancel) takes its group's limits lock, then its `replays` row,
//!   then deletes the group's `consumer_offsets`, `log_floors` and `log_orphans` rows, in a
//!   forget's order. The limits lock is a forget's first lock too, so the two never delete one
//!   group's rows at once, in two orders. Whoever holds the `replays` row otherwise (a runner's
//!   claim or progress) takes nothing after it. A runner's claim takes its pipeline's replay start
//!   lock (`REPLAY_START_LOCK_CLASS`) before the row, holding nothing while it waits for it, and
//!   nobody else takes that lock. A commit or claim of the group holds one consumer row
//!   and waits for nothing. An end waits for `log_starts` never, so it is in no cycle with
//!   creations or trims.
//! - *Releasing ended replays* (`release_ended`) is one statement that deletes the rows a late
//!   commit wrote back for a replay that ended. It locks them with `SKIP LOCKED` before it
//!   deletes them, so it waits for nobody and is in no cycle; a row it skips is left for the
//!   next janitor tick. It needs no lock against a creation: one snapshot reads the consumer rows
//!   and the `replays` rows, a creation commits both together, and neither an end nor an id is
//!   ever undone, so a row whose replay is not open in the snapshot belongs to none that may run.
//! - A *trim* of a physical partition takes, in this order, the partition's trim lock
//!   (`TRIM_LOCK_CLASS`, a transaction try-lock keyed by the physical partition, which never
//!   waits), for a namespace partition its shared partition's `log_starts` row (shared), its own
//!   `log_starts` row (exclusive) and the batch rows it deletes. It reads `consumer_offsets` and
//!   `log_floors` without locking and never touches a `log_heads` row, so appends and commits
//!   never wait for it. It takes the stream's two rows in the order a join does and holds the
//!   shared one only shared, so it closes no cycle with a join (which holds both shared) or with
//!   a trim of the shared partition (which holds only that row).
//! - A *floor raise* takes the group's limits lock (`LIMITS_LOCK_CLASS`, a try-lock), then its
//!   `log_floors` rows, and inserts `log_discards` rows. It reads `consumer_offsets` without
//!   locking. What else writes `log_floors` only deletes: a forget and a replay's end, both under
//!   the limits lock too, and the release of ended replays, whose groups no raise touches.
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
//!   `consumer_offsets` *after* that lock (no group: the caller's unconsumed bound, else `F = s`,
//!   decision N8). It deletes at most `max_batches`
//!   batches with `start_offset >= s` and `end_offset <= F` in offset order (with `keep`, only
//!   the run of them from `s` appended at least `keep` ago) and moves the start to the end of
//!   the last. That one update of the `log_starts` row also records what was deleted (its newest
//!   append time and the start it left, migration 0021), which `LogStore::oldest` reads for
//!   replays of a time range; it takes no lock the trim did not hold. A trim that deletes nothing
//!   makes it too, once, when it finds a start that an older version left without a record: the
//!   shared range, once empty, is never deleted from again. When the caller's bound set `F` and entries were deleted, it inserts the
//!   `log_discards` row recording them in the same transaction.
//! - *Joins* register a fresh consumer group at its stream's start in one statement,
//!   `INSERT INTO consumer_offsets ... SELECT ... FROM log_starts ... FOR SHARE ON CONFLICT ...`
//!   (both `log_starts` rows of the stream, see "Lock order"), then read the stored row (its
//!   offset, its epoch for fencing and its namespace). The `FOR SHARE` conflicts with a trim's
//!   `FOR UPDATE`: a trim that committed first is seen (the join starts at its new start), and
//!   one that comes later waits for the join's insert to commit and then counts the new group
//!   when it decides how far it may delete. So a trim racing a join never deletes the offset the
//!   join chose. A *claim* runs the same insert (its `ON CONFLICT` updates the epoch, member and
//!   namespace of an existing row, never its offset), so the same holds. A `join_at` inserts at
//!   a given offset instead, if it is at or above the start read under the same locks
//!   (`Truncated` otherwise), and a replay's creation does that for several partitions in one
//!   transaction, all or none: what they hold cannot be trimmed under them either.
//! - *Namespaces (decision N6).* Trims take physical partitions; `usage` lists them with their
//!   namespace and logical index. A trim of a shared partition is bounded by every group of its
//!   logical partition (each of their streams holds it), a namespace's by its own groups and the
//!   groups that have no namespace yet. A group's backlog and `oldest_batches` are measured on
//!   its stream: the shared partition below `E_i` (`log_legacy`), then its namespace's; a group
//!   with no namespace reads the shared partition.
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
//! **Wakeups (N14).** Workers block in `wait_for` on the [`Notify`] of their view's physical
//! partition (only the namespace's grows; the shared segment is frozen), re-checking the head at
//! least every `FALLBACK_POLL` in case a wakeup was missed. A `PgLog` keeps its `Notify`s in a map
//! by physical partition, created on demand, since namespaces appear at runtime in other
//! processes. An append that committed something wakes them in two ways, both after its commit
//! and outside its transaction:
//!
//! - *In process:* it wakes the physical partition's waiters of its own `PgLog` directly.
//! - *Other processes:* it adds the partition to a pending set and signals the notifier task,
//!   which owns one dedicated connection (outside both pools, `application_name`
//!   `walle-notifier`). The notifier takes the whole set and sends it as
//!   `SELECT pg_notify('walle_log', '<p>,<p>,...')` (physical partitions) in autocommit, split so
//!   every payload stays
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

use bytes::Bytes;
use sqlx::migrate::{MigrateError, Migrator};
use sqlx::postgres::{PgConnectOptions, PgListener, PgPool, PgPoolOptions};
use sqlx::{AssertSqlSafe, Connection, PgConnection};
use tokio::sync::Notify;
use tokio::task::JoinHandle;
use tokio::time::Instant;
use walle_core::log::{
    AppendObserver, LogError, LogId, Offset, ReplayWarnings, SHARED_NAMESPACE, WriterLease,
};
use walle_core::migrations::MigrationError;
use walle_core::parking::OwnerFence;
use walle_core::{Change, Position};

use crate::migrations::WALLE_SET;

/// `LISTEN`/`NOTIFY` channel; the payload is a comma-separated list of physical partition numbers
/// (older walle binaries send a single one).
const CHANNEL: &str = "walle_log";
/// A NOTIFY payload stays under this many bytes (Postgres's limit is 8000); larger sets of
/// partitions are split over several NOTIFYs.
const MAX_NOTIFY_PAYLOAD: usize = 7_900;
/// `application_name` of the notifier's connection (module docs, "Wakeups").
const NOTIFIER_APPLICATION: &str = "walle-notifier";
/// The notifier logs a failure at most this often.
const NOTIFIER_WARNING_INTERVAL: Duration = Duration::from_secs(60);
/// Serializes schema creation and `log_meta` initialization between concurrent `connect`s.
pub(crate) const INIT_LOCK_KEY: i64 = 0x7761_6c6c_655f_6c6f; // "walle_lo"
/// `wait_for` re-checks `end()` at least this often in case a notification was missed (e.g.
/// while the listener reconnected).
pub(crate) const FALLBACK_POLL: Duration = Duration::from_secs(1);
/// First key of a writer's advisory lock (see module docs, "Fencing"); the second is
/// `hashtext(writer)`.
pub(crate) const EPOCH_LOCK_CLASS: i32 = 0x7765_706f; // "wepo"
/// First key of a partition's trim lock, `pg_try_advisory_xact_lock(TRIM_LOCK_CLASS, partition)`
/// (module docs, "Retention"): one trim of a partition at a time across processes.
pub(crate) const TRIM_LOCK_CLASS: i32 = 0x7774_726d; // "wtrm"
/// First key of a consumer group's limits lock, `(LIMITS_LOCK_CLASS, hashtext(group))`: one floor
/// raise (or forget) of a group at a time across processes.
pub(crate) const LIMITS_LOCK_CLASS: i32 = 0x776c_696d; // "wlim"
/// First key of a pipeline's replay start lock, `(REPLAY_START_LOCK_CLASS, hashtext(pipeline))`:
/// the claims of its replays take turns, so they cannot start more than may run at once.
pub(crate) const REPLAY_START_LOCK_CLASS: i32 = 0x7772_7374; // "wrst"
/// The session-level advisory lock one process holds while it runs `VACUUM` on `log_batches`.
/// Public (hidden) so tests can hold it.
pub const VACUUM_LOCK_CLASS: i64 = 0x7761_6c6c_655f_7661; // "walle_va"
/// Appends and bumps rely on READ COMMITTED (see module docs), whatever the database's default.
pub(crate) const BEGIN: &str = "BEGIN ISOLATION LEVEL READ COMMITTED";
/// [`BEGIN`] for a write of several statements that holds a lock a takeover needs: the server ends
/// it, with its session, after 2 s without a statement. A process that freezes or loses its network
/// inside one would otherwise keep the row for as long as it is frozen, and nobody could take over
/// what it ran.
///
/// Why 2 s: a member renews its leases at least three times per `lease_ttl`, and `lease_ttl` is 3 s
/// or more, so a holder that renewed on time and freezes has 2 s of its lease or more left. Its row
/// is then free before another member can take the lease. If its renewals were late, the other one
/// waits 2 s at most for each such transaction before it.
///
/// Only the time between two statements counts, not how long one runs or waits for a lock. A gap
/// longer than that costs the write: its next statement fails like any other on a lost connection,
/// nothing of it stays, and it can be tried again.
pub(crate) const BEGIN_BOUNDED: &str = "BEGIN ISOLATION LEVEL READ COMMITTED; \
     SET LOCAL idle_in_transaction_session_timeout = '2s'";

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

/// Postgres-backed log: the root of its namespaces
/// ([`LogNamespaces`](walle_core::log::LogNamespaces)), whose views
/// ([`PgNamespace`](crate::PgNamespace)) are the `LogStore`s, and of its retention.
pub struct PgLog {
    pub(crate) inner: Arc<Inner>,
    /// Handed to every view opened afterwards.
    pub(crate) observer: Option<Arc<dyn AppendObserver>>,
}

/// What a [`PgLog`] and its views share: the pools, the wakeups and the epoch cache. The
/// listener and the notifier run while any of them is alive.
pub(crate) struct Inner {
    pub(crate) append_pool: PgPool,
    pub(crate) read_pool: PgPool,
    /// Logical partitions per namespace.
    pub(crate) partitions: u32,
    pub(crate) wakeups: Arc<Wakeups>,
    listener: JoinHandle<()>,
    /// Sends the wakeup NOTIFYs (module docs, "Wakeups").
    notifier: JoinHandle<()>,
    /// Physical partitions with commits the notifier has not sent yet, and the signal that wakes
    /// it.
    pending: Arc<(Mutex<BTreeSet<u32>>, Notify)>,
    pub(crate) replay_warnings: ReplayWarnings,
    /// The log's durable identity (migration 0020), read once: it never changes.
    pub(crate) log_id: LogId,
    /// Writer → the highest epoch this `PgLog` has recorded in `writer_epochs` (by a bump).
    /// Only an optimisation: appends check the stored epoch themselves.
    confirmed: Mutex<HashMap<String, u64>>,
}

/// The waiters of each physical partition (module docs, "Wakeups"), created on demand: a
/// namespace another process creates appears at runtime.
#[derive(Default)]
pub(crate) struct Wakeups(Mutex<HashMap<u32, Arc<Notify>>>);

impl Wakeups {
    fn map(&self) -> std::sync::MutexGuard<'_, HashMap<u32, Arc<Notify>>> {
        // The map holds no invariant a panic could break.
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The waiters of physical partition `partition`.
    pub(crate) fn of(&self, partition: u32) -> Arc<Notify> {
        Arc::clone(self.map().entry(partition).or_default())
    }

    /// Wake the waiters of physical partition `partition`, if it has any.
    fn wake(&self, partition: u32) {
        if let Some(wakeup) = self.map().get(&partition) {
            wakeup.notify_waiters();
        }
    }

    fn wake_all(&self) {
        self.map()
            .values()
            .for_each(|wakeup| wakeup.notify_waiters());
    }
}

/// The two connection pools of a [`PgLog`]. They may be the same pool (clones share connections).
#[derive(Clone)]
pub struct PgLogPools {
    /// Used by `append`.
    pub append: PgPool,
    /// Used by `read`, `end`, `wait_for`, `commit`, `committed`, `open` and retention.
    pub read: PgPool,
}

impl PgLog {
    /// Connect to the system DB at `url`, apply the log's migrations (schema `walle`) and open or
    /// create a log with `partitions` partitions per namespace. One default-sized pool serves
    /// appends and reads; see [`with_pools`](Self::with_pools) to size them separately.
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
        let log_id = init_meta(&mut conn, count).await?;
        conn.close().await.map_err(backend)?;

        // Listen before returning so no append made after `connect` goes unnoticed.
        let mut listener = PgListener::connect(url).await.map_err(backend)?;
        listener.listen(CHANNEL).await.map_err(backend)?;
        let wakeups: Arc<Wakeups> = Arc::default();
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
            inner: Arc::new(Inner {
                append_pool: pools.append,
                read_pool: pools.read,
                partitions,
                wakeups,
                listener,
                notifier,
                pending,
                replay_warnings: ReplayWarnings::default(),
                log_id,
                confirmed: Mutex::new(HashMap::new()),
            }),
            observer: None,
        })
    }

    /// Report the time each append spends in each [`AppendPhase`](walle_core::log::AppendPhase) to `observer`, for every view
    /// opened afterwards. Without one, appends take no timings.
    pub fn with_observer(mut self, observer: Arc<dyn AppendObserver>) -> Self {
        self.observer = Some(observer);
        self
    }

    /// The pool appends use.
    pub fn append_pool(&self) -> &PgPool {
        &self.inner.append_pool
    }

    /// The pool reads, commits and head lookups use, e.g. to share with
    /// [`PgParking::from_pool`](crate::PgParking::from_pool).
    pub fn read_pool(&self) -> &PgPool {
        &self.inner.read_pool
    }

    /// `partition` as a logical partition number.
    pub(crate) fn check(&self, partition: u32) -> Result<i32, LogError> {
        self.inner.check(partition)
    }
}

impl Inner {
    /// `partition` as a logical partition number: below the per-namespace count.
    pub(crate) fn check(&self, partition: u32) -> Result<i32, LogError> {
        if partition < self.partitions {
            // `connect` bounds `partitions` by `i32::MAX`.
            Ok(partition as i32)
        } else {
            Err(LogError::NoSuchPartition(partition))
        }
    }

    fn confirmed(&self) -> std::sync::MutexGuard<'_, HashMap<String, u64>> {
        // The map holds no invariant a panic could break.
        self.confirmed
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// Whether this `PgLog` has recorded `lease.epoch` for `lease.writer`.
    pub(crate) fn is_confirmed(&self, lease: &WriterLease) -> bool {
        self.confirmed().get(&lease.writer) == Some(&lease.epoch)
    }

    /// Forget the epoch recorded for `writer` (it went stale).
    pub(crate) fn unconfirm(&self, writer: &str) {
        self.confirmed().remove(writer);
    }

    /// Record `lease.epoch` as the writer's epoch in a transaction of its own, under the writer's
    /// exclusive advisory lock, so it commits only once every append holding the lock shared has
    /// ended (module docs, "Fencing"). `Fenced` if a higher epoch is recorded.
    pub(crate) async fn bump(&self, lease: &WriterLease, epoch: i64) -> Result<(), LogError> {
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

    /// After a commit that appended to physical partition `partition`: wake its waiters in this
    /// process now, and queue it for the notifier, which wakes the other processes (module docs,
    /// "Wakeups").
    pub(crate) fn wake(&self, partition: u32) {
        self.wakeups.wake(partition);
        let (queued, signal) = &*self.pending;
        // The set holds no invariant a panic could break.
        queued
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(partition);
        // Stores a permit if the notifier is busy, so it goes round once more.
        signal.notify_one();
    }

    /// The head of physical partition `partition`.
    pub(crate) async fn head(&self, partition: i32) -> Result<i64, LogError> {
        sqlx::query_scalar("SELECT next_offset FROM walle.log_heads WHERE partition = $1")
            .bind(partition)
            .fetch_one(&self.read_pool)
            .await
            .map_err(backend)
    }
}

impl Drop for Inner {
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

pub(crate) fn fenced(lease: &WriterLease, current: i64) -> LogError {
    LogError::Fenced {
        writer: lease.writer.clone(),
        epoch: lease.epoch,
        current: current as u64,
    }
}

pub(crate) fn truncated(partition: u32, from: Offset, start: i64) -> LogError {
    LogError::Truncated {
        partition,
        offset: from.0,
        start: start as u64,
    }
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

/// walle's embedded migrations (the log's, the parking store's, the schema registry's, the
/// backfill store's and the replay store's, among others).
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

/// Record the partition count and create the shared range's head rows, or check them against an
/// existing log. Returns the log's identity (migration 0020 or `log_meta`'s default made it).
async fn init_meta(conn: &mut PgConnection, partitions: i32) -> Result<LogId, LogError> {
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
            // What migration 0017 writes for an existing log (it ran before this row existed):
            // the shared range, empty and frozen.
            sqlx::query(
                "INSERT INTO walle.log_namespaces (namespace, slot, base, partitions) \
                 VALUES ($1, 0, 0, $2)",
            )
            .bind(SHARED_NAMESPACE)
            .bind(partitions)
            .execute(&mut *tx)
            .await
            .map_err(backend)?;
            sqlx::query(
                "INSERT INTO walle.log_legacy (partition, end_offset, end_byte) \
                 SELECT p, 0, 0 FROM generate_series(0, $1 - 1) AS p",
            )
            .bind(partitions)
            .execute(&mut *tx)
            .await
            .map_err(backend)?;
            sqlx::query(AssertSqlSafe(frozen_trigger(partitions)))
                .execute(&mut *tx)
                .await
                .map_err(backend)?;
        }
    }
    // Under the initialization lock, after the row exists.
    let id: String = sqlx::query_scalar("SELECT log_id::text FROM walle.log_meta")
        .fetch_one(&mut *tx)
        .await
        .map_err(backend)?;
    tx.commit().await.map_err(backend)?;
    id.parse::<LogId>()
        .map_err(|e| LogError::Backend(format!("walle.log_meta.log_id: {e}").into()))
}

/// The `log_heads_frozen` trigger of migration 0017 for a log of `partitions` partitions: a
/// constant `WHEN` clause, so appends to namespace partitions never call the function.
fn frozen_trigger(partitions: i32) -> String {
    format!(
        "CREATE TRIGGER log_heads_frozen BEFORE UPDATE ON walle.log_heads FOR EACH ROW \
         WHEN (OLD.partition < {partitions}) EXECUTE FUNCTION walle.log_heads_frozen()"
    )
}

/// The physical partitions a `walle_log` payload names: `"7"` (older walle binaries) or
/// `"3,7,12"`. Entries that are not partition numbers are ignored.
fn parse_partitions(payload: &str) -> Vec<u32> {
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

/// Turn `NOTIFY walle_log, '<partitions>'` into wakeups of those physical partitions' waiters.
async fn fan_out(mut listener: PgListener, wakeups: Arc<Wakeups>) {
    loop {
        match listener.recv().await {
            Ok(notification) => {
                for p in parse_partitions(notification.payload()) {
                    wakeups.wake(p);
                }
            }
            Err(e) => {
                // `recv` reconnects on the next call; notifications sent meanwhile are lost, so
                // wake everyone to re-check (and `wait_for` polls as a fallback anyway).
                tracing::warn!(error = %e, "walle log listener error; reconnecting");
                wakeups.wake_all();
                tokio::time::sleep(FALLBACK_POLL).await;
            }
        }
    }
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
/// order.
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
        assert_eq!(parse_partitions(""), Vec::<u32>::new());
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
        let sent: Vec<u32> = payloads.iter().flat_map(|p| parse_partitions(p)).collect();
        assert_eq!(sent, many.into_iter().collect::<Vec<_>>());
    }
}
