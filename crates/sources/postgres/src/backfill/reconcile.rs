//! The `Reconciler`: puts backfill chunks into the reader's dispatch order without ever
//! reordering a key against the live stream.
//!
//! This restates "The ordering argument" of `docs/superpowers/plans/2026-11-26-backfills.md`,
//! which is the specification this module implements.
//!
//! # The invariant
//!
//! A chunk C of table T is read in a REPEATABLE READ transaction whose snapshot is
//! S = (xmin, xmax, xip), together with L = `pg_current_wal_insert_lsn()` read after S. A streamed
//! transaction X with (widened) xid x is visible in S iff `x < xmin || (x < xmax && x ∉ xip)`.
//! For every key k that C emits, the dispatch sequence must be: every change of k from a
//! transaction visible in S, then C's row for k, then every change of k from a transaction not
//! visible in S. C's row is exactly the state of k after its visible changes, the log keeps
//! dispatch order per partition and workers deliver per key in log order, so no backfilled row
//! ever reaches a sink after a newer live change, and no live change is lost or overwritten.
//!
//! # Windows
//!
//! Before the chunk transaction starts, the backfill manager [`open`](Reconciler::open)s a
//! window W(C). From then on every stream batch is recorded into W under the same lock that
//! dispatches it ([`dispatch_stream`](Reconciler::dispatch_stream)): every xid (for the
//! lingering check below, whatever table it touches) and, for changes of T, the xids per group
//! key and the xids of truncates. An update that moved its row to another key is recorded under
//! the old key too (the destination passes it in [`StreamBatch::moved_keys`]), so a chunk row for
//! the old key is evicted as well. A change without a transaction counts as invisible. Each
//! recorded change of a key also notes whether it was a partial update (`Op::Update` with
//! `changed_cols: Some`, an unchanged TOAST column omitted); the old key of a moved row never is.
//!
//! # The insertion rule
//!
//! [`try_insert`](Reconciler::try_insert) dispatches C only when both hold, checked and acted on
//! under the lock, so no stream batch can slip between the check and the dispatch:
//!
//! 1. **Frontier.** F ≥ L, where F is the larger of the end LSN of the last `Commit` the
//!    destination dispatched and the slot's polled `confirmed_flush_lsn`. A transaction visible
//!    in S committed before S was taken; Postgres writes the commit record before it leaves the
//!    proc array, so that record ends at or before L. The stream is in commit order, so once a
//!    `Commit` ending at or after L was dispatched (or etl confirmed L), every visible
//!    transaction was dispatched before C. Visible changes therefore come first. After a failed
//!    append, "dispatched" means dispatched since the emitter's reset: [`pause`](Reconciler::pause)
//!    rolls the frontier back, because etl replays every commit not known durable.
//! 2. **Eviction.** Every row whose key has a recorded change from a transaction invisible in S
//!    is dropped from C, and every row if an invisible truncate was recorded. Take an invisible
//!    X that touches k. If X is dispatched after C, it lands after C's row, as required. If it is
//!    dispatched after W opened and before C, W recorded it and k is evicted, so C says nothing
//!    about k. Invisible changes therefore come after.
//!
//! The rows that survive get the positions `Position::backfill(epoch, counter)`, with `counter`
//! increasing in dispatch order from 0 per process (continued across the runs of one source,
//! so a run on an emitter of the same epoch never reuses a position), and are dispatched as
//! writer `backfill:<source>` through the reader's own emitter, whose per-partition chains they
//! share.
//!
//! # Follow-up chunks
//!
//! Eviction is safe for order, but under the default replica identity a partial update does not
//! carry the key's unchanged TOAST columns. When such an update is the invisible change that
//! evicted a row, the sink gets the newer state without those columns, and no backfill row ever
//! fills them in. So `try_insert` also reports, in `refetch`, the evicted rows whose invisible
//! changes include a partial update. Inserts, full updates and deletes give the sink the key's
//! whole newer state, so their keys need nothing, and neither does the old key of a moved row:
//! the stream's update carries the move. After an invisible truncate nothing is re-read, since the
//! truncate removed the rows.
//!
//! The manager re-reads those keys in a follow-up chunk F. F has its own window, opened before its
//! transaction, its own snapshot and L, and goes through `snapshot_taken` and `try_insert` like
//! any chunk. The argument above never uses the shape of a chunk's `WHERE`, only that its rows
//! are the table's state at S for the keys it emits, so F's rows are placed correctly too. A key
//! that F evicts again is re-read again, up to three attempts in all, then given up. Giving up
//! loses no change, since every change of the key reaches the sink from the stream; it loses only
//! the backfill's full image, so the unchanged TOAST columns stay absent until the key's next full
//! image.
//!
//! # Parallel chunks
//!
//! Several windows may be open at once: chunks of other tables, and chunks of the key ranges of
//! one table, read in parallel. Chunks of different ranges are disjoint in keys, and each is
//! placed by its own window and snapshot. The argument above holds per chunk with no reference to
//! any other open chunk, so running chunks at once changes only memory (open windows) and source
//! load. The history below is pruned with every window's needs in mind (see "Pruning the
//! history"), so concurrent windows keep the history they need, and it is pruned even while reads
//! are saturated and some window always awaits its snapshot.
//!
//! # Lingering commits
//!
//! The remaining case is an invisible X dispatched *before* W opened. An xid ≥ xmax was assigned
//! after S, hence after W opened, so X must be in xip: its commit was flushed and decoded while
//! it was still in the proc array (a synchronous-replication wait does exactly that). This is
//! detected, not assumed away. While active, the reconciler keeps an [`XidHistory`] of every
//! dispatched xid at or above its floor. When S arrives
//! ([`snapshot_taken`](Reconciler::snapshot_taken)), C abandons itself (`Lingering`) if some
//! x ∈ xip was dispatched before W opened: x is in the history but W never saw it, or x was
//! already in the history when W first saw it (a transaction whose changes straddle W's opening
//! across batches). C also abandons itself (`HistoryGap`) when `S.xmin` is below the history's
//! floor, or when no history covered W from its opening, because then the history cannot answer
//! for every xid in xip. An abandoned chunk is redone with a new snapshot.
//!
//! The history's floor is the `xmax` of a snapshot taken after [`activate`](Reconciler::activate)
//! (see [`set_floor`](Reconciler::set_floor)): every xid at or above it was assigned after
//! activation, so the history (fed from a raw buffer between `activate` and `set_floor`) holds
//! every one of them that was dispatched. After a process restart, the gate `S.xmin ≥ floor`
//! rules out xids the previous process may have dispatched.
//!
//! # Pruning the history
//!
//! **Raising the floor never makes the check unsound.** The history only ever drops xids below
//! its floor, so "every dispatched xid at or above the floor is in the history" keeps holding.
//! Take a lingering x ∈ xip of S, dispatched before W opened. If x ≥ floor when S is checked, x is
//! in the history: it is caught by `pre` (W first saw x while x was already recorded, and x was
//! at or above the floor then too, since the floor only rises) or by "in the history, never seen
//! by W". If x < floor, then `S.xmin ≤ x < floor` and the gate abandons the chunk (`HistoryGap`).
//! So a floor raised too far costs a redone chunk, never a missed lingering commit. The prune
//! bound below is about not raising it *needlessly*: a chunk should abandon only for a real gap.
//!
//! **Snapshot xmin is monotonic in time.** `xmin` is the oldest xid still running when the
//! snapshot was taken (or `xmax` if none). Let S' be taken before S. An xid running when S is
//! taken was either assigned after S' (so it is ≥ S'.xmax ≥ S'.xmin) or assigned before S' and
//! still running then, so it is in S'.xip (≥ S'.xmin), since Postgres guarantees that an xid
//! below `xmax` and not in `xip` had ended. Hence `S.xmin ≥ S'.xmin`.
//!
//! **The bound.** The reconciler keeps `newest_xmin`, the highest `xmin` among the chunk
//! snapshots reported so far (abandoned ones included: each was a real snapshot, taken before
//! its report). When a window opens it records `opened_floor = max(history floor, newest_xmin)`.
//! Its snapshot is taken after it opened, hence after every snapshot reported by then, so by
//! monotonicity `S.xmin ≥ newest_xmin` at its opening; and a snapshot below the floor at its
//! opening abandons regardless. So the history it needs starts at `opened_floor` or later. The
//! history is pruned (on every report, `close` and `try_insert`) to the lowest of:
//!
//! - `opened_floor` of every window still awaiting its snapshot;
//! - `xmin` of every window that has its snapshot (it no longer reads the history, so this term is
//!   only conservative: it keeps a single chunk's behaviour as before);
//! - `newest_xmin`, which bounds windows not yet opened in the same way.
//!
//! Before any chunk reported a snapshot nothing is pruned, and doomed windows never read the
//! history. A window opened before a newer snapshot was reported may still get an earlier xmin
//! (reports arrive out of order across chunks), and its `opened_floor` keeps those xids. A window
//! opened after the report cannot, so a long run of overlapping parallel reads moves the floor
//! forward as each read's `opened_floor` does: the history spans roughly the xids dispatched during
//! one chunk read, not the whole backfill.
//!
//! **The cap.** The history is still capped at [`DEFAULT_HISTORY_CAP`] xids; past it the floor
//! rises regardless (later chunks below it abandon with `HistoryGap`), and a WARN, at most once a
//! minute and only then, names what held the floor. A window awaiting its snapshot that sets the
//! bound is a chunk read in flight. When a snapshot's `xmin` sets it, the history's span is that
//! snapshot's own `xmax − xmin` (a source transaction older than the xmin was still running) plus
//! the xids dispatched since it was taken (chunks in flight that have not reported since, or none
//! running); the WARN names the larger part: a long-running source transaction, the oldest chunk
//! in flight by table (a read awaiting its snapshot, or a read done and awaiting insertion while
//! the stream catches up to its insert LSN), or nothing in flight at all.
//!
//! # Wraparound
//!
//! Stream xids are 32-bit. They are widened against the largest `xmax` seen (from `set_floor`
//! and every `snapshot_taken`) to the unique 64-bit value congruent to them in
//! `(ref − 2³¹, ref + 2³¹]`; Postgres keeps every live xid within 2³¹ of the next xid.
//!
//! # Cost
//!
//! While no backfill is active and no window is open, a stream batch costs one uncontended
//! mutex and no allocation. The lock is never held across an `.await`.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use bytes::Bytes;
use futures::FutureExt as _;
use futures::future::{BoxFuture, Shared};
use tokio::sync::Notify;
use walle_core::emit::{EmitFuture, Emitter};
use walle_core::log::{LogError, WriterLease};
use walle_core::{Change, Op, Position, SourceId};

use super::snapshot::{DEFAULT_HISTORY_CAP, HistoryHolder, PgSnapshot, XidHistory, widen};

/// Stands in for the xid of a change without a transaction: never visible in any snapshot.
const NO_TXN: u64 = u64::MAX;

/// Identifies one open window.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) struct WindowId(u64);

/// One batch the destination is about to dispatch. Owned, so the dispatch can take the changes
/// after they were recorded without copying them.
pub(crate) struct StreamBatch {
    pub changes: Vec<Change>,
    /// The largest `end_lsn` of the batch's `Commit`s, if it has any.
    pub commit_end_lsn: Option<u64>,
    /// The updates that moved a row to another key, in ascending index order: `(index into
    /// changes, old group key)`. The old key is recorded like the new one, so a chunk row for it
    /// is evicted when the update is invisible. Empty (no allocation) in the common case.
    pub moved_keys: Vec<(usize, Bytes)>,
}

/// One row of a chunk.
#[derive(Debug, Clone)]
pub(crate) struct ChunkRow {
    /// `change.group_key()`.
    pub key: Bytes,
    /// The row as a change; its position is assigned at dispatch.
    pub change: Change,
}

/// Why a chunk must be redone with a new snapshot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Abandon {
    /// `xid` is in the chunk's xip and was dispatched before its window opened.
    Lingering { xid: u64 },
    /// The history cannot vouch for the snapshot: `xmin` is below the history's `floor`, or no
    /// history covered the window since it opened (`floor` is then the current floor, or
    /// `u64::MAX` without a history).
    HistoryGap { floor: u64, xmin: u64 },
}

/// A dispatched chunk's emit, resolving once the chunk is durable.
pub(crate) type ChunkEmit = Shared<BoxFuture<'static, Result<(), Arc<LogError>>>>;

/// The outcome of [`Reconciler::try_insert`].
pub(crate) enum Insert {
    /// The chunk was dispatched (nothing, if every row was evicted) and its window closed.
    Dispatched {
        /// Resolves once the dispatched rows are durable.
        emit: ChunkEmit,
        rows: u64,
        evicted: u64,
        /// Indexes (into the rows passed to `try_insert`) of evicted rows whose invisible changes
        /// include a partial update.
        refetch: Vec<usize>,
    },
    /// The frontier has not reached the insert LSN, or the reconciler is paused. The rows are
    /// handed back for the next attempt.
    NotYet(Vec<ChunkRow>),
    /// The window is gone (closed, abandoned, or dropped by `deactivate`): the chunk will never
    /// be inserted. The rows are handed back.
    Closed(Vec<ChunkRow>),
}

/// The record of one chunk's window.
struct Window {
    namespace: String,
    table: String,
    /// Opened without a history covering it: its snapshot can only abandon.
    doomed: bool,
    /// A lower bound on the `xmin` of the snapshot this window will get: the history's floor or
    /// the newest reported `xmin` when it opened, whichever is higher (see "Pruning the history").
    opened_floor: u64,
    /// The chunk's snapshot, once taken. The lingering check is done by then, so `xids` and
    /// `pre` are cleared and no longer recorded.
    snapshot: Option<PgSnapshot>,
    /// Every xid dispatched since the window opened, any table.
    xids: HashSet<u64>,
    /// Xids already in the history when this window first saw them: dispatched before it opened.
    pre: HashSet<u64>,
    /// Per group key of this table, the changes recorded for it.
    touched: HashMap<Bytes, Vec<Touch>>,
    /// The xids of this table's recorded truncates.
    truncates: Vec<u64>,
}

/// One recorded change of a key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Touch {
    xid: u64,
    /// A partial update: the stream omitted an unchanged TOAST column, so the change does not
    /// carry the key's whole newer state. Never set for a moved key's old key.
    partial: bool,
}

impl Window {
    fn is_for(&self, change: &Change) -> bool {
        self.table == change.table && self.namespace == change.namespace
    }
}

#[derive(Default)]
struct State {
    active: bool,
    /// Raw xids dispatched between `activate` and `set_floor`, widened into the history then.
    pending: Option<Vec<u32>>,
    history: Option<XidHistory>,
    /// The widening reference: the largest `xmax` seen.
    reference: u64,
    /// The highest `xmin` of the chunk snapshots reported since `activate`.
    newest_xmin: Option<u64>,
    /// The highest `xmax` of the chunk snapshots reported since `activate` (for the WARN).
    newest_xmax: u64,
    windows: HashMap<u64, Window>,
    next_window: u64,
    frontier: u64,
    last_position: Option<Position>,
    in_flight: Vec<ChunkEmit>,
    paused: bool,
    /// How many times [`Reconciler::resume`] ran: the destination's completed recovers.
    recoveries: u64,
    /// Overrides [`DEFAULT_HISTORY_CAP`] for the next history (tests only).
    #[cfg(test)]
    history_cap: Option<u64>,
    /// Keys and xids recorded into windows and the history (tests only).
    #[cfg(test)]
    recorded: u64,
}

/// Widens a stream `Txn.id` (a raw 32-bit xid) against `reference`.
fn widen_txn(id: u64, reference: u64) -> u64 {
    match u32::try_from(id) {
        Ok(raw) => widen(raw, reference),
        Err(_) => id,
    }
}

impl State {
    /// Records one stream batch into the pending buffer or the history, and the open windows.
    /// `moved` lists, in ascending index order, the old group keys of updates that moved a row.
    fn record(&mut self, changes: &[Change], moved: &[(usize, Bytes)]) {
        if let Some(pending) = &mut self.pending {
            // Activated, no floor yet: no window can use the batch (all are doomed).
            for id in changes.iter().filter_map(|c| c.txn.as_ref().map(|t| t.id)) {
                if let Ok(raw) = u32::try_from(id)
                    && pending.last() != Some(&raw)
                {
                    pending.push(raw);
                }
            }
            return;
        }
        let reference = self.reference;
        let State {
            history,
            windows,
            newest_xmin,
            newest_xmax,
            ..
        } = self;
        let (newest_xmin, newest_xmax) = (*newest_xmin, *newest_xmax);
        #[cfg(test)]
        let mut recorded = 0u64;
        let mut moved = moved.iter().peekable();
        for (idx, change) in changes.iter().enumerate() {
            let xid = change.txn.as_ref().map(|t| widen_txn(t.id, reference));
            let mut group_key: Option<Bytes> = None;
            // The old keys of this change, if it moved its row.
            let mut old_keys = Vec::new();
            while let Some((_, old)) = moved.next_if(|(i, _)| *i <= idx) {
                if change.op == Op::Update {
                    old_keys.push(old);
                }
            }
            for w in windows.values_mut().filter(|w| !w.doomed) {
                if let Some(x) = xid
                    && w.snapshot.is_none()
                    && w.xids.insert(x)
                {
                    // First sight in this window: if the history already has x, x was
                    // dispatched before the window opened.
                    if history.as_ref().and_then(|h| h.contains(x)) == Some(true) {
                        w.pre.insert(x);
                    }
                    #[cfg(test)]
                    {
                        recorded += 1;
                    }
                }
                if !w.is_for(change) {
                    continue;
                }
                let x = xid.unwrap_or(NO_TXN);
                match change.op {
                    Op::Truncate => w.truncates.push(x),
                    Op::Insert | Op::Update | Op::Delete => {
                        let key = group_key.get_or_insert_with(|| change.group_key());
                        let partial = change.op == Op::Update && change.changed_cols.is_some();
                        let keys = std::iter::once((&*key, partial))
                            .chain(old_keys.iter().map(|old| (*old, false)));
                        for (key, partial) in keys {
                            let touches = w.touched.entry(key.clone()).or_default();
                            match touches.last_mut() {
                                Some(last) if last.xid == x => last.partial |= partial,
                                _ => touches.push(Touch { xid: x, partial }),
                            }
                        }
                    }
                    Op::Message | Op::Read => continue,
                }
                #[cfg(test)]
                {
                    recorded += 1;
                }
            }
            // After the windows, so a window's first sight of x is judged against the history
            // as it was before this change.
            if let (Some(h), Some(x)) = (history.as_mut(), xid) {
                h.record(x, || holder(windows, newest_xmin, newest_xmax, x));
                #[cfg(test)]
                {
                    recorded += 1;
                }
            }
        }
        #[cfg(test)]
        {
            self.recorded += recorded;
        }
    }

    /// [`Reconciler::snapshot_taken`] without the prune.
    fn check_snapshot(&mut self, id: WindowId, snapshot: &PgSnapshot) -> Result<(), Abandon> {
        self.reference = self.reference.max(snapshot.xmax);
        // Every snapshot counts, the abandoned ones too: each was taken before this report.
        self.newest_xmax = self.newest_xmax.max(snapshot.xmax);
        self.newest_xmin = Some(
            self.newest_xmin
                .map_or(snapshot.xmin, |n| n.max(snapshot.xmin)),
        );
        let State {
            history, windows, ..
        } = self;
        let gap = |history: &Option<XidHistory>| Abandon::HistoryGap {
            floor: history.as_ref().map_or(u64::MAX, XidHistory::floor),
            xmin: snapshot.xmin,
        };
        // An unknown window (closed, or dropped by `deactivate`) can only be redone.
        let Some(window) = windows.get_mut(&id.0) else {
            return Err(gap(history));
        };
        debug_assert!(window.snapshot.is_none(), "snapshot_taken twice");
        let abandon = match history.as_ref() {
            Some(h) if !window.doomed && snapshot.xmin >= h.floor() => snapshot
                .xip
                .iter()
                .find(|&&x| {
                    window.pre.contains(&x)
                        || (h.contains(x) == Some(true) && !window.xids.contains(&x))
                })
                .map(|&xid| Abandon::Lingering { xid }),
            _ => Some(gap(history)),
        };
        if let Some(abandon) = abandon {
            windows.remove(&id.0);
            return Err(abandon);
        }
        window.snapshot = Some(snapshot.clone());
        window.xids = HashSet::new();
        window.pre = HashSet::new();
        Ok(())
    }

    fn records(&self) -> bool {
        self.active || !self.windows.is_empty()
    }

    /// Raises the history's floor to the lowest xid a window may still need (see "Pruning the
    /// history").
    fn prune(&mut self) {
        let State {
            history: Some(history),
            windows,
            newest_xmin,
            ..
        } = self
        else {
            return;
        };
        if let Some((bound, _)) = history_bound(windows, *newest_xmin) {
            history.prune_below(bound);
        }
    }
}

/// What sets the history's prune bound.
enum Hold<'a> {
    /// The newest reported `xmin`.
    Newest,
    /// A window awaiting its snapshot, by its `opened_floor`.
    Waiting(&'a Window),
    /// A window's snapshot, by its `xmin`.
    Snapshot(&'a Window, &'a PgSnapshot),
}

/// The history's prune bound and what sets it: the lowest of the newest reported `xmin`, every
/// open snapshot's `xmin`, and the `opened_floor` of every window awaiting its snapshot. `None`
/// before any chunk snapshot was reported (nothing to prune to). Doomed windows never use the
/// history and are skipped.
fn history_bound(
    windows: &HashMap<u64, Window>,
    newest_xmin: Option<u64>,
) -> Option<(u64, Hold<'_>)> {
    let mut bound = newest_xmin?;
    let mut hold = Hold::Newest;
    for w in windows.values().filter(|w| !w.doomed) {
        match &w.snapshot {
            None if w.opened_floor < bound => {
                bound = w.opened_floor;
                hold = Hold::Waiting(w);
            }
            Some(s) if s.xmin < bound => {
                bound = s.xmin;
                hold = Hold::Snapshot(w, s);
            }
            _ => {}
        }
    }
    Some((bound, hold))
}

/// Names what holds the history when recording `at_xid` hit its cap. A snapshot that sets the
/// bound splits the history's span in two: its own `xmax − xmin` (a source transaction older than
/// its xmin was still running) and the xids dispatched since it was taken (chunks in flight, or
/// none reporting). The larger part is named. This only shapes the WARN, never the bound.
fn holder<'a>(
    windows: &'a HashMap<u64, Window>,
    newest_xmin: Option<u64>,
    newest_xmax: u64,
    at_xid: u64,
) -> HistoryHolder<'a> {
    let reads = windows
        .values()
        .filter(|w| !w.doomed && w.snapshot.is_none())
        .count();
    let in_flight = |w: &'a Window| match &w.snapshot {
        None => HistoryHolder::ChunkReading {
            namespace: &w.namespace,
            table: &w.table,
            holds_from: w.opened_floor,
            reads,
        },
        Some(s) => HistoryHolder::ChunkInserting {
            namespace: &w.namespace,
            table: &w.table,
            holds_from: s.xmin,
            reads,
        },
    };
    // The oldest chunk in flight (read or insertion), when no single window sets the bound.
    let oldest = || {
        windows
            .iter()
            .filter(|(_, w)| !w.doomed)
            .min_by_key(|(id, _)| **id)
            .map_or(HistoryHolder::Unreported, |(_, w)| in_flight(w))
    };
    let old_xmin = |xmin: u64, xmax: u64| xmax - xmin >= at_xid.saturating_sub(xmax);
    match history_bound(windows, newest_xmin) {
        // Nothing reported yet: a first read may still be in flight.
        None => oldest(),
        Some((_, Hold::Waiting(w))) => in_flight(w),
        Some((_, Hold::Snapshot(w, s))) if !old_xmin(s.xmin, s.xmax) => in_flight(w),
        Some((_, Hold::Snapshot(_, s))) => HistoryHolder::SnapshotXmin {
            xmin: s.xmin,
            reads,
        },
        // A heuristic, for the WARN only: `newest_xmax` is the highest xmax of all reported
        // snapshots, not necessarily the xmax of the snapshot whose xmin is `newest_xmin`.
        Some((xmin, Hold::Newest)) if old_xmin(xmin, newest_xmax.max(xmin)) => {
            HistoryHolder::SnapshotXmin { xmin, reads }
        }
        Some((_, Hold::Newest)) => oldest(),
    }
}

/// Shared by the etl destination (stream side) and the backfill manager (chunk side).
pub(crate) struct Reconciler {
    writer: String,
    emitter: Arc<dyn Emitter>,
    state: Mutex<State>,
    advanced: Notify,
    /// The next backfill position counter. Only advanced under the state lock; shared with the
    /// source so the next `run` (possibly on an emitter of the same epoch) goes on from here.
    counter: Arc<AtomicU64>,
}

impl Reconciler {
    #[cfg(test)]
    pub fn new(source: SourceId, emitter: Arc<dyn Emitter>) -> Self {
        Self::with_counter(source, emitter, Arc::default())
    }

    /// A reconciler whose backfill positions continue from `counter`.
    pub fn with_counter(
        source: SourceId,
        emitter: Arc<dyn Emitter>,
        counter: Arc<AtomicU64>,
    ) -> Self {
        Self {
            writer: format!("backfill:{source}"),
            emitter,
            state: Mutex::new(State::default()),
            advanced: Notify::new(),
            counter,
        }
    }

    /// Whether the reader may still write as the source's owner: `false` only once its lease is
    /// gone (distributed mode, [`Emitter::holds_lease`]); always `true` in single mode.
    pub fn holds_lease(&self) -> bool {
        self.emitter.holds_lease() != Some(false)
    }

    /// The fence a distributed-mode reader's backfill writes carry: `backfill:<source>` at its
    /// emitter's epoch. `None` in single mode (no lease), where writes stay unconditional.
    pub fn backfill_fence(&self) -> Option<WriterLease> {
        self.emitter.holds_lease().map(|_| WriterLease {
            writer: self.writer.clone(),
            epoch: self.emitter.epoch(),
        })
    }

    /// The position counter this reconciler shares.
    #[cfg(test)]
    pub fn counter(&self) -> &Arc<AtomicU64> {
        &self.counter
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Destination side: record `batch` into the history and open windows, then call `dispatch`,
    /// under one lock. Moves the frontier to `batch.commit_end_lsn` and wakes
    /// [`advanced`](Self::advanced) waiters when the batch has a commit and a window is open (only
    /// a window's owner waits).
    pub fn dispatch_stream(
        &self,
        batch: StreamBatch,
        dispatch: impl FnOnce(Vec<Change>) -> EmitFuture,
    ) -> EmitFuture {
        let mut state = self.lock();
        if state.records() {
            state.record(&batch.changes, &batch.moved_keys);
        }
        if let Some(lsn) = batch.commit_end_lsn {
            state.frontier = state.frontier.max(lsn);
        }
        if let Some(last) = batch.changes.last() {
            state.last_position = Some(last.position.clone());
        }
        let wake = batch.commit_end_lsn.is_some() && !state.windows.is_empty();
        let emit = dispatch(batch.changes);
        drop(state);
        if wake {
            self.advanced.notify_waiters();
        }
        emit
    }

    /// Start recording history; `floor` is the xmax of a snapshot taken after this call returns
    /// (see `set_floor`). Until then dispatched xids are buffered raw.
    pub fn activate(&self) {
        let mut state = self.lock();
        if !state.active {
            state.active = true;
            if state.history.is_none() {
                state.pending = Some(Vec::new());
            }
        }
    }

    /// Creates the history with floor `snapshot.xmax`, holding the xids buffered since
    /// `activate`. Ignored when not active or when a history already exists.
    pub fn set_floor(&self, snapshot: &PgSnapshot) {
        let mut state = self.lock();
        state.reference = state.reference.max(snapshot.xmax);
        let Some(pending) = state.pending.take() else {
            return;
        };
        #[cfg(not(test))]
        let cap = DEFAULT_HISTORY_CAP;
        #[cfg(test)]
        let cap = state.history_cap.unwrap_or(DEFAULT_HISTORY_CAP);
        let mut history = XidHistory::new(snapshot.xmax, cap);
        for raw in pending {
            history.record(widen(raw, state.reference), || HistoryHolder::Unreported);
            #[cfg(test)]
            {
                state.recorded += 1;
            }
        }
        state.history = Some(history);
    }

    /// Drops the history and closes every window.
    pub fn deactivate(&self) {
        let mut state = self.lock();
        state.active = false;
        state.pending = None;
        state.history = None;
        state.newest_xmin = None;
        state.newest_xmax = 0;
        state.windows.clear();
    }

    /// Opens a window on `namespace.table`. Call it before the chunk transaction starts.
    pub fn open(&self, namespace: &str, table: &str) -> WindowId {
        let mut state = self.lock();
        let id = state.next_window;
        state.next_window += 1;
        let doomed = state.history.is_none();
        let opened_floor = state
            .history
            .as_ref()
            .map_or(0, XidHistory::floor)
            .max(state.newest_xmin.unwrap_or(0));
        state.windows.insert(
            id,
            Window {
                namespace: namespace.to_owned(),
                table: table.to_owned(),
                doomed,
                opened_floor,
                snapshot: None,
                xids: HashSet::new(),
                pre: HashSet::new(),
                touched: HashMap::new(),
                truncates: Vec::new(),
            },
        );
        WindowId(id)
    }

    /// Records the chunk's snapshot, or abandons the chunk (closing its window) when the history
    /// cannot rule out a lingering commit. Either way, then prunes the history to the lowest xid a
    /// window may still need (see "Pruning the history").
    pub fn snapshot_taken(&self, id: WindowId, snapshot: &PgSnapshot) -> Result<(), Abandon> {
        let mut state = self.lock();
        let result = state.check_snapshot(id, snapshot);
        state.prune();
        result
    }

    /// The insertion rule: `NotYet` (rows handed back) unless the frontier — the larger of the
    /// last dispatched commit end and `slot_frontier` — has reached `insert_lsn` and the
    /// reconciler is not paused. Otherwise evicts every row whose key an invisible transaction
    /// touched (every row after an invisible truncate), assigns `Position::backfill(epoch,
    /// counter..)` in row order, dispatches the rest as `backfill:<source>` and closes the window.
    /// `refetch` lists the evicted rows (indexes into `rows`) whose invisible changes include a
    /// partial update, none after an invisible truncate.
    /// `Closed` (rows handed back) when the window is gone, e.g. after `close` or `deactivate`.
    pub fn try_insert(
        &self,
        id: WindowId,
        rows: Vec<ChunkRow>,
        insert_lsn: u64,
        slot_frontier: Option<u64>,
    ) -> Insert {
        let mut state = self.lock();
        let Some(window) = state.windows.get(&id.0) else {
            return Insert::Closed(rows);
        };
        if window.snapshot.is_none() {
            debug_assert!(false, "try_insert on a window without a snapshot");
            return Insert::Closed(rows);
        }
        if state.paused || state.frontier.max(slot_frontier.unwrap_or(0)) < insert_lsn {
            return Insert::NotYet(rows);
        }
        let window = state.windows.remove(&id.0).expect("checked above");
        state.prune();
        let snapshot = window.snapshot.as_ref().expect("checked above");
        let total = rows.len() as u64;
        let mut refetch = Vec::new();
        let mut kept: Vec<Change> = if window.truncates.iter().any(|&x| !snapshot.visible(x)) {
            // The truncate removed every row: there is nothing to read again.
            Vec::new()
        } else {
            let mut kept = Vec::with_capacity(rows.len());
            for (i, row) in rows.into_iter().enumerate() {
                let (mut evict, mut partial) = (false, false);
                for touch in window.touched.get(&row.key).into_iter().flatten() {
                    if !snapshot.visible(touch.xid) {
                        evict = true;
                        partial |= touch.partial;
                    }
                }
                if !evict {
                    kept.push(row.change);
                } else if partial {
                    refetch.push(i);
                }
            }
            kept
        };
        let rows = kept.len() as u64;
        let evicted = total - rows;
        if kept.is_empty() {
            let emit = futures::future::ready(Ok(())).boxed().shared();
            return Insert::Dispatched {
                emit,
                rows,
                evicted,
                refetch,
            };
        }
        let epoch = self.emitter.epoch();
        // Under the state lock, so positions increase in dispatch order.
        let first = self.counter.fetch_add(kept.len() as u64, Ordering::SeqCst);
        for (change, counter) in kept.iter_mut().zip(first..) {
            change.position = Position::backfill(epoch, counter);
        }
        let emit = self
            .emitter
            .dispatch_as(&self.writer, kept)
            .map(|r| r.map_err(Arc::new))
            .boxed()
            .shared();
        state.in_flight.retain(|e| e.peek().is_none());
        state.in_flight.push(emit.clone());
        Insert::Dispatched {
            emit,
            rows,
            evicted,
            refetch,
        }
    }

    /// Closes a window without inserting its chunk.
    pub fn close(&self, id: WindowId) {
        let mut state = self.lock();
        if state.windows.remove(&id.0).is_some() {
            state.prune();
        }
    }

    /// The end LSN of the last commit the destination dispatched since the last
    /// [`pause`](Self::pause).
    #[cfg(test)]
    pub fn frontier(&self) -> u64 {
        self.lock().frontier
    }

    /// Resolves at the next stream commit dispatched while a window is open, or at `resume`,
    /// after this call. Create it *before* calling `try_insert` and await it after `NotYet`, so a
    /// commit dispatched in between still wakes it. Waiters also poll on a timer.
    pub fn advanced(&self) -> tokio::sync::futures::Notified<'_> {
        self.advanced.notified()
    }

    /// The position of the last stream change dispatched.
    pub fn last_stream_position(&self) -> Option<Position> {
        self.lock().last_position.clone()
    }

    /// For the destination's recover(): stop inserting and return the chunk emits still in
    /// flight, which the caller awaits before resetting the emitter, then calls `resume`.
    ///
    /// Also rolls the frontier back to 0. A commit dispatched before the failure that caused the
    /// recover may not have landed: the emitter is poisoned and each partition holds only a prefix
    /// of the dispatched batches. etl replays from its last durable checkpoint, which is before
    /// every such commit, so after the reset a chunk may only follow a commit dispatched again (or
    /// the slot's confirmed position, which covers durable commits only). Keeping the old frontier
    /// would let a chunk land before the replay of a visible change of its key.
    pub fn pause(&self) -> Vec<ChunkEmit> {
        let mut state = self.lock();
        state.paused = true;
        state.frontier = 0;
        state.in_flight.retain(|e| e.peek().is_none());
        state.in_flight.clone()
    }

    /// The chunk emits still in flight, without pausing (for the destination's shutdown).
    pub fn in_flight(&self) -> Vec<ChunkEmit> {
        let mut state = self.lock();
        state.in_flight.retain(|e| e.peek().is_none());
        state.in_flight.clone()
    }

    pub fn resume(&self) {
        {
            let mut state = self.lock();
            state.paused = false;
            state.recoveries += 1;
        }
        self.advanced.notify_waiters();
    }

    /// How many recovers completed ([`resume`](Self::resume) calls). A chunk whose emit failed
    /// waits until this moved past its value from before the chunk's `try_insert`: by then the
    /// emitter was reset after every dispatched emit resolved, the failed one included.
    pub fn recoveries(&self) -> u64 {
        self.lock().recoveries
    }

    #[cfg(test)]
    fn recorded(&self) -> u64 {
        self.lock().recorded
    }

    #[cfg(test)]
    pub(crate) fn open_windows(&self) -> usize {
        self.lock().windows.len()
    }

    /// Caps the next history (created by `set_floor`) at `cap` xids instead of the default.
    #[cfg(test)]
    fn set_history_cap(&self, cap: u64) {
        self.lock().history_cap = Some(cap);
    }

    #[cfg(test)]
    fn history_floor(&self) -> Option<u64> {
        self.lock().history.as_ref().map(XidHistory::floor)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::channel::oneshot;
    use walle_core::{Op, Origin, Row, Txn, Value};

    const EPOCH: u64 = 7;

    /// `(writer, positions, group keys)` of one dispatch.
    type Dispatch = (String, Vec<Position>, Vec<Bytes>);

    /// Records every dispatch, stream or chunk, in dispatch order.
    #[derive(Default)]
    struct Fake {
        log: Mutex<Vec<Dispatch>>,
        /// When set, the next `dispatch_as` future waits for this.
        hold: Mutex<Option<oneshot::Receiver<()>>>,
    }

    impl Fake {
        fn record(&self, writer: &str, batch: &[Change]) {
            self.log.lock().unwrap().push((
                writer.to_owned(),
                batch.iter().map(|c| c.position.clone()).collect(),
                batch.iter().map(Change::group_key).collect(),
            ));
        }

        fn log(&self) -> Vec<Dispatch> {
            self.log.lock().unwrap().clone()
        }

        /// `(writer, key)` per dispatched change, in dispatch order.
        fn keys(&self) -> Vec<(String, Bytes)> {
            self.log()
                .into_iter()
                .flat_map(|(w, _, keys)| keys.into_iter().map(move |k| (w.clone(), k)))
                .collect()
        }

        fn chunk_keys(&self) -> Vec<Bytes> {
            self.keys()
                .into_iter()
                .filter(|(w, _)| w.starts_with("backfill:"))
                .map(|(_, k)| k)
                .collect()
        }
    }

    impl Emitter for Fake {
        fn dispatch(&self, batch: Vec<Change>) -> EmitFuture {
            self.record("reader", &batch);
            Box::pin(async { Ok(()) })
        }

        fn dispatch_as(&self, writer: &str, batch: Vec<Change>) -> EmitFuture {
            self.record(writer, &batch);
            match self.hold.lock().unwrap().take() {
                Some(rx) => Box::pin(async move {
                    let _ = rx.await;
                    Ok(())
                }),
                None => Box::pin(async { Ok(()) }),
            }
        }

        fn epoch(&self) -> u64 {
            EPOCH
        }

        fn fence(&self, _writers: &[&str]) -> EmitFuture {
            Box::pin(async { Ok(()) })
        }

        fn reset(&self) {}
    }

    fn change(table: &str, key: i64, xid: Option<u64>, op: Op) -> Change {
        Change {
            output_index: 0,
            source_id: SourceId::from("src"),
            namespace: "public".into(),
            table: table.into(),
            op,
            key: if op == Op::Truncate {
                Row(vec![])
            } else {
                Row(vec![Value::Int(key)])
            },
            before: None,
            after: None,
            changed_cols: None,
            schema_version: 1,
            position: Position::postgres(0, 0),
            txn: xid.map(|id| Txn {
                id,
                commit_ts: 0,
                seq: 0,
                last: true,
            }),
            origin: Origin::Stream,
            message: None,
            schema: None,
            trace: None,
            route: None,
        }
    }

    fn key(table: &str, k: i64) -> Bytes {
        change(table, k, None, Op::Read).group_key()
    }

    fn snap(s: &str) -> PgSnapshot {
        PgSnapshot::parse(s).unwrap()
    }

    fn setup() -> (Arc<Fake>, Reconciler) {
        let fake = Arc::new(Fake::default());
        let r = Reconciler::new(SourceId::from("src"), fake.clone());
        (fake, r)
    }

    /// An active reconciler with history floor 10.
    fn active() -> (Arc<Fake>, Reconciler) {
        let (fake, r) = setup();
        r.activate();
        r.set_floor(&snap("1:10:"));
        (fake, r)
    }

    /// Dispatches `changes` as one stream batch through `r`, the way the destination does.
    fn push(r: &Reconciler, fake: &Arc<Fake>, changes: Vec<Change>, commit_end: Option<u64>) {
        push_moved(r, fake, changes, commit_end, Vec::new());
    }

    /// Like `push`, with the old group keys of updates that changed their row's key.
    fn push_moved(
        r: &Reconciler,
        fake: &Arc<Fake>,
        changes: Vec<Change>,
        commit_end: Option<u64>,
        moved_keys: Vec<(usize, Bytes)>,
    ) {
        let fake = fake.clone();
        drop(r.dispatch_stream(
            StreamBatch {
                changes,
                commit_end_lsn: commit_end,
                moved_keys,
            },
            move |batch| fake.dispatch(batch),
        ));
    }

    /// One stream change on `public.t`: raw 32-bit `xid` on `k`, committing at `commit_end`.
    fn stream(r: &Reconciler, fake: &Arc<Fake>, xid: u64, k: i64, commit_end: Option<u64>) {
        push(
            r,
            fake,
            vec![change("t", k, Some(xid), Op::Update)],
            commit_end,
        );
    }

    fn chunk_rows(table: &str, keys: &[i64]) -> Vec<ChunkRow> {
        keys.iter()
            .map(|&k| {
                let mut c = change(table, k, None, Op::Read);
                c.origin = Origin::Backfill {
                    backfill_id: "bf-1".into(),
                    pipelines: None,
                };
                ChunkRow {
                    key: c.group_key(),
                    change: c,
                }
            })
            .collect()
    }

    #[track_caller]
    fn dispatched(insert: Insert) -> (ChunkEmit, u64, u64) {
        match insert {
            Insert::Dispatched {
                emit,
                rows,
                evicted,
                ..
            } => (emit, rows, evicted),
            Insert::NotYet(_) => panic!("expected Dispatched, got NotYet"),
            Insert::Closed(_) => panic!("expected Dispatched, got Closed"),
        }
    }

    #[track_caller]
    fn not_yet(insert: Insert) -> Vec<ChunkRow> {
        match insert {
            Insert::NotYet(rows) => rows,
            Insert::Dispatched { .. } => panic!("expected NotYet, got Dispatched"),
            Insert::Closed(_) => panic!("expected NotYet, got Closed"),
        }
    }

    fn reader(k: Bytes) -> (String, Bytes) {
        ("reader".into(), k)
    }

    fn chunk(k: Bytes) -> (String, Bytes) {
        ("backfill:src".into(), k)
    }

    #[test]
    fn visible_change_is_not_evicted() {
        let (fake, r) = active();
        let w = r.open("public", "t");
        stream(&r, &fake, 5, 1, Some(100));
        r.snapshot_taken(w, &snap("10:20:")).unwrap();
        let (_, rows, evicted) = dispatched(r.try_insert(w, chunk_rows("t", &[1]), 100, None));
        assert_eq!((rows, evicted), (1, 0));
        assert_eq!(fake.keys(), vec![reader(key("t", 1)), chunk(key("t", 1))]);
    }

    #[test]
    fn invisible_change_in_window_evicts_key() {
        let (fake, r) = active();
        let w = r.open("public", "t");
        r.snapshot_taken(w, &snap("10:20:")).unwrap();
        stream(&r, &fake, 25, 1, Some(100));
        let (_, rows, evicted) = dispatched(r.try_insert(w, chunk_rows("t", &[1, 2]), 100, None));
        assert_eq!((rows, evicted), (1, 1));
        assert_eq!(fake.chunk_keys(), vec![key("t", 2)]);
    }

    #[test]
    fn xip_commit_after_insertion_lands_after_row() {
        let (fake, r) = active();
        let w = r.open("public", "t");
        r.snapshot_taken(w, &snap("10:20:15")).unwrap();
        stream(&r, &fake, 5, 9, Some(100));
        let (_, rows, _) = dispatched(r.try_insert(w, chunk_rows("t", &[1]), 100, None));
        assert_eq!(rows, 1);
        stream(&r, &fake, 15, 1, Some(200));
        let k1: Vec<_> = fake
            .keys()
            .into_iter()
            .filter(|(_, k)| *k == key("t", 1))
            .collect();
        assert_eq!(k1, vec![chunk(key("t", 1)), reader(key("t", 1))]);
    }

    #[test]
    fn aborted_xip_needs_nothing() {
        let (fake, r) = active();
        let w = r.open("public", "t");
        r.snapshot_taken(w, &snap("10:20:15")).unwrap();
        stream(&r, &fake, 5, 9, Some(100));
        let (_, rows, evicted) = dispatched(r.try_insert(w, chunk_rows("t", &[1, 2]), 100, None));
        assert_eq!((rows, evicted), (2, 0));
        assert_eq!(fake.chunk_keys(), vec![key("t", 1), key("t", 2)]);
    }

    #[test]
    fn xip_dispatched_before_window_abandons_chunk() {
        let (fake, r) = active();
        stream(&r, &fake, 15, 1, Some(50));
        let w = r.open("public", "t");
        assert_eq!(
            r.snapshot_taken(w, &snap("10:20:15")),
            Err(Abandon::Lingering { xid: 15 })
        );
        assert_eq!(r.open_windows(), 0, "an abandoned window is closed");
    }

    #[test]
    fn xip_dispatched_after_window_is_fine() {
        let (fake, r) = active();
        let w = r.open("public", "t");
        stream(&r, &fake, 15, 1, Some(50));
        r.snapshot_taken(w, &snap("10:20:15")).unwrap();
        let (_, rows, evicted) = dispatched(r.try_insert(w, chunk_rows("t", &[1, 2]), 50, None));
        assert_eq!((rows, evicted), (1, 1));
        assert_eq!(fake.chunk_keys(), vec![key("t", 2)]);
    }

    /// An xip transaction whose changes span batches, the first dispatched before the window
    /// opened: its early changes are not in the window, so the chunk must abandon even though
    /// the window saw the xid too.
    #[test]
    fn xip_straddling_window_open_abandons_chunk() {
        let (fake, r) = active();
        stream(&r, &fake, 15, 1, None);
        let w = r.open("public", "t");
        stream(&r, &fake, 15, 2, Some(50));
        assert_eq!(
            r.snapshot_taken(w, &snap("10:20:15")),
            Err(Abandon::Lingering { xid: 15 })
        );
    }

    /// An xid dispatched after `activate` but before `set_floor` is in the history.
    #[test]
    fn xid_dispatched_between_activate_and_set_floor_is_recorded() {
        let (fake, r) = setup();
        r.activate();
        stream(&r, &fake, 15, 1, Some(50));
        r.set_floor(&snap("10:12:"));
        let w = r.open("public", "t");
        assert_eq!(
            r.snapshot_taken(w, &snap("12:20:15")),
            Err(Abandon::Lingering { xid: 15 })
        );
    }

    #[test]
    fn chunk_below_history_floor_abandons() {
        let (_, r) = setup();
        r.activate();
        r.set_floor(&snap("100:100:"));
        let w = r.open("public", "t");
        assert_eq!(
            r.snapshot_taken(w, &snap("90:120:")),
            Err(Abandon::HistoryGap {
                floor: 100,
                xmin: 90
            })
        );
        assert_eq!(r.open_windows(), 0);
    }

    #[test]
    fn inactive_or_unfloored_history_abandons() {
        let (_, r) = setup();
        let w = r.open("public", "t");
        assert!(matches!(
            r.snapshot_taken(w, &snap("10:20:")),
            Err(Abandon::HistoryGap { .. })
        ));
        r.activate();
        let w = r.open("public", "t");
        assert!(matches!(
            r.snapshot_taken(w, &snap("10:20:")),
            Err(Abandon::HistoryGap { .. })
        ));
        // A window opened before the floor existed stays doomed after it.
        let w = r.open("public", "t");
        r.set_floor(&snap("1:10:"));
        assert!(matches!(
            r.snapshot_taken(w, &snap("10:20:")),
            Err(Abandon::HistoryGap { .. })
        ));
        let w = r.open("public", "t");
        r.snapshot_taken(w, &snap("10:20:")).unwrap();
    }

    #[test]
    fn not_yet_until_frontier_passes_insert_lsn() {
        let (fake, r) = active();
        let w = r.open("public", "t");
        r.snapshot_taken(w, &snap("10:20:")).unwrap();
        stream(&r, &fake, 5, 9, Some(499));
        assert_eq!(r.frontier(), 499);
        let back = not_yet(r.try_insert(w, chunk_rows("t", &[1]), 500, None));
        assert_eq!(back.len(), 1, "NotYet hands the rows back");
        assert!(fake.chunk_keys().is_empty());
        stream(&r, &fake, 6, 9, Some(500));
        let (_, rows, _) = dispatched(r.try_insert(w, back, 500, None));
        assert_eq!(rows, 1);

        let (_, r) = active();
        let w = r.open("public", "t");
        r.snapshot_taken(w, &snap("10:20:")).unwrap();
        not_yet(r.try_insert(w, chunk_rows("t", &[1]), 500, Some(499)));
        let _ = dispatched(r.try_insert(w, chunk_rows("t", &[1]), 500, Some(600)));
    }

    #[test]
    fn positions_increase_in_dispatch_order() {
        let (fake, r) = active();
        let a = r.open("public", "t");
        let b = r.open("public", "u");
        r.snapshot_taken(a, &snap("10:20:")).unwrap();
        r.snapshot_taken(b, &snap("10:20:")).unwrap();
        stream(&r, &fake, 5, 9, Some(100));
        let _ = dispatched(r.try_insert(b, chunk_rows("u", &[1, 2]), 100, None));
        let _ = dispatched(r.try_insert(a, chunk_rows("t", &[1]), 100, None));
        let chunks: Vec<_> = fake
            .log()
            .into_iter()
            .filter(|(w, _, _)| w != "reader")
            .collect();
        assert_eq!(chunks.len(), 2);
        assert!(chunks.iter().all(|(w, _, _)| w == "backfill:src"));
        assert_eq!(
            chunks[0].1,
            vec![Position::backfill(EPOCH, 0), Position::backfill(EPOCH, 1)]
        );
        assert_eq!(chunks[0].2, vec![key("u", 1), key("u", 2)]);
        assert_eq!(chunks[1].1, vec![Position::backfill(EPOCH, 2)]);
        assert_eq!(chunks[1].2, vec![key("t", 1)]);
    }

    /// A second reconciler on the same counter (the next `run` of the same source, whose emitter
    /// may keep its epoch) goes on where the first stopped: a position it assigns is never at or
    /// below one already appended, which the log's dedupe would drop.
    #[test]
    fn positions_continue_across_reconcilers_sharing_a_counter() {
        let fake = Arc::new(Fake::default());
        let counter = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let mut positions = Vec::new();
        for _ in 0..2 {
            let r = Reconciler::with_counter(SourceId::from("src"), fake.clone(), counter.clone());
            r.activate();
            r.set_floor(&snap("1:10:"));
            let w = r.open("public", "t");
            r.snapshot_taken(w, &snap("10:20:")).unwrap();
            let _ = dispatched(r.try_insert(w, chunk_rows("t", &[1, 2]), 0, Some(1)));
        }
        for (_, p, _) in fake.log() {
            positions.extend(p);
        }
        assert_eq!(
            positions,
            (0..4)
                .map(|n| Position::backfill(EPOCH, n))
                .collect::<Vec<_>>()
        );
    }

    #[test]
    fn two_chunks_same_key_never_regress() {
        // B (S2, sees 12) is inserted first, then A (S1, does not see 12): A evicts key 1.
        let (fake, r) = active();
        let a = r.open("public", "t");
        r.snapshot_taken(a, &snap("10:12:")).unwrap();
        stream(&r, &fake, 12, 1, Some(100));
        let b = r.open("public", "t");
        r.snapshot_taken(b, &snap("10:20:")).unwrap();
        let (_, rows_b, _) = dispatched(r.try_insert(b, chunk_rows("t", &[1]), 100, None));
        let (_, rows_a, evicted_a) = dispatched(r.try_insert(a, chunk_rows("t", &[1]), 100, None));
        assert_eq!((rows_b, rows_a, evicted_a), (1, 0, 1));
        assert_eq!(fake.keys(), vec![reader(key("t", 1)), chunk(key("t", 1))]);

        // A is inserted before 12 is dispatched, B after: A row, 12, B row.
        let (fake, r) = active();
        let a = r.open("public", "t");
        r.snapshot_taken(a, &snap("10:12:")).unwrap();
        stream(&r, &fake, 5, 9, Some(100));
        let _ = dispatched(r.try_insert(a, chunk_rows("t", &[1]), 100, None));
        stream(&r, &fake, 12, 1, Some(200));
        let b = r.open("public", "t");
        r.snapshot_taken(b, &snap("10:20:")).unwrap();
        let (_, rows_b, _) = dispatched(r.try_insert(b, chunk_rows("t", &[1]), 200, None));
        assert_eq!(rows_b, 1);
        let k1: Vec<_> = fake
            .keys()
            .into_iter()
            .filter(|(_, k)| *k == key("t", 1))
            .collect();
        assert_eq!(
            k1,
            vec![chunk(key("t", 1)), reader(key("t", 1)), chunk(key("t", 1))]
        );
    }

    #[test]
    fn invisible_truncate_evicts_all() {
        let (fake, r) = active();
        let w = r.open("public", "t");
        r.snapshot_taken(w, &snap("10:20:")).unwrap();
        push(
            &r,
            &fake,
            vec![change("t", 0, Some(25), Op::Truncate)],
            Some(100),
        );
        let (emit, rows, evicted) =
            dispatched(r.try_insert(w, chunk_rows("t", &[1, 2]), 100, None));
        assert_eq!((rows, evicted), (0, 2));
        assert!(emit.now_or_never().unwrap().is_ok());
        assert!(fake.chunk_keys().is_empty(), "nothing dispatched");

        // A visible truncate evicts nothing.
        let (_, r) = active();
        let w = r.open("public", "t");
        r.snapshot_taken(w, &snap("10:20:")).unwrap();
        push(
            &r,
            &fake,
            vec![change("t", 0, Some(5), Op::Truncate)],
            Some(100),
        );
        let (_, rows, evicted) = dispatched(r.try_insert(w, chunk_rows("t", &[1, 2]), 100, None));
        assert_eq!((rows, evicted), (2, 0));
    }

    #[test]
    fn change_without_txn_is_invisible() {
        let (fake, r) = active();
        let w = r.open("public", "t");
        r.snapshot_taken(w, &snap("10:20:")).unwrap();
        push(&r, &fake, vec![change("t", 1, None, Op::Insert)], Some(100));
        let (_, rows, evicted) = dispatched(r.try_insert(w, chunk_rows("t", &[1, 2]), 100, None));
        assert_eq!((rows, evicted), (1, 1));
    }

    #[test]
    fn other_tables_changes_do_not_evict() {
        let (fake, r) = active();
        let w = r.open("public", "t");
        r.snapshot_taken(w, &snap("10:20:")).unwrap();
        push(
            &r,
            &fake,
            vec![change("u", 1, Some(25), Op::Update)],
            Some(100),
        );
        let (_, rows, evicted) = dispatched(r.try_insert(w, chunk_rows("t", &[1]), 100, None));
        assert_eq!((rows, evicted), (1, 0));
    }

    /// Raw 32-bit stream xids are widened against the latest `xmax` across an epoch boundary.
    #[test]
    fn stream_xids_are_widened_against_latest_xmax() {
        let e1 = 1u64 << 32;
        let (fake, r) = setup();
        r.activate();
        r.set_floor(&snap(&format!("{}:{}:", e1 - 10, e1 - 3)));
        let w = r.open("public", "t");
        r.snapshot_taken(w, &snap(&format!("{}:{}:{}", e1 - 2, e1 + 4, e1 + 1)))
            .unwrap();
        // Raw 1 is e1 + 1 (in xip, invisible); raw u32::MAX - 5 is e1 - 6 (visible).
        stream(&r, &fake, 1, 1, Some(100));
        stream(&r, &fake, u64::from(u32::MAX - 5), 2, Some(100));
        let (_, rows, evicted) = dispatched(r.try_insert(w, chunk_rows("t", &[1, 2]), 100, None));
        assert_eq!((rows, evicted), (1, 1));
        assert_eq!(fake.chunk_keys(), vec![key("t", 2)]);
    }

    #[test]
    fn stream_dispatch_without_windows_records_nothing() {
        let (_, r) = setup();
        let mut calls = 0;
        let changes = vec![change("t", 1, Some(5), Op::Update)];
        let fut = r.dispatch_stream(
            StreamBatch {
                changes,
                commit_end_lsn: Some(10),
                moved_keys: Vec::new(),
            },
            |batch| {
                assert_eq!(batch.len(), 1);
                calls += 1;
                Box::pin(async { Ok(()) })
            },
        );
        assert!(fut.now_or_never().unwrap().is_ok());
        assert_eq!(calls, 1);
        assert_eq!(r.recorded(), 0);
        assert_eq!(r.frontier(), 10);
    }

    #[test]
    fn deactivate_drops_history_and_windows() {
        let (fake, r) = active();
        r.open("public", "t");
        stream(&r, &fake, 15, 1, Some(50));
        assert!(r.recorded() > 0);
        r.deactivate();
        assert_eq!(r.open_windows(), 0);
        let before = r.recorded();
        stream(&r, &fake, 16, 1, Some(60));
        assert_eq!(r.recorded(), before);
        let w = r.open("public", "t");
        assert!(matches!(
            r.snapshot_taken(w, &snap("10:20:")),
            Err(Abandon::HistoryGap { .. })
        ));
    }

    #[test]
    fn frontier_and_last_position_track_stream() {
        let (fake, r) = setup();
        assert_eq!(r.frontier(), 0);
        assert_eq!(r.last_stream_position(), None);
        let mut a = change("t", 1, Some(5), Op::Insert);
        a.position = Position::postgres(90, 0);
        let mut b = change("t", 2, Some(5), Op::Insert);
        b.position = Position::postgres(90, 1);
        push(&r, &fake, vec![a, b], Some(120));
        assert_eq!(r.frontier(), 120);
        assert_eq!(r.last_stream_position(), Some(Position::postgres(90, 1)));
        // A commit-only batch moves the frontier, not the position; the frontier never regresses.
        push(&r, &fake, vec![], Some(150));
        push(&r, &fake, vec![], Some(140));
        push(&r, &fake, vec![], None);
        assert_eq!(r.frontier(), 150);
        assert_eq!(r.last_stream_position(), Some(Position::postgres(90, 1)));
    }

    #[test]
    fn paused_reconciler_does_not_insert() {
        let (fake, r) = active();
        let w = r.open("public", "t");
        r.snapshot_taken(w, &snap("10:20:")).unwrap();
        stream(&r, &fake, 5, 9, Some(100));
        assert!(r.pause().is_empty());
        let back = not_yet(r.try_insert(w, chunk_rows("t", &[1]), 100, Some(1000)));
        assert!(fake.chunk_keys().is_empty());
        r.resume();
        // The pause rolled the frontier back; the slot's confirmed position still counts.
        let _ = dispatched(r.try_insert(w, back, 100, Some(100)));
    }

    #[tokio::test]
    async fn pause_returns_in_flight_chunk_emits() {
        let (fake, r) = active();
        let (tx, rx) = oneshot::channel();
        *fake.hold.lock().unwrap() = Some(rx);
        let w = r.open("public", "t");
        r.snapshot_taken(w, &snap("10:20:")).unwrap();
        stream(&r, &fake, 5, 9, Some(100));
        let (emit, _, _) = dispatched(r.try_insert(w, chunk_rows("t", &[1]), 100, None));
        let in_flight = r.pause();
        assert_eq!(in_flight.len(), 1);
        assert!(emit.clone().now_or_never().is_none());
        tx.send(()).unwrap();
        for e in in_flight {
            e.await.unwrap();
        }
        assert!(emit.await.is_ok());
        assert!(r.pause().is_empty(), "resolved emits are pruned");
        r.resume();
    }

    #[tokio::test]
    async fn advanced_wakes_on_stream_commit() {
        let (fake, r) = active();
        let _w = r.open("public", "t");
        let woken = r.advanced();
        let mut woken = std::pin::pin!(woken);
        assert!(futures::poll!(woken.as_mut()).is_pending());
        stream(&r, &fake, 5, 9, Some(100));
        tokio::time::timeout(std::time::Duration::from_secs(5), woken)
            .await
            .expect("advanced() woken by the commit");
    }

    #[test]
    fn snapshot_prunes_history_to_oldest_open_xmin() {
        let (fake, r) = active();
        let a = r.open("public", "t");
        r.snapshot_taken(a, &snap("12:20:")).unwrap();
        let b = r.open("public", "t");
        r.snapshot_taken(b, &snap("15:20:")).unwrap();
        assert_eq!(r.history_floor(), Some(12));
        r.close(a);
        let c = r.open("public", "t");
        stream(&r, &fake, 16, 1, None);
        r.snapshot_taken(c, &snap("16:20:")).unwrap();
        assert_eq!(r.history_floor(), Some(15));
    }

    /// Two windows (two tables) whose snapshots are reported in the other order than they were
    /// taken: the later snapshot's report must not prune the history above the earlier one's
    /// xmin, or the earlier chunk abandons itself for a gap that is not there.
    #[test]
    fn windows_snapshotted_out_of_order_both_succeed() {
        let (fake, r) = active();
        let a = r.open("public", "t");
        let b = r.open("public", "u");
        stream(&r, &fake, 12, 9, Some(50));
        // b's snapshot (taken after 12 ended) is reported before a's (taken while 12 ran).
        r.snapshot_taken(b, &snap("15:20:")).unwrap();
        assert_eq!(
            r.history_floor(),
            Some(10),
            "no prune while a awaits its snapshot"
        );
        // 12 is in a's xip but was dispatched after a opened: no lingering commit, no gap.
        r.snapshot_taken(a, &snap("12:20:12")).unwrap();
        let (_, rows, evicted) = dispatched(r.try_insert(a, chunk_rows("t", &[1, 9]), 50, None));
        assert_eq!((rows, evicted), (1, 1), "12's key is evicted");
        let (_, rows, _) = dispatched(r.try_insert(b, chunk_rows("u", &[1]), 50, None));
        assert_eq!(rows, 1);
        // Once every window has its snapshot, the history is pruned to the oldest xmin.
        let c = r.open("public", "t");
        r.snapshot_taken(c, &snap("16:20:")).unwrap();
        assert_eq!(r.history_floor(), Some(16));
    }

    /// The `Notified` is created before `try_insert`; a commit dispatched before it is awaited
    /// still wakes it.
    #[tokio::test]
    async fn advanced_created_before_try_insert_sees_commit_before_await() {
        let (fake, r) = active();
        let w = r.open("public", "t");
        r.snapshot_taken(w, &snap("10:20:")).unwrap();
        let woken = r.advanced();
        let back = not_yet(r.try_insert(w, chunk_rows("t", &[1]), 100, None));
        stream(&r, &fake, 5, 9, Some(100));
        tokio::time::timeout(std::time::Duration::from_millis(100), woken)
            .await
            .expect("commit between NotYet and await wakes the waiter");
        let _ = dispatched(r.try_insert(w, back, 100, None));
    }

    #[test]
    fn try_insert_after_deactivate_or_close_is_closed() {
        let (fake, r) = active();
        let w = r.open("public", "t");
        r.snapshot_taken(w, &snap("10:20:")).unwrap();
        stream(&r, &fake, 5, 9, Some(100));
        r.deactivate();
        match r.try_insert(w, chunk_rows("t", &[1, 2]), 100, None) {
            Insert::Closed(rows) => assert_eq!(rows.len(), 2),
            _ => panic!("expected Closed"),
        }
        let (_, r) = active();
        let w = r.open("public", "t");
        r.snapshot_taken(w, &snap("10:20:")).unwrap();
        r.close(w);
        assert!(matches!(
            r.try_insert(w, chunk_rows("t", &[1]), 0, Some(100)),
            Insert::Closed(_)
        ));
        assert!(fake.chunk_keys().is_empty());
    }

    /// An update that moved a row from key 1 to key 3 in an invisible transaction evicts the
    /// chunk's row for the old key too; in a visible one it evicts nothing.
    #[test]
    fn pk_change_evicts_old_key() {
        let (fake, r) = active();
        let w = r.open("public", "t");
        r.snapshot_taken(w, &snap("10:20:")).unwrap();
        push_moved(
            &r,
            &fake,
            vec![
                change("u", 7, Some(25), Op::Insert),
                change("t", 3, Some(25), Op::Update),
            ],
            Some(100),
            vec![(1, key("t", 1))],
        );
        let (_, rows, evicted) =
            dispatched(r.try_insert(w, chunk_rows("t", &[1, 2, 3]), 100, None));
        assert_eq!((rows, evicted), (1, 2));
        assert_eq!(fake.chunk_keys(), vec![key("t", 2)]);

        let (fake, r) = active();
        let w = r.open("public", "t");
        r.snapshot_taken(w, &snap("10:20:")).unwrap();
        push_moved(
            &r,
            &fake,
            vec![change("t", 3, Some(5), Op::Update)],
            Some(100),
            vec![(0, key("t", 1))],
        );
        let (_, rows, evicted) = dispatched(r.try_insert(w, chunk_rows("t", &[1, 3]), 100, None));
        assert_eq!((rows, evicted), (2, 0));
    }

    /// After a pause (the destination's recover), commits dispatched before it no longer count:
    /// they may not have landed, and etl replays them.
    #[test]
    fn pause_rolls_back_frontier() {
        let (fake, r) = active();
        let w = r.open("public", "t");
        r.snapshot_taken(w, &snap("10:20:")).unwrap();
        stream(&r, &fake, 5, 9, Some(100));
        assert!(r.pause().is_empty());
        r.resume();
        assert_eq!(r.frontier(), 0);
        let back = not_yet(r.try_insert(w, chunk_rows("t", &[1]), 100, None));
        // The replayed commit moves it again.
        stream(&r, &fake, 5, 9, Some(100));
        let _ = dispatched(r.try_insert(w, back, 100, None));
    }

    /// A partial update (an unchanged TOAST column omitted) of `public.t`.
    fn partial(k: i64, xid: u64) -> Change {
        let mut c = change("t", k, Some(xid), Op::Update);
        c.changed_cols = Some(vec![0]);
        c
    }

    /// `(rows, evicted, refetch)` of a dispatched chunk.
    #[track_caller]
    fn refetched(insert: Insert) -> (u64, u64, Vec<usize>) {
        match insert {
            Insert::Dispatched {
                rows,
                evicted,
                refetch,
                ..
            } => (rows, evicted, refetch),
            Insert::NotYet(_) => panic!("expected Dispatched, got NotYet"),
            Insert::Closed(_) => panic!("expected Dispatched, got Closed"),
        }
    }

    #[test]
    fn partial_invisible_update_is_refetched() {
        let (fake, r) = active();
        let w = r.open("public", "t");
        r.snapshot_taken(w, &snap("10:20:")).unwrap();
        push(&r, &fake, vec![partial(1, 25)], Some(100));
        stream(&r, &fake, 26, 2, Some(100));
        let (rows, evicted, refetch) =
            refetched(r.try_insert(w, chunk_rows("t", &[1, 2, 3]), 100, None));
        assert_eq!((rows, evicted), (1, 2));
        assert_eq!(refetch, vec![0], "only the partially updated key");
        assert_eq!(fake.chunk_keys(), vec![key("t", 3)]);
    }

    #[test]
    fn visible_partial_update_is_not_refetched() {
        let (fake, r) = active();
        let w = r.open("public", "t");
        push(&r, &fake, vec![partial(1, 5)], Some(100));
        r.snapshot_taken(w, &snap("10:20:")).unwrap();
        let (rows, evicted, refetch) =
            refetched(r.try_insert(w, chunk_rows("t", &[1, 2]), 100, None));
        assert_eq!((rows, evicted), (2, 0));
        assert!(refetch.is_empty());
    }

    /// A partial update that moved its row from key 1 to key 3: the new key is re-read, the old
    /// one is not (the stream's update carries the move).
    #[test]
    fn moved_key_old_image_is_not_refetched() {
        let (fake, r) = active();
        let w = r.open("public", "t");
        r.snapshot_taken(w, &snap("10:20:")).unwrap();
        push_moved(
            &r,
            &fake,
            vec![partial(3, 25)],
            Some(100),
            vec![(0, key("t", 1))],
        );
        let (rows, evicted, refetch) =
            refetched(r.try_insert(w, chunk_rows("t", &[1, 2, 3]), 100, None));
        assert_eq!((rows, evicted), (1, 2));
        assert_eq!(refetch, vec![2], "key 3, not the old key 1");
    }

    #[test]
    fn invisible_truncate_refetches_nothing() {
        let (fake, r) = active();
        let w = r.open("public", "t");
        r.snapshot_taken(w, &snap("10:20:")).unwrap();
        push(
            &r,
            &fake,
            vec![partial(1, 25), change("t", 0, Some(25), Op::Truncate)],
            Some(100),
        );
        let (rows, evicted, refetch) =
            refetched(r.try_insert(w, chunk_rows("t", &[1, 2]), 100, None));
        assert_eq!((rows, evicted), (0, 2));
        assert!(refetch.is_empty(), "the truncate removed the rows");
    }

    #[tokio::test]
    async fn in_flight_returns_chunk_emits_without_pausing() {
        let (fake, r) = active();
        let (tx, rx) = oneshot::channel();
        *fake.hold.lock().unwrap() = Some(rx);
        let w = r.open("public", "t");
        r.snapshot_taken(w, &snap("10:20:")).unwrap();
        stream(&r, &fake, 5, 9, Some(100));
        let _ = dispatched(r.try_insert(w, chunk_rows("t", &[1]), 100, None));
        let in_flight = r.in_flight();
        assert_eq!(in_flight.len(), 1);
        assert_eq!(r.frontier(), 100, "not paused: the frontier stays");
        tx.send(()).unwrap();
        for e in in_flight {
            e.await.unwrap();
        }
        assert!(r.in_flight().is_empty());
    }

    /// Parallel key ranges keep reads saturated: at every report some other window is still
    /// waiting for its snapshot. The history must still be pruned, so it stays bounded instead of
    /// growing with the stream.
    #[test]
    fn history_prunes_while_other_windows_are_mid_read() {
        let (fake, r) = active();
        let mut waiting: std::collections::VecDeque<WindowId> =
            (0..3).map(|_| r.open("public", "t")).collect();
        let mut xid = 10;
        for _ in 0..2500 {
            waiting.push_back(r.open("public", "t"));
            for _ in 0..4 {
                xid += 1;
                stream(&r, &fake, xid, 1, Some(xid));
            }
            // The oldest window's snapshot, taken now: every dispatched xid has ended.
            let w = waiting.pop_front().unwrap();
            let s = snap(&format!("{x}:{x}:", x = xid + 1));
            r.snapshot_taken(w, &s).unwrap();
            r.close(w);
            assert_eq!(
                waiting.len(),
                3,
                "three windows are mid-read at every report"
            );
            let floor = r.history_floor().unwrap();
            assert!(
                xid - floor < 1000,
                "history held at {floor} while the stream is at {xid}"
            );
        }
    }

    /// A window opened before a newer snapshot was reported may still get a snapshot whose xip
    /// holds a commit dispatched before the window opened. Pruning driven by the newer report must
    /// leave that xid in the history, so the lingering commit is still detected (not merely turned
    /// into a history gap).
    #[test]
    fn pruning_keeps_xids_a_waiting_window_needs() {
        let (fake, r) = active();
        // 15 is decoded and dispatched while still in the proc array (a sync-rep wait).
        stream(&r, &fake, 15, 1, Some(50));
        let w = r.open("public", "t");
        // w's snapshot is taken here (15 still running), but its read is slow. Meanwhile 15 leaves
        // the proc array, the stream moves on, and other chunks report newer snapshots.
        for x in 16..40 {
            stream(&r, &fake, x, 2, Some(50 + x));
        }
        let v = r.open("public", "u");
        r.snapshot_taken(v, &snap("40:40:")).unwrap();
        r.close(v);
        let v = r.open("public", "u");
        r.snapshot_taken(v, &snap("40:40:")).unwrap();
        r.close(v);
        assert_eq!(
            r.snapshot_taken(w, &snap("15:16:15")),
            Err(Abandon::Lingering { xid: 15 })
        );
        // With w gone, nothing holds the history below the newest reported xmin.
        let v = r.open("public", "u");
        r.snapshot_taken(v, &snap("40:40:")).unwrap();
        assert_eq!(r.history_floor(), Some(40));
    }

    /// Log lines written by `tracing` on the current thread.
    #[derive(Clone, Default)]
    struct LogBuf(Arc<Mutex<Vec<u8>>>);

    impl std::io::Write for LogBuf {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(buf);
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for LogBuf {
        type Writer = LogBuf;
        fn make_writer(&'a self) -> LogBuf {
            self.clone()
        }
    }

    /// At the cap, while a window opened long ago still waits for its snapshot, the WARN blames
    /// the backfill reads in flight and names the table, not a long-running source transaction.
    #[test]
    fn history_warn_names_the_waiting_window() {
        let log = LogBuf::default();
        let _guard = tracing::subscriber::set_default(
            tracing_subscriber::fmt()
                .with_writer(log.clone())
                .with_ansi(false)
                .finish(),
        );
        let (fake, r) = setup();
        r.set_history_cap(64);
        r.activate();
        r.set_floor(&snap("1:10:"));
        let w = r.open("public", "slow");
        let mut xid = 10;
        for _ in 0..3 {
            let v = r.open("public", "u");
            for _ in 0..20 {
                xid += 1;
                stream(&r, &fake, xid, 1, Some(xid));
            }
            r.snapshot_taken(v, &snap(&format!("{x}:{x}:", x = xid + 1)))
                .unwrap();
            r.close(v);
        }
        for _ in 0..20 {
            xid += 1;
            stream(&r, &fake, xid, 1, Some(xid));
        }
        let text = String::from_utf8_lossy(&log.0.lock().unwrap()).into_owned();
        assert!(text.contains("WARN"), "the cap was hit: {text}");
        assert!(text.contains("reads in flight"), "{text}");
        assert!(text.contains("public.slow"), "{text}");
        assert!(!text.contains("long-running"), "{text}");
        r.close(w);
    }

    /// Captures the log lines `f` writes, on this thread.
    fn logs(f: impl FnOnce()) -> String {
        let log = LogBuf::default();
        let _guard = tracing::subscriber::set_default(
            tracing_subscriber::fmt()
                .with_writer(log.clone())
                .with_ansi(false)
                .finish(),
        );
        f();
        String::from_utf8_lossy(&log.0.lock().unwrap()).into_owned()
    }

    /// One slow read and no snapshot reported since it opened: nothing newer could prune the
    /// history, and the WARN blames the read in flight, not the newest snapshot's xmin.
    #[test]
    fn history_warn_names_a_lone_slow_read() {
        let text = logs(|| {
            let (fake, r) = setup();
            r.set_history_cap(64);
            r.activate();
            r.set_floor(&snap("1:10:"));
            let v = r.open("public", "u");
            r.snapshot_taken(v, &snap("10:10:")).unwrap();
            r.close(v);
            let _slow = r.open("public", "slow");
            for xid in 11..100 {
                stream(&r, &fake, xid, 1, Some(xid));
            }
        });
        assert!(text.contains("reads in flight"), "{text}");
        assert!(text.contains("public.slow"), "{text}");
        assert!(!text.contains("long-running"), "{text}");
    }

    /// The very first chunk read is slow: no snapshot was reported yet, so nothing can prune the
    /// history, and the WARN still blames the read in flight, not "nothing in flight".
    #[test]
    fn history_warn_names_a_slow_first_read() {
        let text = logs(|| {
            let (fake, r) = setup();
            r.set_history_cap(64);
            r.activate();
            r.set_floor(&snap("1:10:"));
            let _slow = r.open("public", "slow");
            for xid in 11..100 {
                stream(&r, &fake, xid, 1, Some(xid));
            }
        });
        assert!(text.contains("reads in flight"), "{text}");
        assert!(text.contains("public.slow"), "{text}");
        assert!(!text.contains("no backfill chunk is in flight"), "{text}");
    }

    /// A chunk whose read is done waits for the stream to reach its insert LSN: the WARN says the
    /// insertion is in flight, not a read.
    #[test]
    fn history_warn_names_a_chunk_awaiting_insertion() {
        let text = logs(|| {
            let (fake, r) = setup();
            r.set_history_cap(64);
            r.activate();
            r.set_floor(&snap("1:10:"));
            let w = r.open("public", "waits");
            r.snapshot_taken(w, &snap("10:11:")).unwrap();
            for xid in 11..100 {
                stream(&r, &fake, xid, 1, Some(xid));
            }
        });
        assert!(text.contains("awaiting insertion"), "{text}");
        assert!(text.contains("public.waits"), "{text}");
        assert!(!text.contains("reads in flight"), "{text}");
        assert!(!text.contains("long-running"), "{text}");
    }

    /// Chunks keep reporting snapshots whose xmin stays old: a long-running source transaction
    /// holds the history, and the WARN says so.
    #[test]
    fn history_warn_names_a_long_running_transaction() {
        let text = logs(|| {
            let (fake, r) = setup();
            r.set_history_cap(64);
            r.activate();
            r.set_floor(&snap("1:10:"));
            for xid in 11..100 {
                let v = r.open("public", "u");
                stream(&r, &fake, xid, 1, Some(xid));
                // Once the cap raised the floor past 10, these abandon with a history gap.
                let _ = r.snapshot_taken(v, &snap(&format!("10:{}:10", xid + 1)));
                r.close(v);
            }
        });
        assert!(text.contains("long-running source transaction"), "{text}");
        assert!(!text.contains("reads in flight"), "{text}");
    }
}
