//! The partition loop of a replay: one stored range of the log, `[cursor, to)`, delivered under
//! the replay's own consumer group.
//!
//! It is a loop beside the live tick, not a mode of it. A replay parks nothing, consults no
//! blocked key, never skips to a floor and ends, so what it shares with live delivery is the
//! steps, which it calls as they are: the selection, the schema resolve, the transform with its
//! lookups, Python functions and route, the sink call with its split per key, and the pause and
//! lease waits.
//!
//! **Work.** The loop reads a *window* (one log read, cut at `to`), drops what the pipeline or
//! the replay does not select before any lookup or Python call, marks the rest
//! ([`ReplayMark`]) and works through it in chunks: at most `max_batch` changes, and at most one
//! second's allowance under a `rate`. A chunk is settled whole before the next one starts, so the
//! changes that a crash repeats (`at_least_once`) or loses (`at_most_once`) are one chunk's.
//!
//! **`at_least_once`.** Each attempt transforms the chunk's changes that have no outputs yet,
//! sends the outputs the sink has not taken, and commits up to the first change not settled. An
//! output that failed keeps the key's later ones back. What is left is retried after the
//! pipeline's `on_failure.retry` backoff, for as long as the replay runs.
//!
//! **`at_most_once`.** The chunk is transformed, committed, then sent once. Nothing is retried:
//! the first change the sink (or a lookup, or a Python call) did not take fails the replay.
//!
//! **`exactly_once`.** Live's protocol (`partition::exactly_once`: *K* and *S* at the sink, *W* in
//! the log) at the replay's own sink scope. The partition is claimed first, then the session is
//! opened, *K* is checked as live checks it and against the range, and *W* follows it. Each
//! attempt transforms what has no outputs yet and writes one transaction: the chunk's changes up
//! to the first without outputs, at most `max_batch` outputs of them, with *K* moved past them and
//! past whatever was filtered around them. Then *W* := *K*, and the changes are counted. A failed
//! lookup holds the whole write back. A stretch with nothing to send is an empty transaction. An
//! attempt that did not commit is repeated after live's transaction backoff. A run that dies
//! between the sink's commit and *W* leaves changes that the next one finds stored: it skips them
//! and does not count them, since what became of each (delivered or filtered) is not known.
//!
//! **Rejection.** A change that cannot be delivered cuts the work before it: what follows it is
//! dropped, what precedes it is settled, and only then the partition ends with
//! [`WorkerError::ReplayRejected`]. Under `at_least_once` and `exactly_once` the committed cursor
//! is then exactly the rejected change's offset. Under `exactly_once` nothing after it is stored;
//! otherwise changes of other keys that follow it in the same sink call may have been delivered by
//! that call, which no later step can undo.
//!
//! **Fail closed.** A missing group row, a cursor outside the range, any floor of the group and a
//! read that finds less than the range holds all end the partition, at the start and in mid-run.
//!
//! **Waits.** What keeps a partition from going on (a failing sink, lookup, Python call or log, or
//! a call that has not returned for [`SLOW_CALL`]) is kept in the [`Tally`], for whoever says why
//! the replay stands still. The messages of the errors stay in the log: they can quote row data.
//!
//! **Ends.** A cancel and a lost lease drop the loop where it waits, a sink call included. So do a
//! shutdown and a revoke, except under `at_most_once` once a batch's commit has started
//! ([`Handover`]): no later run would deliver that batch, so its commit and its one sink call are
//! finished first, as live delivery does, and the loop stops before it reads or commits anything
//! else. As in live delivery, a shutdown gives up a commit that fails, whose outcome is then
//! unknown. What an `at_most_once` batch lost, dropped or not taken, is logged and reported.

use std::collections::{BTreeMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use walle_core::Change;
use walle_core::cluster::LeaseGuard;
use walle_core::log::{LogError, Offset};
use walle_core::replay::{
    KeyMatcher, LossReport, ReplayCounters, ReplayMark, ReplayRange, Undelivered, WaitReason,
    Waiting,
};
use walle_core::sink::{DeliveryGuarantee, ErrorClass, SinkError};
use walle_transform::{OnTransformError, TransformError, Verdict};

use super::exactly_once::Sent;
use super::{Arc, Attempt, Bytes, Interrupt, PartitionWorker, Wanted, backoff};
use crate::replay::{OnLoss, Rate};
use crate::{SinkHandle, WorkerError};

/// How long a call (to the sink, for a lookup, to Python) may take before the replay is said to
/// wait for it.
const SLOW_CALL: Duration = Duration::from_secs(10);

/// The remedy for a sink position that is not the replay's own.
const NEW_ID: &str = "create the replay again: a new one has a position of its own";

/// How a partition's run ended without an error.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PartitionEnd {
    /// All of its range is committed.
    Done,
    /// The replay was cancelled.
    Cancelled,
    /// The worker's shutdown token fired.
    Shutdown,
    /// The coordinator asked for the lease back.
    Revoked,
}

/// What one partition of a replay runs.
pub(crate) struct ReplayJob {
    pub(crate) range: ReplayRange,
    pub(crate) mark: Arc<ReplayMark>,
    /// No run of the replay came before this one ([`crate::ReplayContext::first_run`]).
    pub(crate) first_run: bool,
    pub(crate) matcher: Arc<KeyMatcher>,
    /// Shared by the replay's partitions.
    pub(crate) rate: Option<Arc<Rate>>,
    pub(crate) tally: Arc<Tally>,
    /// Ends the partition at once. The worker's own shutdown token stops it in good order.
    pub(crate) cancel: CancellationToken,
    /// Whether a [`Handover`] is open. Private to the partition.
    pub(crate) handing_over: Arc<AtomicBool>,
}

/// What a replay's partitions have committed, and what they lost, shared with whoever reports it.
pub(crate) struct Tally {
    committed: Mutex<Committed>,
    /// What earlier runs lost, as stored.
    lost_before: Vec<Undelivered>,
    on_loss: OnLoss,
}

#[derive(Default)]
struct Committed {
    counters: ReplayCounters,
    cursors: BTreeMap<u32, Offset>,
    /// Where the run found the cursors, for the partitions that have not started yet.
    found: BTreeMap<u32, Offset>,
    undelivered: Vec<Undelivered>,
    waits: BTreeMap<u32, Waits>,
}

/// What a partition waits for.
#[derive(Default)]
struct Waits {
    /// What failed since it last went on.
    failing: Option<Waiting>,
    /// The call it is in, and when that began.
    call: Option<(Instant, Waiting)>,
}

fn unix_micros() -> i64 {
    let now = SystemTime::now().duration_since(UNIX_EPOCH);
    now.map_or(0, |d| i64::try_from(d.as_micros()).unwrap_or(i64::MAX))
}

impl Tally {
    pub(crate) fn new(lost_before: Vec<Undelivered>, on_loss: OnLoss) -> Self {
        Self {
            committed: Mutex::default(),
            lost_before,
            on_loss,
        }
    }

    fn lock(&self) -> MutexGuard<'_, Committed> {
        self.committed
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// `partition` is claimed at `cursor`. A batch an earlier run gave up may turn out not to be
    /// committed: it is read again, so it is not lost.
    fn claimed(&self, partition: u32, cursor: Offset) {
        self.lock().cursors.insert(partition, cursor);
        let again = |u: &Undelivered| u.partition == partition && u.from >= cursor;
        if self.lost_before.iter().any(again) {
            (self.on_loss)(LossReport {
                resent: vec![(partition, cursor)],
                lost: Vec::new(),
            });
        }
    }

    /// Something keeps `partition` from going on, for the `attempts`th time in a row (`None`: it
    /// was not tried).
    pub(super) fn fails(
        &self,
        partition: u32,
        reason: WaitReason,
        attempts: Option<u32>,
        detail: Option<String>,
    ) {
        let mut committed = self.lock();
        let failing = &mut committed.waits.entry(partition).or_default().failing;
        let earlier = failing.as_ref().filter(|w| w.reason == reason);
        *failing = Some(Waiting {
            reason,
            since: earlier.map_or_else(unix_micros, |w| w.since),
            attempts,
            partition: Some(partition),
            detail,
        });
    }

    /// `partition` got further: what failed before does not keep it any more.
    pub(super) fn goes_on(&self, partition: u32) {
        if let Some(waits) = self.lock().waits.get_mut(&partition) {
            waits.failing = None;
        }
    }

    /// `call`, which `partition` waits for.
    pub(super) async fn calling<T>(
        &self,
        partition: u32,
        reason: WaitReason,
        detail: Option<String>,
        call: impl Future<Output = T>,
    ) -> T {
        let waiting = Waiting {
            reason,
            since: unix_micros(),
            attempts: None,
            partition: Some(partition),
            detail,
        };
        let began = (Instant::now(), waiting);
        self.lock().waits.entry(partition).or_default().call = Some(began);
        let returned = call.await;
        if let Some(waits) = self.lock().waits.get_mut(&partition) {
            waits.call = None;
        }
        returned
    }

    /// `partition` waits for nothing any more: it has ended.
    fn left(&self, partition: u32) {
        self.lock().waits.remove(&partition);
    }

    /// What the replay waits for: of its partitions that do, the one that has the longest.
    pub(crate) fn waiting(&self) -> Option<Waiting> {
        let committed = self.lock();
        let waits = committed.waits.values().filter_map(|waits| {
            let call = waits.call.as_ref();
            let slow = call.filter(|(began, _)| began.elapsed() >= SLOW_CALL);
            waits.failing.as_ref().or(slow.map(|(_, waiting)| waiting))
        });
        waits.min_by_key(|waiting| waiting.since).cloned()
    }

    /// Everything this run lost.
    pub(crate) fn undelivered(&self) -> Vec<Undelivered> {
        self.lock().undelivered.clone()
    }

    pub(crate) fn counters(&self) -> ReplayCounters {
        self.lock().counters
    }

    /// The committed offset of `partition` before its turn.
    pub(crate) fn found(&self, partition: u32, cursor: Offset) {
        self.lock().found.insert(partition, cursor);
    }

    /// The log entries of `ranges` that are not committed yet.
    pub(crate) fn remaining(&self, ranges: &[ReplayRange]) -> u64 {
        let committed = self.lock();
        let left = ranges.iter().map(|range| {
            let cursor = (committed.cursors.get(&range.partition))
                .or(committed.found.get(&range.partition))
                .unwrap_or(&range.from);
            range.to.0.saturating_sub(cursor.0)
        });
        left.sum()
    }

    /// The last committed offset of each partition that was claimed.
    pub(crate) fn cursors(&self) -> BTreeMap<u32, Offset> {
        self.lock().cursors.clone()
    }
}

/// How a change's turn ended.
#[derive(Clone, Copy)]
enum Settled {
    Delivered,
    Filtered,
    Skipped,
}

/// A selected change on its way to the sink.
struct Item {
    offset: Offset,
    key: Bytes,
    /// As read, resolved and marked.
    change: Change,
    /// What the transform made of it and the sink has not taken yet, in order; `None` until it
    /// is transformed.
    outputs: Option<Vec<Change>>,
    /// Its Python calls that did not finish.
    timeouts: u32,
}

/// A change that must be transformed again after a backoff.
struct Unready {
    offset: Offset,
    error: SinkError,
    /// An enrichment lookup failed; otherwise a Python call did.
    lookup: bool,
}

impl Unready {
    fn reason(&self) -> WaitReason {
        match self.lookup {
            true => WaitReason::Lookup,
            false => WaitReason::Python,
        }
    }
}

/// Why a change ends the replay, at the offset where the work was cut.
struct Rejection {
    offset: Offset,
    reason: String,
}

/// The part of the range that was read and not committed yet.
struct Work {
    /// The committed offset.
    cursor: Offset,
    /// The chunk being delivered, in log order.
    active: VecDeque<Item>,
    /// The window's changes after it.
    waiting: VecDeque<Item>,
    /// Where the window ends: what is before it and in neither queue is settled.
    end: Offset,
    /// Settled changes the cursor has not passed yet; counted when it does.
    settled: BTreeMap<Offset, Settled>,
    rejection: Option<Rejection>,
    /// Attempts in a row that settled nothing.
    failures: u32,
    /// `exactly_once`: the next transaction carries one change only.
    alone: bool,
}

impl Work {
    fn new(cursor: Offset) -> Self {
        Self {
            cursor,
            active: VecDeque::new(),
            waiting: VecDeque::new(),
            end: cursor,
            settled: BTreeMap::new(),
            rejection: None,
            failures: 0,
            alone: false,
        }
    }

    /// Everything before it is settled.
    fn settled_to(&self) -> Offset {
        let first = self.active.front().or(self.waiting.front());
        first.map_or(self.end, |item| item.offset)
    }

    /// The change at `offset` cannot be delivered: forget it and everything after it.
    fn reject(&mut self, offset: Offset, reason: String) {
        self.active.retain(|item| item.offset < offset);
        self.waiting.clear();
        self.settled.retain(|at, _| *at < offset);
        self.end = offset;
        self.rejection = Some(Rejection { offset, reason });
    }
}

impl PartitionWorker {
    /// Deliver what is left of `job`'s range. The lease lost or fenced is
    /// [`WorkerError::LeaseLost`] or a `ConsumerFenced`; any other error fails the replay.
    pub(crate) async fn replay(mut self, job: ReplayJob) -> Result<PartitionEnd, WorkerError> {
        self.python_cuts = false;
        self.waits = Some(Arc::clone(&job.tally));
        let shutdown = self.shutdown.clone();
        let handing_over = Arc::clone(&job.handing_over);
        let guard = self.lease.guard.clone();
        let partition = self.partition;
        let result = tokio::select! {
            biased;
            () = lost(guard.as_ref()) => Err(WorkerError::LeaseLost { partition }),
            () = job.cancel.cancelled() => Ok(PartitionEnd::Cancelled),
            end = async {
                let end = tokio::select! {
                    biased;
                    () = shutdown.cancelled() => PartitionEnd::Shutdown,
                    () = revoked(guard.as_ref()) => PartitionEnd::Revoked,
                };
                if handing_over.load(Ordering::Relaxed) {
                    // The loop ends by itself after it ([`Self::replay_stopping`]).
                    std::future::pending::<()>().await;
                }
                end
            } => Ok(end),
            result = self.replay_range(&job) => result,
        };
        job.tally.left(partition);
        match result {
            // Whatever it found, this member no longer speaks for the replay.
            Err(_) | Ok(PartitionEnd::Done | PartitionEnd::Revoked)
                if guard.as_ref().is_some_and(|guard| !guard.is_valid()) =>
            {
                Err(WorkerError::LeaseLost { partition })
            }
            result => result,
        }
    }

    /// Whether a shutdown or a revoke asks the loop to stop.
    fn replay_stopping(&self) -> Option<PartitionEnd> {
        let guard = self.lease.guard.as_ref();
        if self.shutdown.is_cancelled() {
            Some(PartitionEnd::Shutdown)
        } else if guard.is_some_and(LeaseGuard::revoke_requested) {
            Some(PartitionEnd::Revoked)
        } else {
            None
        }
    }

    async fn replay_range(&mut self, job: &ReplayJob) -> Result<PartitionEnd, WorkerError> {
        let mut errors = 0;
        let mut work = loop {
            if let Some(end) = self.replay_stopping() {
                return Ok(end);
            }
            match self.replay_start(job).await {
                Ok(Some(work)) => {
                    job.tally.goes_on(self.partition);
                    break work;
                }
                // It stopped for a shutdown or a revoke.
                Ok(None) => {}
                Err(interrupt) => {
                    self.replay_interrupted(&job.tally, interrupt, &mut errors)
                        .await?;
                }
            }
        };
        loop {
            if let Some(end) = self.replay_stopping() {
                return Ok(end);
            }
            if self.pause.is_paused() {
                // Whatever failed before is not tried meanwhile.
                job.tally.goes_on(self.partition);
                self.paused().await;
                continue;
            }
            match self.replay_step(job, &mut work).await {
                Ok(true) => return Ok(PartitionEnd::Done),
                Ok(false) => {
                    errors = 0;
                    if work.failures == 0 {
                        job.tally.goes_on(self.partition);
                    }
                }
                Err(interrupt) => {
                    self.replay_interrupted(&job.tally, interrupt, &mut errors)
                        .await?;
                }
            }
        }
    }

    /// Wait before the step that was interrupted runs again, or give up.
    async fn replay_interrupted(
        &mut self,
        tally: &Tally,
        interrupt: Interrupt,
        errors: &mut u32,
    ) -> Result<(), WorkerError> {
        let (reason, error) = match interrupt {
            Interrupt::Stop(error) => return Err(error),
            Interrupt::Halted => {
                tally.fails(self.partition, WaitReason::Python, None, None);
                self.python_halted().await;
                return Ok(());
            }
            Interrupt::Transient(error) => (WaitReason::Log, error),
            // Only a batch of Python calls that timed out as a whole.
            Interrupt::Retry(error) => (WaitReason::Python, error),
        };
        *errors = errors.saturating_add(1);
        tally.fails(self.partition, reason, Some(*errors), None);
        let delay = self.infra_delay(*errors);
        tracing::warn!(partition = self.partition, %error, retry_in = ?delay, "replay held back, retrying");
        self.sleep(delay).await;
        Ok(())
    }

    /// Take the partition over: only a row that exists, inside the range, without a floor. `None`
    /// if a shutdown or a revoke came first.
    async fn replay_start(&mut self, job: &ReplayJob) -> Result<Option<Work>, Interrupt> {
        let ReplayRange {
            partition,
            from,
            to,
            ..
        } = job.range;
        let claimed = self
            .log
            .claim_existing(&self.config.group, self.lease()?, partition)
            .await?;
        let Some(cursor) = claimed else {
            return Err(Interrupt::Stop(WorkerError::Log(LogError::GroupMissing {
                group: self.config.group.0.clone(),
                partition,
            })));
        };
        if cursor < from || cursor > to {
            return Err(self.replay_broken(format!(
                "its cursor {} is outside its range [{}, {})",
                cursor.0, from.0, to.0
            )));
        }
        self.no_floor().await?;
        job.tally.claimed(partition, cursor);
        if !matches!(self.sink, SinkHandle::Transactional(_)) {
            return Ok(Some(Work::new(cursor)));
        }
        // Only now: opening the sink fences whoever has it open.
        let first = job.first_run && cursor == from;
        let opened = self.eos_open_replay(&job.tally, cursor, first).await;
        let Some(stored) = opened.map_err(|e| self.replay_unopened(cursor, e))? else {
            return Ok(None);
        };
        if stored < from || stored > to {
            return Err(self.replay_broken(format!(
                "the sink's position of this replay, {}, is outside its range [{}, {}); {NEW_ID}",
                stored.0, from.0, to.0
            )));
        }
        // Also when they are equal: a runner that was replaced while it opened the sink stops here.
        let mut errors = 0;
        while let Err(error) = self
            .log
            .commit_existing(&self.config.group, self.lease()?, partition, stored)
            .await
        {
            self.replay_interrupted(&job.tally, error.into(), &mut errors)
                .await?;
            if self.replay_stopping().is_some() {
                return Ok(None);
            }
        }
        if stored > cursor {
            tracing::info!(
                partition,
                from = cursor.0,
                to = stored.0,
                "an earlier run of the replay stored [from, to) and died before it committed \
                 them; they are not sent again, and not counted"
            );
        }
        job.tally.lock().cursors.insert(partition, stored);
        Ok(Some(Work::new(stored)))
    }

    /// Why the sink's position of the replay, whose cursor is `cursor`, cannot be used. Live's
    /// reasons end in a remedy for the pipeline's position, which this is not.
    fn replay_unopened(&self, cursor: Offset, error: WorkerError) -> Interrupt {
        let detail = match error {
            WorkerError::SinkLogMismatch {
                sink,
                sink_log,
                walle_log,
                ..
            } => format!(
                "the sink's position of this replay, {sink}, was written for another walle log \
                 ({sink_log}; this system DB's is {walle_log})"
            ),
            WorkerError::SinkPositionUnidentified { sink, .. } => format!(
                "the sink's position of this replay, {sink}, has no log identity, so no replay \
                 wrote it"
            ),
            WorkerError::SinkAheadOfLog { sink, end, .. } => {
                format!(
                    "the sink's position of this replay, {sink}, is past the end {end} of the log"
                )
            }
            WorkerError::SinkDiverged { .. } => format!(
                "the sink's position of this replay is behind its committed cursor {}",
                cursor.0
            ),
            error => return self.replay_sink_error(error.into()),
        };
        self.replay_broken(format!("{detail}; {NEW_ID}"))
    }

    /// The sink's own message goes to the log only: it may quote its config.
    fn replay_sink_error(&self, interrupt: Interrupt) -> Interrupt {
        let Interrupt::Stop(WorkerError::SinkOpen { message, .. }) = interrupt else {
            return interrupt;
        };
        let kind = self.sink.kind();
        tracing::error!(
            partition = self.partition,
            error = message,
            "opening the {kind} sink of a replay failed"
        );
        self.replay_broken(format!(
            "opening the {kind} sink failed; walle's log has its error"
        ))
    }

    /// A floor allows a trim of what the replay still needs, and a replay never skips.
    async fn no_floor(&self) -> Result<(), Interrupt> {
        match self.log.floor(&self.config.group, self.partition).await? {
            None => Ok(()),
            Some(floor) => Err(self.replay_broken(format!(
                "its group was given a discard floor at {}, and a replay skips nothing",
                floor.offset.0
            ))),
        }
    }

    fn replay_broken(&self, detail: String) -> Interrupt {
        Interrupt::Stop(WorkerError::ReplayBroken {
            partition: self.partition,
            detail,
        })
    }

    /// One step: end, read a window, take a chunk of it, or one attempt at the chunk. The pause
    /// is checked before each. `true`: the range is committed.
    async fn replay_step(&mut self, job: &ReplayJob, work: &mut Work) -> Result<bool, Interrupt> {
        if work.active.is_empty() {
            if self.eos_stored().is_some() && !self.replay_transact(job, work).await? {
                return Ok(false);
            }
            // Also redoes a commit that failed.
            self.replay_commit(job, work).await?;
            if let Some(Rejection { offset, reason }) = work.rejection.take() {
                return Err(Interrupt::Stop(WorkerError::ReplayRejected {
                    partition: self.partition,
                    offset: offset.0,
                    reason,
                }));
            }
            if work.waiting.is_empty() {
                if work.cursor >= job.range.to {
                    return Ok(true);
                }
                self.replay_read(job, work).await?;
            }
            // The pause is looked at again after the wait for the rate, before anything is sent.
            self.replay_chunk(job, work).await;
            return Ok(false);
        }
        match self.config.delivery {
            DeliveryGuarantee::AtMostOnce => self.replay_once(job, work).await?,
            DeliveryGuarantee::AtLeastOnce => self.replay_attempt(job, work).await?,
            DeliveryGuarantee::ExactlyOnce => {
                self.replay_transact(job, work).await?;
            }
        }
        Ok(false)
    }

    /// Read the next window and drop what is not selected.
    async fn replay_read(&mut self, job: &ReplayJob, work: &mut Work) -> Result<(), Interrupt> {
        self.check_guard()?;
        self.no_floor().await?;
        let to = job.range.to;
        let left = usize::try_from(to.0 - work.cursor.0).unwrap_or(usize::MAX);
        let max = left.min(self.config.max_batch.max(1));
        let mut entries = self.log.read(self.partition, work.cursor, max).await?;
        entries.retain(|entry| entry.offset < to);
        let Some(last) = entries.last() else {
            // The range ended inside the log when the replay was created.
            return Err(self.replay_broken(format!(
                "the log has no entry at offset {}, below the range's end {}",
                work.cursor.0, to.0
            )));
        };
        let end = Offset(last.offset.0 + 1);
        let mut settled = BTreeMap::new();
        let mut waiting = VecDeque::new();
        let wanted = self.select(entries, |offset, _| {
            settled.insert(offset, Settled::Filtered);
        });
        for Wanted {
            offset,
            key,
            mut change,
        } in wanted
        {
            // The key columns' names come from the schema.
            self.resolve(std::slice::from_mut(&mut change)).await?;
            if !job.matcher.matches(&change) {
                settled.insert(offset, Settled::Filtered);
                continue;
            }
            change.replay = Some(Arc::clone(&job.mark));
            waiting.push_back(Item {
                offset,
                key,
                change,
                outputs: None,
                timeouts: 0,
            });
        }
        work.end = end;
        work.settled = settled;
        work.waiting = waiting;
        Ok(())
    }

    /// Move the next chunk of the window to `active`, once the rate allows it.
    async fn replay_chunk(&mut self, job: &ReplayJob, work: &mut Work) {
        let mut chunk = work.waiting.len().min(self.config.max_batch.max(1));
        if let Some(rate) = &job.rate {
            chunk = chunk.min(rate.burst());
            rate.take(chunk).await;
        }
        work.active = work.waiting.drain(..chunk).collect();
        work.failures = 0;
        work.alone = false;
    }

    /// Commit everything settled (under `exactly_once`: up to *K*) and count it.
    async fn replay_commit(&mut self, job: &ReplayJob, work: &mut Work) -> Result<(), Interrupt> {
        let next = self.eos_stored().unwrap_or_else(|| work.settled_to());
        if next > work.cursor {
            self.log
                .commit_existing(&self.config.group, self.lease()?, self.partition, next)
                .await?;
            work.cursor = next;
        }
        let ahead = work.settled.split_off(&work.cursor);
        let passed = std::mem::replace(&mut work.settled, ahead);
        let mut tally = job.tally.lock();
        tally.cursors.insert(self.partition, work.cursor);
        for how in passed.into_values() {
            let counters = &mut tally.counters;
            *match how {
                Settled::Delivered => &mut counters.delivered,
                Settled::Filtered => &mut counters.filtered,
                Settled::Skipped => &mut counters.skipped,
            } += 1;
        }
        Ok(())
    }

    /// `at_least_once`: one attempt at the chunk, a commit of what it settled, and the backoff
    /// when something must be tried again.
    async fn replay_attempt(&mut self, job: &ReplayJob, work: &mut Work) -> Result<(), Interrupt> {
        let before = work.active.len();
        let transform = self.replay_transform(job, work, true).await?;
        let send = self.replay_send(job, work).await?;
        self.replay_commit(job, work).await?;
        if work.active.len() < before {
            work.failures = 0;
            job.tally.goes_on(self.partition);
        }
        // A rejection may have dropped what failed: then there is nothing to wait for.
        let send = send.map(|(offset, error)| (offset, WaitReason::Sink, error));
        let transform = transform.map(|u| (u.offset, u.reason(), u.error));
        let retry = [send, transform].into_iter().flatten();
        let kept = |(offset, _, _): &(Offset, WaitReason, SinkError)| {
            let mut active = work.active.iter();
            active.any(|item| item.offset == *offset)
        };
        // One line per attempt, however many changes an outage keeps back.
        if let Some((_, reason, error)) = retry.into_iter().find(kept) {
            work.failures = work.failures.saturating_add(1);
            self.replay_waits(job, work, reason, &error);
            let policy = self.config.failure.retry;
            let delay = backoff(&policy, work.failures, self.jitter.next_unit());
            tracing::warn!(
                partition = self.partition,
                offset = work.cursor.0,
                changes = work.active.len(),
                %error,
                retry_in = ?delay,
                "replayed changes not delivered, retrying them"
            );
            self.sleep(delay).await;
        }
        Ok(())
    }

    /// `exactly_once`: one attempt at moving *K*, then *W*, past what is ready of the chunk, or past
    /// the settled changes when there is none, and the backoff when something must be tried again.
    /// `true` once *K* and *W* are past everything that is ready.
    async fn replay_transact(
        &mut self,
        job: &ReplayJob,
        work: &mut Work,
    ) -> Result<bool, Interrupt> {
        // *W* first, if an earlier commit of it failed.
        self.replay_commit(job, work).await?;
        let mut unready = self.replay_transform(job, work, true).await?;
        let max = self.config.max_batch.max(1);
        let mut batch = Batch::default();
        let mut taken = 0;
        for item in &work.active {
            let Some(outputs) = &item.outputs else {
                if let Some(failed) = unready.take_if(|u| u.lookup && u.offset == item.offset) {
                    self.replay_back_off(job, work, &failed).await;
                    return Ok(false);
                }
                break;
            };
            if taken > 0 && (work.alone || batch.changes.len() + outputs.len() > max) {
                break;
            }
            batch.push(item, outputs);
            taken += 1;
        }
        let after = work.active.get(taken).or(work.waiting.front());
        let next = after.map_or(work.end, |item| item.offset);
        if self.eos_stored().is_some_and(|stored| next > stored) {
            let commit = self.eos_next(next);
            let kind = Some(self.sink.kind().to_owned());
            let partition = self.partition;
            let send = self.eos_send(&batch.changes, &batch.offsets, commit);
            let sent = (job.tally)
                .calling(partition, WaitReason::Sink, kind.clone(), send)
                .await;
            match sent.map_err(|e| self.replay_sink_error(e))? {
                Sent::Committed => self.eos_moved(commit),
                Sent::NotCommitted => {
                    // Already logged.
                    work.failures = work.failures.saturating_add(1);
                    let attempts = Some(work.failures);
                    (job.tally).fails(partition, WaitReason::Sink, attempts, kind);
                    let delay = self.infra_delay(work.failures);
                    self.sleep(delay).await;
                    return Ok(false);
                }
                // The loop ends.
                Sent::Stopped => return Ok(false),
                Sent::Rejected(rejected) => {
                    if rejected.is_empty() {
                        // Writing the same again would be refused the same way, for ever.
                        return Err(self.replay_broken(format!(
                            "the {} sink refused a transaction and named no change of it",
                            self.sink.kind()
                        )));
                    }
                    // A sink that cannot tell which change it was rejects them all. Written one
                    // by one, the others go through.
                    if taken > 1 && rejected.len() == taken {
                        work.alone = true;
                        return Ok(false);
                    }
                    if let Some((at, error)) = rejected.into_iter().min_by_key(|(at, _)| *at) {
                        let offset = work.active[at].offset;
                        self.not_taken(offset, &error);
                        work.reject(offset, self.sink_reason(error.status));
                    }
                    work.alone = false;
                    return Ok(false);
                }
            }
            for item in work.active.drain(..taken) {
                work.settled.insert(item.offset, Settled::Delivered);
            }
            work.failures = 0;
            job.tally.goes_on(self.partition);
            self.replay_commit(job, work).await?;
        }
        if let Some(failed) = unready {
            self.replay_back_off(job, work, &failed).await;
            return Ok(false);
        }
        Ok(work.active.is_empty())
    }

    /// `exactly_once`: the changes from the cursor on are not ready to be written; wait as live
    /// waits before it repeats a transaction.
    async fn replay_back_off(&mut self, job: &ReplayJob, work: &mut Work, unready: &Unready) {
        let error = &unready.error;
        work.failures = work.failures.saturating_add(1);
        self.replay_waits(job, work, unready.reason(), error);
        let delay = self.infra_delay(work.failures);
        tracing::warn!(
            partition = self.partition,
            offset = work.cursor.0,
            changes = work.active.len(),
            %error,
            retry_in = ?delay,
            "replayed changes not ready, retrying them"
        );
        self.sleep(delay).await;
    }

    /// `error` keeps the chunk from being settled. Only its class and status are told.
    fn replay_waits(&self, job: &ReplayJob, work: &Work, reason: WaitReason, error: &SinkError) {
        let kind = (reason == WaitReason::Sink).then(|| self.sink.kind());
        let detail = Some(error_detail(kind, error));
        (job.tally).fails(self.partition, reason, Some(work.failures), detail);
    }

    /// For a step shared with live delivery that repeats by itself what failed: tells whoever says
    /// why a replay waits. Live has nobody who does.
    pub(super) fn sink_not_opened(&self, attempt: u32, error: &SinkError) {
        if let Some(waits) = &self.waits {
            let detail = Some(error_detail(Some(self.sink.kind()), error));
            waits.fails(self.partition, WaitReason::Sink, Some(attempt), detail);
        }
    }

    /// As [`sink_not_opened`](Self::sink_not_opened), for a read of the log.
    pub(super) fn log_not_read(&self, attempt: u32) {
        if let Some(waits) = &self.waits {
            waits.fails(self.partition, WaitReason::Log, Some(attempt), None);
        }
    }

    /// Transform the chunk's changes that have no outputs yet, and settle those that have none to
    /// send. Returns the first change that must be transformed again after a backoff (a lookup or
    /// a Python call failed); without `retries` such a change is rejected instead. A Python run cut
    /// short leaves changes for the next step.
    async fn replay_transform(
        &mut self,
        job: &ReplayJob,
        work: &mut Work,
        retries: bool,
    ) -> Result<Option<Unready>, Interrupt> {
        let raw: Vec<Offset> = (work.active.iter())
            .filter(|item| item.outputs.is_none())
            .map(|item| item.offset)
            .collect();
        let Some(&first) = raw.first() else {
            return Ok(None);
        };
        let changes: Vec<Change> = (work.active.iter())
            .filter(|item| item.outputs.is_none())
            .map(|item| item.change.clone())
            .collect();
        if self.transforms_nothing() {
            for (item, change) in work.active.iter_mut().zip(changes) {
                item.outputs = Some(vec![change]);
            }
            return Ok(None);
        }
        let (tally, partition) = (&job.tally, self.partition);
        let stage = self.stage(changes, &|_| false);
        let stages = (tally.calling(partition, WaitReason::Lookup, None, stage)).await;
        let lookups = stages.lookup_failed();
        // Only the functions take time here.
        let decisions = self.staged_decisions(stages, |_| false, Some(first));
        let mut decisions = (tally.calling(partition, WaitReason::Python, None, decisions)).await?;
        let mut retry = None;
        for (i, offset) in raw.into_iter().enumerate() {
            let Some((decision, _)) = self.next_decision(&mut decisions) else {
                break;
            };
            let at = (work.active.iter())
                .position(|item| item.offset == offset)
                .expect("an undecided change is in the chunk");
            match decision {
                Ok(Verdict::Deliver(outputs)) => {
                    work.active[at].outputs = Some(outputs.into_iter().collect());
                }
                Ok(Verdict::Filtered(_)) => {
                    work.active.remove(at);
                    work.settled.insert(offset, Settled::Filtered);
                }
                Ok(Verdict::Failed(error)) => match self.transform_failed(offset, &error) {
                    OnTransformError::Skip => {
                        work.active.remove(at);
                        work.settled.insert(offset, Settled::Skipped);
                    }
                    OnTransformError::Dead => {
                        work.reject(offset, transform_reason(&error));
                        break;
                    }
                },
                Err(error) if lookups.contains(&i) => {
                    if !retries {
                        work.reject(offset, "an enrichment lookup failed".into());
                        break;
                    }
                    retry.get_or_insert(Unready {
                        offset,
                        error,
                        lookup: true,
                    });
                }
                Err(error) => {
                    let item = &mut work.active[at];
                    item.timeouts = item.timeouts.saturating_add(1);
                    let attempts = item.timeouts;
                    let max = self.config.failure.retry.max_attempts;
                    if !retries || max.is_some_and(|max| attempts >= max) {
                        self.not_taken(offset, &error);
                        work.reject(
                            offset,
                            format!("its python call did not finish in {attempts} attempt(s)"),
                        );
                        break;
                    }
                    retry.get_or_insert(Unready {
                        offset,
                        error,
                        lookup: false,
                    });
                }
            }
        }
        Ok(retry)
    }

    /// `at_least_once`: send the outputs the sink has not taken, except those a change without
    /// outputs yet of their key keeps back. Returns the first change that must be sent again.
    async fn replay_send(
        &mut self,
        job: &ReplayJob,
        work: &mut Work,
    ) -> Result<Option<(Offset, SinkError)>, Interrupt> {
        let mut held: HashSet<&Bytes> = HashSet::new();
        let mut batch = Batch::default();
        for item in &work.active {
            match &item.outputs {
                None => {
                    held.insert(&item.key);
                }
                Some(_) if held.contains(&item.key) => {}
                Some(outputs) => batch.push(item, outputs),
            }
        }
        if batch.changes.is_empty() {
            return Ok(None);
        }
        let kind = Some(self.sink.kind().to_owned());
        let deliver = self.deliver(&batch.changes, &batch.keys, &batch.offsets);
        let attempts = (job.tally)
            .calling(self.partition, WaitReason::Sink, kind, deliver)
            .await?;
        let mut sent: HashSet<Offset> = HashSet::new();
        let mut left: BTreeMap<Offset, Vec<Change>> = BTreeMap::new();
        let mut failed: HashSet<Bytes> = HashSet::new();
        let (mut retry, mut rejected) = (None, None);
        for (((change, key), offset), attempt) in (batch.changes.into_iter())
            .zip(batch.keys)
            .zip(batch.offsets)
            .zip(attempts)
        {
            sent.insert(offset);
            // After a key's first failure its later outputs count as not delivered
            // (`BatchOutcome`), whatever is reported for them.
            if !failed.contains(&key) {
                match attempt {
                    Attempt::Delivered => continue,
                    Attempt::Failed(error) if error.class == ErrorClass::Fatal => {
                        rejected.get_or_insert((offset, error));
                    }
                    Attempt::Failed(error) => {
                        retry.get_or_insert((offset, error));
                    }
                    Attempt::NotAttempted => {}
                }
                failed.insert(key);
            }
            left.entry(offset).or_default().push(change);
        }
        for item in &mut work.active {
            if sent.contains(&item.offset) {
                match left.remove(&item.offset) {
                    Some(outputs) => item.outputs = Some(outputs),
                    None => {
                        item.outputs = Some(Vec::new());
                        work.settled.insert(item.offset, Settled::Delivered);
                    }
                }
            }
        }
        work.active
            .retain(|item| item.outputs.as_ref().is_none_or(|o| !o.is_empty()));
        if let Some((offset, error)) = rejected {
            self.not_taken(offset, &error);
            work.reject(offset, self.sink_reason(error.status));
        }
        Ok(retry)
    }

    /// `at_most_once`: transform the chunk, commit past it, send it once.
    async fn replay_once(&mut self, job: &ReplayJob, work: &mut Work) -> Result<(), Interrupt> {
        self.replay_transform(job, work, false).await?;
        let mut batch = Batch::default();
        // A Python run cut short leaves a tail without outputs, for the next step.
        while let Some(item) = work.active.pop_front_if(|item| item.outputs.is_some()) {
            batch.push(&item, item.outputs.as_deref().unwrap_or_default());
        }
        if self.replay_stopping().is_some() {
            // Nothing of it is committed: the next run's.
            return Ok(());
        }
        let handover = (!batch.offsets.is_empty()).then(|| self.handover(job, work, &batch));
        // Until it is known to have landed: the batch is in no queue any more, so a step that
        // started over here would pass it by. Committing the same offset again is harmless.
        let mut errors = 0;
        while let Err(interrupt) = self.replay_commit(job, work).await {
            if errors == 0
                && matches!(interrupt, Interrupt::Stop(_))
                && let Some(handover) = handover
            {
                // Refused, and no earlier attempt may have landed.
                handover.done();
                return Err(interrupt);
            }
            self.replay_interrupted(&job.tally, interrupt, &mut errors)
                .await?;
            if self.shutdown.is_cancelled() {
                return Ok(());
            }
        }
        job.tally.goes_on(self.partition);
        let Some(&first) = batch.offsets.first() else {
            return Ok(());
        };
        let kind = Some(self.sink.kind().to_owned());
        let call = self.call_sink(&batch.changes, &batch.offsets);
        let outcome = (job.tally)
            .calling(self.partition, WaitReason::Sink, kind, call)
            .await?;
        if outcome.len() != batch.changes.len() {
            let error = self.wrong_length(first, outcome.len(), batch.changes.len());
            return Err(Interrupt::Stop(error));
        }
        let mut delivered = 0;
        // The changes that were not: how many, the first and the last.
        let mut lost: Option<(u64, Offset, Offset)> = None;
        let mut rejected = None;
        // After a key's first failure its later changes count as not delivered (`BatchOutcome`),
        // whatever is reported for them.
        let mut failed: HashSet<&Bytes> = HashSet::new();
        let mut at = 0;
        for offsets in batch.offsets.chunk_by(|a, b| a == b) {
            let results = &outcome[at..at + offsets.len()];
            let key = &batch.keys[at];
            at += offsets.len();
            let error = results.iter().find_map(|result| result.as_ref().err());
            if let Some(error) = error {
                failed.insert(key);
                rejected.get_or_insert((offsets[0], error));
            }
            if failed.contains(key) {
                let (changes, from, _) = lost.unwrap_or((0, offsets[0], offsets[0]));
                lost = Some((changes + 1, from, offsets[0]));
            } else {
                delivered += 1;
            }
        }
        // Committed before it was sent: counted now, not at the next commit.
        job.tally.lock().counters.delivered += delivered;
        if let Some(handover) = handover {
            match lost {
                None => handover.done(),
                Some((changes, from, last)) => {
                    handover.not_taken(changes, from, Offset(last.0 + 1));
                }
            }
        }
        let Some((offset, error)) = rejected else {
            return Ok(());
        };
        self.not_taken(offset, error);
        let reason = self.sink_reason(error.status);
        Err(Interrupt::Stop(WorkerError::ReplayRejected {
            partition: self.partition,
            offset: offset.0,
            reason,
        }))
    }

    fn handover(&self, job: &ReplayJob, work: &Work, batch: &Batch) -> Handover {
        job.handing_over.store(true, Ordering::Relaxed);
        Handover {
            open: Arc::clone(&job.handing_over),
            mark: Arc::clone(&job.mark),
            tally: Arc::clone(&job.tally),
            pipeline: self.config.pipeline.clone(),
            batch: Some(Undelivered {
                partition: self.partition,
                from: work.cursor,
                to: work.settled_to(),
                changes: batch.offsets.chunk_by(|a, b| a == b).count() as u64,
            }),
        }
    }

    /// The sink's own message goes to the log only, as live delivery's does: it may quote what it
    /// was sent.
    fn not_taken(&self, offset: Offset, error: &SinkError) {
        tracing::warn!(
            partition = self.partition,
            offset = offset.0,
            class = ?error.class,
            %error,
            "a replayed change was not delivered"
        );
    }

    fn sink_reason(&self, status: Option<u16>) -> String {
        let kind = self.sink.kind();
        let status = status.map_or_else(String::new, |status| format!(" (status {status})"));
        format!("the {kind} sink did not take the change{status}; walle's log has its error")
    }
}

/// An `at_most_once` batch from the start of its commit until its sink call has answered. While it
/// is open, a shutdown or a revoke waits for it. It ends in one of three ways: everything was
/// taken, or nothing was committed ([`done`](Self::done)); the sink did not take some of it
/// ([`not_taken`](Self::not_taken)); or it is dropped before that, by whatever ended the loop there
/// (a cancel, a lost lease, the run's own future dropped). The last two lose changes, since no
/// later run delivers them, and [`lose`](Self::lose) is the one place that says so: in the log, and
/// to whoever counts.
struct Handover {
    open: Arc<AtomicBool>,
    mark: Arc<ReplayMark>,
    tally: Arc<Tally>,
    pipeline: String,
    /// The whole batch, until it is known what became of it.
    batch: Option<Undelivered>,
}

impl Handover {
    fn done(mut self) {
        self.batch = None;
    }

    /// The sink answered, and did not take `changes` of the batch, all in `[from, to)`.
    fn not_taken(mut self, changes: u64, from: Offset, to: Offset) {
        if let Some(batch) = self.batch.take() {
            let lost = Undelivered {
                from,
                to,
                changes,
                ..batch
            };
            self.lose(
                lost,
                "at_most_once replay: the sink did not take changes in [from, to) that were \
                 committed already",
            );
        }
    }

    fn lose(&self, lost: Undelivered, why: &'static str) {
        tracing::warn!(
            replay = %self.mark.id,
            pipeline = self.pipeline,
            partition = lost.partition,
            from = lost.from.0,
            to = lost.to.0,
            changes = lost.changes,
            "{why}"
        );
        let report = LossReport {
            resent: Vec::new(),
            lost: vec![lost],
        };
        report.apply(&mut self.tally.lock().undelivered);
        (self.tally.on_loss)(report);
    }
}

impl Drop for Handover {
    fn drop(&mut self) {
        self.open.store(false, Ordering::Relaxed);
        if let Some(batch) = self.batch.take() {
            self.lose(
                batch,
                "at_most_once replay stopped with a batch that was, or may have been, committed: \
                 its changes in [from, to) may not have been delivered",
            );
        }
    }
}

/// Resolves when `guard` is lost; never without a guard.
async fn lost(guard: Option<&LeaseGuard>) {
    match guard {
        Some(guard) => guard.lost().await,
        None => std::future::pending().await,
    }
}

/// Resolves when `guard` is revoked; never without a guard.
async fn revoked(guard: Option<&LeaseGuard>) {
    match guard {
        Some(guard) => guard.revoked().await,
        None => std::future::pending().await,
    }
}

/// A sink call's changes, each with its group key and log offset.
#[derive(Default)]
struct Batch {
    changes: Vec<Change>,
    keys: Vec<Bytes>,
    offsets: Vec<Offset>,
}

impl Batch {
    fn push(&mut self, item: &Item, outputs: &[Change]) {
        self.changes.extend_from_slice(outputs);
        self.keys
            .extend(std::iter::repeat_n(&item.key, outputs.len()).cloned());
        self.offsets
            .extend(std::iter::repeat_n(item.offset, outputs.len()));
    }
}

/// What is told of `error`: the sink's `kind`, and its class and status. Its message may quote
/// values.
fn error_detail(kind: Option<&str>, error: &SinkError) -> String {
    let class = match error.class {
        ErrorClass::Retryable => "retryable",
        ErrorClass::Fatal => "fatal",
    };
    let status = error.status.map(|status| format!("status {status}"));
    let about = kind.into_iter().chain([class]).chain(status.as_deref());
    about.collect::<Vec<_>>().join(", ")
}

/// Names the stage only: the message may quote values.
fn transform_reason(error: &TransformError) -> String {
    format!(
        "its transform failed (stage {}, on_transform_error: dead); walle's log has the error",
        error.stage.as_str()
    )
}
