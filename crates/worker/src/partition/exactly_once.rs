//! The `exactly_once` partition loop. The sink decides, walle follows.
//!
//! Vocabulary: *K* is the next log offset the sink has committed for this partition, *S* its
//! transaction sequence (one more per committed transaction), *W* walle's committed offset.
//!
//! - **Start.** Open a session (fencing older ones), read *W* (a group with no committed offset
//!   joins at the log start, which is then *W*: [`LogStore::join`](walle_core::log::LogStore)),
//!   read the log's identity for the group ([`LogStore::identity`](walle_core::log::LogStore)),
//!   and reconcile (decision L6), in this order: a *K* stamped with another log's identity
//!   stops with [`WorkerError::SinkLogMismatch`] (a new, moved or replaced system DB);
//!   `K < W` stops with [`WorkerError::SinkDiverged`], a joined *W* included; `K > W` past the
//!   log's end stops with [`WorkerError::SinkAheadOfLog`] (the sink's position belongs to
//!   another log: a new or restored system DB); a *K* with no identity stops with
//!   [`WorkerError::SinkPositionUnidentified`] unless the log accepts legacy positions for the
//!   group (decision L3). Otherwise `K == W` starts at *K*, `K > W` (a crash after the sink's
//!   commit, before walle's) starts at *K*, and no *K* starts at *W* with `S = 0` (and a
//!   warning unless the group just joined). Each refusal comes before anything is delivered and
//!   before walle's committed offset moves (the join above, at the log start, skips nothing);
//!   unless it refuses, the start always commits `W :=` the start offset (equal is allowed): that
//!   records this worker's lease epoch in the log, so the lease check of a worker this open fenced
//!   at the sink fails from then on. The identity is checked only here: a reopen during the run
//!   compares positions only.
//! - **Each tick:** catch *W* up if a commit of it failed, expire, the retry path, then the log
//!   path. Every advance of *K* is a sink transaction carrying the batch and
//!   `SinkCommit { next: end, seq: S + 1, epoch, log }` (`epoch` is this worker's lease epoch,
//!   `log` the log's identity, stamped on every commit the worker builds), so `W <= K` always
//!   holds. Every park is preceded by a lease check (a no-op commit of *K*).
//! - **Skip** (`discard: old`, D9). A log read at *K* that is `Truncated` below the group's floor
//!   `f` records `skipped [K, f)`, then writes an empty transaction with
//!   `SinkCommit { next: f, seq: S + 1, epoch, log }` and, once it commits, *W* := `f`:
//!   *K* = *W* and nothing of the range reaches the sink. Parked entries are untouched. A
//!   truncation no floor explains stops with [`WorkerError::LogTruncated`].
//! - The worker keeps *K* and *S* in memory: `from` is always the open session's *K*. A transient
//!   error never re-reads *W* (it may be behind), and a failed commit of *W* only marks it
//!   behind, to be retried at the next tick.
//! - Nothing of the `at_least_once` `Held` mechanism is used: a tick that cannot park for lack of
//!   room writes nothing and is redone from *K*. Parking is idempotent on the log offset, so a
//!   redo (or a crash between parking and the transaction) parks nothing twice.
//! - **Parked redelivery** (the retry path) takes the due runs, each cut at its first entry at or
//!   after *K* (an entry parked by a log batch is eligible only once the transaction moving *K*
//!   past it commits). A durable pending record `(S + 1, epoch, ids)` is written first; the
//!   transaction carries the entries with `SinkCommit { next: K, seq: S + 1, epoch, log }`, so *S*
//!   moves and *K* does not. The record is settled by comparing *S* and the epoch that wrote it:
//!   the same *S* by the same writer finishes it (the entries are deleted); otherwise it is
//!   abandoned (they stay parked), except that a record of the sink's own writer behind *S* is a
//!   divergence. Settling runs at every open and, while a record may be unsettled (a store error
//!   left it), before any other transaction of the partition.
//! - **Fenced workers.** A worker fenced at the sink (a newer one opened) may still reach the
//!   parking store until its lease check fails. Its redelivery record carries its own epoch, so
//!   it is never finished as the newer worker's: a fenced transaction never commits, so such a
//!   record is abandoned (at settle, or when the newer worker finds it in its way), and a fenced
//!   worker abandons its own record before it stops.
//! - **Transform** (filter, route, columns; table/op selection already ran in `wanted`). The sink
//!   gets the transformed change; the parked store always holds the change as read. *Log path:*
//!   one verdict pass in log order ([`PartitionWorker::prepare`]) decides every change before
//!   anything is written. A blocked key's change and a `Failed` change under `dead` (parked
//!   `Dead` as read, `attempts: 0`, `last_error` `"<stage>: <message>"`; under `exhausted:
//!   block` it blocks its key, so the key's later changes in the batch park behind it) go into
//!   the one park that precedes the transaction, after the room and lease checks. A `Failed`
//!   change under `skip` is tombstoned `transform_skipped` after that park and before the
//!   transaction (a redo can write the tombstone twice, never lose it). A filtered change is
//!   counted and simply absent. The transaction carries only the changes to deliver; when none
//!   remain it is the offset-only transaction, so *K* still moves past filtered, parked and
//!   skipped changes. Transform errors are counted once the park has room, so a stalled tick
//!   (redone from *K*) does not count them again. *Retry path* (R4): after the runs are cut at
//!   *K* and resolved, the transform re-runs on the entries as parked. Before the pending record
//!   is written, filtered entries are removed (counted), `skip` failures removed with a
//!   `transform_skipped` tombstone in the same store call, and `dead` failures marked dead with
//!   one more attempt, which stops their run (the rest of it is untouched this tick). The
//!   record and the transaction cover only the entries left to deliver; with none left, neither
//!   is written. The pending-redelivery protocol itself is unchanged. Under the identity
//!   transform neither path calls the runner or clones anything extra.
//! - **Fan-out** (T6). A change's outputs fill consecutive slots of the transaction, each with
//!   the change's offset, and are one unit: the sink rejecting any of them parks the change dead
//!   once, as read, and drops all its outputs from the rewrite. A transaction holds at most
//!   `max_batch` outputs (R10): the log path takes changes in order while their outputs fit, and
//!   *K* moves past those only; the retry path leaves the first entry that does not fit, and
//!   everything after it, due for the next tick. A change with more than `max_batch` outputs
//!   fails (stage `compute`), handled per `on_transform_error`.
//! - **Leased partitions** (D5). The start claims the partition ([`LogStore::claim`]) before
//!   the session open, so a stale owner's log commits and owner-fenced parking writes (redelivery
//!   records included) are refused in the system DB before this owner opens the sink; *W* is the
//!   claimed offset (joined when the group had none). Every `open` (the start's, its retries,
//!   `resolve_unknown`'s reopen) and every `write` checks the guard and is raced against its
//!   loss. Losing that race, or finding the guard invalid before a write or a reopen, stops the
//!   partition at once as lost: it never reopens or resolves an `Unknown` outcome, and it leaves
//!   its pending redelivery record, if any, for the new owner's open to settle (a transaction of
//!   this epoch that the new owner's open fenced never commits; one that committed is matched by
//!   seq and epoch). The lease epoch here is the partition's lease epoch, in every `SinkCommit`
//!   and redelivery record.
//! - **Replays.** A replay has a loop of its own (`partition::replay`) and shares the steps: the
//!   session open, the start position and its checks, one write with its unknown outcomes
//!   resolved ([`PartitionWorker::eos_send`]). Its *K* and *S* live in its own sink scope and its
//!   *W* in its own group.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Instant;

use tracing::Instrument as _;
use walle_core::Change;
use walle_core::log::{LogError, LogId, LogIdentity, Offset};
use walle_core::parking::{
    Blocking, ErrorInfo, NewParked, ParkError, Parked, ParkedId, ParkedStatus,
};
use walle_core::replay::WaitReason;
use walle_core::sink::{
    ErrorClass, SinkCommit, SinkError, SinkSession, TransactionalSink, TxnOutcome,
};

use walle_transform::OnTransformError;

use super::Tally;
use super::{
    FilteredCount, Interrupt, PartitionWorker, Plan, REASON_TRANSFORM_SKIPPED, Retried, Step,
    Wanted, fence_of, race_lost, raw_offsets,
};
use crate::recorder::Outcome;
use crate::{SinkHandle, WorkerError};

/// The open session of a partition and what the sink has committed through it.
pub(super) struct Eos {
    /// Never locked: only reached through `get_mut`. The mutex makes the worker `Sync` (a
    /// session is only `Send`), so its futures stay `Send` while they borrow it.
    session: Mutex<Box<dyn SinkSession>>,
    /// *K* and *S*: `{ next: 0, seq: 0 }` when the sink reported nothing.
    committed: SinkCommit,
    /// The log's identity, read at start: stamped on every `SinkCommit` this worker builds.
    log: LogId,
    /// walle's committed offset is behind `committed.next` (its commit failed): retried at the
    /// start of the next tick.
    walle_behind: bool,
    /// A pending redelivery record may exist that this worker has not settled (set before
    /// `begin_redelivery`, cleared once the record is finished or abandoned). While set, the
    /// record is settled before any other transaction: a later one would move *S* to the
    /// record's sequence and make an uncommitted redelivery look committed.
    pending: bool,
    /// The session's last write ended `Unknown` and no reopen has replaced it yet (shutdown fired
    /// during the reopen). Nothing more is written on that session: the next transaction would
    /// reuse the unresolved one's sequence.
    unresolved: bool,
}

/// Where a pending redelivery is settled.
#[derive(Clone, Copy)]
enum Settling {
    /// At open: the record was left by an earlier run. `sink_absent`: the sink reported no
    /// committed state, so *S* cannot tell whether the record's transaction committed.
    Open { sink_absent: bool },
    /// During the run: this worker's own record, whose outcome its in-memory *S* reflects.
    Run,
}

/// A parked entry being redelivered, with its outputs (one, or more when the transform fans it
/// out), resolved and transformed for the sink.
type Redelivery = (Parked, Vec<Change>);

/// How a write of log changes ended ([`PartitionWorker::eos_send`]).
pub(super) enum Sent {
    Committed,
    /// Nothing of it is stored; the same write may be tried again.
    NotCommitted,
    /// Nothing of it is stored; these changes (by index among the write's changes, a change's
    /// outputs being one) never will be.
    Rejected(HashMap<usize, SinkError>),
    /// Shutdown or a revoke came before an unknown outcome was resolved: nothing more may be
    /// written.
    Stopped,
}

/// An opened session and the sink's committed state for the partition.
type Opened = (Box<dyn SinkSession>, Option<SinkCommit>);

impl PartitionWorker {
    fn txn_sink(&self) -> Arc<dyn TransactionalSink> {
        match &self.sink {
            SinkHandle::Transactional(sink) => Arc::clone(sink),
            SinkHandle::Plain(_) => {
                unreachable!("exactly_once runs only with a transactional sink")
            }
        }
    }

    /// This partition's lease epoch: recorded with every sink commit and redelivery record.
    fn lease_epoch(&self) -> u64 {
        self.lease.lease.epoch
    }

    fn eos(&mut self) -> &mut Eos {
        self.eos
            .as_mut()
            .expect("the exactly_once session is opened before the first tick")
    }

    /// The commit of the transaction after *K*/*S*, moving *K* to `next`.
    pub(super) fn eos_next(&mut self, next: Offset) -> SinkCommit {
        let epoch = self.lease_epoch();
        let eos = self.eos();
        SinkCommit {
            next,
            seq: eos.committed.seq + 1,
            epoch,
            log: Some(eos.log),
        }
    }

    /// *K*, once a session is open (`exactly_once` only).
    pub(super) fn eos_stored(&self) -> Option<Offset> {
        self.eos.as_ref().map(|eos| eos.committed.next)
    }

    /// The transaction of `commit` committed: move *K* and *S* there.
    pub(super) fn eos_moved(&mut self, commit: SinkCommit) {
        self.eos().committed = commit;
    }

    /// Open the session of a replay whose partition is claimed at *W* = `w`, and decide where it
    /// goes on ([`Self::start_position`]). Returns *K*, with *W* not moved yet, or `None` if
    /// shutdown or a revoke came first. A replay parks nothing, so there is no redelivery to
    /// settle.
    ///
    /// Without a *K* it goes on at *W*. Unless this is the `first` run of the replay, that is
    /// logged: *W* at the start of the range does not mean that nothing was stored, since a run can
    /// die between the sink's commit and *W*.
    pub(super) async fn eos_open_replay(
        &mut self,
        tally: &Tally,
        w: Offset,
        first: bool,
    ) -> Result<Option<Offset>, WorkerError> {
        let (partition, kind) = (self.partition, Some(self.sink.kind().to_owned()));
        let opening = self.open_session();
        let opened = tally.calling(partition, WaitReason::Sink, kind, opening);
        let Some((session, sink)) = opened.await? else {
            return Ok(None);
        };
        // From here on it waits for the log, not for the sink.
        tally.goes_on(partition);
        let reading = self.read_identity();
        let read = tally.calling(partition, WaitReason::Log, None, reading);
        let Some(identity) = read.await? else {
            return Ok(None);
        };
        if sink.is_none() && !first {
            tracing::warn!(
                pipeline = %self.config.pipeline,
                partition = self.partition,
                offset = w.0,
                "the sink has no committed offsets of this replay, which ran before; going on at \
                 walle's offset. Either no earlier run got to this partition, or the sink lost the \
                 position (expired or deleted offsets), and then at most one transaction is stored \
                 twice"
            );
        }
        let deciding = self.start_position(sink, w, true, identity);
        let decided = tally.calling(partition, WaitReason::Log, None, deciding);
        let Some(committed) = decided.await? else {
            return Ok(None);
        };
        self.eos = Some(Eos {
            session: Mutex::new(session),
            committed,
            log: identity.id,
            walle_behind: false,
            pending: false,
            unresolved: false,
        });
        Ok(Some(committed.next))
    }

    /// Open the session, read *W*, reconcile, and settle a pending redelivery. Returns where the
    /// log path starts (*K*), or `None` if shutdown fired first.
    pub(super) async fn eos_start(&mut self) -> Result<Option<Offset>, WorkerError> {
        // Leased: claim before the sink open (D5). *W* is the claimed offset; `joined` when the
        // group had none before the claim.
        let claimed = if self.lease.guard.is_some() {
            let Some(before) = self.read_committed().await? else {
                return Ok(None);
            };
            let Some(start) = self.load_committed().await? else {
                return Ok(None);
            };
            Some((start, before.is_none()))
        } else {
            None
        };
        let Some((session, sink)) = self.open_session().await? else {
            return Ok(None);
        };
        // *W*: walle's committed offset, or, for a group with none, the log start it joins at.
        // Static, the group joins even when it has an offset: the join returns that offset
        // unchanged and records this view's namespace on a row written before namespaces
        // (decision N9), which a commit would otherwise be the first to do.
        let (walle, joined) = match claimed {
            Some(claimed) => claimed,
            None => {
                let Some(before) = self.read_committed().await? else {
                    return Ok(None);
                };
                let Some(start) = self.load_committed().await? else {
                    return Ok(None);
                };
                (start, before.is_none())
            }
        };
        let Some(identity) = self.read_identity().await? else {
            return Ok(None);
        };
        let sink_absent = sink.is_none();
        let Some((committed, walle_behind)) = self.reconcile(sink, walle, joined, identity).await?
        else {
            return Ok(None);
        };
        self.eos = Some(Eos {
            session: Mutex::new(session),
            committed,
            log: identity.id,
            walle_behind,
            pending: true,
            unresolved: false,
        });
        let mut attempt = 0;
        loop {
            self.guard_ok()?;
            match self.settle_redelivery(Settling::Open { sink_absent }).await {
                Ok(()) => return Ok(Some(committed.next)),
                Err(Interrupt::Stop(e)) => return Err(e),
                Err(Interrupt::Halted) => unreachable!("only the Python step halts"),
                Err(Interrupt::Transient(error) | Interrupt::Retry(error)) => {
                    tracing::warn!(
                        partition = self.partition,
                        %error,
                        "settling a pending redelivery failed, retrying"
                    );
                }
            }
            attempt += 1;
            let delay = self.infra_delay(attempt);
            self.sleep_between_ticks(delay).await;
            if self.start_interrupted() {
                return Ok(None);
            }
        }
    }

    /// `sink.open`, retrying retryable errors with the infrastructure backoff until shutdown
    /// (`None`). A fatal error stops the run. Leased: every attempt checks the guard and is raced
    /// against its loss (`LeaseLost`).
    async fn open_session(&mut self) -> Result<Option<Opened>, WorkerError> {
        let sink = self.txn_sink();
        let mut attempt = 0;
        loop {
            self.guard_ok()?;
            if self.start_interrupted() {
                return Ok(None);
            }
            let opened = tokio::select! {
                () = self.shutdown.cancelled() => return Ok(None),
                opened = self.race_guard(sink.open(self.partition)) => {
                    opened.ok_or_else(|| self.lease_lost())?
                }
            };
            let error = match opened {
                Ok(opened) => return Ok(Some(opened)),
                Err(e) if e.class == ErrorClass::Retryable => e,
                Err(e) => {
                    return Err(WorkerError::SinkOpen {
                        partition: self.partition,
                        message: e.message,
                    });
                }
            };
            tracing::warn!(partition = self.partition, %error, "opening the sink failed, retrying");
            attempt += 1;
            self.sink_not_opened(attempt, &error);
            let delay = self.infra_delay(attempt);
            self.sleep_between_ticks(delay).await;
        }
    }

    /// Decide where to start ([`Self::start_position`]), then commit the start as walle's offset
    /// (recording this worker's lease epoch; `ConsumerFenced` stops: a newer worker owns the
    /// partition). Returns *K*/*S* and whether walle's offset is still behind *K* (that commit
    /// failed transiently; retried before anything else at the next tick). `None` if shutdown
    /// fired first.
    async fn reconcile(
        &mut self,
        sink: Option<SinkCommit>,
        w: Offset,
        joined: bool,
        identity: LogIdentity,
    ) -> Result<Option<(SinkCommit, bool)>, WorkerError> {
        let Some(start) = self.start_position(sink, w, joined, identity).await? else {
            return Ok(None);
        };
        Ok(Some((start, self.commit_walle(start.next).await?)))
    }

    /// Where to start (*K*/*S*) from the sink's committed state, walle's offset *W* and the log's
    /// `identity`. Without a *K* that is *W*, which is logged unless `joined`: the group had no
    /// offset and just joined at the log start, so the sink cannot have a position yet. A replay
    /// always passes `true`, because it says itself what a missing *K* means for it
    /// ([`Self::eos_open_replay`]). It moves nothing. The checks run in this order (decision L6),
    /// each before anything is delivered and before walle's committed offset moves (a joined *W*,
    /// the log start, was committed by the join, which skips nothing):
    /// 1. *K* carries another log's identity: [`WorkerError::SinkLogMismatch`];
    /// 2. `K < W`: [`WorkerError::SinkDiverged`];
    /// 3. `K > W` past the log's end: [`WorkerError::SinkAheadOfLog`];
    /// 4. *K* carries no identity and the log does not accept legacy positions for the group:
    ///    [`WorkerError::SinkPositionUnidentified`].
    ///
    /// `None` if shutdown fired while reading the end.
    async fn start_position(
        &mut self,
        sink: Option<SinkCommit>,
        w: Offset,
        joined: bool,
        identity: LogIdentity,
    ) -> Result<Option<SinkCommit>, WorkerError> {
        let Some(k) = sink else {
            let next = w;
            if !joined {
                tracing::warn!(
                    pipeline = %self.config.pipeline,
                    "sink has no committed offsets for partition {}; starting at walle's offset \
                     {} (offsets expired, a new offsets topic, or a pipeline switched to \
                     exactly_once)",
                    self.partition,
                    next.0
                );
            }
            let start = SinkCommit {
                next,
                seq: 0,
                epoch: 0,
                log: Some(identity.id),
            };
            return Ok(Some(start));
        };
        // A K stamped by another log explains a divergence or a K past the end: reported first.
        if let Some(sink_log) = k.log
            && sink_log != identity.id
        {
            return Err(WorkerError::SinkLogMismatch {
                pipeline: self.config.pipeline.clone(),
                partition: self.partition,
                sink: k.next.0,
                sink_log,
                walle_log: identity.id,
            });
        }
        // A K below a joined W (the log start) is a divergence too: the sink is behind what the
        // log still holds for this pipeline.
        if k.next < w {
            return Err(WorkerError::SinkDiverged {
                partition: self.partition,
                detail: format!(
                    "the sink has offset {}, walle has committed {}: walle is ahead of the sink \
                     (a reset consumer group, another cluster, or deleted offsets); resolve it \
                     before restarting",
                    k.next.0, w.0
                ),
            });
        }
        if k.next > w {
            // Catching up is only right when the sink's K is an offset of this log. A K past the
            // log's end was stored against another log (a new or restored system DB): refuse
            // before committing anything, on either backend.
            let Some(end) = self.read_end().await? else {
                return Ok(None);
            };
            if k.next > end {
                return Err(WorkerError::SinkAheadOfLog {
                    pipeline: self.config.pipeline.clone(),
                    partition: self.partition,
                    sink: k.next.0,
                    walle: w.0,
                    end: end.0,
                });
            }
        }
        // An unidentified K was written by an older binary. It is this log's only if the log
        // held the group when it gained its identity (decision L3).
        if k.log.is_none() && !identity.accepts_legacy {
            return Err(WorkerError::SinkPositionUnidentified {
                pipeline: self.config.pipeline.clone(),
                partition: self.partition,
                sink: k.next.0,
                walle_log: identity.id,
            });
        }
        if k.next > w {
            tracing::info!(
                partition = self.partition,
                sink = k.next.0,
                walle = w.0,
                "walle's committed offset is behind the sink's, catching up"
            );
        }
        Ok(Some(k))
    }

    /// The log's identity for this pipeline's group, retrying backend errors with backoff.
    /// `None` if shutdown fired first.
    async fn read_identity(&mut self) -> Result<Option<LogIdentity>, WorkerError> {
        let mut attempt = 0;
        loop {
            if self.start_interrupted() {
                return Ok(None);
            }
            self.guard_ok()?;
            match self.log.identity(&self.config.group).await {
                Ok(identity) => return Ok(Some(identity)),
                Err(LogError::Backend(error)) => {
                    tracing::warn!(partition = self.partition, %error, "reading the log identity failed, retrying");
                    attempt += 1;
                    self.log_not_read(attempt);
                    let delay = self.infra_delay(attempt);
                    self.sleep_between_ticks(delay).await;
                }
                Err(e) => return Err(e.into()),
            }
        }
    }

    /// The partition's log end, retrying backend errors with backoff. `None` if shutdown fired
    /// first.
    async fn read_end(&mut self) -> Result<Option<Offset>, WorkerError> {
        let mut attempt = 0;
        loop {
            if self.start_interrupted() {
                return Ok(None);
            }
            self.guard_ok()?;
            match self.log.end(self.partition).await {
                Ok(end) => return Ok(Some(end)),
                Err(LogError::Backend(error)) => {
                    tracing::warn!(partition = self.partition, %error, "reading the log end failed, retrying");
                    attempt += 1;
                    self.log_not_read(attempt);
                    let delay = self.infra_delay(attempt);
                    self.sleep_between_ticks(delay).await;
                }
                Err(e) => return Err(e.into()),
            }
        }
    }

    /// Commit `next` as walle's offset. A transient error is logged and returns `true` (walle is
    /// behind, retried next tick); an error retrying cannot fix stops the run.
    async fn commit_walle(&self, next: Offset) -> Result<bool, WorkerError> {
        let committed = self
            .log
            .commit(&self.config.group, self.lease()?, self.partition, next)
            .await;
        match committed.map_err(Interrupt::from) {
            Ok(()) => Ok(false),
            Err(Interrupt::Transient(error) | Interrupt::Retry(error)) => {
                tracing::warn!(
                    partition = self.partition,
                    next = next.0,
                    %error,
                    "committing walle's offset failed; retried at the next tick"
                );
                Ok(true)
            }
            Err(Interrupt::Halted) => unreachable!("only the Python step halts"),
            Err(Interrupt::Stop(e)) => Err(e),
        }
    }

    /// Settle the partition's pending redelivery record, if any, by *S* and the epoch that wrote
    /// it. The sink reports `seq` with the epoch of the worker whose transaction took it (`0`:
    /// unknown, an older commit format, which matches any record):
    /// - `S == seq` by the record's writer: its transaction committed (finish: delete the record
    ///   and its entries);
    /// - `S == seq` by another writer: another worker's transaction took `seq`, so the record's
    ///   never committed (a fenced worker's) → abandon;
    /// - `S < seq`: it did not commit (abandon: delete the record, the entries stay parked);
    /// - `S > seq`: a record of another writer was left by a fenced worker → abandon; of the
    ///   sink's own writer it is a divergence.
    async fn settle_redelivery(&mut self, settling: Settling) -> Result<(), Interrupt> {
        let pending = self
            .parking
            .pending_redelivery(&self.config.pipeline, self.partition)
            .await?;
        let Some(row) = pending else {
            self.eos().pending = false;
            return Ok(());
        };
        let SinkCommit {
            seq: s,
            epoch: writer,
            ..
        } = self.eos().committed;
        let finish = match s.cmp(&row.seq) {
            std::cmp::Ordering::Equal if writer == row.epoch || writer == 0 => true,
            std::cmp::Ordering::Equal => {
                tracing::warn!(
                    partition = self.partition,
                    seq = row.seq,
                    epoch = row.epoch,
                    sink_epoch = writer,
                    "a pending parked redelivery of a fenced worker never committed (another \
                     worker's transaction took its seq); abandoning it, its changes stay parked"
                );
                false
            }
            std::cmp::Ordering::Less => {
                if let Settling::Open { sink_absent: true } = settling {
                    tracing::warn!(
                        pipeline = %self.config.pipeline,
                        partition = self.partition,
                        "cannot tell whether parked redelivery seq {} committed; its changes \
                         will be sent again",
                        row.seq
                    );
                }
                false
            }
            std::cmp::Ordering::Greater if writer != row.epoch => {
                tracing::warn!(
                    partition = self.partition,
                    seq = row.seq,
                    epoch = row.epoch,
                    sink_seq = s,
                    sink_epoch = writer,
                    "a pending parked redelivery of a fenced worker is behind the sink; \
                     abandoning it, its changes stay parked"
                );
                false
            }
            std::cmp::Ordering::Greater => {
                return Err(Interrupt::Stop(WorkerError::SinkDiverged {
                    partition: self.partition,
                    detail: format!(
                        "a parked redelivery with seq {} is pending but the sink is at seq {s}",
                        row.seq
                    ),
                }));
            }
        };
        if finish {
            let deleted = self
                .parking
                .finish_redelivery(
                    &self.config.pipeline,
                    self.partition,
                    row.seq,
                    row.epoch,
                    Some(&self.fence()?),
                )
                .await?;
            if let Settling::Open { .. } = settling {
                // Delivered by the earlier run, which could not record it.
                for _ in &row.ids {
                    self.recorder.retry(Outcome::Ok);
                }
                tracing::info!(
                    partition = self.partition,
                    seq = row.seq,
                    deleted,
                    "a pending parked redelivery committed before the restart; finished it"
                );
            }
        } else {
            self.parking
                .abandon_redelivery(
                    &self.config.pipeline,
                    self.partition,
                    row.seq,
                    row.epoch,
                    Some(&self.fence()?),
                )
                .await?;
        }
        self.eos().pending = false;
        Ok(())
    }

    /// Record the redelivery transaction `seq` of `ids` as pending. A record already in the way
    /// is a fenced worker's if its epoch is below this worker's (that worker's lease check fails
    /// from this worker's open on, and its transaction cannot commit): it is abandoned and the
    /// begin tried once more. A record of this worker's own epoch, or of a higher one (a newer
    /// worker owns the partition), stops the run.
    async fn begin_redelivery(&mut self, seq: u64, ids: &[ParkedId]) -> Result<(), Interrupt> {
        let epoch = self.lease_epoch();
        let mut cleared = false;
        loop {
            let begun = self
                .parking
                .begin_redelivery(
                    &self.config.pipeline,
                    self.partition,
                    seq,
                    epoch,
                    ids,
                    Some(&self.fence()?),
                )
                .await;
            let error = match begun {
                Ok(()) => return Ok(()),
                Err(e @ ParkError::RedeliveryPending { .. }) if !cleared => e,
                Err(e) => return Err(e.into()),
            };
            cleared = true;
            let pending = self
                .parking
                .pending_redelivery(&self.config.pipeline, self.partition)
                .await?;
            match pending {
                // Settled meanwhile: try again.
                None => {}
                Some(row) if row.epoch < epoch => {
                    tracing::warn!(
                        partition = self.partition,
                        seq = row.seq,
                        epoch = row.epoch,
                        "abandoning a pending parked redelivery left by a fenced worker"
                    );
                    self.parking
                        .abandon_redelivery(
                            &self.config.pipeline,
                            self.partition,
                            row.seq,
                            row.epoch,
                            Some(&self.fence()?),
                        )
                        .await?;
                }
                Some(row) => {
                    if row.epoch > epoch {
                        tracing::warn!(
                            partition = self.partition,
                            seq = row.seq,
                            epoch = row.epoch,
                            "a worker with a newer lease epoch has a pending parked redelivery; \
                             stopping"
                        );
                    }
                    return Err(error.into());
                }
            }
        }
    }

    /// The lease check: a no-op commit of *K* with this worker's lease, so a worker another one
    /// took over from stops (`ConsumerFenced`) before it writes to the parking store. It also
    /// catches walle's offset up if it was behind.
    async fn eos_lease_check(&mut self) -> Result<(), Interrupt> {
        let k = self.eos().committed.next;
        self.log
            .commit(&self.config.group, self.lease()?, self.partition, k)
            .await?;
        self.eos().walle_behind = false;
        Ok(())
    }

    /// The retry path under exactly_once: redeliver the due runs below *K* in one transaction
    /// that moves *S* only, after the transform has settled the entries it keeps from the sink
    /// ([`Self::eos_transform_retry`]). Returns whether anything was redelivered or settled (or
    /// is to be retried at the next tick). A retryable sink error is `Transient`: the partition
    /// backs off as a whole and no attempt is charged.
    async fn eos_retry_path(&mut self) -> Result<bool, Interrupt> {
        let now = (self.clock)();
        if self.next_due.is_some_and(|t| t <= now) {
            self.next_due = None;
        }
        let k = self.eos().committed.next;
        let runs = self
            .parking
            .due(
                &self.config.pipeline,
                self.partition,
                now,
                self.blocking,
                self.config.max_batch,
                self.config.max_batch,
                self.config.max_batch,
            )
            .await?;
        // Entries at or after K were parked by a log batch whose transaction has not committed:
        // redelivering them now could duplicate them when that batch is redone.
        let runs: Vec<Vec<Parked>> = runs
            .into_iter()
            .map(|run| run.into_iter().take_while(|e| e.log_offset < k).collect())
            .filter(|run: &Vec<Parked>| !run.is_empty())
            .collect();
        if runs.is_empty() {
            return Ok(false);
        }
        // The lease check: on an idle log nothing else would notice another worker took over.
        self.eos_lease_check().await?;
        let mut changes: Vec<Change> = runs.iter().flatten().map(|e| e.change.clone()).collect();
        self.schemas.resolve(&mut changes).await?;
        let (mut runs, progressed) = if self.transforms_nothing() {
            let mut resolved = changes.into_iter();
            let runs = runs
                .into_iter()
                .map(|run| {
                    run.into_iter()
                        .map(|e| (e, vec![resolved.next().expect("one change per entry")]))
                        .collect()
                })
                .collect();
            (runs, false)
        } else {
            self.eos_transform_retry(runs, changes).await?
        };
        if runs.is_empty() {
            return Ok(progressed);
        }

        let max_rejections = runs.iter().map(Vec::len).sum::<usize>() + 1;
        let mut rejections = 0;
        loop {
            let first_offset = runs[0][0].0.log_offset;
            let ids: Vec<ParkedId> = runs.iter().flatten().map(|(e, _)| e.id).collect();
            let entries = ids.len();
            // Each entry's outputs in its slot, with the entry's log offset.
            let changes: Vec<Change> = runs
                .iter()
                .flatten()
                .flat_map(|(_, outputs)| outputs.iter().cloned())
                .collect();
            let offsets: Vec<Offset> = runs
                .iter()
                .flatten()
                .flat_map(|(e, outputs)| std::iter::repeat_n(e.log_offset, outputs.len()))
                .collect();
            let commit = self.eos_next(k);
            // Before the call: a store error may still have written the record.
            self.eos().pending = true;
            self.begin_redelivery(commit.seq, &ids).await?;
            let started = Instant::now();
            let outcome = self.write_txn(&changes, &offsets, commit).await?;
            self.recorder.phase("deliver", started.elapsed());
            match outcome {
                TxnOutcome::Committed => {
                    self.recorder.transaction("retry", "committed");
                    self.redelivered(&changes, entries, commit).await?;
                    return Ok(true);
                }
                TxnOutcome::Retry(error) => {
                    self.recorder.transaction("retry", "retry");
                    self.retry_failed(&changes, entries, &error);
                    self.abandon(commit.seq).await?;
                    return Err(Interrupt::Transient(format!(
                        "sink transaction of a parked redelivery: {error}"
                    )));
                }
                TxnOutcome::Rejected(rejected) => {
                    self.recorder.transaction("retry", "rejected");
                    self.abandon(commit.seq).await?;
                    rejections += 1;
                    let rejected = self.rejected_indexes(rejected, changes.len(), first_offset)?;
                    let input_of =
                        inputs_of(runs.iter().flatten().map(|(_, outputs)| outputs.len()));
                    let rejected = rejected_inputs(&input_of, rejected);
                    self.record(&changes, |i| {
                        rejected
                            .get(&input_of[i])
                            .map_or(Outcome::Retryable, Outcome::failed)
                    });
                    for i in 0..entries {
                        self.recorder
                            .retry(rejected.get(&i).map_or(Outcome::Retryable, Outcome::failed));
                    }
                    if rejections >= max_rejections {
                        return Err(Interrupt::Stop(WorkerError::Fatal {
                            partition: self.partition,
                            offset: first_offset.0,
                            message: format!(
                                "sink kept rejecting: {rejections} rejected writes of a parked \
                                 redelivery of {} changes (sink {})",
                                max_rejections - 1,
                                self.sink.kind()
                            ),
                        }));
                    }
                    runs = self.mark_rejected_dead(runs, rejected).await?;
                    if runs.is_empty() {
                        return Ok(progressed);
                    }
                }
                TxnOutcome::Fenced(message) => {
                    self.record(&changes, |_| Outcome::Fatal);
                    self.retry_outcome(entries, Outcome::Fatal);
                    self.recorder.transaction("retry", "fenced");
                    // A fenced transaction never commits: drop this worker's record so the newer
                    // worker does not find it in its way. Best effort: it settles it otherwise.
                    // Skipped once the lease guard is invalid (the new owner's open settles it).
                    let abandoned = match self.fence() {
                        Ok(fence) => {
                            self.parking
                                .abandon_redelivery(
                                    &self.config.pipeline,
                                    self.partition,
                                    commit.seq,
                                    commit.epoch,
                                    Some(&fence),
                                )
                                .await
                        }
                        Err(_) => Ok(()),
                    };
                    if let Err(error) = abandoned {
                        tracing::warn!(
                            partition = self.partition,
                            seq = commit.seq,
                            %error,
                            "abandoning the redelivery record of a fenced session failed"
                        );
                    }
                    return Err(Interrupt::Stop(WorkerError::SinkFenced {
                        partition: self.partition,
                        message,
                    }));
                }
                TxnOutcome::Unknown(error) => {
                    self.recorder.transaction("retry", "unknown");
                    tracing::warn!(
                        partition = self.partition,
                        %error,
                        "parked redelivery outcome unknown, reopening to find out"
                    );
                    return match self.resolve_unknown(commit).await {
                        Ok(Some(true)) => {
                            self.redelivered(&changes, entries, commit).await?;
                            Ok(true)
                        }
                        Ok(Some(false)) => {
                            // Not committed: the runs are still due, retried at the next tick.
                            self.retry_failed(&changes, entries, &error);
                            self.abandon(commit.seq).await?;
                            Ok(true)
                        }
                        Ok(None) => {
                            self.retry_failed(&changes, entries, &error);
                            Ok(false)
                        }
                        Err(e) => {
                            self.retry_failed(&changes, entries, &error);
                            Err(e)
                        }
                    };
                }
            }
        }
    }

    /// R4 on the retry path: run the transform on the due `runs` (`resolved`: their changes,
    /// resolved, in order) and settle, before any pending record is written, every entry it keeps
    /// from the sink: filtered and skipped entries are removed, a failed one under `dead` is
    /// marked dead and stops its run (the rest of the run is untouched this tick). R10: the
    /// entries to redeliver hold at most `max_batch` outputs in all; from the first entry whose
    /// outputs do not fit, nothing more is taken this tick (it stays parked, due). Returns the
    /// runs left to redeliver, each entry with its outputs, and whether any entry was settled.
    async fn eos_transform_retry(
        &mut self,
        runs: Vec<Vec<Parked>>,
        resolved: Vec<Change>,
    ) -> Result<(Vec<Vec<Redelivery>>, bool), Interrupt> {
        let planned = self.plan_retry(&runs, resolved).await;
        // R34: a retryable Python failure cut the plans (its entry and the rest stay parked) or
        // made the write a retry; it counts in `walle.retries`, as a failed lookup does.
        if let Some(error) = self.python_cut.take() {
            self.recorder.retry(Outcome::failed(&error));
        }
        let Retried {
            plans,
            changes: sent,
            stats,
            ..
        } = planned?;
        // E5: an enrichment lookup failed, so nothing is settled or written: the due entries
        // stay as they are (no attempt charged, no pending record) and are retried after the
        // sink retry backoff. Each one that needed the lookup counts in `walle.retries`,
        // as for a sink retry. (A Python retry cuts the plans instead, R34: the entries past
        // it are Hold.)
        if let Some(error) = self.lookup_failed(&plans) {
            for plan in &plans {
                if let Plan::Unsent(error) = plan {
                    self.recorder.retry(Outcome::failed(error));
                }
            }
            return Err(Interrupt::Retry(error));
        }
        let (mut plans, mut sent) = (plans.into_iter(), sent.into_iter());
        let mut stats = stats.into_iter();
        let now = (self.clock)();
        let mut filtered = FilteredCount::default();
        let mut progressed = false;
        let mut kept_runs = Vec::new();
        let (mut budget, mut full) = (self.config.max_batch, false);
        for run in runs {
            // Taken per run up front, so a run that stops early cannot shift the next run's.
            let run_plans: Vec<Plan> = plans.by_ref().take(run.len()).collect();
            let run_stats: Vec<_> = stats.by_ref().take(run.len()).collect();
            let mut kept = Vec::new();
            for ((entry, plan), cost) in run.into_iter().zip(run_plans).zip(run_stats) {
                match plan {
                    Plan::Hold => break,
                    // Past the R10 cut: it stays parked and due, and the next tick counts it.
                    Plan::Send { outputs } if outputs as usize > budget => {
                        full = true;
                        break;
                    }
                    Plan::Send { outputs } => {
                        budget -= outputs as usize;
                        self.took(cost);
                        kept.push((entry, sent.by_ref().take(outputs as usize).collect()));
                    }
                    plan => {
                        progressed = true;
                        self.took(cost);
                        let (written, stop) =
                            self.retry_unsent(&entry, plan, now, &mut filtered).await?;
                        self.entry_written(written)?;
                        if stop {
                            break;
                        }
                    }
                }
            }
            if !kept.is_empty() {
                kept_runs.push(kept);
            }
            if full {
                break;
            }
        }
        filtered.record(&self.recorder);
        self.python_recorded();
        Ok((kept_runs, progressed))
    }

    /// The redelivery transaction `commit` of `entries` parked entries (their outputs:
    /// `changes`) committed: move *S*, then finish the record (deleting its entries). *S* moves
    /// first, so a failed finish is settled as committed later.
    async fn redelivered(
        &mut self,
        changes: &[Change],
        entries: usize,
        commit: SinkCommit,
    ) -> Result<(), Interrupt> {
        self.eos_moved(commit);
        self.record(changes, |_| Outcome::Ok);
        self.retry_outcome(entries, Outcome::Ok);
        self.parking
            .finish_redelivery(
                &self.config.pipeline,
                self.partition,
                commit.seq,
                commit.epoch,
                Some(&self.fence()?),
            )
            .await?;
        self.eos().pending = false;
        Ok(())
    }

    /// This worker's redelivery transaction `seq` did not commit: delete its record.
    async fn abandon(&mut self, seq: u64) -> Result<(), Interrupt> {
        let epoch = self.lease_epoch();
        self.parking
            .abandon_redelivery(
                &self.config.pipeline,
                self.partition,
                seq,
                epoch,
                Some(&self.fence()?),
            )
            .await?;
        self.eos().pending = false;
        Ok(())
    }

    /// Record a failed redelivery write of `entries` parked entries (deliveries of their
    /// outputs, `changes`, and one retry each).
    fn retry_failed(&self, changes: &[Change], entries: usize, error: &SinkError) {
        self.record(changes, |_| Outcome::failed(error));
        self.retry_outcome(entries, Outcome::failed(error));
    }

    fn retry_outcome(&self, n: usize, outcome: Outcome) {
        for _ in 0..n {
            self.recorder.retry(outcome);
        }
    }

    /// Mark each rejected entry (by index among the entries of `runs`) `Dead`, one more attempt
    /// charged, and return the runs left to redeliver: under `DeadBlocks` each key's run is cut
    /// at its rejected entry, under `DeadSkips` only the rejected entries leave it.
    async fn mark_rejected_dead(
        &mut self,
        runs: Vec<Vec<Redelivery>>,
        mut rejected: HashMap<usize, SinkError>,
    ) -> Result<Vec<Vec<Redelivery>>, Interrupt> {
        let now = (self.clock)();
        let mut dead = Vec::new();
        let mut kept_runs = Vec::new();
        let mut index = 0;
        for run in runs {
            let mut kept = Vec::new();
            let mut cut = false;
            for (entry, change) in run {
                let i = index;
                index += 1;
                if let Some(error) = rejected.remove(&i) {
                    cut |= self.blocking == Blocking::DeadBlocks;
                    dead.push((entry, error));
                } else if !cut {
                    kept.push((entry, change));
                }
            }
            if !kept.is_empty() {
                kept_runs.push(kept);
            }
        }
        for (entry, error) in dead {
            tracing::warn!(
                partition = self.partition,
                offset = entry.log_offset.0,
                %error,
                "sink rejected a parked change, marking it dead"
            );
            let written = self
                .parking
                .failed(
                    entry.id,
                    ParkedStatus::Dead,
                    entry.attempts.saturating_add(1),
                    None,
                    error.message.clone(),
                    ErrorInfo::sink(&error),
                    now,
                    Some(&self.fence()?),
                )
                .await;
            self.entry_written(written)?;
        }
        Ok(kept_runs)
    }

    /// Reopen after `commit`'s outcome was `Unknown` and decide by what the sink reports:
    /// `Some(true)` it committed, `Some(false)` it did not (the session's state is unchanged),
    /// `None` shutdown fired first. Anything else is a divergence, and a fatal open stops too.
    async fn resolve_unknown(&mut self, commit: SinkCommit) -> Result<Option<bool>, Interrupt> {
        self.eos().unresolved = true;
        let (session, reported) = match self.open_session().await {
            Ok(Some(opened)) => opened,
            Ok(None) => return Ok(None),
            Err(e) => return Err(Interrupt::Stop(e)),
        };
        self.eos().session = Mutex::new(session);
        self.eos().unresolved = false;
        let before = self.eos().committed;
        // Committed only if the sink holds this very commit, epoch included: the same position
        // written by another worker's lease means that worker took the sequence. The log
        // identity is not compared: it was checked at start (decision L6).
        if reported.is_some_and(|r| r.same_position(&commit) && r.epoch == commit.epoch) {
            return Ok(Some(true));
        }
        if let Some(r) = reported
            && r.seq > before.seq
            && r.epoch != 0
            && r.epoch != commit.epoch
        {
            // Another worker committed past this worker's last commit, so this worker was fenced
            // and its own transaction did not commit. Drop its redelivery record, if any (the log
            // path never runs with one), and stop: finishing the record would delete parked
            // changes that were never delivered.
            if self.eos().pending
                && let Err(error) = self.abandon(commit.seq).await
            {
                let error = match error {
                    Interrupt::Transient(e) | Interrupt::Retry(e) => e,
                    Interrupt::Halted => unreachable!("only the Python step halts"),
                    Interrupt::Stop(e) => e.to_string(),
                };
                tracing::warn!(
                    partition = self.partition,
                    seq = commit.seq,
                    %error,
                    "abandoning the redelivery record of a fenced worker failed"
                );
            }
            return Err(Interrupt::Stop(WorkerError::SinkFenced {
                partition: self.partition,
                message: format!(
                    "after an unknown commit outcome the sink reports offset {} seq {} written by \
                     lease epoch {}, not this worker's ({}): another worker owns the partition",
                    r.next.0, r.seq, r.epoch, commit.epoch
                ),
            }));
        }
        let aborted = match reported {
            Some(reported) => reported.same_position(&before),
            None => before.seq == 0,
        };
        if aborted {
            return Ok(Some(false));
        }
        let reported = reported.map_or("reports no offset".to_owned(), |r| {
            format!("reports offset {} seq {}", r.next.0, r.seq)
        });
        Err(Interrupt::Stop(WorkerError::SinkDiverged {
            partition: self.partition,
            detail: format!(
                "after an unknown commit outcome the sink {reported}; expected offset {} seq {} \
                 or offset {} seq {}",
                before.next.0, before.seq, commit.next.0, commit.seq
            ),
        }))
    }

    pub(super) async fn eos_tick(&mut self, from: &mut Offset) -> Result<Step, Interrupt> {
        if self.eos().unresolved {
            // Only after shutdown fired during a reopen: the loop is about to stop.
            return Ok(Step::Busy);
        }
        if self.eos().walle_behind {
            self.eos_lease_check().await?;
        }
        if self.eos().pending {
            self.settle_redelivery(Settling::Run).await?;
        }
        let started = Instant::now();
        self.expire().await?;
        self.recorder.phase("expire", started.elapsed());
        let started = Instant::now();
        let (probing, may_be_parked) = self.parking_may_be_nonempty().await?;
        let retried = may_be_parked && self.eos_retry_path().await?;
        if probing {
            self.recorder.phase("retry", started.elapsed());
        }
        if self.eos().pending || self.eos().unresolved {
            // The retry path left its record unsettled (shutdown during the reopen after an
            // `Unknown`): a log transaction now would take the record's sequence, and if it
            // committed while the redelivery had not, the record would be finished as committed.
            return Ok(Step::Busy);
        }
        self.eos_log_path(from, retried, may_be_parked).await
    }

    /// Read `[K, end)` and take each change's transform verdict; park the blocked keys' changes
    /// behind their heads and the eval-failed ones dead (or tombstone them under `skip`), then
    /// write the changes to deliver, transformed, with
    /// `SinkCommit { next: end, seq: S + 1, epoch, log }` (an offset-only transaction when
    /// nothing is left to send).
    async fn eos_log_path(
        &mut self,
        from: &mut Offset,
        retried: bool,
        may_be_parked: bool,
    ) -> Result<Step, Interrupt> {
        let committed = self.eos().committed;
        let started = Instant::now();
        let read = self
            .log
            .read(self.partition, committed.next, self.config.max_batch)
            .await;
        self.recorder.phase("read", started.elapsed());
        let entries = match read {
            Ok(entries) => entries,
            Err(LogError::Truncated { start, .. }) => {
                return self.eos_skip_to_floor(from, start).await;
            }
            Err(e) => return Err(e.into()),
        };
        let Some(last) = entries.last() else {
            return Ok(if retried { Step::Busy } else { Step::Idle });
        };
        let end = Offset(last.offset.0 + 1);
        let mut deselected = Vec::new();
        let mut wanted = self.select(entries, |offset, reason| deselected.push((offset, reason)));

        let blocked = self.blocked(&wanted, may_be_parked).await?;
        // R10: one transaction holds at most `max_batch` outputs. From the first change to send
        // whose outputs do not fit, the batch is left to the next write, which reads it again
        // from *K*; table and op deselections are counted only below that cut.
        let prepared = self
            .prepare(&wanted, &blocked, true, Some(self.config.max_batch))
            .await?;
        // E5: an enrichment lookup failed, so the write is a retry: nothing is parked, written or
        // committed, K stays, and the tick is redone (lookups included) after the sink retry
        // backoff. Only changes below the R10 cut have plans; a failed lookup that only changes
        // past it needed is redone at the next write, which reads them again from K. A Python
        // retry never gets here: the Python step cuts the plans before its change (R34), or makes
        // the write a retry itself when nothing is before it.
        if let Some(error) = self.lookup_failed(&prepared.plans) {
            return Err(Interrupt::Retry(error));
        }
        let end = wanted.get(prepared.plans.len()).map_or(end, |w| w.offset);
        wanted.truncate(prepared.plans.len());
        let mut filtered = FilteredCount::default();
        for (_, reason) in deselected.into_iter().filter(|(offset, _)| *offset < end) {
            filtered.add(reason);
        }
        filtered.record(&self.recorder);
        // In log order: a blocked key's change (in the store, or behind a dead change earlier in
        // the batch) is parked as read behind its head; `Failed` is parked dead as read or
        // tombstoned. Only `Send` changes (`send` holds them as read, for parking) reach the
        // transaction. The transform errors are acted on once there is room, so a stalled tick,
        // redone from K, does not count them again.
        let skip = self.config.transform.on_transform_error() == OnTransformError::Skip;
        let now = (self.clock)();
        let (mut park, mut skipped, mut send) = (Vec::new(), Vec::new(), Vec::new());
        let mut failed = Vec::new();
        let mut filtered = FilteredCount::default();
        for (w, plan) in wanted.into_iter().zip(prepared.plans) {
            match plan {
                Plan::Send { outputs } => send.push((w, outputs)),
                Plan::Hold => park.push(self.behind(w)),
                Plan::Filtered(reason) => filtered.add(reason),
                Plan::Unsent(_) => unreachable!("an unsent change retries the tick above"),
                Plan::Failed(error) => {
                    let offset = w.offset;
                    if skip {
                        skipped.push(self.tombstone(offset, w.key, REASON_TRANSFORM_SKIPPED, now));
                    } else {
                        // Under `exhausted: block`, `prepare` held the key's later changes.
                        park.push(self.dead_parked(w, &error));
                    }
                    failed.push((offset, error));
                }
            }
        }
        let started = Instant::now();
        if !park.is_empty() && !self.make_room(&park).await? {
            return Ok(Step::Stalled);
        }
        for (offset, error) in &failed {
            self.transform_failed(*offset, error);
        }
        filtered.record(&self.recorder);
        if !park.is_empty() || !skipped.is_empty() {
            // Right before the park: a worker fenced at the sink must not park a change behind a
            // head the newer worker has already delivered.
            self.eos_lease_check().await?;
        }
        if !park.is_empty() {
            self.park(park).await?;
            self.recorder.phase("park", started.elapsed());
        }
        // After the park, before the transaction past them: a redo writes them again (a
        // duplicate tombstone), never loses them.
        self.write_skipped(skipped).await?;

        let commit = self.eos_next(end);
        self.eos_write(send, prepared.changes, commit, from).await
    }

    /// The read at *K* was `Truncated` (the log starts at `start`): skip to the group's floor `f`
    /// ([`PartitionWorker::discard_to_floor`]) with an empty transaction carrying
    /// `SinkCommit { next: f, seq: S + 1, epoch, log }`, then *W* := `f`. So *K* = *W* = `f` and
    /// nothing of the skipped range reaches the sink.
    async fn eos_skip_to_floor(
        &mut self,
        from: &mut Offset,
        start: u64,
    ) -> Result<Step, Interrupt> {
        // The lease check: a worker another one took over must not record a skip.
        self.eos_lease_check().await?;
        let committed = self.eos().committed;
        let Some(floor) = self.discard_to_floor(committed.next, start).await? else {
            return Ok(Step::Busy); // shutdown
        };
        let commit = self.eos_next(floor);
        self.eos_write(Vec::new(), Vec::new(), commit, from).await
    }

    /// Write `changes` (resolved and transformed; `send` holds each change as read, for parking,
    /// with its number of outputs: its consecutive slots in `changes`) with `commit` until the
    /// transaction commits, handling every other outcome as the protocol says. The outputs of
    /// one change are one unit (T6): a rejection of any of them rejects the change.
    async fn eos_write(
        &mut self,
        mut send: Vec<(Wanted, u32)>,
        mut changes: Vec<Change>,
        commit: SinkCommit,
        from: &mut Offset,
    ) -> Result<Step, Interrupt> {
        let first_offset = self.eos().committed.next;
        let max_rejections = send.len() + 1;
        let mut rejections = 0;
        let mut failures = 0;
        loop {
            // `send` and `changes` stay aligned (a rejection splits both), so these are the log
            // offsets of `changes`.
            let offsets: Vec<Offset> = send
                .iter()
                .flat_map(|(w, outputs)| std::iter::repeat_n(w.offset, *outputs as usize))
                .collect();
            match self.eos_send(&changes, &offsets, commit).await? {
                Sent::Committed => return self.eos_committed(commit, from).await,
                Sent::Stopped => return Ok(Step::Busy),
                Sent::NotCommitted => {}
                Sent::Rejected(rejected) => {
                    rejections += 1;
                    if rejections >= max_rejections {
                        return Err(Interrupt::Stop(WorkerError::Fatal {
                            partition: self.partition,
                            offset: first_offset.0,
                            message: format!(
                                "sink kept rejecting: {rejections} rejected writes of a batch of \
                                 {} changes (sink {})",
                                max_rejections - 1,
                                self.sink.kind()
                            ),
                        }));
                    }
                    let park;
                    (park, send, changes) = self.split_rejected(send, changes, rejected);
                    if !park.is_empty() {
                        let started = Instant::now();
                        if !self.make_room(&park).await? {
                            return Ok(Step::Stalled);
                        }
                        self.eos_lease_check().await?;
                        self.park(park).await?;
                        self.recorder.phase("park", started.elapsed());
                    }
                    continue;
                }
            }
            // Not committed: back off, then write the same batch again. A sink outage blocks the
            // partition; nothing is parked or charged an attempt.
            failures += 1;
            let delay = self.infra_delay(failures);
            self.sleep(delay).await;
            if self.shutdown.is_cancelled() {
                return Ok(Step::Busy);
            }
        }
    }

    /// One write of log changes: `changes` (`offsets`: the log offset of each, one change's outputs
    /// consecutive) with `commit`, recorded, and an unknown outcome resolved. A fenced session is
    /// an error, as is anything else no later write can fix. It moves neither *K* nor *W*.
    pub(super) async fn eos_send(
        &mut self,
        changes: &[Change],
        offsets: &[Offset],
        commit: SinkCommit,
    ) -> Result<Sent, Interrupt> {
        let started = Instant::now();
        let outcome = self.write_txn(changes, offsets, commit).await?;
        self.recorder.phase("deliver", started.elapsed());
        match outcome {
            TxnOutcome::Committed => {
                self.record(changes, |_| Outcome::Ok);
                self.recorder.transaction("log", "committed");
                Ok(Sent::Committed)
            }
            TxnOutcome::Retry(error) => {
                self.record(changes, |_| Outcome::failed(&error));
                self.recorder.transaction("log", "retry");
                tracing::warn!(
                    partition = self.partition,
                    %error,
                    "sink transaction failed, retrying the batch"
                );
                Ok(Sent::NotCommitted)
            }
            TxnOutcome::Rejected(rejected) => {
                self.recorder.transaction("log", "rejected");
                let first_offset = self.eos().committed.next;
                let rejected = self.rejected_indexes(rejected, changes.len(), first_offset)?;
                let input_of = inputs_of(offsets.chunk_by(|a, b| a == b).map(<[Offset]>::len));
                let rejected = rejected_inputs(&input_of, rejected);
                self.record(changes, |i| {
                    rejected
                        .get(&input_of[i])
                        .map_or(Outcome::Retryable, Outcome::failed)
                });
                Ok(Sent::Rejected(rejected))
            }
            TxnOutcome::Fenced(message) => {
                self.record(changes, |_| Outcome::Fatal);
                self.recorder.transaction("log", "fenced");
                Err(Interrupt::Stop(WorkerError::SinkFenced {
                    partition: self.partition,
                    message,
                }))
            }
            TxnOutcome::Unknown(error) => {
                // The changes are recorded once the reopen says whether they were delivered.
                self.recorder.transaction("log", "unknown");
                tracing::warn!(
                    partition = self.partition,
                    %error,
                    "sink transaction outcome unknown, reopening to find out"
                );
                let resolved = self.resolve_unknown(commit).await;
                if let Ok(Some(true)) = resolved {
                    self.record(changes, |_| Outcome::Ok);
                    return Ok(Sent::Committed);
                }
                // Not committed, or still unknown (shutdown, a fatal open, a divergence): not
                // counted delivered.
                self.record(changes, |_| Outcome::failed(&error));
                Ok(match resolved? {
                    Some(_) => Sent::NotCommitted,
                    None => Sent::Stopped,
                })
            }
        }
    }

    /// One timed `write_fenced` of the session, in a `walle.deliver` span, with the batch's
    /// delivery context (`offsets`: one per change; the epoch is `commit.epoch`). Leased: checks
    /// the guard first and races the write against its loss; either failing stops the partition
    /// at once (`LeaseLost`), with the write's outcome left to the new owner's open.
    async fn write_txn(
        &mut self,
        changes: &[Change],
        offsets: &[Offset],
        commit: SinkCommit,
    ) -> Result<TxnOutcome, Interrupt> {
        debug_assert!(
            !self.eos().unresolved,
            "no write on a session whose last outcome is unresolved"
        );
        self.check_guard()?;
        let span = self.deliver_span(changes);
        let guard = self.lease.guard.clone();
        let offsets = raw_offsets(changes, offsets);
        let pipeline = self.config.pipeline.clone();
        let delivery = self.delivery(&pipeline, &offsets, fence_of(guard.as_ref()));
        debug_assert_eq!(
            delivery.epoch, commit.epoch,
            "the commit carries this lease's epoch"
        );
        let started = Instant::now();
        let session = self
            .eos()
            .session
            .get_mut()
            .unwrap_or_else(PoisonError::into_inner);
        let write = session
            .write_fenced(changes, delivery, commit)
            .instrument(span);
        let outcome = match &guard {
            None => Some(write.await),
            Some(guard) => race_lost(guard, write).await,
        };
        self.recorder.call(started.elapsed().as_secs_f64());
        outcome.ok_or_else(|| Interrupt::Stop(self.lease_lost()))
    }

    /// Record one write's delivery outcome for each of `changes` (by index).
    fn record(&self, changes: &[Change], outcome: impl Fn(usize) -> Outcome) {
        self.recorder
            .deliveries(changes, (0..changes.len()).map(|i| Some(outcome(i))));
    }

    /// The rejected batch indexes and their errors. An index outside the batch breaks the
    /// outcome contract: which changes failed is unknown, so the run stops.
    fn rejected_indexes(
        &self,
        rejected: Vec<(usize, SinkError)>,
        len: usize,
        first_offset: Offset,
    ) -> Result<HashMap<usize, SinkError>, Interrupt> {
        if let Some((index, _)) = rejected.iter().find(|(i, _)| *i >= len) {
            return Err(Interrupt::Stop(WorkerError::Fatal {
                partition: self.partition,
                offset: first_offset.0,
                message: format!(
                    "sink {} rejected index {index} of a batch of {len} changes",
                    self.sink.kind()
                ),
            }));
        }
        Ok(rejected.into_iter().collect())
    }

    /// Split a rejected batch (`rejected`: by index in `send`) into the entries to park (each
    /// rejected change `Dead`, once, as read, and under `DeadBlocks` the later changes of its key
    /// behind it) and the `send` and `changes` to write again, still aligned.
    fn split_rejected(
        &self,
        send: Vec<(Wanted, u32)>,
        changes: Vec<Change>,
        mut rejected: HashMap<usize, SinkError>,
    ) -> (Vec<NewParked>, Vec<(Wanted, u32)>, Vec<Change>) {
        let mut park = Vec::new();
        let (mut kept, mut kept_changes) = (Vec::new(), Vec::new());
        let mut dead_keys = HashSet::new();
        let mut changes = changes.into_iter();
        for (i, (w, outputs)) in send.into_iter().enumerate() {
            let slot = changes.by_ref().take(outputs as usize);
            if let Some(error) = rejected.remove(&i) {
                slot.for_each(drop);
                tracing::warn!(
                    partition = self.partition,
                    offset = w.offset.0,
                    %error,
                    "sink rejected a change, parking it dead"
                );
                if self.blocking == Blocking::DeadBlocks {
                    dead_keys.insert(w.key.clone());
                }
                park.push(NewParked {
                    partition: self.partition,
                    log_offset: w.offset,
                    group_key: w.key,
                    change: w.change,
                    status: ParkedStatus::Dead,
                    attempts: 1,
                    next_attempt_at: None,
                    error_info: ErrorInfo::sink(&error),
                    last_error: Some(error.message),
                });
            } else if dead_keys.contains(&w.key) {
                slot.for_each(drop);
                park.push(self.behind(w));
            } else {
                kept_changes.extend(slot);
                kept.push((w, outputs));
            }
        }
        (park, kept, kept_changes)
    }

    /// The transaction `commit` committed: move *K*/*S* and `from` there, then commit *W*.
    async fn eos_committed(
        &mut self,
        commit: SinkCommit,
        from: &mut Offset,
    ) -> Result<Step, Interrupt> {
        self.eos_moved(commit);
        *from = commit.next;
        let started = Instant::now();
        let behind = self
            .commit_walle(commit.next)
            .await
            .map_err(Interrupt::Stop)?;
        self.eos().walle_behind = behind;
        self.recorder.phase("commit", started.elapsed());
        Ok(Step::Busy)
    }
}

/// The index of each output's change, from each change's number of `outputs`, in order (a
/// change's outputs are consecutive).
fn inputs_of(outputs: impl Iterator<Item = usize>) -> Vec<usize> {
    outputs
        .enumerate()
        .flat_map(|(input, n)| std::iter::repeat_n(input, n))
        .collect()
}

/// T6: the rejected changes, by index, from the `rejected` outputs (`input_of`: each output's
/// change). A rejection of any output rejects its change, with the error of its first rejected
/// output.
fn rejected_inputs(
    input_of: &[usize],
    rejected: HashMap<usize, SinkError>,
) -> HashMap<usize, SinkError> {
    let mut outputs: Vec<(usize, SinkError)> = rejected.into_iter().collect();
    outputs.sort_unstable_by_key(|(output, _)| *output);
    let mut inputs = HashMap::new();
    for (output, error) in outputs {
        inputs.entry(input_of[output]).or_insert(error);
    }
    inputs
}

impl PartitionWorker {
    /// The error of the first change whose enrichment lookup failed, if any (a Python retry cuts
    /// the plans before its change instead, R34). A pipeline with neither enrichment nor Python
    /// functions never looks.
    fn lookup_failed(&self, plans: &[Plan]) -> Option<String> {
        if self.config.transform.enrichments().is_empty() && self.config.python.is_none() {
            return None;
        }
        plans.iter().find_map(|plan| match plan {
            Plan::Unsent(error) => Some(error.message.clone()),
            _ => None,
        })
    }
}
