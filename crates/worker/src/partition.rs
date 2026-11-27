//! The per-partition loop. Each tick, in one task: expire old dead entries, redeliver due parked
//! runs (retry path), then deliver the next log batch (log path). Running both paths in one task,
//! retry path first, is what keeps a key's drained parked changes ahead of its newer log changes;
//! `blocked_keys` is queried after the retry path of the same tick.
//!
//! Under `exactly_once` the tick is [`exactly_once`]'s: same phases, but every advance of the
//! offset goes through a sink transaction.

mod exactly_once;

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use tokio_util::sync::CancellationToken;
use tracing::Instrument as _;
use walle_core::Change;
use walle_core::log::{LogError, LogStore, Offset};
use walle_core::parking::{
    Blocking, NewParked, ParkError, Parked, ParkedStatus, ParkingStore, Tombstone, change_bytes,
};
use walle_core::schema::SchemaError;
use walle_core::sink::{BatchOutcome, DeliveryGuarantee, ErrorClass, SinkError};
use walle_telemetry::trace::deliver_span;

use crate::policy::{Clock, Discard, INFRA_RETRY, Jitter, backoff, micros};
use crate::recorder::{Outcome, Reason, Recorder};
use crate::schemas::SchemaCache;
use crate::{SinkHandle, WorkerConfig, WorkerError};

/// Longest an idle (or held-back) partition sleeps before checking the log and the parked store
/// again; also bounds how late an operator's change to the parked store is noticed.
const IDLE_WAIT: Duration = Duration::from_secs(1);
/// `expire_dead` runs at most this often (measured on the worker clock).
const EXPIRY_INTERVAL_MICROS: i64 = 30_000_000;
/// The "parked store full" warning is logged at most this often.
const LIMIT_WARNING_INTERVAL: Duration = Duration::from_secs(60);

const REASON_DISCARDED_OLD: &str = "discarded_old";
const REASON_AT_MOST_ONCE_FAILED: &str = "at_most_once_failed";

/// What a tick leaves the loop to do next.
enum Step {
    /// More work may be ready: tick again now.
    Busy,
    /// Nothing to read: wait for the log (bounded by the next due parked entry).
    Idle,
    /// Parking is held back by `discard: block`: sleep, then try again.
    Stalled,
}

/// Why a tick stopped early.
enum Interrupt {
    /// A backend error: back off and start the tick over from the committed offset.
    Transient(String),
    /// Retrying cannot help: stop the run.
    Stop(WorkerError),
}

impl From<LogError> for Interrupt {
    fn from(e: LogError) -> Self {
        match e {
            LogError::Backend(e) => Self::Transient(format!("log: {e}")),
            // Only emitters return it; transient wherever it surfaces.
            e @ LogError::Poisoned { .. } => Self::Transient(format!("log: {e}")),
            e => Self::Stop(e.into()),
        }
    }
}

impl From<SchemaError> for Interrupt {
    fn from(e: SchemaError) -> Self {
        match e {
            SchemaError::Backend(e) => Self::Transient(format!("schema registry: {e}")),
        }
    }
}

impl From<ParkError> for Interrupt {
    fn from(e: ParkError) -> Self {
        match e {
            ParkError::Backend(e) => Self::Transient(format!("parking store: {e}")),
            e => Self::Stop(e.into()),
        }
    }
}

/// A delivered log batch whose failures could not be parked yet (`discard: block` at the limit).
/// Covers `[from, commit_to)`; its deliveries are done and are not repeated.
struct Held {
    park: Vec<NewParked>,
    commit_to: Offset,
}

/// What happened to one change handed to [`PartitionWorker::deliver`].
enum Attempt {
    Delivered,
    Failed(SinkError),
    /// Never sent to the sink (shutdown during a split): not a delivery attempt, so it must not
    /// be charged as one.
    NotAttempted,
}

impl Attempt {
    /// `None` for a change that was never sent.
    fn outcome(&self) -> Option<Outcome> {
        match self {
            Self::Delivered => Some(Outcome::Ok),
            Self::Failed(e) => Some(Outcome::failed(e)),
            Self::NotAttempted => None,
        }
    }
}

impl From<Result<(), SinkError>> for Attempt {
    fn from(result: Result<(), SinkError>) -> Self {
        match result {
            Ok(()) => Self::Delivered,
            Err(e) => Self::Failed(e),
        }
    }
}

/// A log change wanted by this worker.
struct Wanted {
    offset: Offset,
    key: Bytes,
    change: Change,
}

pub(crate) struct PartitionWorker {
    log: Arc<dyn LogStore>,
    parking: Arc<dyn ParkingStore>,
    schemas: Arc<SchemaCache>,
    sink: SinkHandle,
    config: WorkerConfig,
    partition: u32,
    shutdown: CancellationToken,
    clock: Clock,
    jitter: Jitter,
    blocking: Blocking,
    held: Option<Held>,
    /// The open sink session under `exactly_once` (set at start, `None` otherwise).
    eos: Option<exactly_once::Eos>,
    /// Earliest `next_attempt_at` this worker scheduled that has not passed yet.
    next_due: Option<i64>,
    /// While in the future, this worker knows its partition has nothing parked, and a tick skips
    /// the parking probes (`due`, `blocked_keys`), treating both as empty. `None` means it does
    /// not know. Set by [`Self::parking_may_be_nonempty`] from `any_parked`, cleared by
    /// [`Self::park`] (before the park) and by [`Self::load_committed`].
    ///
    /// Why a known-empty partition stays empty without this worker's `park`:
    /// - Only this worker parks in its `(pipeline, partition)`: a lease takeover fences the old
    ///   worker out at its next commit, and `load_committed` (every lease (re)load) clears this.
    /// - Operators (`walle dlq retry` / `skip` / `discard`) reach the store only through
    ///   `retry_now` and `remove`, which update or delete existing entries and never insert one.
    ///   `purge_oldest` and `expire_dead` also only delete.
    ///
    /// So an operator action on a partition with entries finds `None` here (an entry existed when
    /// `any_parked` last answered, which cleared it) and is noticed on the next tick, at most
    /// [`IDLE_WAIT`] later, exactly as before.
    nothing_parked_until: Option<Instant>,
    last_expiry: Option<i64>,
    last_limit_warning: Option<Instant>,
    /// Consecutive transient errors, for backoff.
    failures: u32,
    /// Consecutive held-back ticks, for backoff.
    stalls: u32,
    recorder: Recorder,
    /// Whether a `discard: block` stall episode is open (counted once, however many ticks).
    stalled: bool,
}

impl Drop for PartitionWorker {
    fn drop(&mut self) {
        // A partition that stops while stalled must not leave the gauge up.
        self.set_stalled(false);
    }
}

impl PartitionWorker {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        log: Arc<dyn LogStore>,
        parking: Arc<dyn ParkingStore>,
        schemas: Arc<SchemaCache>,
        sink: SinkHandle,
        config: WorkerConfig,
        partition: u32,
        shutdown: CancellationToken,
        clock: Clock,
        jitter: Jitter,
        recorder: Recorder,
    ) -> Self {
        let blocking = config.failure.exhausted.blocking();
        Self {
            log,
            parking,
            schemas,
            sink,
            config,
            partition,
            shutdown,
            clock,
            jitter,
            blocking,
            held: None,
            eos: None,
            next_due: None,
            nothing_parked_until: None,
            last_expiry: None,
            last_limit_warning: None,
            failures: 0,
            stalls: 0,
            recorder,
            stalled: false,
        }
    }

    pub(crate) async fn run(mut self) -> Result<(), WorkerError> {
        let exactly_once = matches!(self.sink, SinkHandle::Transactional(_));
        let start = if exactly_once {
            self.eos_start().await?
        } else {
            self.load_committed().await?
        };
        let Some(mut from) = start else {
            return Ok(());
        };
        while !self.shutdown.is_cancelled() {
            let result = match self.tick(&mut from).await {
                Ok(Step::Busy) => Ok(()),
                Ok(Step::Idle) => self.idle(from).await,
                Ok(Step::Stalled) => {
                    self.stall().await;
                    Ok(())
                }
                Err(e) => Err(e),
            };
            match result {
                Ok(()) => self.failures = 0,
                Err(Interrupt::Stop(e)) => return Err(e),
                Err(Interrupt::Transient(error)) => {
                    tracing::warn!(partition = self.partition, %error, "transient error, retrying");
                    self.failures = self.failures.saturating_add(1);
                    let delay = self.infra_delay(self.failures);
                    self.sleep(delay).await;
                    if exactly_once {
                        // `from` is the open session's K; walle's offset may be behind it, so a
                        // reload could move it back and redo committed batches.
                        continue;
                    }
                    // A failed commit may have landed: resume from what the log says.
                    match self.load_committed().await? {
                        Some(committed) => from = committed,
                        None => break,
                    }
                }
            }
        }
        Ok(())
    }

    async fn tick(&mut self, from: &mut Offset) -> Result<Step, Interrupt> {
        if matches!(self.sink, SinkHandle::Transactional(_)) {
            return self.eos_tick(from).await;
        }
        if self.config.delivery == DeliveryGuarantee::AtMostOnce {
            return self.at_most_once_tick(from).await;
        }
        let started = Instant::now();
        self.expire().await?;
        self.recorder.phase("expire", started.elapsed());
        // Decided once per tick: the retry path and the log path both follow it. A tick that
        // skips the probes (the partition is known to have nothing parked) records no `retry`
        // sample.
        let started = Instant::now();
        let (probing, may_be_parked) = self.parking_may_be_nonempty().await?;
        let retried = may_be_parked && self.retry_path(*from).await?;
        if probing {
            self.recorder.phase("retry", started.elapsed());
        }

        if let Some(held) = self.held.take() {
            let room = self.make_room(&held.park).await;
            let (park, commit_to) = (held.park.clone(), held.commit_to);
            // Kept until parked, so a transient error or a refusal retries the same entries.
            self.held = Some(held);
            if !room? {
                return Ok(Step::Stalled);
            }
            let started = Instant::now();
            self.park(park).await?;
            self.recorder.phase("park", started.elapsed());
            self.held = None;
            let started = Instant::now();
            self.commit(from, commit_to).await?;
            self.recorder.phase("commit", started.elapsed());
            return Ok(Step::Busy);
        }

        self.log_path(from, retried, may_be_parked).await
    }

    /// `(probed, may_be_parked)`: whether `any_parked` was asked, and whether the parked store may
    /// hold entries of this partition, so the tick must run `due` and `blocked_keys`. Asks
    /// `any_parked` unless [`Self::nothing_parked_until`] still holds; `false` starts a window of
    /// [`IDLE_WAIT`] in which later ticks skip the probes. One clock read decides, so the `retry`
    /// sample always matches the work done.
    async fn parking_may_be_nonempty(&mut self) -> Result<(bool, bool), Interrupt> {
        if self.known_nothing_parked() {
            return Ok((false, false));
        }
        let any = self
            .parking
            .any_parked(&self.config.pipeline, self.partition)
            .await?;
        self.nothing_parked_until = (!any).then(|| Instant::now() + IDLE_WAIT);
        Ok((true, any))
    }

    /// Whether the window in which this worker knows nothing is parked is still open.
    fn known_nothing_parked(&self) -> bool {
        self.nothing_parked_until
            .is_some_and(|until| until > Instant::now())
    }

    /// Delete dead entries older than `max_age`, at most once per [`EXPIRY_INTERVAL_MICROS`].
    async fn expire(&mut self) -> Result<(), Interrupt> {
        let Some(max_age) = self.config.failure.limits.max_age else {
            return Ok(());
        };
        let now = (self.clock)();
        if self
            .last_expiry
            .is_some_and(|t| now.saturating_sub(t) < EXPIRY_INTERVAL_MICROS)
        {
            return Ok(());
        }
        let before = now.saturating_sub(micros(max_age));
        let expired = self
            .parking
            .expire_dead(&self.config.pipeline, before, now)
            .await?;
        self.last_expiry = Some(now);
        self.recorder.tombstones(Reason::Expired, expired);
        if expired > 0 {
            tracing::info!(partition = self.partition, expired, "expired dead changes");
        }
        Ok(())
    }

    /// Redeliver the due parked runs (see `walle_core::parking`) in one batch of at most
    /// `max_batch` changes: runs in head-offset order, each its key's consecutive due entries in
    /// log order, the last one cut short when the budget runs out. Per
    /// key, the delivered entries are removed and only the first failed one is charged an
    /// attempt; the key's entries after it were not delivered (the `BatchOutcome` contract) and
    /// stay as they were. Returns whether any was delivered, in which case more of the key's
    /// parked changes may already be due.
    ///
    /// Before delivering, the consumer lease is checked by re-committing `committed` (the
    /// partition's committed offset, a no-op): on an idle log nothing else would notice that
    /// another worker took the partition over, and this one would keep redelivering its parked
    /// changes. A fenced lease stops the run.
    async fn retry_path(&mut self, committed: Offset) -> Result<bool, Interrupt> {
        let now = (self.clock)();
        if self.next_due.is_some_and(|t| t <= now) {
            self.next_due = None;
        }
        let runs = self
            .parking
            .due(
                &self.config.pipeline,
                self.partition,
                now,
                self.blocking,
                self.config.max_batch,
                self.config.max_batch,
                // At most `max_batch` changes in all: runs in head-offset order until the budget
                // is spent. Only a run's tail is cut, so no key's entry is delivered before an
                // earlier one of the same key; what is cut stays parked for the next tick.
                self.config.max_batch,
            )
            .await?;
        let Some(first) = runs.first().and_then(|run| run.first()) else {
            return Ok(false);
        };
        let first_offset = first.log_offset;
        self.log
            .commit(
                &self.config.group,
                &self.config.lease,
                self.partition,
                committed,
            )
            .await?;
        let due: Vec<&Parked> = runs.iter().flatten().collect();
        let mut changes: Vec<Change> = due.iter().map(|e| e.change.clone()).collect();
        let keys: Vec<Bytes> = due.iter().map(|e| e.group_key.clone()).collect();
        self.schemas.resolve(&mut changes).await?;
        let mut outcome = self
            .deliver(&changes, &keys, first_offset)
            .await?
            .into_iter();

        let now = (self.clock)();
        let mut delivered_any = false;
        for run in &runs {
            let attempts: Vec<Attempt> = outcome.by_ref().take(run.len()).collect();
            for (entry, attempt) in run.iter().zip(attempts) {
                let (written, stop) = match attempt {
                    // Never sent: the entry stays exactly as it was.
                    Attempt::NotAttempted => continue,
                    Attempt::Delivered => {
                        delivered_any = true;
                        self.recorder.retry(Outcome::Ok);
                        (self.parking.delivered(entry.id).await, false)
                    }
                    Attempt::Failed(error) => {
                        self.recorder.retry(Outcome::failed(&error));
                        let attempts = entry.attempts.saturating_add(1);
                        let (status, next) = self.after_failure(&error, attempts, now);
                        tracing::debug!(
                            partition = self.partition,
                            offset = entry.log_offset.0,
                            attempts,
                            ?status,
                            %error,
                            "redelivery failed"
                        );
                        let written = self
                            .parking
                            .failed(entry.id, status, attempts, next, error.message, now)
                            .await;
                        (written, true)
                    }
                };
                match written {
                    Ok(()) => {}
                    // An operator removed (or skipped) the entry meanwhile: nothing left to update.
                    Err(ParkError::NotFound(id)) => {
                        tracing::debug!(
                            partition = self.partition,
                            id,
                            "parked entry already gone"
                        );
                    }
                    Err(e) => return Err(e.into()),
                }
                if stop {
                    // The key is blocked at this entry again; the rest of its run is untouched.
                    break;
                }
            }
        }
        Ok(delivered_any)
    }

    /// Read the next batch, deliver what is not blocked, park the rest, commit past it all.
    async fn log_path(
        &mut self,
        from: &mut Offset,
        retried: bool,
        may_be_parked: bool,
    ) -> Result<Step, Interrupt> {
        let started = Instant::now();
        let entries = self
            .log
            .read(self.partition, *from, self.config.max_batch)
            .await?;
        self.recorder.phase("read", started.elapsed());
        let Some(last) = entries.last() else {
            return Ok(if retried { Step::Busy } else { Step::Idle });
        };
        let read_end = Offset(last.offset.0 + 1);
        let wanted = self.wanted(entries);

        let mut park = Vec::new();
        if !wanted.is_empty() {
            let mut blocked = self.blocked(&wanted, may_be_parked).await?;

            let send: Vec<&Wanted> = wanted
                .iter()
                .filter(|w| !blocked.contains(&w.key))
                .collect();
            let mut outcome: HashMap<Offset, Attempt> = HashMap::new();
            if let Some(first) = send.first() {
                let mut changes: Vec<Change> = send.iter().map(|w| w.change.clone()).collect();
                let keys: Vec<Bytes> = send.iter().map(|w| w.key.clone()).collect();
                let started = Instant::now();
                self.schemas.resolve(&mut changes).await?;
                self.recorder.phase("resolve", started.elapsed());
                self.recorder.read(&changes);
                let started = Instant::now();
                let results = self.deliver(&changes, &keys, first.offset).await?;
                self.recorder.phase("deliver", started.elapsed());
                outcome.extend(send.iter().map(|w| w.offset).zip(results));
            }

            // In log order: a change of a blocked key is parked behind its key's head; the first
            // failure of a key parks it as that key's head and blocks the key from there on.
            let now = (self.clock)();
            for w in wanted {
                if blocked.contains(&w.key) {
                    park.push(self.behind(w));
                    continue;
                }
                let error = match outcome.remove(&w.offset) {
                    Some(Attempt::Failed(error)) => error,
                    Some(Attempt::NotAttempted) => {
                        // Never sent (shutdown): park as the key's head, due now, no attempt
                        // charged.
                        blocked.insert(w.key.clone());
                        park.push(NewParked {
                            next_attempt_at: Some(now),
                            ..self.behind(w)
                        });
                        continue;
                    }
                    Some(Attempt::Delivered) | None => continue,
                };
                let (status, next) = self.after_failure(&error, 1, now);
                tracing::warn!(
                    partition = self.partition,
                    offset = w.offset.0,
                    ?status,
                    %error,
                    "sink failed, parking"
                );
                blocked.insert(w.key.clone());
                park.push(NewParked {
                    partition: self.partition,
                    log_offset: w.offset,
                    group_key: w.key,
                    change: w.change,
                    status,
                    attempts: 1,
                    next_attempt_at: next,
                    last_error: Some(error.message),
                });
            }
        }

        if !park.is_empty() {
            let started = Instant::now();
            if !self.make_room(&park).await? {
                self.held = Some(Held {
                    park,
                    commit_to: read_end,
                });
                return Ok(Step::Stalled);
            }
            self.park(park).await?;
            self.recorder.phase("park", started.elapsed());
        }
        let started = Instant::now();
        self.commit(from, read_end).await?;
        self.recorder.phase("commit", started.elapsed());
        Ok(Step::Busy)
    }

    /// The keys of `wanted` blocked in the parked store. `may_be_parked` is this tick's answer
    /// from `any_parked` (or the open window): a known-empty partition has no blocked keys. A
    /// park by this worker clears the window, so a key that fails blocks the next batch.
    async fn blocked(
        &self,
        wanted: &[Wanted],
        may_be_parked: bool,
    ) -> Result<HashSet<Bytes>, Interrupt> {
        if !may_be_parked || wanted.is_empty() {
            return Ok(HashSet::new());
        }
        let mut distinct = Vec::new();
        let mut seen = HashSet::new();
        for w in wanted {
            if seen.insert(&w.key) {
                distinct.push(w.key.clone());
            }
        }
        let started = Instant::now();
        let blocked = self
            .parking
            .blocked_keys(
                &self.config.pipeline,
                self.partition,
                &distinct,
                self.blocking,
            )
            .await?
            .into_iter()
            .collect();
        self.recorder.phase("blocked", started.elapsed());
        Ok(blocked)
    }

    /// `at_most_once`: commit past the batch, then deliver it once; failures are tombstoned.
    async fn at_most_once_tick(&mut self, from: &mut Offset) -> Result<Step, Interrupt> {
        let started = Instant::now();
        let entries = self
            .log
            .read(self.partition, *from, self.config.max_batch)
            .await?;
        self.recorder.phase("read", started.elapsed());
        let Some(last) = entries.last() else {
            return Ok(Step::Idle);
        };
        let read_end = Offset(last.offset.0 + 1);
        let wanted = self.wanted(entries);
        // Resolved before the commit: an error after it would lose the batch.
        let mut changes: Vec<Change> = wanted.iter().map(|w| w.change.clone()).collect();
        let started = Instant::now();
        self.schemas.resolve(&mut changes).await?;
        self.recorder.phase("resolve", started.elapsed());
        self.recorder.read(&changes);
        let started = Instant::now();
        if !self.commit_before_delivery(*from, read_end).await? {
            return Ok(Step::Busy); // shutdown
        }
        self.recorder.phase("commit", started.elapsed());
        *from = read_end;
        let Some(first) = wanted.first() else {
            return Ok(Step::Busy);
        };

        let started = Instant::now();
        let outcome = self.call_sink(&changes).await;
        self.recorder.phase("deliver", started.elapsed());
        let now = (self.clock)();
        let stone = |w: &Wanted| Tombstone {
            pipeline: self.config.pipeline.clone(),
            partition: self.partition,
            log_offset: w.offset,
            group_key: w.key.clone(),
            reason: REASON_AT_MOST_ONCE_FAILED.into(),
            at: now,
        };
        if outcome.len() != changes.len() {
            // Which changes were delivered is unknown: record them all as possibly lost.
            let stones = wanted.iter().map(stone).collect();
            self.write_tombstones(stones).await?;
            return Err(Interrupt::Stop(self.wrong_length(
                first.offset,
                outcome.len(),
                changes.len(),
            )));
        }
        self.recorder
            .deliveries(&changes, outcome.iter().map(|r| Some(Outcome::of(r))));
        let stones: Vec<Tombstone> = wanted
            .iter()
            .zip(&outcome)
            .filter(|(_, r)| r.is_err())
            .map(|(w, _)| stone(w))
            .collect();
        if !stones.is_empty() {
            tracing::warn!(
                partition = self.partition,
                failed = stones.len(),
                "at_most_once delivery failed, dropping"
            );
            self.write_tombstones(stones).await?;
        }
        Ok(Step::Busy)
    }

    /// Commit `next` before delivering under `at_most_once`. A backend error leaves it unknown
    /// whether the commit landed, so it is retried until it is known to have (re-reading the
    /// committed offset), never assumed: assuming either way could skip the batch silently.
    /// Returns `false` if shutdown fired first.
    async fn commit_before_delivery(
        &mut self,
        from: Offset,
        next: Offset,
    ) -> Result<bool, Interrupt> {
        let mut attempt = 0;
        loop {
            let error = match self
                .log
                .commit(&self.config.group, &self.config.lease, self.partition, next)
                .await
            {
                Ok(()) => return Ok(true),
                Err(LogError::Backend(e)) => e,
                Err(e) => return Err(e.into()),
            };
            tracing::warn!(partition = self.partition, %error, "commit failed, retrying");
            attempt += 1;
            let delay = self.infra_delay(attempt);
            self.sleep(delay).await;
            if self.shutdown.is_cancelled() {
                tracing::error!(
                    pipeline = %self.config.pipeline,
                    partition = self.partition,
                    from = from.0,
                    next = next.0,
                    "shutting down with an at_most_once commit of unknown outcome: if it landed, \
                     changes [from, next) were neither delivered nor tombstoned"
                );
                return Ok(false);
            }
            match self.log.committed(&self.config.group, self.partition).await {
                Ok(Some(committed)) if committed >= next => return Ok(true),
                Ok(_) | Err(LogError::Backend(_)) => {}
                Err(e) => return Err(e.into()),
            }
        }
    }

    /// Write tombstones, retrying backend errors until they land or shutdown fires.
    async fn write_tombstones(&mut self, stones: Vec<Tombstone>) -> Result<(), Interrupt> {
        let mut attempt = 0;
        loop {
            match self.parking.tombstone(stones.clone()).await {
                Ok(()) => {
                    self.recorder
                        .tombstones(Reason::AtMostOnceFailed, stones.len() as u64);
                    return Ok(());
                }
                Err(ParkError::Backend(error)) => {
                    tracing::warn!(partition = self.partition, %error, "writing tombstones failed, retrying");
                }
                Err(e) => return Err(e.into()),
            }
            attempt += 1;
            let delay = self.infra_delay(attempt);
            self.sleep(delay).await;
            if self.shutdown.is_cancelled() {
                tracing::error!(
                    pipeline = %self.config.pipeline,
                    partition = self.partition,
                    count = stones.len(),
                    "shutting down with unwritten tombstones"
                );
                return Ok(());
            }
        }
    }

    /// The changes of `entries` for this worker's source that target this pipeline (a backfill
    /// row may name the pipelines it is for). The rest are committed past with the batch.
    fn wanted(&self, entries: Vec<walle_core::log::LogEntry>) -> Vec<Wanted> {
        entries
            .into_iter()
            .filter(|e| {
                self.config
                    .source
                    .as_ref()
                    .is_none_or(|source| *source == e.change.source_id)
                    && e.change.origin.targets(&self.config.pipeline)
            })
            .map(|e| Wanted {
                offset: e.offset,
                key: e.change.group_key(),
                change: e.change,
            })
            .collect()
    }

    /// A change parked behind its key's head: due as soon as it becomes the head.
    fn behind(&self, w: Wanted) -> NewParked {
        NewParked {
            partition: self.partition,
            log_offset: w.offset,
            group_key: w.key,
            change: w.change,
            status: ParkedStatus::Retrying,
            attempts: 0,
            next_attempt_at: None,
            last_error: None,
        }
    }

    /// Status and next attempt time of a change whose delivery attempt number `attempts` failed.
    fn after_failure(
        &mut self,
        error: &SinkError,
        attempts: u32,
        now: i64,
    ) -> (ParkedStatus, Option<i64>) {
        let policy = self.config.failure.retry;
        let exhausted = policy.max_attempts.is_some_and(|max| attempts >= max);
        if error.class == ErrorClass::Fatal || exhausted {
            return (ParkedStatus::Dead, None);
        }
        let delay = backoff(&policy, attempts, self.jitter.next_unit());
        let at = now.saturating_add(micros(delay));
        self.next_due = Some(self.next_due.map_or(at, |t| t.min(at)));
        (ParkedStatus::Retrying, Some(at))
    }

    /// Deliver `changes` (with their group `keys`). A sink without per-message outcomes that
    /// fails a batch of several keys gets it again one key at a time (each key's changes in log
    /// order, keys in order of first appearance), so a failure is attributed to its key only.
    async fn deliver(
        &self,
        changes: &[Change],
        keys: &[Bytes],
        first_offset: Offset,
    ) -> Result<Vec<Attempt>, Interrupt> {
        let attempts = self.deliver_split(changes, keys, first_offset).await?;
        self.recorder
            .deliveries(changes, attempts.iter().map(Attempt::outcome));
        Ok(attempts)
    }

    /// One timed sink call, in a `walle.deliver` span continuing the batch's sampled traces.
    async fn call_sink(&self, batch: &[Change]) -> BatchOutcome {
        let SinkHandle::Plain(sink) = &self.sink else {
            unreachable!("exactly_once delivers through its session, never `deliver`");
        };
        let started = Instant::now();
        let outcome = sink
            .deliver(batch)
            .instrument(self.deliver_span(batch))
            .await;
        self.recorder.call(started.elapsed().as_secs_f64());
        outcome
    }

    /// A `walle.deliver` span continuing the sampled traces of `batch`.
    fn deliver_span(&self, batch: &[Change]) -> tracing::Span {
        // Empty (no allocation) unless some change was sampled.
        let traces: Vec<&str> = batch.iter().filter_map(|c| c.trace.as_deref()).collect();
        let span = deliver_span(&traces);
        if !span.is_none() {
            span.record("pipeline", self.config.pipeline.as_str());
            span.record("changes", batch.len());
        }
        span
    }

    async fn deliver_split(
        &self,
        changes: &[Change],
        keys: &[Bytes],
        first_offset: Offset,
    ) -> Result<Vec<Attempt>, Interrupt> {
        let outcome = self.call_sink(changes).await;
        if outcome.len() != changes.len() {
            return Err(Interrupt::Stop(self.wrong_length(
                first_offset,
                outcome.len(),
                changes.len(),
            )));
        }
        if self.config.per_message_outcome || outcome.iter().all(Result::is_ok) {
            return Ok(outcome.into_iter().map(Attempt::from).collect());
        }
        let mut runs: Vec<Vec<usize>> = Vec::new();
        let mut run_of: HashMap<&Bytes, usize> = HashMap::new();
        for (i, key) in keys.iter().enumerate() {
            let run = *run_of.entry(key).or_insert_with(|| {
                runs.push(Vec::new());
                runs.len() - 1
            });
            runs[run].push(i);
        }
        if runs.len() <= 1 {
            return Ok(outcome.into_iter().map(Attempt::from).collect());
        }
        let mut split: Vec<Option<Attempt>> = (0..changes.len()).map(|_| None).collect();
        for run in runs {
            if self.shutdown.is_cancelled() {
                // Not sent: the caller parks (or keeps) them without charging an attempt.
                for i in run {
                    split[i] = Some(Attempt::NotAttempted);
                }
                continue;
            }
            let batch: Vec<Change> = run.iter().map(|&i| changes[i].clone()).collect();
            let results = self.call_sink(&batch).await;
            if results.len() != batch.len() {
                return Err(Interrupt::Stop(self.wrong_length(
                    first_offset,
                    results.len(),
                    batch.len(),
                )));
            }
            for (i, result) in run.into_iter().zip(results) {
                split[i] = Some(result.into());
            }
        }
        Ok(split
            .into_iter()
            .map(|r| r.expect("every change is in exactly one run"))
            .collect())
    }

    fn wrong_length(&self, offset: Offset, got: usize, expected: usize) -> WorkerError {
        WorkerError::Fatal {
            partition: self.partition,
            offset: offset.0,
            message: format!(
                "sink {} returned {got} results for {expected} changes",
                self.sink.kind()
            ),
        }
    }

    /// Whether `entries` may be parked now. Over the limits, `discard: old` purges the oldest
    /// parked changes to make room (and allows); `discard: block` refuses, except that entries
    /// which alone exceed a limit are admitted once the store is empty (so the partition always
    /// makes progress).
    async fn make_room(&mut self, entries: &[NewParked]) -> Result<bool, Interrupt> {
        let room = self.check_room(entries).await;
        if let Ok(room) = &room {
            self.set_stalled(!room);
        }
        room
    }

    /// Open or close the stall episode: counted once when it opens, not on every held-back tick.
    fn set_stalled(&mut self, stalled: bool) {
        if self.stalled != stalled {
            self.stalled = stalled;
            self.recorder.stalled(stalled);
        }
    }

    /// Park `entries`, recording them by status.
    async fn park(&mut self, entries: Vec<NewParked>) -> Result<(), Interrupt> {
        // Before the write, so neither a failed nor an ambiguous park (it may have landed) leaves
        // the loop believing the partition is empty.
        self.nothing_parked_until = None;
        let retrying = entries
            .iter()
            .filter(|e| e.status == ParkedStatus::Retrying)
            .count();
        let dead = entries.len() - retrying;
        self.parking
            .park(&self.config.pipeline, entries, (self.clock)())
            .await?;
        self.recorder.parked(ParkedStatus::Retrying, retrying);
        self.recorder.parked(ParkedStatus::Dead, dead);
        Ok(())
    }

    async fn check_room(&mut self, entries: &[NewParked]) -> Result<bool, Interrupt> {
        let limits = self.config.failure.limits;
        let messages = entries.len() as u64;
        let bytes: u64 = entries.iter().map(|e| change_bytes(&e.change)).sum();
        let usage = self.parking.usage(&self.config.pipeline).await?;
        if usage.messages.saturating_add(messages) <= limits.max_messages
            && usage.bytes.saturating_add(bytes) <= limits.max_bytes
        {
            self.stalls = 0;
            return Ok(true);
        }
        let over = match (messages > limits.max_messages, bytes > limits.max_bytes) {
            (true, true) => Some("max_messages and max_bytes"),
            (true, false) => Some("max_messages"),
            (false, true) => Some("max_bytes"),
            (false, false) => None,
        };
        if let Some(limit) = over
            && usage.messages == 0
        {
            // These entries alone exceed the limits, so no amount of freed room would ever fit
            // them: admit them into an empty store rather than holding the partition back forever.
            tracing::warn!(
                pipeline = %self.config.pipeline,
                partition = self.partition,
                limit,
                messages,
                bytes,
                "a batch's failures alone exceed the parked-store limit; parking them anyway"
            );
            self.stalls = 0;
            return Ok(true);
        }
        match self.config.failure.discard {
            Discard::Old => {
                let purged = self
                    .parking
                    .purge_oldest(
                        &self.config.pipeline,
                        limits.max_messages.saturating_sub(messages),
                        limits.max_bytes.saturating_sub(bytes),
                        REASON_DISCARDED_OLD,
                        (self.clock)(),
                    )
                    .await?;
                self.recorder.tombstones(Reason::DiscardedOld, purged);
                tracing::warn!(
                    partition = self.partition,
                    purged,
                    "parked store full, discarded oldest changes"
                );
                self.stalls = 0;
                Ok(true)
            }
            Discard::Block => {
                let warn = self
                    .last_limit_warning
                    .is_none_or(|t| t.elapsed() >= LIMIT_WARNING_INTERVAL);
                if warn {
                    self.last_limit_warning = Some(Instant::now());
                    tracing::warn!(
                        partition = self.partition,
                        parked_messages = usage.messages,
                        parked_bytes = usage.bytes,
                        waiting = messages,
                        "parked store full (discard: block), partition held back"
                    );
                }
                Ok(false)
            }
        }
    }

    /// Commit `next` and move `from` there.
    async fn commit(&self, from: &mut Offset, next: Offset) -> Result<(), Interrupt> {
        if next > *from {
            self.log
                .commit(&self.config.group, &self.config.lease, self.partition, next)
                .await?;
            *from = next;
        }
        Ok(())
    }

    /// Wait for new log data, at most until the next due parked entry (and [`IDLE_WAIT`]).
    async fn idle(&mut self, from: Offset) -> Result<(), Interrupt> {
        let Some(timeout) = self.until_next_due(IDLE_WAIT) else {
            return Ok(());
        };
        // Data is available iff `end > from`, so wait with `after = from`.
        let started = Instant::now();
        let result = tokio::select! {
            () = self.shutdown.cancelled() => Ok(()),
            waited = self.log.wait_for(self.partition, from, timeout) => waited.map(drop).map_err(Interrupt::from),
        };
        self.recorder.phase("wait", started.elapsed());
        result
    }

    /// Sleep while held back by `discard: block`: backoff, at most [`IDLE_WAIT`] and at most
    /// until the next due parked entry (whose delivery may free space).
    async fn stall(&mut self) {
        self.stalls = self.stalls.saturating_add(1);
        let delay = self.stall_delay(self.stalls).min(IDLE_WAIT);
        if let Some(delay) = self.until_next_due(delay) {
            self.sleep(delay).await;
        }
    }

    /// `cap`, shortened to the time until the next due parked entry this worker scheduled;
    /// `None` if that entry is due already.
    fn until_next_due(&mut self, cap: Duration) -> Option<Duration> {
        let Some(due) = self.next_due else {
            return Some(cap);
        };
        let left = due.saturating_sub((self.clock)());
        if left <= 0 {
            self.next_due = None;
            return None;
        }
        Some(cap.min(Duration::from_micros(left as u64)))
    }

    /// Backoff after the `attempt`-th consecutive transient infrastructure error.
    fn infra_delay(&mut self, attempt: u32) -> Duration {
        backoff(&INFRA_RETRY, attempt, self.jitter.next_unit())
    }

    /// Backoff of the `attempt`-th consecutive held-back tick (the sink retry schedule: space
    /// frees up as parked changes are redelivered).
    fn stall_delay(&mut self, attempt: u32) -> Duration {
        backoff(&self.config.failure.retry, attempt, self.jitter.next_unit())
    }

    /// Sleep `delay`, cut short by shutdown.
    async fn sleep(&self, delay: Duration) {
        tokio::select! {
            () = self.shutdown.cancelled() => {}
            () = tokio::time::sleep(delay) => {}
        }
    }

    /// The committed offset (0 if none), retrying backend errors with backoff. `None` if shutdown
    /// fired first.
    async fn load_committed(&mut self) -> Result<Option<Offset>, WorkerError> {
        Ok(self
            .read_committed()
            .await?
            .map(|committed| committed.unwrap_or(Offset(0))))
    }

    /// The committed offset as stored (`Some(None)`: nothing committed yet), retrying backend
    /// errors with backoff. `None` if shutdown fired first.
    async fn read_committed(&mut self) -> Result<Option<Option<Offset>>, WorkerError> {
        // A lease (re)load: whatever was known about the parked store is stale.
        self.nothing_parked_until = None;
        let mut attempt = 0;
        loop {
            if self.shutdown.is_cancelled() {
                return Ok(None);
            }
            match self.log.committed(&self.config.group, self.partition).await {
                Ok(committed) => return Ok(Some(committed)),
                Err(LogError::Backend(error)) => {
                    tracing::warn!(partition = self.partition, %error, "reading committed offset failed, retrying");
                    attempt += 1;
                    let delay = self.infra_delay(attempt);
                    self.sleep(delay).await;
                }
                Err(e) => return Err(e.into()),
            }
        }
    }
}
