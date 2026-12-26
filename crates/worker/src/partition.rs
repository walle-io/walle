//! The per-partition loop. Each tick, in one task: expire old dead entries, redeliver due parked
//! runs (retry path), then deliver the next log batch (log path). Running both paths in one task,
//! retry path first, is what keeps a key's drained parked changes ahead of its newer log changes;
//! `blocked_keys` is queried after the retry path of the same tick.
//!
//! **Pause.** The pipeline's [`PauseGate`] is checked at the top of every loop iteration, before
//! the tick: between ticks no sink call, sink transaction or uncommitted batch is open, so every
//! step of a tick (expiry, redelivery, the log read) waits for the resume. Under
//! `at_least_once` the tick checks it again between the retry path and the log path, where
//! nothing is open either, so a pause that arrives during a redelivery reads no log batch. A
//! `discard: block` stall that holds a delivered batch waits with it.
//!
//! **Transform.** `wanted` drops the changes the table/op selection deselects. On the log path,
//! [`PartitionWorker::prepare`] resolves every wanted change and runs the transform, giving each
//! a [`Plan`] before delivery; only `Send` changes (transformed, a fanned-out change's outputs
//! in its slot) go to the sink, and a change's outcome is its first failed output's. Then, in log
//! order with the blocked set: `Filtered` is dropped and counted, even for a blocked key; a
//! blocked key's change is parked as read behind its head whatever its verdict (the transform
//! re-runs at redelivery); `Failed` is parked dead as read (`dead`, which blocks the key under
//! `exhausted: block`, so `prepare` holds the key's later changes of the batch too) or
//! tombstoned `transform_skipped` (`skip`) before the commit; a sink failure parks the change as
//! read, not the projected one. On the retry path each due run is walked in order: `Filtered`
//! and `skip` entries are removed (skip with a tombstone), a `dead` failure marks the entry dead
//! and leaves the rest of its run untouched this tick, and only `Deliver` entries are sent.
//! Under `at_most_once` verdicts are taken and transform failures tombstoned before the commit
//! (a crash in between duplicates a tombstone, never loses one); sink failures are tombstoned
//! after delivery, once per change.
//!
//! **Enrichment** (T5, E5). With enrichments, [`PartitionWorker::enrich`] splits the transform
//! of a batch: the selection and filter of every change, then one lookup per enrichment of the
//! distinct join values of the kept changes it matches, then the rest of the transform. A failed
//! lookup is a retryable failure of each change that needed it, never sent ([`Plan::Unsent`]):
//! parked retrying as read with the key's later changes of the batch behind it, as a sink
//! failure would be (`at_least_once`, both paths), or tombstoned `transform_failed`
//! (`at_most_once`). Under `exactly_once` it makes the whole write a retry
//! ([`Interrupt::Retry`]): nothing is parked, written or committed, *K* stays, and the tick is
//! redone after the backoff a sink transaction retry waits (E5). Without enrichments none of this runs.
//!
//! **Python** (T5 step 5, P7). With Python functions, [`PartitionWorker::python`] splits the
//! rest of the transform: the built-ins of every change, then the functions over the batch's
//! outputs in one blocking job ([`crate::python`]), then the route of each output. A function's
//! exception fails its change at stage `python` (under `on_transform_error`, as any transform
//! error); returning nothing filters it (reason `python`). A call past its timeout is abandoned
//! and never used (R2): its change is a retryable failure like a failed enrichment lookup
//! ([`Plan::Unsent`]), and the rest of the batch waits for the next tick (the plans cover only
//! the batch up to that change, and the offset moves only past them). R34: under `exactly_once`
//! a retryable Python failure (an abandoned call, a bisection out of budget) cuts the plans
//! before its change, so the changes before it are written and the next write starts at it
//! ([`Interrupt::Retry`] when nothing is before it). A whole-batch timeout of more than one
//! input charges none of them and halves the partition's Python batch for the next attempt.
//! While the pipeline's stuck calls are at their cap, a tick stops at the Python step
//! ([`Interrupt::Halted`]) and waits for one to return. Without functions none of this runs: no
//! blocking job, no extra copy.
//!
//! **Retention** (D5, D9). A partition starts where [`LogStore::join`] puts it: the committed
//! offset, or the log start for a group that has none. A log read at `x` that is `Truncated`
//! reads the group's floor `f`: above `x`, the partition records `skipped [x, f)` with the
//! floor's reason, counts it in `walle.log.discarded`, warns (once a minute), and commits `f`
//! (both `at_least_once` and `at_most_once`); otherwise it stops with
//! [`WorkerError::LogTruncated`]. Parked changes are untouched: a blocked key stays blocked, and
//! its changes in the skipped range are skipped like the rest.
//!
//! **Replay** ([`replay`]). A replay's partition is a loop of its own over the steps above (the
//! selection, the resolve, the transform with its lookups and Python functions, the sink call);
//! it shares no tick, parking or skip with live delivery.
//!
//! Under `exactly_once` the tick is [`exactly_once`]'s: same phases, but every advance of the
//! offset goes through a sink transaction.
//!
//! **Leases** (D4, D5). A partition runs under a [`PartitionLease`]: its consumer lease and, in
//! leased mode ([`Assignment::Leased`](crate::Assignment)), the lease guard whose epoch that
//! consumer lease carries. With a guard:
//! - The partition starts with [`LogStore::claim`] instead of `join` (under `exactly_once`
//!   before the sink open), so every older owner's commit and owner-fenced parking write is
//!   fenced in the system DB from then on.
//! - Every log commit and claim takes the consumer lease through [`PartitionWorker::lease`], and
//!   every parking write (and skip record) its owner fence through [`PartitionWorker::fence`];
//!   both check the guard first, so neither can be reached with an invalid guard. Every sink
//!   call (`deliver`, `open` and every reopen, `write`) checks it too, and pipeline-wide
//!   maintenance (`expire_dead`, `purge_oldest`) checks it before each call. An invalid guard
//!   stops the partition with [`WorkerError::LeaseLost`].
//! - Every sink call is raced against [`LeaseGuard::lost`]. Under `at_least_once` losing the race
//!   is a transient failure of the batch: nothing is committed or parked for it, and the retry
//!   finds the guard invalid and stops. Under `at_most_once` (committed before delivery) the
//!   batch is lost without tombstones, which the guarantee allows. Under `exactly_once` it stops
//!   the partition at once (`LeaseLost`), without reopening or resolving anything: a write whose
//!   outcome is unknown is the new owner's to reconcile at its open.
//! - A revoke is honoured at the top of the loop, where nothing is open ([`Exit::Revoked`]), and
//!   between the retries of the start-up (and reload) steps: claim, reading *W*, the sink open
//!   and settling. The loop's waits (idle, pause, stall, transient backoff) and the start-up
//!   retry backoffs end early on a revoke or a loss; the waits inside a tick end early on a
//!   loss.
//! - Pipeline-wide parking maintenance (`expire_dead` on its schedule, `purge_oldest` when a
//!   park needs room under `discard: old`) runs in every partition task, leased or not, exactly
//!   as without leases; the guard check right before each call keeps a stale member from
//!   running it. Concurrent purges from several members are safe (as from several tasks of one
//!   process), and limits and expiry never depend on one partition being healthy.
//!
//! The checks are a fast path: what makes a stale holder harmless is the claim (log commits),
//! the owner fence (parking writes, D14) and the sink session (exactly-once transactions).
//! Without a guard (`cluster.mode: single`) none of this applies and the partition behaves as
//! before leases existed.

mod exactly_once;
mod replay;

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use futures::future::BoxFuture;
use tokio_util::sync::CancellationToken;
use tracing::Instrument as _;
use walle_core::cluster::LeaseGuard;
use walle_core::control::PauseGate;
use walle_core::log::{ConsumerLease, LogError, LogStore, Offset};
use walle_core::parking::{
    Blocking, ErrorInfo, NewParked, OwnerFence, ParkError, Parked, ParkedStatus, ParkingStore,
    Tombstone, change_bytes,
};
use walle_core::retention::{Discard as LogDiscard, DiscardKind, LogRetention};
use walle_core::schema::SchemaError;
use walle_core::sink::{
    AlwaysValid, BatchOutcome, Delivery, DeliveryFence, DeliveryGuarantee, ErrorClass, SinkError,
};
use walle_core::{Change, EnrichError, EnrichErrorKind};
use walle_telemetry::trace::deliver_span;
use walle_transform::{
    Built, FilterReason, OnTransformError, Outputs, Runner, Stage, Transform, TransformError,
    Verdict,
};

use crate::policy::{Clock, Discard, INFRA_RETRY, Jitter, backoff, micros};
use crate::python::{self, Chained, Stuck};
use crate::recorder::{Outcome, Reason, Recorder};
use crate::schemas::SchemaCache;
use crate::{SinkHandle, StartGate, WorkerConfig, WorkerError};

/// Longest an idle (or held-back) partition sleeps before checking the log and the parked store
/// again; also bounds how late an operator's change to the parked store is noticed.
pub const IDLE_WAIT: Duration = Duration::from_secs(1);
/// `expire_dead` runs at most this often (measured on the worker clock).
const EXPIRY_INTERVAL_MICROS: i64 = 30_000_000;
/// The "parked store full" warning is logged at most this often.
const LIMIT_WARNING_INTERVAL: Duration = Duration::from_secs(60);
/// The "transform failed" warning is logged at most this often (per partition).
const TRANSFORM_WARNING_INTERVAL: Duration = Duration::from_secs(60);
/// The "skipped to the floor" warning is logged at most this often (per partition).
const SKIP_WARNING_INTERVAL: Duration = Duration::from_secs(60);

const REASON_DISCARDED_OLD: &str = "discarded_old";
const REASON_AT_MOST_ONCE_FAILED: &str = "at_most_once_failed";
const REASON_TRANSFORM_FAILED: &str = "transform_failed";
const REASON_TRANSFORM_SKIPPED: &str = "transform_skipped";

/// The consumer lease a partition commits, claims and fences its parking writes with, and, in
/// leased mode, the guard of the partition's lease (whose epoch `lease` carries).
#[derive(Debug, Clone)]
pub(crate) struct PartitionLease {
    pub(crate) lease: ConsumerLease,
    pub(crate) guard: Option<LeaseGuard>,
}

/// How a partition's run ended without an error.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Exit {
    /// Shutdown fired.
    Shutdown,
    /// Leased only: the coordinator asked for the lease back; the partition stopped at the top of
    /// its loop, with nothing open.
    Revoked,
}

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
    /// A retryable failure of the whole write found before anything was parked, written or
    /// committed: back off as a sink `TxnOutcome::Retry` does ([`INFRA_RETRY`]), then start the
    /// tick over from *K*. Under `exactly_once`: an enrichment lookup failed (E5), or a retryable
    /// Python failure (an abandoned call, a bisection out of budget) has nothing decided before
    /// it (R34). Under every guarantee: a whole-batch Python timeout with nothing decided before
    /// it, retried with half the Python batch (R34).
    Retry(String),
    /// The pipeline's Python calls are stuck at their cap (R2): nothing was written; wait until
    /// one returns, then start the tick over.
    Halted,
    /// Retrying cannot help: stop the run.
    Stop(WorkerError),
}

impl From<LogError> for Interrupt {
    fn from(e: LogError) -> Self {
        match e {
            LogError::Backend(e) => Self::Transient(format!("log: {e}")),
            // Only emitters return it; transient wherever it surfaces.
            e @ (LogError::Poisoned { .. } | LogError::LeaseLost { .. }) => {
                Self::Transient(format!("log: {e}"))
            }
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

impl From<WorkerError> for Interrupt {
    fn from(e: WorkerError) -> Self {
        Self::Stop(e)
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

/// What happens to one change, decided from its transform verdict before delivery.
enum Plan {
    /// Sent to the sink: its `outputs` (one, or more when the transform fans it out) are
    /// consecutive slots of [`Prepared::changes`] (or [`Retried::changes`]), in output order,
    /// each with the change's group key and log offset. They are one unit (T6): the change's
    /// outcome is its first failed output's, and a failure parks (or tombstones) the change once,
    /// as read, so redelivery sends all of its outputs again.
    Send { outputs: u32 },
    /// Not sent: its key is blocked (in the parked store, or by an earlier change of the same
    /// batch). Parked as read behind its key's head; the transform re-runs at redelivery.
    Hold,
    /// Filtered out: never delivered, counted in `walle.filtered`.
    Filtered(FilterReason),
    /// The transform failed: handled per `on_transform_error` ([`PartitionWorker::transform_failed`]).
    Failed(TransformError),
    /// An enrichment lookup it needed failed (E5): not sent, handled exactly as a sink failure
    /// with this error (parked retrying as read; tombstoned `transform_failed` under
    /// `at_most_once`). With `parks`, the key's later changes of the batch are [`Plan::Hold`].
    Unsent(SinkError),
}

/// One change between [`Runner::select_and_filter`] and the rest of the transform.
pub(crate) enum Staged {
    /// Not looked at yet: [`Runner::apply`] decides it (no enrichment in the pipeline).
    Apply(Change),
    /// Kept by the selection and filter, enriched: [`Runner::finish`] decides it.
    Finish(Change),
    /// Decided already: filtered, or failed (the filter, a `join_on`, a `required` row).
    Decided(Verdict),
    /// An enrichment lookup it needed failed.
    Unsent(SinkError),
    /// Kept by the selection and filter, but its key is blocked, so it is held whatever the rest
    /// of the transform would decide: never joined, so it neither adds keys to a lookup nor
    /// fails with it.
    Blocked(Change),
}

/// Answers [`enrich_changes`]' lookups: one per enrichment per batch.
pub(crate) trait Lookup: Sync {
    /// The rows of enrichment `name` for `keys`, by key text.
    fn lookup<'a>(
        &'a self,
        name: &'a str,
        keys: &'a [String],
    ) -> BoxFuture<'a, Result<HashMap<String, serde_json::Value>, EnrichError>>;

    /// Whether a lookup error of kind [`EnrichErrorKind::Query`] fails the changes that needed
    /// it (stage `enrich`) instead of making them retry. The worker retries every lookup error;
    /// a dry run fails on an invalid query, which a worker's start would have refused (P12).
    fn query_error_fails(&self) -> bool {
        false
    }
}

/// The worker's lookups are timed, counted and logged ([`PartitionWorker::lookup`]).
impl Lookup for PartitionWorker {
    fn lookup<'a>(
        &'a self,
        name: &'a str,
        keys: &'a [String],
    ) -> BoxFuture<'a, Result<HashMap<String, serde_json::Value>, EnrichError>> {
        Box::pin(PartitionWorker::lookup(self, name, keys))
    }
}

/// Per enrichment, one lookup of the distinct join values (canonical text, in first-seen order)
/// of the [`Staged::Finish`] changes whose table it matches, each of which gets its row (or
/// `null`) in `enriched`. An enrichment that matches no change, or only null join values, makes
/// no call. A lookup error makes every change that needed it (a non-null join value)
/// [`Staged::Unsent`] with a retryable error `enrich <name>: <message>` (or fails it, stage
/// `enrich`, for a [`EnrichErrorKind::Query`] error when [`Lookup::query_error_fails`]); a
/// `join_on` error or a missing `required` row fails the change (stage `enrich`). Other stages
/// are left as they are.
///
/// Shared by the worker ([`PartitionWorker::enrich`], whose `lookup` is timed and counted) and
/// the dry run ([`crate::chain::Chain`], whose is not), so both group lookups the same way (D6).
pub(crate) async fn enrich_changes(
    transform: &Transform,
    runner: &Runner,
    staged: &mut [Staged],
    lookup: &impl Lookup,
) {
    for (i, enrichment) in transform.enrichments().iter().enumerate() {
        let name = enrichment.name();
        // The changes it enriches (by index into `staged`) and their join values (by index
        // into `keys`, the distinct ones in first-seen order).
        let mut joins: Vec<(usize, Option<usize>)> = Vec::new();
        let mut keys: Vec<String> = Vec::new();
        let mut seen: HashMap<String, usize> = HashMap::new();
        for (j, stage) in staged.iter_mut().enumerate() {
            let Staged::Finish(change) = stage else {
                continue;
            };
            if !enrichment.matches(&change.namespace, &change.table) {
                continue;
            }
            match runner.join_value(i, change) {
                Ok(value) => {
                    let key = value.map(|key| match seen.get(&key) {
                        Some(&k) => k,
                        None => {
                            seen.insert(key.clone(), keys.len());
                            keys.push(key);
                            keys.len() - 1
                        }
                    });
                    joins.push((j, key));
                }
                Err(error) => *stage = Staged::Decided(Verdict::Failed(error)),
            }
        }
        if joins.is_empty() {
            continue;
        }
        let rows = if keys.is_empty() {
            Ok(HashMap::new())
        } else {
            lookup.lookup(name, &keys).await
        };
        for (j, value) in joins {
            let Staged::Finish(change) = &mut staged[j] else {
                unreachable!("only kept changes are joined");
            };
            let row = match (&rows, &value) {
                (_, None) => None,
                (Err(error), Some(_)) => {
                    let message = format!("enrich {name}: {}", error.message);
                    staged[j] =
                        if error.kind == EnrichErrorKind::Query && lookup.query_error_fails() {
                            Staged::Decided(Verdict::Failed(TransformError {
                                stage: Stage::Enrich,
                                message,
                            }))
                        } else {
                            Staged::Unsent(SinkError::retryable(message))
                        };
                    continue;
                }
                (Ok(rows), Some(k)) => match rows.get(&keys[*k]) {
                    Some(row) => Some(row.clone()),
                    None if enrichment.required() => {
                        staged[j] = Staged::Decided(Verdict::Failed(TransformError {
                            stage: Stage::Enrich,
                            message: format!("enrich {name}: no row for key {}", keys[*k]),
                        }));
                        continue;
                    }
                    None => None,
                },
            };
            Arc::make_mut(change.enriched.get_or_insert_with(Default::default))
                .insert(name.to_owned(), row);
        }
    }
}

/// The changes of a batch, staged for the rest of the transform, in order. Without enrichment
/// it wraps the resolved changes as they come: no allocation, no pass over the batch.
enum Stages {
    Plain(std::vec::IntoIter<Change>),
    Enriched(std::vec::IntoIter<Staged>),
}

impl Stages {
    /// The changes (by index) an enrichment lookup failed: their decision is its error. Any other
    /// change decided as an error failed retryably in its Python call.
    fn lookup_failed(&self) -> HashSet<usize> {
        match self {
            Self::Plain(_) => HashSet::new(),
            Self::Enriched(staged) => (staged.as_slice().iter().enumerate())
                .filter(|(_, stage)| matches!(stage, Staged::Unsent(_)))
                .map(|(i, _)| i)
                .collect(),
        }
    }
}

impl Iterator for Stages {
    type Item = Staged;

    fn next(&mut self) -> Option<Staged> {
        match self {
            Self::Plain(changes) => changes.next().map(Staged::Apply),
            Self::Enriched(staged) => staged.next(),
        }
    }
}

/// The rest of the transform of a batch's staged changes, one decision per change in order (or
/// fewer: see [`PartitionWorker::python`]): its verdict, or a retryable failure that kept it
/// from the sink (a lookup it needed failed, or its Python call was abandoned).
enum Decisions {
    /// No Python step: each staged change is decided as it is taken, so a cut batch transforms
    /// nothing past its cut.
    Lazy(Stages),
    /// Decided by the Python step, for the whole batch at once: each decision with what its
    /// input cost each Python function (time, outputs), recorded only when it is taken.
    Ready(std::vec::IntoIter<(Result<Verdict, SinkError>, PythonStats)>),
}

/// Per Python function: the time its calls took for one input and the outputs they returned.
type PythonStats = Vec<(Duration, u64)>;

/// A batch of wanted changes, resolved and transformed: one [`Plan`] per change in log order, and
/// the changes to send (in log order, a fanned-out change's outputs in its slot, each with the
/// change's group key and log offset).
struct Prepared {
    plans: Vec<Plan>,
    changes: Vec<Change>,
    keys: Vec<Bytes>,
    offsets: Vec<Offset>,
}

/// The retry path's plan of its due entries, one [`Plan`] per entry in order, and the changes to
/// send (transformed, in order, a fanned-out entry's outputs in its slot, each with the entry's
/// group key and log offset).
struct Retried {
    plans: Vec<Plan>,
    changes: Vec<Change>,
    keys: Vec<Bytes>,
    offsets: Vec<Offset>,
    /// Per plan, what its entry cost each Python function (empty for [`Plan::Hold`], untouched
    /// this tick). The caller hands the costs of the entries it settles or writes to
    /// [`PartitionWorker::took`], then records them ([`PartitionWorker::python_recorded`]).
    stats: Vec<PythonStats>,
}

/// Per-reason counts of filtered changes, recorded once per batch.
#[derive(Default)]
struct FilteredCount([u64; FILTER_REASONS.len()]);

/// Every [`FilterReason`], at its [`FilteredCount::index`].
const FILTER_REASONS: [FilterReason; 6] = [
    FilterReason::Table,
    FilterReason::Op,
    FilterReason::Filter,
    FilterReason::DropIf,
    FilterReason::ExplodeEmpty,
    FilterReason::Python,
];

impl FilteredCount {
    /// Exhaustive, so a new reason cannot be added without a slot here.
    const fn index(reason: FilterReason) -> usize {
        match reason {
            FilterReason::Table => 0,
            FilterReason::Op => 1,
            FilterReason::Filter => 2,
            FilterReason::DropIf => 3,
            FilterReason::ExplodeEmpty => 4,
            FilterReason::Python => 5,
        }
    }

    fn add(&mut self, reason: FilterReason) {
        self.0[Self::index(reason)] += 1;
    }

    fn record(&self, recorder: &Recorder) {
        for reason in FILTER_REASONS {
            recorder.filtered(reason, self.0[Self::index(reason)]);
        }
    }
}

pub(crate) use replay::{PartitionEnd, ReplayJob, Tally};

pub(crate) struct PartitionWorker {
    log: Arc<dyn LogStore>,
    parking: Arc<dyn ParkingStore>,
    schemas: Arc<SchemaCache>,
    sink: SinkHandle,
    config: WorkerConfig,
    partition: u32,
    /// The consumer lease (and, leased, the guard) of this partition.
    lease: PartitionLease,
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
    /// - Only this worker parks in its `(pipeline, partition)`: every park carries its owner
    ///   fence, so after a takeover the old worker's parks are refused in the store (D14), and
    ///   `load_committed` (every lease (re)load) clears this.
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
    /// Consecutive [`Interrupt::Retry`] ticks, for backoff.
    retries: u32,
    /// Consecutive held-back ticks, for backoff.
    stalls: u32,
    recorder: Recorder,
    /// Whether a `discard: block` stall episode is open (counted once, however many ticks).
    stalled: bool,
    /// The pipeline transform's per-partition state. Never called under the identity transform.
    runner: Runner,
    last_transform_warning: Option<Instant>,
    /// Transform errors not logged since the last "transform failed" warning.
    suppressed_transform_warnings: u64,
    /// Told once when this partition has its start offset.
    gate: Arc<StartGate>,
    /// The pipeline's pause (D19), checked at the top of every loop iteration.
    pause: PauseGate,
    /// Where skips to a `discard: old` floor are recorded; `None`: this partition cannot skip.
    retention: Option<Arc<dyn LogRetention>>,
    last_skip_warning: Option<Instant>,
    /// Entries skipped since the last "skipped to the floor" warning.
    unlogged_skips: u64,
    /// The pipeline's stuck Python calls (shared by its partitions).
    stuck: Arc<Stuck>,
    /// `py:<name>` per Python function, the `function` label of its transform metrics.
    python_labels: Vec<String>,
    /// The most inputs one Python run takes (R34): the read batch's `max_batch`, halved after
    /// each whole-batch timeout down to 1, and back to `max_batch` once a run completes.
    python_batch: usize,
    /// Per Python function, the time and outputs of the decisions taken since the last
    /// [`Self::transformed`], which records them.
    python_taken: PythonStats,
    /// Under `exactly_once`, the retryable Python failure that cut the last Python step's
    /// decisions (or made it a retry), R34: the retry path counts it in `walle.retries`.
    python_cut: Option<SinkError>,
    /// Whether a retryable Python failure cuts the decisions (R34): live `exactly_once`. A replay
    /// gets it as its change's decision under every guarantee, to count the attempts.
    python_cuts: bool,
    /// A replay's, for why it waits; `None` in live delivery.
    waits: Option<Arc<Tally>>,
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
        lease: PartitionLease,
        shutdown: CancellationToken,
        clock: Clock,
        jitter: Jitter,
        recorder: Recorder,
        gate: Arc<StartGate>,
        pause: PauseGate,
        retention: Option<Arc<dyn LogRetention>>,
        stuck: Arc<Stuck>,
    ) -> Self {
        let blocking = config.failure.exhausted.blocking();
        let config_max_batch = config.max_batch.max(1);
        let python_cuts = matches!(sink, SinkHandle::Transactional(_));
        let runner = config.transform.runner();
        let python_labels = config.python.as_ref().map_or_else(Vec::new, |step| {
            step.functions()
                .iter()
                .map(|f| format!("py:{}", f.name))
                .collect()
        });
        Self {
            log,
            parking,
            schemas,
            sink,
            config,
            partition,
            lease,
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
            retries: 0,
            stalls: 0,
            recorder,
            stalled: false,
            runner,
            last_transform_warning: None,
            suppressed_transform_warnings: 0,
            gate,
            pause,
            retention,
            last_skip_warning: None,
            unlogged_skips: 0,
            stuck,
            python_batch: config_max_batch,
            python_taken: vec![(Duration::ZERO, 0); python_labels.len()],
            python_cut: None,
            python_cuts,
            waits: None,
            python_labels,
        }
    }

    pub(crate) async fn run(mut self) -> Result<Exit, WorkerError> {
        let exactly_once = matches!(self.sink, SinkHandle::Transactional(_));
        let start = if exactly_once {
            self.eos_start().await?
        } else {
            self.load_committed().await?
        };
        let Some(mut from) = start else {
            return Ok(self.stopped());
        };
        self.gate.started();
        while !self.shutdown.is_cancelled() {
            // The lease boundary: between ticks, where nothing is in flight (leased only).
            if let Some(guard) = &self.lease.guard {
                if !guard.is_valid() {
                    return Err(self.lease_lost());
                }
                if guard.revoke_requested() {
                    return Ok(Exit::Revoked);
                }
            }
            // The pause gate: between ticks, where nothing is in flight (see `Worker::with_pause`).
            if self.pause.is_paused() {
                self.paused().await;
                continue;
            }
            let result = match self.tick(&mut from).await {
                Ok(Step::Busy) => Ok(()),
                Ok(Step::Idle) => self.idle(from).await,
                Ok(Step::Stalled) => {
                    self.stall().await;
                    Ok(())
                }
                Err(e) => Err(e),
            };
            let delay = match result {
                Ok(()) => {
                    self.failures = 0;
                    self.retries = 0;
                    continue;
                }
                Err(Interrupt::Stop(e)) => return Err(e),
                Err(Interrupt::Halted) => {
                    // Nothing was written; `from` stands. Wait (bounded, so the lease and the
                    // pause are looked at again) for a stuck call to return.
                    self.python_halted().await;
                    continue;
                }
                Err(Interrupt::Transient(error)) => {
                    tracing::warn!(partition = self.partition, %error, "transient error, retrying");
                    self.failures = self.failures.saturating_add(1);
                    self.infra_delay(self.failures)
                }
                Err(Interrupt::Retry(error)) => {
                    // One WARN per attempt, paced by the backoff, as for a sink retry.
                    self.retries = self.retries.saturating_add(1);
                    let delay = self.infra_delay(self.retries);
                    tracing::warn!(
                        partition = self.partition,
                        %error,
                        retry_in = ?delay,
                        "batch not written, retrying it"
                    );
                    delay
                }
            };
            self.sleep_between_ticks(delay).await;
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
        Ok(self.stopped())
    }

    /// Why the run stops without an error: a revoke (leased; nothing is open where this is
    /// asked) or shutdown.
    fn stopped(&self) -> Exit {
        let revoked = self
            .lease
            .guard
            .as_ref()
            .is_some_and(LeaseGuard::revoke_requested);
        if revoked && !self.shutdown.is_cancelled() {
            Exit::Revoked
        } else {
            Exit::Shutdown
        }
    }

    /// A start-up (or reload) retry loop gives up: shutdown fired, or (leased) the lease was
    /// revoked, so the partition stops at that boundary and releases.
    fn start_interrupted(&self) -> bool {
        self.shutdown.is_cancelled()
            || self
                .lease
                .guard
                .as_ref()
                .is_some_and(LeaseGuard::revoke_requested)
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
        // A pause that arrived during the retry path: read nothing more this tick. Nothing is
        // open here; the gate at the top of the loop waits for the resume.
        if self.pause.is_paused() {
            return Ok(Step::Busy);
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
        self.check_guard()?;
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
    /// stay as they were. The transform re-runs on each entry first (R4, see the module docs):
    /// filtered and skipped entries are removed, a dead failure stops its run like a failed
    /// delivery. Returns whether any entry left its key's head (delivered, removed, or marked dead
    /// by the transform), in which case more of the key's parked changes may already be due.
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
        if runs.first().and_then(|run| run.first()).is_none() {
            return Ok(false);
        }
        self.log
            .commit(&self.config.group, self.lease()?, self.partition, committed)
            .await?;
        let due: Vec<&Parked> = runs.iter().flatten().collect();
        let mut changes: Vec<Change> = due.iter().map(|e| e.change.clone()).collect();
        self.schemas.resolve(&mut changes).await?;
        // R4: parked entries hold the change as read, so the current transform decides now.
        let (plans, changes, keys, offsets) = if self.transforms_nothing() {
            let keys: Vec<Bytes> = due.iter().map(|e| e.group_key.clone()).collect();
            let offsets: Vec<Offset> = due.iter().map(|e| e.log_offset).collect();
            (None, changes, keys, offsets)
        } else {
            let Retried {
                plans,
                changes,
                keys,
                offsets,
                stats,
            } = self.plan_retry(&runs, changes).await?;
            // Every entry with a plan other than Hold is settled or sent this tick.
            for stats in stats {
                self.took(stats);
            }
            self.python_recorded();
            (Some(plans), changes, keys, offsets)
        };
        let mut outcome = if changes.is_empty() {
            Vec::new().into_iter()
        } else {
            self.deliver(&changes, &keys, &offsets).await?.into_iter()
        };
        let mut plans = plans.map(Vec::into_iter);

        let now = (self.clock)();
        let mut progressed = false;
        let mut filtered = FilteredCount::default();
        for run in &runs {
            let run_plans: Vec<Plan> = match plans.as_mut() {
                Some(plans) => plans.by_ref().take(run.len()).collect(),
                None => run.iter().map(|_| Plan::Send { outputs: 1 }).collect(),
            };
            // Taken per run up front: a run that stops early must not shift the next run's.
            let sent: usize = run_plans
                .iter()
                .map(|p| match p {
                    Plan::Send { outputs } => *outputs as usize,
                    _ => 0,
                })
                .sum();
            let mut attempts = outcome
                .by_ref()
                .take(sent)
                .collect::<Vec<Attempt>>()
                .into_iter();
            for (entry, plan) in run.iter().zip(run_plans) {
                let (written, stop) = match plan {
                    // After a dead entry of this run: untouched this tick.
                    Plan::Hold => break,
                    Plan::Send { outputs } => {
                        match unit(attempts.by_ref().take(outputs as usize)) {
                            // Never sent: the entry stays exactly as it was, and so does the
                            // rest of its run (like a failure, it stops the run).
                            Attempt::NotAttempted => break,
                            Attempt::Delivered => {
                                progressed = true;
                                self.recorder.retry(Outcome::Ok);
                                let fence = self.fence()?;
                                (self.parking.delivered(entry.id, Some(&fence)).await, false)
                            }
                            Attempt::Failed(error) => {
                                (self.redelivery_failed(entry, &error, now).await?, true)
                            }
                        }
                    }
                    // Its enrichment lookup failed: a failed attempt that never reached the
                    // sink. Like a failure, it stops the run.
                    Plan::Unsent(error) => {
                        (self.redelivery_failed(entry, &error, now).await?, true)
                    }
                    plan => {
                        progressed = true;
                        self.retry_unsent(entry, plan, now, &mut filtered).await?
                    }
                };
                self.entry_written(written)?;
                if stop {
                    // The key is blocked at this entry again; the rest of its run is untouched.
                    break;
                }
            }
        }
        filtered.record(&self.recorder);
        Ok(progressed)
    }

    /// A redelivery attempt of `entry` failed with `error` (at the sink, or its enrichment
    /// lookup): count it, and mark the entry retrying (or dead) with one more attempt. Fails only
    /// when the lease guard is invalid (nothing written).
    async fn redelivery_failed(
        &mut self,
        entry: &Parked,
        error: &SinkError,
        now: i64,
    ) -> Result<Result<(), ParkError>, Interrupt> {
        self.recorder.retry(Outcome::failed(error));
        let attempts = entry.attempts.saturating_add(1);
        let (status, next) = self.after_failure(error, attempts, now);
        tracing::debug!(
            partition = self.partition,
            offset = entry.log_offset.0,
            attempts,
            ?status,
            %error,
            "redelivery failed"
        );
        let fence = self.fence()?;
        Ok(self
            .parking
            .failed(
                entry.id,
                status,
                attempts,
                next,
                error.message.clone(),
                ErrorInfo::sink(error),
                now,
                Some(&fence),
            )
            .await)
    }

    /// Retry path, non-identity transform: the plan of each due entry (`changes`, resolved, one
    /// per entry of `runs` in order) and the transformed changes to send with their group keys
    /// and log offsets.
    /// Per run, in order: a `Failed` entry whose pipeline parks it dead stops the run there (its
    /// later entries are [`Plan::Hold`], untouched this tick), so nothing of the key is sent past
    /// it; so does an entry whose enrichment lookup failed, or whose Python call was abandoned
    /// ([`Plan::Unsent`]). After an abandoned call every later entry is [`Plan::Hold`].
    async fn plan_retry(
        &mut self,
        runs: &[Vec<Parked>],
        changes: Vec<Change>,
    ) -> Result<Retried, Interrupt> {
        let dead = self.config.transform.on_transform_error() == OnTransformError::Dead;
        let started = Instant::now();
        let mut plans = Vec::with_capacity(changes.len());
        let first = self
            .config
            .python
            .is_some()
            .then(|| runs.iter().flatten().map(|e| e.log_offset).min())
            .flatten();
        let mut decisions = self.decisions(changes, |_| false, first).await?;
        let (mut send, mut keys, mut offsets) = (Vec::new(), Vec::new(), Vec::new());
        let mut costs = Vec::with_capacity(plans.capacity());
        for run in runs {
            let mut stopped = false;
            for entry in run {
                let (decision, cost) = match self.next_decision(&mut decisions) {
                    Some((decision, cost)) => (Some(decision), cost),
                    None => (None, PythonStats::new()),
                };
                // An entry held this tick is decided again at the next: its cost is not taken.
                costs.push(if stopped || decision.is_none() {
                    PythonStats::new()
                } else {
                    cost
                });
                plans.push(match decision {
                    _ if stopped => Plan::Hold,
                    // Past an abandoned Python call: untouched this tick.
                    None => Plan::Hold,
                    Some(decision) => match decision {
                        Ok(Verdict::Filtered(reason)) => Plan::Filtered(reason),
                        Ok(Verdict::Failed(error)) => {
                            stopped = dead;
                            Plan::Failed(error)
                        }
                        Err(error) => {
                            stopped = true;
                            Plan::Unsent(error)
                        }
                        Ok(Verdict::Deliver(outputs)) => Plan::Send {
                            outputs: slot(
                                outputs,
                                &entry.group_key,
                                entry.log_offset,
                                (&mut send, &mut keys, &mut offsets),
                            ),
                        },
                    },
                });
            }
        }
        self.transformed(started);
        Ok(Retried {
            plans,
            changes: send,
            keys,
            offsets,
            stats: costs,
        })
    }

    /// Retry path: act on a due entry the transform kept from the sink. `Filtered` is removed
    /// and counted in `filtered`; `Failed` is handled per `on_transform_error`: removed with a
    /// `transform_skipped` tombstone (`skip`), or marked dead with one more attempt and
    /// `last_error` "<stage>: <message>" (`dead`), which stops its run (the `bool`). Fails only
    /// when the lease guard is invalid (nothing written).
    async fn retry_unsent(
        &mut self,
        entry: &Parked,
        plan: Plan,
        now: i64,
        filtered: &mut FilteredCount,
    ) -> Result<(Result<(), ParkError>, bool), Interrupt> {
        let fence = self.fence()?;
        Ok(match plan {
            Plan::Filtered(reason) => {
                filtered.add(reason);
                (self.parking.delivered(entry.id, Some(&fence)).await, false)
            }
            Plan::Failed(error) => match self.transform_failed(entry.log_offset, &error) {
                OnTransformError::Skip => (self.remove_skipped(entry, now, &fence).await, false),
                OnTransformError::Dead => {
                    let written = self
                        .parking
                        .failed(
                            entry.id,
                            ParkedStatus::Dead,
                            entry.attempts.saturating_add(1),
                            None,
                            error.to_string(),
                            ErrorInfo::transform(),
                            now,
                            Some(&fence),
                        )
                        .await;
                    (written, true)
                }
            },
            Plan::Send { .. } | Plan::Hold | Plan::Unsent(_) => {
                unreachable!("sent, held and unsent entries are not settled here")
            }
        })
    }

    /// The result of updating a parked entry on the retry path: an entry an operator removed (or
    /// skipped) meanwhile has nothing left to update.
    fn entry_written(&self, written: Result<(), ParkError>) -> Result<(), Interrupt> {
        match written {
            Ok(()) => Ok(()),
            Err(ParkError::NotFound(id)) => {
                tracing::debug!(partition = self.partition, id, "parked entry already gone");
                Ok(())
            }
            Err(e) => Err(e.into()),
        }
    }

    /// Write the `transform_skipped` tombstones of a log batch, before the commit (or the
    /// transaction) past it: a crash in between re-reads the batch and writes them again, never
    /// loses them.
    async fn write_skipped(&self, skipped: Vec<Tombstone>) -> Result<(), Interrupt> {
        if skipped.is_empty() {
            return Ok(());
        }
        let count = skipped.len() as u64;
        self.parking
            .tombstone(skipped, Some(&self.fence()?))
            .await?;
        self.recorder.tombstones(Reason::TransformSkipped, count);
        Ok(())
    }

    /// Remove a parked entry whose transform failed under `on_transform_error: skip`, with a
    /// `transform_skipped` tombstone.
    async fn remove_skipped(
        &self,
        entry: &Parked,
        now: i64,
        fence: &OwnerFence,
    ) -> Result<(), ParkError> {
        let removed = self
            .parking
            .remove(
                &self.config.pipeline,
                &[entry.id],
                REASON_TRANSFORM_SKIPPED,
                now,
                Some(fence),
            )
            .await?;
        self.recorder.tombstones(Reason::TransformSkipped, removed);
        Ok(())
    }

    /// Read the next batch, deliver what is not blocked, park the rest, commit past it all.
    async fn log_path(
        &mut self,
        from: &mut Offset,
        retried: bool,
        may_be_parked: bool,
    ) -> Result<Step, Interrupt> {
        let started = Instant::now();
        let read = self
            .log
            .read(self.partition, *from, self.config.max_batch)
            .await;
        self.recorder.phase("read", started.elapsed());
        let entries = match read {
            Ok(entries) => entries,
            Err(LogError::Truncated { start, .. }) => return self.skip_to_floor(from, start).await,
            Err(e) => return Err(e.into()),
        };
        let Some(last) = entries.last() else {
            return Ok(if retried { Step::Busy } else { Step::Idle });
        };
        let mut read_end = Offset(last.offset.0 + 1);
        let (wanted, deselected) = self.wanted(entries);

        let mut park = Vec::new();
        let mut skipped = Vec::new();
        if !wanted.is_empty() {
            let mut blocked = self.blocked(&wanted, may_be_parked).await?;
            let prepared = self.prepare(&wanted, &blocked, true, None).await?;
            // Past an abandoned Python call the batch is read again next tick.
            if let Some(w) = wanted.get(prepared.plans.len()) {
                read_end = w.offset;
            }
            let mut outcome = HashMap::new();
            if !prepared.offsets.is_empty() {
                let started = Instant::now();
                let results = self
                    .deliver(&prepared.changes, &prepared.keys, &prepared.offsets)
                    .await?;
                self.recorder.phase("deliver", started.elapsed());
                outcome = per_change(&prepared.offsets, results);
            }

            // In log order: a change of a blocked key is parked (as read) behind its key's head;
            // the first failure of a key parks it as that key's head and blocks the key from there
            // on. What the sink got was the transformed change; what is parked is the change as
            // read, so the transform re-runs at redelivery (R4).
            let now = (self.clock)();
            let mut filtered = FilteredCount::default();
            for (w, plan) in wanted.into_iter().zip(prepared.plans) {
                match plan {
                    Plan::Filtered(reason) => {
                        filtered.add(reason);
                        continue;
                    }
                    Plan::Hold => {
                        park.push(self.behind(w));
                        continue;
                    }
                    // Blocked by a failure earlier in this batch.
                    _ if blocked.contains(&w.key) => {
                        park.push(self.behind(w));
                        continue;
                    }
                    Plan::Failed(error) => {
                        match self.transform_failed(w.offset, &error) {
                            OnTransformError::Dead => {
                                if self.blocking == Blocking::DeadBlocks {
                                    blocked.insert(w.key.clone());
                                }
                                park.push(self.dead_parked(w, &error));
                            }
                            OnTransformError::Skip => skipped.push(self.tombstone(
                                w.offset,
                                w.key,
                                REASON_TRANSFORM_SKIPPED,
                                now,
                            )),
                        }
                        continue;
                    }
                    // Its enrichment lookup failed: parked as if the sink had failed it.
                    Plan::Unsent(error) => {
                        let (status, next) = self.after_failure(&error, 1, now);
                        blocked.insert(w.key.clone());
                        park.push(NewParked {
                            status,
                            attempts: 1,
                            next_attempt_at: next,
                            error_info: ErrorInfo::sink(&error),
                            last_error: Some(error.message),
                            ..self.behind(w)
                        });
                        continue;
                    }
                    Plan::Send { .. } => {}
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
                    error_info: ErrorInfo::sink(&error),
                    last_error: Some(error.message),
                });
            }
            filtered.record(&self.recorder);
        }

        self.deselected(deselected, read_end);
        self.write_skipped(skipped).await?;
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
        let read = self
            .log
            .read(self.partition, *from, self.config.max_batch)
            .await;
        self.recorder.phase("read", started.elapsed());
        let entries = match read {
            Ok(entries) => entries,
            Err(LogError::Truncated { start, .. }) => return self.skip_to_floor(from, start).await,
            Err(e) => return Err(e.into()),
        };
        let Some(last) = entries.last() else {
            return Ok(Step::Idle);
        };
        let mut read_end = Offset(last.offset.0 + 1);
        let (wanted, deselected) = self.wanted(entries);
        // Resolved and transformed before the commit: an error after it would lose the batch.
        let prepared = self.prepare(&wanted, &HashSet::new(), false, None).await?;
        // Past an abandoned Python call the batch is read again next tick.
        if let Some(w) = wanted.get(prepared.plans.len()) {
            read_end = w.offset;
        }
        self.deselected(deselected, read_end);

        // Transform failures are known now: tombstoned before the commit, so a crash in between
        // writes them again rather than losing them.
        let now = (self.clock)();
        let mut filtered = FilteredCount::default();
        let (mut failed, mut skipped) = (Vec::new(), Vec::new());
        for (w, plan) in wanted.iter().zip(&prepared.plans) {
            match plan {
                Plan::Filtered(reason) => filtered.add(*reason),
                Plan::Failed(error) => match self.transform_failed(w.offset, error) {
                    OnTransformError::Dead => failed.push(self.tombstone(
                        w.offset,
                        w.key.clone(),
                        REASON_TRANSFORM_FAILED,
                        now,
                    )),
                    OnTransformError::Skip => skipped.push(self.tombstone(
                        w.offset,
                        w.key.clone(),
                        REASON_TRANSFORM_SKIPPED,
                        now,
                    )),
                },
                // R2: an enrichment lookup failure is tombstoned `transform_failed`.
                Plan::Unsent(_) => failed.push(self.tombstone(
                    w.offset,
                    w.key.clone(),
                    REASON_TRANSFORM_FAILED,
                    now,
                )),
                Plan::Send { .. } | Plan::Hold => {}
            }
        }
        filtered.record(&self.recorder);
        let tombstoning = !failed.is_empty() || !skipped.is_empty();
        if !failed.is_empty() {
            self.write_tombstones(failed, Reason::TransformFailed)
                .await?;
        }
        if !skipped.is_empty() {
            self.write_tombstones(skipped, Reason::TransformSkipped)
                .await?;
        }
        if tombstoning && self.shutdown.is_cancelled() {
            // `write_tombstones` gives up on shutdown: they may be unwritten, so do not commit
            // past them (the batch is read again on restart).
            return Ok(Step::Busy);
        }

        let started = Instant::now();
        if !self.commit_before_delivery(*from, read_end).await? {
            return Ok(Step::Busy); // shutdown
        }
        self.recorder.phase("commit", started.elapsed());
        *from = read_end;

        let Prepared {
            changes,
            keys,
            offsets,
            ..
        } = prepared;
        let Some(&first) = offsets.first() else {
            return Ok(Step::Busy);
        };
        let started = Instant::now();
        let outcome = self.call_sink(&changes, &offsets).await?;
        self.recorder.phase("deliver", started.elapsed());
        let now = (self.clock)();
        // One tombstone per change, however many of its outputs failed (they are consecutive).
        let stones = |failed: &mut dyn Iterator<Item = (&Offset, &Bytes)>| -> Vec<Tombstone> {
            let mut stones: Vec<Tombstone> = failed
                .map(|(offset, key)| {
                    self.tombstone(*offset, key.clone(), REASON_AT_MOST_ONCE_FAILED, now)
                })
                .collect();
            stones.dedup_by_key(|stone| stone.log_offset);
            stones
        };
        if outcome.len() != changes.len() {
            // Which changes were delivered is unknown: record them all as possibly lost.
            let stones = stones(&mut offsets.iter().zip(&keys));
            self.write_tombstones(stones, Reason::AtMostOnceFailed)
                .await?;
            return Err(Interrupt::Stop(self.wrong_length(
                first,
                outcome.len(),
                changes.len(),
            )));
        }
        self.recorder
            .deliveries(&changes, outcome.iter().map(|r| Some(Outcome::of(r))));
        let stones = stones(
            &mut offsets
                .iter()
                .zip(&keys)
                .zip(&outcome)
                .filter(|(_, r)| r.is_err())
                .map(|(sent, _)| sent),
        );
        if !stones.is_empty() {
            tracing::warn!(
                partition = self.partition,
                failed = stones.len(),
                "at_most_once delivery failed, dropping"
            );
            self.write_tombstones(stones, Reason::AtMostOnceFailed)
                .await?;
        }
        Ok(Step::Busy)
    }

    /// Commit `next` before delivering under `at_most_once`, as [`Self::commit_known`] does.
    /// Returns `false` if shutdown fired first.
    async fn commit_before_delivery(
        &mut self,
        from: Offset,
        next: Offset,
    ) -> Result<bool, Interrupt> {
        if self.commit_known(next).await? {
            return Ok(true);
        }
        tracing::error!(
            pipeline = %self.config.pipeline,
            partition = self.partition,
            from = from.0,
            next = next.0,
            "shutting down with an at_most_once commit of unknown outcome: if it landed, \
             changes [from, next) were neither delivered nor tombstoned"
        );
        Ok(false)
    }

    /// Commit `next`. A backend error leaves it unknown whether the commit landed, so it is
    /// retried until it is known to have (re-reading the committed offset), never assumed:
    /// assuming either way could skip changes silently, or redo work that must happen once.
    /// Returns `false` if shutdown fired after a failed attempt (the outcome is then unknown).
    async fn commit_known(&mut self, next: Offset) -> Result<bool, Interrupt> {
        let mut attempt = 0;
        loop {
            let error = match self
                .log
                .commit(&self.config.group, self.lease()?, self.partition, next)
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
                return Ok(false);
            }
            match self.log.committed(&self.config.group, self.partition).await {
                Ok(Some(committed)) if committed >= next => return Ok(true),
                Ok(_) | Err(LogError::Backend(_)) => {}
                Err(e) => return Err(e.into()),
            }
        }
    }

    /// `at_least_once` and `at_most_once`: the read at `from` was `Truncated` (the log starts at
    /// `start`). Skip to the group's floor ([`Self::discard_to_floor`]) and commit it.
    async fn skip_to_floor(&mut self, from: &mut Offset, start: u64) -> Result<Step, Interrupt> {
        // The lease check (a no-op commit): a worker another one took over must not record a
        // skip.
        self.log
            .commit(&self.config.group, self.lease()?, self.partition, *from)
            .await?;
        let Some(floor) = self.discard_to_floor(*from, start).await? else {
            return Ok(Step::Busy); // shutdown
        };
        if self.commit_known(floor).await? {
            *from = floor;
        }
        Ok(Step::Busy)
    }

    /// The read at `x` was `Truncated` (the log starts at `start`). If the group's `discard: old`
    /// floor `f` is above `x`, record `skipped [x, f)` with the floor's reason (retrying backend
    /// errors), count it in `walle.log.discarded` and warn (at most once a minute), then return
    /// `f` for the caller to commit; `None` if shutdown fired while recording. A truncation no
    /// floor explains stops the run with [`WorkerError::LogTruncated`].
    ///
    /// Recorded before the commit, so a crash in between records the range again on restart (a
    /// duplicate record, never a missing one).
    async fn discard_to_floor(
        &mut self,
        x: Offset,
        start: u64,
    ) -> Result<Option<Offset>, Interrupt> {
        let floor = self
            .log
            .floor(&self.config.group, self.partition)
            .await?
            .filter(|floor| floor.offset > x);
        let Some(floor) = floor else {
            return Err(Interrupt::Stop(WorkerError::LogTruncated {
                partition: self.partition,
                offset: x.0,
                start,
            }));
        };
        let Some(retention) = self.retention.clone() else {
            return Err(Interrupt::Stop(WorkerError::Misconfigured(format!(
                "pipeline {}: offset {} of partition {} is below its discard floor {} but the \
                 worker has no retention store to record the skip",
                self.config.pipeline, x.0, self.partition, floor.offset.0
            ))));
        };
        let entries = floor.offset.0 - x.0;
        let discard = LogDiscard {
            pipeline: self.config.pipeline.clone(),
            // The store records the namespace of the group's row.
            namespace: None,
            partition: self.partition,
            from: x,
            to: floor.offset,
            entries,
            kind: DiscardKind::Skipped,
            reason: floor.reason,
            at: 0,
        };
        let mut attempt = 0;
        loop {
            match retention.record_skip(&discard, Some(&self.fence()?)).await {
                Ok(()) => break,
                Err(LogError::Backend(error)) => {
                    tracing::warn!(partition = self.partition, %error, "recording a skip failed, retrying");
                }
                Err(e) => return Err(e.into()),
            }
            attempt += 1;
            let delay = self.infra_delay(attempt);
            self.sleep(delay).await;
            if self.shutdown.is_cancelled() {
                return Ok(None);
            }
        }
        self.recorder.discarded(floor.reason, entries);
        self.unlogged_skips += entries;
        let now = Instant::now();
        if self
            .last_skip_warning
            .is_none_or(|at| now.duration_since(at) >= SKIP_WARNING_INTERVAL)
        {
            tracing::warn!(
                pipeline = %self.config.pipeline,
                partition = self.partition,
                from = x.0,
                to = floor.offset.0,
                reason = floor.reason.as_str(),
                skipped = self.unlogged_skips,
                "the pipeline's backlog reached {} (discard: old): skipped log entries [{}, {}) \
                 its floor discarded",
                floor.reason.as_str(),
                x.0,
                floor.offset.0
            );
            self.last_skip_warning = Some(now);
            self.unlogged_skips = 0;
        }
        Ok(Some(floor.offset))
    }

    /// Write tombstones (all for `reason`), retrying backend errors until they land or shutdown
    /// fires.
    async fn write_tombstones(
        &mut self,
        stones: Vec<Tombstone>,
        reason: Reason,
    ) -> Result<(), Interrupt> {
        let mut attempt = 0;
        loop {
            match self
                .parking
                .tombstone(stones.clone(), Some(&self.fence()?))
                .await
            {
                Ok(()) => {
                    self.recorder.tombstones(reason, stones.len() as u64);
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
    /// row may name the pipelines it is for) and that the pipeline's table and op selection
    /// keeps. The rest are committed past with the batch; the deselected ones (log offset and
    /// reason) are for [`Self::deselected`] to count once the commit's end is known.
    fn wanted(
        &self,
        entries: Vec<walle_core::log::LogEntry>,
    ) -> (Vec<Wanted>, Vec<(Offset, FilterReason)>) {
        let mut deselected = Vec::new();
        let wanted = self.select(entries, |offset, reason| deselected.push((offset, reason)));
        (wanted, deselected)
    }

    /// Counts in `walle.filtered` the `deselected` changes below `end`, where the commit stops:
    /// past a cut (an abandoned Python call), they are read, and counted, again next tick.
    fn deselected(&self, deselected: Vec<(Offset, FilterReason)>, end: Offset) {
        if deselected.is_empty() {
            return;
        }
        let mut filtered = FilteredCount::default();
        for (_, reason) in deselected.into_iter().filter(|(offset, _)| *offset < end) {
            filtered.add(reason);
        }
        filtered.record(&self.recorder);
    }

    /// [`Self::wanted`], leaving the count of the deselected changes to the caller: `deselected`
    /// gets the log offset and reason of each.
    fn select(
        &self,
        entries: Vec<walle_core::log::LogEntry>,
        mut deselected: impl FnMut(Offset, FilterReason),
    ) -> Vec<Wanted> {
        let transform = &self.config.transform;
        let selecting = !transform.is_identity();
        entries
            .into_iter()
            .filter(|e| {
                self.config
                    .source
                    .as_ref()
                    .is_none_or(|source| *source == e.change.source_id)
                    && e.change.origin.targets(&self.config.pipeline)
            })
            .filter(|e| {
                let Err(reason) = (if selecting {
                    transform.selects(&e.change)
                } else {
                    Ok(())
                }) else {
                    return true;
                };
                deselected(e.offset, reason);
                false
            })
            .map(|e| Wanted {
                offset: e.offset,
                key: e.change.group_key(),
                change: e.change,
            })
            .collect()
    }

    /// Resolve the schemas of `wanted` (their changes as read) and run the transform: one
    /// [`Plan`] per change, and the changes to send. A change whose key is in `blocked` is
    /// [`Plan::Hold`] unless it is filtered. With `parks` (the pipeline parks failures) and
    /// `on_transform_error: dead` under `exhausted: block`, a failed change also holds its key's
    /// later changes in the batch, since it will be parked dead as the key's head.
    ///
    /// With a `budget` (outputs), it stops before the first change to send whose outputs would
    /// bring the changes to send past it, or, once the budget is full, before a change whose
    /// lookup failed: the plans then cover only a prefix of `wanted`, and only
    /// that prefix is recorded as read. The first change to send always fits when no change
    /// has more outputs than the budget. The transform runs change by change, so past that prefix
    /// it ran only on the change that marks the cut; the next write transforms the rest.
    ///
    /// The plans also cover only a prefix of `wanted` when a Python call was abandoned (R2): the
    /// change in that call is [`Plan::Unsent`], and the changes after it wait for the next tick.
    ///
    /// Under the identity transform (and no Python functions) only the changes to send are
    /// cloned and resolved, and the runner is not called.
    async fn prepare(
        &mut self,
        wanted: &[Wanted],
        blocked: &HashSet<Bytes>,
        parks: bool,
        budget: Option<usize>,
    ) -> Result<Prepared, Interrupt> {
        let mut plans = Vec::with_capacity(wanted.len());
        let (mut keys, mut offsets) = (Vec::new(), Vec::new());
        if self.transforms_nothing() {
            let mut changes = Vec::new();
            for w in wanted {
                if blocked.contains(&w.key) {
                    plans.push(Plan::Hold);
                    continue;
                }
                if budget.is_some_and(|budget| changes.len() >= budget) {
                    break;
                }
                plans.push(Plan::Send { outputs: 1 });
                changes.push(w.change.clone());
                keys.push(w.key.clone());
                offsets.push(w.offset);
            }
            self.resolve(&mut changes).await?;
            self.recorder.read(&changes);
            return Ok(Prepared {
                plans,
                changes,
                keys,
                offsets,
            });
        }

        let mut resolved: Vec<Change> = wanted.iter().map(|w| w.change.clone()).collect();
        self.resolve(&mut resolved).await?;
        let started = Instant::now();
        let dead_blocks = parks
            && self.config.transform.on_transform_error() == OnTransformError::Dead
            && self.blocking == Blocking::DeadBlocks;
        let mut held: HashSet<&Bytes> = HashSet::new();
        let mut changes = Vec::new();
        let first = wanted.first().map(|w| w.offset);
        let mut decisions = self
            .decisions(resolved, |i| blocked.contains(&wanted[i].key), first)
            .await?;
        for w in wanted {
            let Some((decision, stats)) = self.next_decision(&mut decisions) else {
                // A Python call was abandoned: the rest waits for the next tick.
                break;
            };
            // Past the R10 cut (the arms below that `break`) the change is left to the next
            // write, which counts its cost.
            let cut = match &decision {
                Ok(Verdict::Filtered(_) | Verdict::Failed(_)) => false,
                _ if blocked.contains(&w.key) || held.contains(&w.key) => false,
                Err(_) => budget.is_some_and(|budget| changes.len() >= budget),
                Ok(Verdict::Deliver(outputs)) => {
                    budget.is_some_and(|budget| changes.len() + outputs.len() > budget)
                }
            };
            if !cut {
                self.took(stats);
            }
            plans.push(match decision {
                Ok(Verdict::Filtered(reason)) => Plan::Filtered(reason),
                _ if blocked.contains(&w.key) || held.contains(&w.key) => Plan::Hold,
                Ok(Verdict::Failed(error)) => {
                    if dead_blocks {
                        held.insert(&w.key);
                    }
                    Plan::Failed(error)
                }
                // Past the R10 cut (the budget is full): a failed lookup only this change
                // needed must not hold back the prefix; the next write looks it up again.
                Err(_) if budget.is_some_and(|budget| changes.len() >= budget) => break,
                // Parked retrying as the key's head: its later changes must not pass it.
                Err(error) => {
                    if parks {
                        held.insert(&w.key);
                    }
                    Plan::Unsent(error)
                }
                Ok(Verdict::Deliver(outputs))
                    if budget.is_some_and(|budget| changes.len() + outputs.len() > budget) =>
                {
                    break;
                }
                Ok(Verdict::Deliver(outputs)) => Plan::Send {
                    outputs: slot(
                        outputs,
                        &w.key,
                        w.offset,
                        (&mut changes, &mut keys, &mut offsets),
                    ),
                },
            });
        }
        self.transformed(started);
        self.recorder.read(&changes);
        Ok(Prepared {
            plans,
            changes,
            keys,
            offsets,
        })
    }

    /// Resolve the schemas of `changes` (phase `resolve`); nothing to do for none.
    async fn resolve(&self, changes: &mut [Change]) -> Result<(), Interrupt> {
        if changes.is_empty() {
            return Ok(());
        }
        let started = Instant::now();
        self.schemas.resolve(changes).await?;
        self.recorder.phase("resolve", started.elapsed());
        Ok(())
    }

    /// Whether nothing is to be transformed: the identity transform and no Python functions.
    fn transforms_nothing(&self) -> bool {
        self.config.transform.is_identity() && self.config.python.is_none()
    }

    /// The rest of the transform of resolved `changes` (see [`Self::stage`] for `blocked`), to be
    /// taken with [`Self::next_decision`]. Without Python functions it is decided change by change
    /// as it is taken, at no extra cost; with them, by [`Self::python`] (`first`: the batch's
    /// first log offset, for its logs).
    async fn decisions(
        &mut self,
        changes: Vec<Change>,
        blocked: impl Fn(usize) -> bool,
        first: Option<Offset>,
    ) -> Result<Decisions, Interrupt> {
        let stages = self.stage(changes, &blocked).await;
        self.staged_decisions(stages, blocked, first).await
    }

    /// [`Self::decisions`] of changes staged already.
    async fn staged_decisions(
        &mut self,
        stages: Stages,
        blocked: impl Fn(usize) -> bool,
        first: Option<Offset>,
    ) -> Result<Decisions, Interrupt> {
        if self.config.python.is_none() {
            return Ok(Decisions::Lazy(stages));
        }
        let decided = self.python(stages, &blocked, first).await?;
        Ok(Decisions::Ready(decided.into_iter()))
    }

    /// The next change's decision, with what its input cost each Python function; `None` once
    /// the batch's are taken. The caller hands the cost to [`Self::took`] for a change it keeps,
    /// so a change past a cut (the R10 budget, a Python retry under `exactly_once`) is counted
    /// only by the write that takes it.
    fn next_decision(
        &mut self,
        decisions: &mut Decisions,
    ) -> Option<(Result<Verdict, SinkError>, PythonStats)> {
        match decisions {
            Decisions::Lazy(stages) => stages
                .next()
                .map(|staged| (self.decide(staged), PythonStats::new())),
            Decisions::Ready(decided) => decided.next(),
        }
    }

    /// A kept change's Python cost (from [`Self::next_decision`]), recorded by
    /// [`Self::transformed`].
    fn took(&mut self, stats: PythonStats) {
        for (taken, (elapsed, outputs)) in self.python_taken.iter_mut().zip(stats) {
            taken.0 += elapsed;
            taken.1 += outputs;
        }
    }

    /// The built-ins, the Python step (T5 step 5) and the route of a batch's staged changes, one
    /// decision per change in order, each with what its input cost each Python function. The
    /// built-in outputs of every change that is kept and not `blocked` go through the functions in
    /// one blocking job ([`python::run`]), at most [`Self::python_batch`] inputs of them: the
    /// decisions stop before the next one (R34), and the rest of the batch waits for the next
    /// tick. A function returning nothing filters the change (reason `python`), and one that fails
    /// fails it (stage `python`, under `on_transform_error`). The functions' outputs are routed
    /// after it.
    ///
    /// When a call is abandoned past its timeout (R2), the change in it is a retryable failure,
    /// and the decisions stop after it: the rest of the batch waits for the next tick. A
    /// whole-batch timeout (a pipeline with a batch function, whose abandoned call leaves no
    /// input with a result) of more than one input charges no input: the decisions stop before
    /// the first input sent, and the Python batch size halves for the next attempt (R34), down to
    /// one input, where a timeout is charged to that input as above. A batch call of more than
    /// one change that the step killed past its timeout (plan 16e) is handled the same way,
    /// with nothing stuck. While the pipeline's stuck calls are at their cap, no call is made:
    /// [`Interrupt::Halted`].
    ///
    /// Under `exactly_once` a retryable Python failure (an abandoned call, a bisection out of
    /// budget) cuts the decisions before its change, as the R10 cut does: the changes before it
    /// are written and the read resumes at it (R34). When nothing is decided before it, the write
    /// is a retry ([`Interrupt::Retry`]), as for a whole-batch timeout with nothing before it.
    async fn python(
        &mut self,
        stages: Stages,
        blocked: impl Fn(usize) -> bool,
        first: Option<Offset>,
    ) -> Result<Vec<(Result<Verdict, SinkError>, PythonStats)>, Interrupt> {
        /// A change before the Python step: decided already, or waiting for its outputs.
        enum Pending {
            Decided(Result<Verdict, SinkError>),
            Python(walle_transform::Routing),
        }
        let step = Arc::clone(self.config.python.as_ref().expect("a Python step"));
        self.python_cut = None;
        let mut pending = Vec::new();
        let mut inputs = Vec::new();
        for (i, staged) in stages.enumerate() {
            // R34: the run is full; the rest of the batch waits for the next tick.
            if inputs.len() >= self.python_batch {
                break;
            }
            let built = match staged {
                Staged::Apply(change) => match self.runner.select_and_filter(&change) {
                    Some(verdict) => Err(verdict),
                    None => self.runner.builtins(change, true),
                },
                Staged::Finish(change) => self.runner.builtins(change, true),
                Staged::Decided(verdict) => Err(verdict),
                Staged::Unsent(error) => {
                    pending.push(Pending::Decided(Err(error)));
                    continue;
                }
                // Held for its blocked key whatever its verdict; never sent to Python.
                Staged::Blocked(change) => Ok(Built {
                    outputs: Outputs::One(change),
                    routing: walle_transform::Routing::default(),
                }),
            };
            pending.push(match built {
                Err(verdict) => Pending::Decided(Ok(verdict)),
                // Not sent: a placeholder (the caller holds it; the transform re-runs later).
                Ok(built) if blocked(i) => Pending::Decided(Ok(Verdict::Deliver(built.outputs))),
                Ok(Built { outputs, routing }) => {
                    inputs.push(outputs.into_iter().collect::<Vec<_>>());
                    Pending::Python(routing)
                }
            });
        }
        if inputs.is_empty() {
            return Ok(pending
                .into_iter()
                .map(|p| match p {
                    Pending::Decided(decision) => (decision, PythonStats::new()),
                    Pending::Python(_) => unreachable!("no input went to Python"),
                })
                .collect());
        }
        if self.stuck.at_cap() {
            return Err(Interrupt::Halted);
        }
        let sent = inputs.len();
        let gauge = self.recorder.stuck_calls();
        let ran = python::run(&step, inputs, self.config.route_fields, &self.stuck, &gauge).await;
        // Calls of one change the step killed past their timeout (plan 16e): retried, counted.
        for f in &ran.timeouts {
            self.recorder.python_timeout(&step.functions()[*f].name);
        }
        let abandoned = matches!(ran.stopped, Some(python::Stopped::Abandoned(_)));
        // A whole-batch timeout of more than one input (R34): no input is charged.
        let mut whole_timeout = None;
        // The decision of the first input without a result, if the run stopped early: `None`
        // cuts the batch before it (it was never called).
        let missing = match ran.stopped {
            // A call of one change killed past its timeout keeps the batch where it is (R10),
            // as an abandoned one does in process: a hanging change is retried alone, so its
            // kills are counted and it is poisoned on the third, instead of the batch growing
            // back to `max_batch` and halving through uncounted kills each time.
            None => {
                if ran.timeouts.is_empty() {
                    self.python_batch = self.config.max_batch.max(1);
                }
                None
            }
            // A batch call the step killed past its timeout (plan 16e) is handled as an
            // abandoned one, but nothing is stuck: no stuck ERROR.
            Some(python::Stopped::Abandoned(f) | python::Stopped::Killed(f)) => {
                let function = &step.functions()[f];
                self.recorder.python_timeout(&function.name);
                if abandoned && self.stuck.error_due() {
                    tracing::error!(
                        pipeline = %self.config.pipeline,
                        partition = self.partition,
                        function = %function.name,
                        offset = first.map(|o| o.0),
                        timeout = ?function.timeout,
                        "python function is stuck: call abandoned past its timeout; its result \
                         will never be used"
                    );
                }
                let error = format!(
                    "python function {} timed out after {:?}",
                    function.name, function.timeout
                );
                if ran.whole && sent > 1 {
                    self.python_batch = (sent / 2).max(1);
                    whole_timeout = Some(error);
                    None
                } else {
                    Some(error)
                }
            }
            // Another call of the pipeline got stuck meanwhile: nothing past it was called.
            Some(python::Stopped::AtCap) if ran.results.is_empty() => {
                return Err(Interrupt::Halted);
            }
            Some(python::Stopped::AtCap) => None,
            Some(python::Stopped::Panicked) => {
                Some("the python step stopped unexpectedly".to_owned())
            }
        };
        let exactly_once = self.python_cuts;
        let mut results = ran.results.into_iter();
        let mut stats = ran.stats.into_iter();
        let mut decided: Vec<(Result<Verdict, SinkError>, PythonStats)> =
            Vec::with_capacity(pending.len());
        for p in pending {
            let routing = match p {
                Pending::Decided(decision) => {
                    decided.push((decision, PythonStats::new()));
                    continue;
                }
                Pending::Python(routing) => routing,
            };
            let input_stats = stats.next().unwrap_or_default();
            // A retryable failure of this input: under `exactly_once` the write is cut before
            // it (R34), or is a retry when nothing is before it.
            // Under `exactly_once` the cut's error is kept for the retry path's `walle.retries`.
            let mut retry =
                |decided: &Vec<_>, error: String| match (exactly_once, decided.is_empty()) {
                    (false, _) => Ok(Some(Err(SinkError::retryable(error)))),
                    (true, true) => {
                        self.python_cut = Some(SinkError::retryable(error.clone()));
                        Err(Interrupt::Retry(error))
                    }
                    (true, false) => {
                        self.python_cut = Some(SinkError::retryable(error));
                        Ok(None)
                    }
                };
            let Some(result) = results.next() else {
                // The abandoned (or unknown) call's change is a retryable failure; the rest
                // waits for the next tick.
                if let Some(error) = missing
                    && let Some(decision) = retry(&decided, error)?
                {
                    decided.push((decision, input_stats));
                }
                break;
            };
            let decision = match result {
                // A batch failure the bisection could not isolate in its budget (R27): retryable,
                // as a timeout.
                Chained::Retry(error) => match retry(&decided, error)? {
                    Some(decision) => decision,
                    None => break,
                },
                Chained::Failed(error) => Ok(Verdict::Failed(error)),
                Chained::Outputs(changes) => Ok(match Outputs::from_changes(changes) {
                    None => Verdict::Filtered(FilterReason::Python),
                    Some(outputs) => {
                        let verdict = self.runner.route(Built { outputs, routing });
                        self.within_max_batch(verdict)
                    }
                }),
            };
            decided.push((decision, input_stats));
        }
        if let Some(error) = whole_timeout
            && decided.is_empty()
        {
            // Nothing before the batch: retried after the backoff, with the smaller batch.
            if exactly_once {
                self.python_cut = Some(SinkError::retryable(error.clone()));
            }
            return Err(Interrupt::Retry(error));
        }
        Ok(decided)
    }

    /// The pipeline's Python calls are stuck at their cap: wait until one returns, at most
    /// [`IDLE_WAIT`] (or shutdown).
    async fn python_halted(&self) {
        let stuck = Arc::clone(&self.stuck);
        tokio::select! {
            () = stuck.below_cap() => {}
            () = self.shutdown.cancelled() => {}
            () = tokio::time::sleep(IDLE_WAIT) => {}
        }
    }

    /// Stage resolved `changes` for [`Self::decide`]. Without enrichment they are passed on as
    /// they are, at no cost; with it, [`Self::enrich`] runs the selection, the filter and the
    /// batch's lookups first (T5). `blocked(i)`: whether change `i`'s key is blocked, so it
    /// will be held whatever its verdict (see [`Staged::Blocked`]).
    async fn stage(&mut self, changes: Vec<Change>, blocked: &impl Fn(usize) -> bool) -> Stages {
        if self.config.transform.enrichments().is_empty() {
            return Stages::Plain(changes.into_iter());
        }
        Stages::Enriched(self.enrich(changes, blocked).await.into_iter())
    }

    /// The selection and filter of every change of a batch, then the batch's lookups
    /// ([`enrich_changes`]). A change whose key is `blocked` is filtered as usual but never
    /// joined ([`Staged::Blocked`]).
    async fn enrich(
        &mut self,
        changes: Vec<Change>,
        blocked: impl Fn(usize) -> bool,
    ) -> Vec<Staged> {
        let transform = Arc::clone(&self.config.transform);
        let mut staged: Vec<Staged> = changes
            .into_iter()
            .enumerate()
            .map(|(i, change)| match self.runner.select_and_filter(&change) {
                Some(verdict) => Staged::Decided(verdict),
                None if blocked(i) => Staged::Blocked(change),
                None => Staged::Finish(change),
            })
            .collect();
        enrich_changes(&transform, &self.runner, &mut staged, &*self).await;
        staged
    }

    /// One lookup of enrichment `name` for `keys`, timed and counted. A failure is logged; the
    /// caller fails the changes that needed it.
    async fn lookup(
        &self,
        name: &str,
        keys: &[String],
    ) -> Result<HashMap<String, serde_json::Value>, EnrichError> {
        let started = Instant::now();
        let result = match &self.config.enricher {
            Some(enricher) => enricher.lookup(name, keys).await,
            None => Err(EnrichError {
                kind: EnrichErrorKind::Connect,
                message: "no enricher is configured".into(),
            }),
        };
        let counted = match &result {
            Ok(rows) => Ok(rows.len()),
            Err(error) => {
                tracing::warn!(
                    pipeline = %self.config.pipeline,
                    partition = self.partition,
                    enrichment = name,
                    kind = error.kind.as_str(),
                    error = %error.message,
                    "enrichment lookup failed"
                );
                Err(error.kind)
            }
        };
        self.recorder
            .enrich(name, started.elapsed(), keys.len(), counted);
        result
    }

    /// The rest of the transform of one staged change: its verdict, or the error of the
    /// enrichment lookup it needed.
    fn decide(&mut self, staged: Staged) -> Result<Verdict, SinkError> {
        Ok(match staged {
            Staged::Apply(change) => {
                let verdict = self.runner.apply(change);
                self.within_max_batch(verdict)
            }
            Staged::Finish(change) => {
                let verdict = self.runner.finish(change);
                self.within_max_batch(verdict)
            }
            Staged::Decided(verdict) => verdict,
            Staged::Unsent(error) => return Err(error),
            // Not transformed: the caller holds it for its blocked key (the transform re-runs
            // at redelivery), so this placeholder verdict is never sent.
            Staged::Blocked(change) => Verdict::Deliver(Outputs::One(change)),
        })
    }

    /// `verdict`, except that under `exactly_once` a change fanned out to more than
    /// `max_batch` outputs fails (stage `compute`): one sink transaction holds at most
    /// `max_batch`.
    fn within_max_batch(&self, verdict: Verdict) -> Verdict {
        let max_batch = self.config.max_batch;
        match verdict {
            Verdict::Deliver(outputs)
                if self.config.delivery == DeliveryGuarantee::ExactlyOnce
                    && outputs.len() > max_batch =>
            {
                Verdict::Failed(TransformError {
                    stage: Stage::Compute,
                    message: format!(
                        "fan-out of {} outputs exceeds max_batch {max_batch}",
                        outputs.len()
                    ),
                })
            }
            verdict => verdict,
        }
    }

    /// A batch's transform, begun at `started`, is done: record the `transform` phase and, once
    /// per column rule that ran, its time and outputs.
    fn transformed(&mut self, started: Instant) {
        self.recorder.phase("transform", started.elapsed());
        for (function, elapsed, outputs) in self.runner.take_rule_stats() {
            self.recorder.transform_rule(&function, elapsed, outputs);
        }
        self.python_recorded();
    }

    /// Records the Python costs [`Self::took`] collected since the last record.
    fn python_recorded(&mut self) {
        for (label, taken) in self.python_labels.iter().zip(&mut self.python_taken) {
            let (elapsed, outputs) = std::mem::take(taken);
            if elapsed > Duration::ZERO || outputs > 0 {
                self.recorder.transform_rule(label, Some(elapsed), outputs);
            }
        }
    }

    /// The transform failed on the change at `offset`: count it (`walle.transform.errors`), log
    /// a WARN (at most one per [`TRANSFORM_WARNING_INTERVAL`] per partition, with the number
    /// suppressed since the last), and return how the pipeline handles it. The caller acts on
    /// the answer: `dead` parks the change dead ([`Self::dead_parked`]) or, without parking,
    /// tombstones it `transform_failed`; `skip` tombstones it `transform_skipped`.
    fn transform_failed(&mut self, offset: Offset, error: &TransformError) -> OnTransformError {
        let action = self.config.transform.on_transform_error();
        self.recorder.transform_error(error.stage, action);
        let warn = self
            .last_transform_warning
            .is_none_or(|t| t.elapsed() >= TRANSFORM_WARNING_INTERVAL);
        if warn {
            self.last_transform_warning = Some(Instant::now());
            tracing::warn!(
                pipeline = %self.config.pipeline,
                partition = self.partition,
                offset = offset.0,
                stage = error.stage.as_str(),
                error = %error.message,
                action = action.as_str(),
                suppressed = self.suppressed_transform_warnings,
                "transform failed"
            );
            self.suppressed_transform_warnings = 0;
        } else {
            self.suppressed_transform_warnings += 1;
        }
        action
    }

    /// A change whose transform failed, parked dead as read (`on_transform_error: dead`).
    fn dead_parked(&self, w: Wanted, error: &TransformError) -> NewParked {
        NewParked {
            status: ParkedStatus::Dead,
            last_error: Some(error.to_string()),
            error_info: ErrorInfo::transform(),
            ..self.behind(w)
        }
    }

    /// A tombstone of the change at `offset` with group `key`.
    fn tombstone(&self, offset: Offset, key: Bytes, reason: &str, now: i64) -> Tombstone {
        Tombstone {
            pipeline: self.config.pipeline.clone(),
            partition: self.partition,
            log_offset: offset,
            group_key: key,
            reason: reason.into(),
            at: now,
        }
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
            error_info: ErrorInfo::default(),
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

    /// Deliver `changes` (with their group `keys` and log `offsets`). A sink without per-message
    /// outcomes that fails a batch of several keys gets it again one key at a time (each key's
    /// changes in log order, keys in order of first appearance), so a failure is attributed to
    /// its key only.
    async fn deliver(
        &self,
        changes: &[Change],
        keys: &[Bytes],
        offsets: &[Offset],
    ) -> Result<Vec<Attempt>, Interrupt> {
        let attempts = self.deliver_split(changes, keys, offsets).await?;
        self.recorder
            .deliveries(changes, attempts.iter().map(Attempt::outcome));
        Ok(attempts)
    }

    /// One timed sink call, in a `walle.deliver` span continuing the batch's sampled traces, with
    /// the batch's delivery context ([`Self::delivery`]; `offsets`: one per change of `batch`).
    /// Leased: the guard is checked first and the call is raced against its loss; losing the race
    /// is a transient failure of the batch (nothing of it is committed or parked, and the retry
    /// finds the guard invalid).
    async fn call_sink(
        &self,
        batch: &[Change],
        offsets: &[Offset],
    ) -> Result<BatchOutcome, Interrupt> {
        let SinkHandle::Plain(sink) = &self.sink else {
            unreachable!("exactly_once delivers through its session, never `deliver`");
        };
        self.check_guard()?;
        let offsets = raw_offsets(batch, offsets);
        let delivery = self.delivery(&self.config.pipeline, &offsets, self.delivery_fence());
        let started = Instant::now();
        let outcome = self
            .race_guard(
                sink.deliver_fenced(batch, delivery)
                    .instrument(self.deliver_span(batch)),
            )
            .await;
        self.recorder.call(started.elapsed().as_secs_f64());
        outcome.ok_or_else(|| {
            Interrupt::Transient(format!(
                "partition {}: the lease was lost during a sink call",
                self.partition
            ))
        })
    }

    /// The context of one sink call on this partition: the `pipeline` (this worker's id, passed in
    /// so the context does not borrow `self`), the partition, this owner's lease epoch (leased:
    /// the partition's lease epoch; static: the process's consumer lease epoch), the batch's log
    /// `offsets` and `fence`.
    fn delivery<'a>(
        &self,
        pipeline: &'a str,
        offsets: &'a [u64],
        fence: &'a dyn DeliveryFence,
    ) -> Delivery<'a> {
        Delivery {
            pipeline,
            partition: self.partition,
            epoch: self.lease.lease.epoch,
            offsets,
            fence,
        }
    }

    /// The fence of this partition's sink calls: its lease guard (leased), or always valid
    /// (static: no other worker can take the partition).
    fn delivery_fence(&self) -> &dyn DeliveryFence {
        fence_of(self.lease.guard.as_ref())
    }

    /// `call`, raced against the loss of the lease guard (see [`race_lost`]). Without a guard,
    /// just `call`.
    async fn race_guard<T>(&self, call: impl Future<Output = T>) -> Option<T> {
        match &self.lease.guard {
            Some(guard) => race_lost(guard, call).await,
            None => Some(call.await),
        }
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
        offsets: &[Offset],
    ) -> Result<Vec<Attempt>, Interrupt> {
        let first_offset = offsets.first().copied().unwrap_or(Offset(0));
        let outcome = self.call_sink(changes, offsets).await?;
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
            let run_offsets: Vec<Offset> = run.iter().map(|&i| offsets[i]).collect();
            let results = self.call_sink(&batch, &run_offsets).await?;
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
        let fence = self.fence()?;
        self.parking
            .park(&self.config.pipeline, entries, (self.clock)(), Some(&fence))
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
                self.check_guard()?;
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
                .commit(&self.config.group, self.lease()?, self.partition, next)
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
            () = self.lease_changed() => Ok(()),
            waited = self.log.wait_for(self.partition, from, timeout) => waited.map(drop).map_err(Interrupt::from),
        };
        self.recorder.phase("wait", started.elapsed());
        result
    }

    /// Wait out a pause: until the resume or shutdown. Nothing is read, delivered or parked, and
    /// no transaction is open meanwhile.
    async fn paused(&mut self) {
        tracing::debug!(partition = self.partition, "paused");
        let started = Instant::now();
        let guard = self.lease.guard.clone();
        tokio::select! {
            () = self.pause.wait_resumed(&self.shutdown) => {}
            // Back to the top of the loop, which stops on a revoke or a loss.
            () = revoked_or_lost(guard.as_ref()) => return,
        }
        if !self.shutdown.is_cancelled() {
            tracing::debug!(partition = self.partition, paused_for = ?started.elapsed(), "resumed");
        }
    }

    /// Sleep while held back by `discard: block`: backoff, at most [`IDLE_WAIT`] and at most
    /// until the next due parked entry (whose delivery may free space).
    async fn stall(&mut self) {
        self.stalls = self.stalls.saturating_add(1);
        let delay = self.stall_delay(self.stalls).min(IDLE_WAIT);
        if let Some(delay) = self.until_next_due(delay) {
            self.sleep_between_ticks(delay).await;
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

    /// The owner fence of this worker's partition writes to the parking store and its skip
    /// records (D14): its group, partition and lease epoch. A newer owner's claim (or commit)
    /// fences every such write of this worker in the store, whatever its local checks saw.
    /// Leased: checks the guard first ([`WorkerError::LeaseLost`]), so no parking write is made
    /// with an invalid guard.
    fn fence(&self) -> Result<OwnerFence, WorkerError> {
        self.guard_ok()?;
        Ok(OwnerFence {
            group: self.config.group.clone(),
            partition: self.partition,
            epoch: self.lease.lease.epoch,
        })
    }

    /// The consumer lease of this partition's log commits and claims. Leased: checks the guard
    /// first ([`WorkerError::LeaseLost`]), so no commit or claim is made with an invalid guard.
    fn lease(&self) -> Result<&ConsumerLease, WorkerError> {
        self.guard_ok()?;
        Ok(&self.lease.lease)
    }

    /// `Err(LeaseLost)` when the partition runs under a guard that is no longer valid.
    fn guard_ok(&self) -> Result<(), WorkerError> {
        match &self.lease.guard {
            Some(guard) if !guard.is_valid() => Err(self.lease_lost()),
            _ => Ok(()),
        }
    }

    /// [`Self::guard_ok`] for a tick.
    fn check_guard(&self) -> Result<(), Interrupt> {
        Ok(self.guard_ok()?)
    }

    fn lease_lost(&self) -> WorkerError {
        WorkerError::LeaseLost {
            partition: self.partition,
        }
    }

    /// Resolves when the lease guard is revoked or lost; never without a guard.
    async fn lease_changed(&self) {
        revoked_or_lost(self.lease.guard.as_ref()).await;
    }

    /// Resolves when the lease guard is lost; never without a guard.
    async fn lease_lost_event(&self) {
        match &self.lease.guard {
            Some(guard) => guard.lost().await,
            None => std::future::pending().await,
        }
    }

    /// Backoff after the `attempt`-th consecutive transient infrastructure error, or the
    /// `attempt`-th consecutive [`Interrupt::Retry`] (as for a sink transaction retry under
    /// `exactly_once`).
    fn infra_delay(&mut self, attempt: u32) -> Duration {
        backoff(&INFRA_RETRY, attempt, self.jitter.next_unit())
    }

    /// Backoff of the `attempt`-th consecutive held-back tick (the sink retry schedule: space
    /// frees up as parked changes are redelivered).
    fn stall_delay(&mut self, attempt: u32) -> Duration {
        backoff(&self.config.failure.retry, attempt, self.jitter.next_unit())
    }

    /// Sleep `delay`, cut short by shutdown or the loss of the lease guard (every retry loop
    /// checks the guard before its next attempt).
    async fn sleep(&self, delay: Duration) {
        tokio::select! {
            () = self.shutdown.cancelled() => {}
            () = self.lease_lost_event() => {}
            () = tokio::time::sleep(delay) => {}
        }
    }

    /// [`Self::sleep`] between ticks: also cut short by a revoke (the top of the loop stops).
    async fn sleep_between_ticks(&self, delay: Duration) {
        tokio::select! {
            () = self.shutdown.cancelled() => {}
            () = self.lease_changed() => {}
            () = tokio::time::sleep(delay) => {}
        }
    }

    /// Where this partition starts: the group's committed offset, or, for a group with none,
    /// the log start, registered for it ([`LogStore::join`], D5). Leased, it claims the partition
    /// instead ([`LogStore::claim`]: also records this lease's epoch, fencing every older owner).
    /// Retries backend errors with backoff. `None` if shutdown fired first.
    async fn load_committed(&mut self) -> Result<Option<Offset>, WorkerError> {
        // A lease (re)load: whatever was known about the parked store is stale.
        self.nothing_parked_until = None;
        let mut attempt = 0;
        loop {
            if self.start_interrupted() {
                return Ok(None);
            }
            let lease = self.lease()?;
            let joined = if self.lease.guard.is_some() {
                self.log
                    .claim(&self.config.group, lease, self.partition)
                    .await
            } else {
                self.log
                    .join(&self.config.group, lease, self.partition)
                    .await
            };
            match joined {
                Ok(start) => return Ok(Some(start)),
                Err(LogError::Backend(error)) => {
                    tracing::warn!(partition = self.partition, %error, "joining the consumer group failed, retrying");
                    attempt += 1;
                    let delay = self.infra_delay(attempt);
                    self.sleep_between_ticks(delay).await;
                }
                Err(e) => return Err(e.into()),
            }
        }
    }

    /// The committed offset as stored (`Some(None)`: nothing committed yet), retrying backend
    /// errors with backoff. `None` if shutdown fired first.
    async fn read_committed(&mut self) -> Result<Option<Option<Offset>>, WorkerError> {
        // A lease (re)load: whatever was known about the parked store is stale.
        self.nothing_parked_until = None;
        let mut attempt = 0;
        loop {
            if self.start_interrupted() {
                return Ok(None);
            }
            self.guard_ok()?;
            match self.log.committed(&self.config.group, self.partition).await {
                Ok(committed) => return Ok(Some(committed)),
                Err(LogError::Backend(error)) => {
                    tracing::warn!(partition = self.partition, %error, "reading committed offset failed, retrying");
                    attempt += 1;
                    let delay = self.infra_delay(attempt);
                    self.sleep_between_ticks(delay).await;
                }
                Err(e) => return Err(e.into()),
            }
        }
    }
}

/// Put a change's `outputs` in its slot: appended to `changes`, each with the change's group
/// `key` and log `offset`. Returns how many there are.
fn slot(
    outputs: Outputs,
    key: &Bytes,
    offset: Offset,
    (changes, keys, offsets): (&mut Vec<Change>, &mut Vec<Bytes>, &mut Vec<Offset>),
) -> u32 {
    let before = changes.len();
    changes.extend(outputs);
    let n = changes.len() - before;
    keys.extend(std::iter::repeat_n(key, n).cloned());
    offsets.extend(std::iter::repeat_n(offset, n));
    u32::try_from(n).expect("fewer than 2^32 outputs")
}

/// The attempt of a change from its outputs' (T6, one unit): the attempt of its first output
/// that was not delivered, in output order, whether `Failed` or `NotAttempted` (never sent), else
/// `Delivered`. Consumes every output's attempt.
fn unit(outputs: impl Iterator<Item = Attempt>) -> Attempt {
    outputs.fold(Attempt::Delivered, |first, output| match first {
        Attempt::Delivered => output,
        first => first,
    })
}

/// The attempt of each sent change, by log offset, from the attempts of its outputs (`offsets`:
/// one per output, a change's outputs consecutive).
fn per_change(offsets: &[Offset], attempts: Vec<Attempt>) -> HashMap<Offset, Attempt> {
    let mut by_change = HashMap::new();
    let mut attempts = attempts.into_iter().peekable();
    for run in offsets.chunk_by(|a, b| a == b) {
        by_change.insert(run[0], unit(attempts.by_ref().take(run.len())));
    }
    debug_assert!(attempts.peek().is_none(), "one attempt per output");
    by_change
}

/// The fence of a sink call: `guard` (leased), or always valid without one (static).
fn fence_of(guard: Option<&LeaseGuard>) -> &dyn DeliveryFence {
    match guard {
        Some(guard) => guard,
        None => &AlwaysValid,
    }
}

/// `offsets` as the sink sees them (one per change of `batch`, same order).
fn raw_offsets(batch: &[Change], offsets: &[Offset]) -> Vec<u64> {
    debug_assert_eq!(
        batch.len(),
        offsets.len(),
        "one log offset per change of a sink call"
    );
    offsets.iter().map(|o| o.0).collect()
}

/// `call` raced against the loss of `guard`: `None` if the guard is lost first. The loss is
/// polled first, so a holder whose deadline passed after its last guard check (a stall between
/// the check and the call) never starts the call: no request leaves without a valid guard.
pub(crate) async fn race_lost<T>(guard: &LeaseGuard, call: impl Future<Output = T>) -> Option<T> {
    tokio::select! {
        biased;
        () = guard.lost() => None,
        out = call => Some(out),
    }
}

/// Resolves when `guard` is revoked or lost; never without a guard.
async fn revoked_or_lost(guard: Option<&LeaseGuard>) {
    match guard {
        Some(guard) => tokio::select! {
            () = guard.revoked() => {}
            () = guard.lost() => {}
        },
        None => std::future::pending().await,
    }
}

#[cfg(test)]
mod race_tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Duration;

    use walle_core::cluster::{GuardClock, LeaseGuard, LeaseName, ManualClock};

    use super::race_lost;

    fn guard() -> (
        walle_core::cluster::GuardControl,
        LeaseGuard,
        Arc<ManualClock>,
    ) {
        let clock = Arc::new(ManualClock::new());
        let name = LeaseName::Partition {
            pipeline: "p".into(),
            partition: 0,
        };
        let dyn_clock: Arc<dyn GuardClock> = clock.clone();
        let deadline = dyn_clock.now() + Duration::from_secs(10);
        let (control, guard) = LeaseGuard::issue(name, 1, deadline, dyn_clock);
        (control, guard, clock)
    }

    /// A call that would be ready at once is not even started once the deadline passed.
    #[tokio::test]
    async fn a_call_never_starts_once_the_deadline_passed() {
        let (_control, guard, clock) = guard();
        clock.advance(Duration::from_secs(11));
        let started = AtomicBool::new(false);
        let out = race_lost(&guard, async {
            started.store(true, Ordering::SeqCst);
            7
        })
        .await;
        assert_eq!(out, None);
        assert!(!started.load(Ordering::SeqCst), "the call was started");
    }

    /// With a valid guard the call runs as before.
    #[tokio::test]
    async fn a_valid_guard_lets_the_call_through() {
        let (_control, guard, _clock) = guard();
        assert_eq!(race_lost(&guard, async { 7 }).await, Some(7));
    }

    /// A guard marked lost stops the call too.
    #[tokio::test]
    async fn a_guard_marked_lost_stops_the_call() {
        let (control, guard, _clock) = guard();
        control.mark_lost();
        let started = AtomicBool::new(false);
        let out = race_lost(&guard, async {
            started.store(true, Ordering::SeqCst);
        })
        .await;
        assert_eq!(out, None);
        assert!(!started.load(Ordering::SeqCst));
    }
}
