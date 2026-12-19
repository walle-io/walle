//! Which partitions a worker runs (D5).
//!
//! [`Assignment::Static`] is `cluster.mode: single`: a fixed list of partitions under one
//! consumer lease, every error retrying cannot fix stops the run (see [`Worker::run`]).
//!
//! [`Assignment::Leased`] is `cluster.mode: distributed`: the worker runs the partitions whose
//! lease guards the coordinator publishes for this member, one supervised task each. The worker
//! adopts a guard ([`LeaseGuard::adopt`]) before it starts the guard's task, and skips a guard the
//! coordinator abandoned (at a stop, before the task started: the coordinator hands that lease
//! back itself). A partition task never acts without a valid guard (the guard checks and races in `partition`), and stops
//! in one of these ways, each followed by exactly one call on [`LeaseHandback`]:
//!
//! - **Revoked**: the coordinator asked for the lease back. The partition stops at the top of its
//!   next loop iteration, where no sink call, transaction or uncommitted batch is open (or, while
//!   starting, between the retries of its claim and sink open), then calls
//!   [`release`](LeaseHandback::release); if the guard became invalid meanwhile, it calls
//!   `relinquish` instead.
//! - **Lost**: the guard is invalid (its deadline passed or the coordinator marked it lost), or a
//!   write was fenced in the system DB (`ConsumerFenced`, `ParkError::Fenced`: a newer owner
//!   claimed the partition). It calls [`relinquish`](LeaseHandback::relinquish) at once.
//! - **Shutdown** (the worker's token, or the guard left the published map): `release` while the
//!   guard is still valid, `relinquish` otherwise.
//!
//! Two outcomes keep the lease and restart the partition (a fresh task state: it claims, and
//! under `exactly_once` reopens and reconciles, again) within the same guard:
//!
//! - **Halted**: an error retrying cannot fix (`SinkDiverged`, `SinkAheadOfLog`,
//!   `SinkLogMismatch`, `SinkPositionUnidentified`, `LogTruncated`, `Fatal`, `SinkOpen`, any
//!   other non-transient log or parking error), or a panic of the partition's run
//!   (`Panicked`). The partition is reported halted
//!   ([`Worker::partition_status`], WARN on every halt) and restarts after a backoff of 30 s
//!   doubling to 5 min; a restarted run that lasts 30 s clears the report and the backoff. A
//!   member therefore never exits because of one partition, and a halted partition that moves
//!   to another member halts there too, without cascading.
//! - **Sink fenced with a valid guard** (`SinkFenced`: a sink-side transaction timeout, or a stale
//!   holder's reopen fenced this session): reopens after a backoff of 1 s doubling to 30 s. The
//!   stale holder, if any, is fenced at its next system-DB write.
//!
//! If the guard is lost or revoked while a partition waits out one of these backoffs, it stops
//! as Lost or Revoked (a loss wins when both are pending). Any error that surfaces once the guard
//! is invalid counts as Lost.
//!
//! A panic in a partition's run halts that partition (above). A `Worker::run` future that is
//! dropped makes no handback call: the coordinator takes the lease again once `lease_ttl` has
//! passed without an acknowledgement (its pending-stop bound).

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fmt;
use std::panic::AssertUnwindSafe;
use std::pin::pin;
use std::sync::Arc;
use std::time::Duration;

use futures::FutureExt as _;
use tokio::sync::watch;
use tokio::task::JoinSet;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use tracing::Instrument as _;
use walle_core::cluster::{LeaseGuard, LeaseHandback, LeaseName};
use walle_core::health::ReadyFlag;
use walle_core::log::{ConsumerLease, LogError};
use walle_core::parking::ParkError;

use crate::partition::{Exit, PartitionLease};
use crate::{PartitionFactory, StartGate, Worker, WorkerError};

/// First restart delay of a halted partition.
const HALT_BACKOFF: Duration = Duration::from_secs(30);
/// Longest restart delay of a halted partition.
const HALT_BACKOFF_MAX: Duration = Duration::from_secs(300);
/// First reopen delay after `SinkFenced` with a valid guard.
const REOPEN_BACKOFF: Duration = Duration::from_secs(1);
/// Longest reopen delay after `SinkFenced` with a valid guard.
const REOPEN_BACKOFF_MAX: Duration = Duration::from_secs(30);

/// The lease guards a member holds in one `workers:<pipeline>` scope, by item.
pub type Guards = BTreeMap<String, LeaseGuard>;

/// Which partitions a worker consumes. See the module docs.
#[derive(Clone)]
pub enum Assignment {
    /// `cluster.mode: single`: these partitions, all under `lease`.
    Static {
        partitions: Vec<u32>,
        lease: ConsumerLease,
    },
    /// `cluster.mode: distributed`: the partitions of the guards in `guards` (the coordinator's
    /// published map for this pipeline's scope), each under a consumer lease of `member` at its
    /// lease epoch. Stopped partitions hand their lease back through `handback`.
    Leased {
        member: String,
        guards: watch::Receiver<Guards>,
        handback: Arc<dyn LeaseHandback>,
    },
}

impl fmt::Debug for Assignment {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Static { partitions, lease } => f
                .debug_struct("Static")
                .field("partitions", partitions)
                .field("lease", lease)
                .finish(),
            Self::Leased { member, guards, .. } => f
                .debug_struct("Leased")
                .field("member", member)
                .field("guards", &*guards.borrow())
                .finish_non_exhaustive(),
        }
    }
}

/// One partition a leased worker runs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartitionStatus {
    /// Its lease epoch.
    pub epoch: u64,
    /// The error that halted it, while it is halted: it keeps the lease and restarts with
    /// backoff. Cleared once a restarted run has lasted 30 s.
    pub halted: Option<String>,
}

/// How a partition task's run ended, in leased mode.
#[derive(Debug)]
enum PartitionStop {
    Revoked,
    Lost(String),
    Halted(WorkerError),
    /// `SinkFenced` while the guard is valid: reopen after a backoff.
    Reopen(WorkerError),
    Shutdown,
}

impl PartitionStop {
    fn of(result: Result<Exit, WorkerError>, guard: &LeaseGuard) -> Self {
        match result {
            Ok(Exit::Revoked) => Self::Revoked,
            Ok(Exit::Shutdown) => Self::Shutdown,
            Err(
                e @ (WorkerError::LeaseLost { .. }
                | WorkerError::Log(LogError::ConsumerFenced { .. })
                | WorkerError::Parking(ParkError::Fenced { .. })),
            ) => Self::Lost(e.to_string()),
            Err(e) if !guard.is_valid() => Self::Lost(format!("lease lost: {e}")),
            Err(e @ WorkerError::SinkFenced { .. }) => Self::Reopen(e),
            Err(e) => Self::Halted(e),
        }
    }
}

struct Running {
    epoch: u64,
    stop: CancellationToken,
}

/// [`Worker::run`] under [`Assignment::Leased`]. Returns once `shutdown` fired and every
/// partition task has stopped (and handed its lease back).
pub(crate) async fn run_leased(
    worker: &Worker,
    member: &str,
    mut guards: watch::Receiver<Guards>,
    handback: Arc<dyn LeaseHandback>,
    shutdown: CancellationToken,
) {
    let factory = worker.factory();
    let shutdown = shutdown.child_token();
    let mut running: HashMap<u32, Running> = HashMap::new();
    // The epoch each partition's last task ran: it handed that lease back, so a guard of that
    // epoch (or an older one) still in the map is never run again; the coordinator drops it once
    // it processes the handback. Epochs only grow per lease.
    let mut ended: HashMap<u32, u64> = HashMap::new();
    let mut tasks: JoinSet<(u32, u64)> = JoinSet::new();
    let mut applied = false;
    let mut watching = true;
    // The partition count last given to the Python step (`Worker::hold`).
    let mut holding = None;
    let mut foreign = HashSet::new();
    loop {
        let held = held_partitions(
            &guards.borrow_and_update(),
            &worker.config.pipeline,
            &mut foreign,
        );
        for (partition, task) in &running {
            if held
                .get(partition)
                .is_none_or(|guard| guard.epoch() != task.epoch)
            {
                // Its guard is gone (lost, or released by the task itself) or replaced: the task
                // stops (if it has not already) and hands the lease back.
                task.stop.cancel();
            }
        }
        for (partition, guard) in held {
            if running.contains_key(&partition) {
                // Still running, or the previous epoch's task is still stopping: started once it
                // has (the join below applies the map again).
                continue;
            }
            if ended
                .get(&partition)
                .is_some_and(|&last| guard.epoch() <= last)
            {
                continue;
            }
            if !guard.adopt() {
                // Abandoned by the coordinator (it stops, and hands the lease back itself), or
                // already run: never start it.
                let last = ended.entry(partition).or_insert(guard.epoch());
                *last = (*last).max(guard.epoch());
                continue;
            }
            let stop = shutdown.child_token();
            running.insert(
                partition,
                Running {
                    epoch: guard.epoch(),
                    stop: stop.clone(),
                },
            );
            // One span per hold of a partition: its `partition.handover` events mark when the
            // partition starts and stops here, and why.
            let span = tracing::info_span!(
                "walle.partition",
                pipeline = factory.pipeline(),
                partition,
                epoch = guard.epoch()
            );
            tasks.spawn(
                supervise(
                    factory.clone(),
                    partition,
                    member.to_owned(),
                    guard,
                    Arc::clone(&handback),
                    worker.status.clone(),
                    stop,
                )
                .instrument(span),
            );
        }
        // A partition adopted above, or one whose task ended (the join below loops back here).
        if holding != Some(running.len()) {
            holding = Some(running.len());
            worker.hold(running.len());
        }
        if !applied {
            applied = true;
            worker.readiness.set(true);
        }
        tokio::select! {
            () = shutdown.cancelled() => break,
            changed = guards.changed(), if watching => {
                // The coordinator is gone: no more changes; the guards stop on their deadlines.
                watching = changed.is_ok();
            }
            Some(joined) = tasks.join_next() => {
                let (partition, epoch) = joined.unwrap_or_else(|e| std::panic::resume_unwind(e.into_panic()));
                if running.get(&partition).is_some_and(|task| task.epoch == epoch) {
                    running.remove(&partition);
                }
                let last = ended.entry(partition).or_insert(epoch);
                *last = (*last).max(epoch);
            }
        }
    }
    // Stopping: the Python step releases calls waiting for a worker process now (R7), so the
    // tasks can stop even while its pool has none.
    worker.hold(0);
    while let Some(joined) = tasks.join_next().await {
        if let Err(e) = joined {
            std::panic::resume_unwind(e.into_panic());
        }
    }
    worker.hold(0);
}

/// The error a panicked partition run halts with.
fn panicked(partition: u32, panic: &(dyn std::any::Any + Send)) -> WorkerError {
    let message = panic
        .downcast_ref::<&str>()
        .map(|s| (*s).to_owned())
        .or_else(|| panic.downcast_ref::<String>().cloned())
        .unwrap_or_else(|| "a panic without a message".to_owned());
    WorkerError::Panicked { partition, message }
}

/// The partitions of `pipeline` in a published guard map. Any other lease is ignored, with a
/// warning the first time it is seen (its key is remembered in `foreign`).
fn held_partitions(
    guards: &Guards,
    pipeline: &str,
    foreign: &mut HashSet<String>,
) -> BTreeMap<u32, LeaseGuard> {
    guards
        .values()
        .filter_map(|guard| match guard.name() {
            LeaseName::Partition {
                pipeline: p,
                partition,
            } if p == pipeline => Some((*partition, guard.clone())),
            other => {
                let key = other.as_key();
                if foreign.insert(key.clone()) {
                    tracing::warn!(
                        pipeline,
                        lease = key,
                        "ignoring a lease that is not a partition of this pipeline"
                    );
                }
                None
            }
        })
        .collect()
}

/// The `partition.handover` event of the current (`walle.partition`) span: `action` is `started`
/// or `stopped`.
fn handover(pipeline: &str, partition: u32, epoch: u64, action: &str, reason: &str) {
    tracing::info!(
        pipeline,
        partition,
        epoch,
        action,
        reason,
        "partition.handover"
    );
}

/// Runs one partition under `guard` until it stops (see the module docs), then hands the lease
/// back. Returns the partition and epoch it ran.
async fn supervise(
    factory: PartitionFactory,
    partition: u32,
    member: String,
    guard: LeaseGuard,
    handback: Arc<dyn LeaseHandback>,
    status: watch::Sender<BTreeMap<u32, PartitionStatus>>,
    stop: CancellationToken,
) -> (u32, u64) {
    let name = guard.name().clone();
    let epoch = guard.epoch();
    let pipeline = factory.pipeline().to_owned();
    let lease = PartitionLease {
        lease: ConsumerLease { member, epoch },
        guard: Some(guard.clone()),
    };
    let set_halted = |halted: Option<String>| {
        status.send_modify(|all| {
            all.insert(partition, PartitionStatus { epoch, halted });
        });
    };
    set_halted(None);
    handover(&pipeline, partition, epoch, "started", "lease acquired");
    let mut halt_delay = HALT_BACKOFF;
    let mut reopen_delay = REOPEN_BACKOFF;
    let mut halted = false;
    let ended = loop {
        let started = Instant::now();
        let gate = Arc::new(StartGate::new(1, ReadyFlag::detached()));
        // A panic in the run halts the partition like a fatal error instead of unwinding out
        // of the worker: one partition never takes the member down (single mode, which does not
        // come here, still fails the run on a panic).
        let mut run = pin!(
            AssertUnwindSafe(
                factory
                    .build(partition, lease.clone(), stop.clone(), gate)
                    .run()
            )
            .catch_unwind()
            .map(|caught| caught.unwrap_or_else(|panic| Err(panicked(partition, &*panic))))
        );
        let result = if halted {
            // A restart after a halt: clear the report once it has lasted `HALT_BACKOFF`.
            tokio::select! {
                result = &mut run => result,
                () = tokio::time::sleep(HALT_BACKOFF) => {
                    halted = false;
                    halt_delay = HALT_BACKOFF;
                    set_halted(None);
                    run.await
                }
            }
        } else {
            run.await
        };
        if started.elapsed() >= REOPEN_BACKOFF_MAX {
            reopen_delay = REOPEN_BACKOFF;
        }
        let delay = match PartitionStop::of(result, &guard) {
            PartitionStop::Halted(error) => {
                let delay = halt_delay;
                halt_delay = (halt_delay * 2).min(HALT_BACKOFF_MAX);
                halted = true;
                tracing::warn!(
                    pipeline,
                    partition,
                    epoch,
                    %error,
                    retry_in = ?delay,
                    "partition halted; it keeps its lease and restarts after a backoff"
                );
                set_halted(Some(error.to_string()));
                delay
            }
            PartitionStop::Reopen(error) => {
                let delay = reopen_delay;
                reopen_delay = (reopen_delay * 2).min(REOPEN_BACKOFF_MAX);
                tracing::warn!(
                    pipeline,
                    partition,
                    epoch,
                    %error,
                    retry_in = ?delay,
                    "sink session fenced while the lease is valid; reopening after a backoff"
                );
                delay
            }
            ended => break ended,
        };
        tokio::select! {
            biased;
            () = guard.lost() => break PartitionStop::Lost("the lease was lost while the partition waited to restart".into()),
            () = stop.cancelled() => break PartitionStop::Shutdown,
            () = guard.revoked() => break PartitionStop::Revoked,
            () = tokio::time::sleep(delay) => {}
        }
    };
    status.send_modify(|all| {
        all.remove(&partition);
    });
    match &ended {
        PartitionStop::Revoked => handover(&pipeline, partition, epoch, "stopped", "revoked"),
        PartitionStop::Shutdown => handover(&pipeline, partition, epoch, "stopped", "shutdown"),
        PartitionStop::Lost(reason) => handover(&pipeline, partition, epoch, "stopped", reason),
        PartitionStop::Halted(_) | PartitionStop::Reopen(_) => {}
    }
    match ended {
        PartitionStop::Revoked if guard.is_valid() => {
            tracing::info!(pipeline, partition, epoch, "partition revoked; releasing");
            handback.release(&name, epoch);
        }
        PartitionStop::Revoked => handback.relinquish(
            &name,
            epoch,
            "the lease was lost while the partition stopped after a revoke",
        ),
        PartitionStop::Shutdown if guard.is_valid() => handback.release(&name, epoch),
        PartitionStop::Shutdown => handback.relinquish(&name, epoch, "the lease was lost"),
        PartitionStop::Lost(reason) => {
            tracing::warn!(pipeline, partition, epoch, %reason, "partition lost; relinquishing");
            handback.relinquish(&name, epoch, &reason);
        }
        PartitionStop::Halted(_) | PartitionStop::Reopen(_) => {
            unreachable!("halts and reopens restart the partition")
        }
    }
    (partition, epoch)
}
