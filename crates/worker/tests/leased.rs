//! Leased partition assignment (D4, D5): workers that run only the partitions they hold guards
//! for, stop at tick boundaries on revoke, self-fence when a guard is lost, and halt (not crash)
//! on fatal partition errors. Against `MemoryLog`, a `MemoryParking` fenced by that log, and
//! guards issued by the test (or, where renewals matter, by a real coordinator on
//! `MemoryLeases`). Each member has its own `ManualClock`, so one member's guards can expire while
//! the other keeps running; keys are plain integers, and the lsn of a change is its offset in its
//! partition.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;
use walle_core::cluster::{
    ClusterSettings, Coordinator, GuardClock, GuardControl, LeaseGuard, LeaseName, LeaseStore as _,
    ManualClock, MemberId, ScopeKind, ScopeSpec,
};
use walle_core::health::ReadyFlag;
use walle_core::log::{
    ConsumerGroup, ConsumerLease, Floor, LogEntry, LogError, LogStore, Offset, OffsetRange,
    OldestRetained, WriterLease,
};
use walle_core::parking::{
    Blocking, ErrorInfo, NewParked, OwnerFence, ParkError, Parked, ParkedFilter, ParkedId,
    ParkedStats, ParkedStatus, ParkedUsage, ParkingStore, PendingRedelivery, Tombstone,
};
use walle_core::sink::DeliveryGuarantee;
use walle_core::sink::{BatchOutcome, Sink, SinkError, TransactionalSink as _};
use walle_core::{Change, Value, partition_for};
use walle_testkit::{
    FakePython, GatedLeases, MemoryLeases, MemoryLog, MemoryParking, MemorySchemaRegistry,
    MemoryTxnSink, change, python_out,
};
use walle_worker::{
    Assignment, Discard, FailurePolicy, LeaseHandback, PartitionStatus, RetryPolicy, Worker,
    WorkerConfig, WorkerError,
};

const PIPELINE: &str = "p";
const PARTITIONS: u32 = 4;
/// Guards issued by the test last this long unless the member's clock is advanced past it.
const LONG: Duration = Duration::from_secs(3600);

fn key_of(c: &Change) -> i64 {
    match c.key.0[0] {
        Value::Int(k) => k,
        ref other => panic!("unexpected key {other:?}"),
    }
}

fn lsn_of(c: &Change) -> u64 {
    c.position.as_postgres().expect("postgres position").0
}

fn partition_of(key: i64) -> u32 {
    partition_for(&change("s", 0, key).group_key(), PARTITIONS)
}

/// `n` distinct keys that all land in `partition`, from `from` on.
fn keys_in(partition: u32, n: usize) -> Vec<i64> {
    (0..)
        .filter(|k| partition_of(*k) == partition)
        .take(n)
        .collect()
}

/// Appends `keys` (in order) to `partition`, with lsn == offset within the partition.
async fn fill(log: &MemoryLog, partition: u32, keys: &[i64]) {
    let lease = WriterLease {
        writer: "test".into(),
        epoch: 1,
    };
    let start = log.end(partition).await.unwrap().0;
    let batch = keys
        .iter()
        .enumerate()
        .map(|(i, k)| change("s", start + i as u64, *k))
        .collect();
    log.append(&lease, partition, batch).await.unwrap();
}

fn group() -> ConsumerGroup {
    ConsumerGroup(PIPELINE.into())
}

async fn committed(log: &MemoryLog, partition: u32) -> Option<Offset> {
    log.committed(&group(), partition).await.unwrap()
}

async fn committed_to_end(log: &MemoryLog, partition: u32) -> bool {
    let end = log.end(partition).await.unwrap();
    committed(log, partition).await == Some(end)
}

fn config(assignment: Assignment) -> WorkerConfig {
    WorkerConfig {
        failure: FailurePolicy {
            retry: RetryPolicy {
                initial: Duration::from_millis(10),
                max: Duration::from_millis(50),
                max_attempts: None,
                jitter: 0.0,
            },
            ..FailurePolicy::default()
        },
        assignment,
        ..WorkerConfig::new(
            PIPELINE,
            group(),
            ConsumerLease {
                member: "unused".into(),
                epoch: 0,
            },
            Vec::new(),
        )
    }
}

async fn wait_until(what: &str, timeout: Duration, mut cond: impl AsyncFnMut() -> bool) {
    let deadline = tokio::time::Instant::now() + timeout;
    while !cond().await {
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for {what}"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// Blocks callers of [`Gate::pass`] while armed, until opened.
struct Gate {
    armed: AtomicBool,
    entered: watch::Sender<usize>,
    opened: watch::Sender<bool>,
}

impl Gate {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            armed: AtomicBool::new(false),
            entered: watch::channel(0).0,
            opened: watch::channel(false).0,
        })
    }

    fn arm(&self) {
        self.armed.store(true, Ordering::SeqCst);
    }

    async fn pass(&self) {
        if !self.armed.load(Ordering::SeqCst) {
            return;
        }
        self.entered.send_modify(|n| *n += 1);
        let mut opened = self.opened.subscribe();
        let _ = opened.wait_for(|open| *open).await;
    }

    async fn wait_entered(&self, n: usize) {
        let mut entered = self.entered.subscribe();
        tokio::time::timeout(Duration::from_secs(5), entered.wait_for(|e| *e >= n))
            .await
            .expect("the gate was entered")
            .unwrap();
    }

    fn open(&self) {
        self.opened.send_replace(true);
    }
}

type FailFn = dyn Fn(&Change) -> Option<SinkError> + Send + Sync;
type MatchFn = dyn Fn(&Change) -> bool + Send + Sync;

/// Records delivered `(key, lsn)` pairs; fails per `fail` (honouring the ordering contract: after
/// a failure, later changes of that key in the batch fail too); returns a wrong-length outcome
/// for a batch holding a change matching `short`; waits at `gate` and for `delay` per call.
struct TestSink {
    delivered: Mutex<Vec<(i64, u64)>>,
    calls: AtomicUsize,
    fail: Box<FailFn>,
    short: Box<MatchFn>,
    gate: Arc<Gate>,
    delay: Duration,
    /// Called inside every `deliver`, before it returns.
    hook: Box<dyn Fn() + Send + Sync>,
}

impl TestSink {
    fn new(fail: impl Fn(&Change) -> Option<SinkError> + Send + Sync + 'static) -> Arc<Self> {
        Arc::new(Self {
            delivered: Mutex::default(),
            calls: AtomicUsize::new(0),
            fail: Box::new(fail),
            short: Box::new(|_| false),
            gate: Gate::new(),
            delay: Duration::ZERO,
            hook: Box::new(|| {}),
        })
    }

    fn ok() -> Arc<Self> {
        Self::new(|_| None)
    }

    fn delivered(&self) -> Vec<(i64, u64)> {
        self.delivered.lock().unwrap().clone()
    }

    fn lsns_of(&self, key: i64) -> Vec<u64> {
        self.delivered()
            .into_iter()
            .filter(|(k, _)| *k == key)
            .map(|(_, lsn)| lsn)
            .collect()
    }

    fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl Sink for TestSink {
    fn kind(&self) -> &'static str {
        "test"
    }

    async fn deliver(&self, batch: &[Change]) -> BatchOutcome {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.gate.pass().await;
        if !self.delay.is_zero() {
            tokio::time::sleep(self.delay).await;
        }
        (self.hook)();
        if batch.iter().any(|c| (self.short)(c)) {
            return Vec::new();
        }
        let mut failed_keys = Vec::new();
        batch
            .iter()
            .map(|c| {
                let key = key_of(c);
                if failed_keys.contains(&key) {
                    return Err(SinkError::retryable("an earlier change of the key failed"));
                }
                if let Some(e) = (self.fail)(c) {
                    failed_keys.push(key);
                    return Err(e);
                }
                self.delivered.lock().unwrap().push((key, lsn_of(c)));
                Ok(())
            })
            .collect()
    }
}

/// One `LeaseHandback` call.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Call {
    Release {
        partition: u32,
        epoch: u64,
    },
    Relinquish {
        partition: u32,
        epoch: u64,
        reason: String,
    },
}

#[derive(Default)]
struct Handback {
    calls: Mutex<Vec<Call>>,
}

impl Handback {
    fn calls(&self) -> Vec<Call> {
        self.calls.lock().unwrap().clone()
    }

    fn of(&self, partition: u32) -> Vec<Call> {
        self.calls()
            .into_iter()
            .filter(|c| match c {
                Call::Release { partition: p, .. } | Call::Relinquish { partition: p, .. } => {
                    *p == partition
                }
            })
            .collect()
    }
}

fn partition_of_lease(name: &LeaseName) -> u32 {
    match name {
        LeaseName::Partition { partition, .. } => *partition,
        other => panic!("not a partition lease: {other:?}"),
    }
}

impl LeaseHandback for Handback {
    fn release(&self, name: &LeaseName, epoch: u64) {
        self.calls.lock().unwrap().push(Call::Release {
            partition: partition_of_lease(name),
            epoch,
        });
    }

    fn relinquish(&self, name: &LeaseName, epoch: u64, reason: &str) {
        self.calls.lock().unwrap().push(Call::Relinquish {
            partition: partition_of_lease(name),
            epoch,
            reason: reason.into(),
        });
    }
}

/// A worker process of the test: its own guard clock, guard map and handback.
struct Member {
    clock: Arc<ManualClock>,
    guards: watch::Sender<BTreeMap<String, LeaseGuard>>,
    controls: Mutex<BTreeMap<u32, GuardControl>>,
    handback: Arc<Handback>,
    shutdown: CancellationToken,
    task: JoinHandle<Result<(), WorkerError>>,
    status: watch::Receiver<BTreeMap<u32, PartitionStatus>>,
    ready: ReadyFlag,
}

impl Member {
    /// Starts the worker `build` makes from a leased assignment of member `name`.
    fn start(name: &str, build: impl FnOnce(Assignment) -> Worker) -> Self {
        Self::start_with_clock(name, Arc::new(ManualClock::new()), build)
    }

    /// [`Self::start`] with guards on `clock`.
    fn start_with_clock(
        name: &str,
        clock: Arc<ManualClock>,
        build: impl FnOnce(Assignment) -> Worker,
    ) -> Self {
        let guards = watch::channel(BTreeMap::new()).0;
        let handback = Arc::new(Handback::default());
        let assignment = Assignment::Leased {
            member: name.into(),
            guards: guards.subscribe(),
            handback: handback.clone(),
        };
        let ready = ReadyFlag::detached();
        let worker = build(assignment).with_readiness(ready.clone());
        let status = worker.partition_status();
        let shutdown = CancellationToken::new();
        let token = shutdown.clone();
        let task = tokio::spawn(async move { worker.run(token).await });
        Self {
            clock,
            guards,
            controls: Mutex::default(),
            handback,
            shutdown,
            task,
            status,
            ready,
        }
    }

    /// Grants `partition` to this member at `epoch`, valid for [`LONG`] on its clock.
    fn grant(&self, partition: u32, epoch: u64) {
        let name = LeaseName::Partition {
            pipeline: PIPELINE.into(),
            partition,
        };
        let clock: Arc<dyn GuardClock> = self.clock.clone();
        let (control, guard) = LeaseGuard::issue(name, epoch, clock.now() + LONG, clock);
        self.controls.lock().unwrap().insert(partition, control);
        self.guards.send_modify(|map| {
            map.insert(partition.to_string(), guard);
        });
    }

    /// Publishes a guard of `partition` at `epoch` that the coordinator abandoned first (its stop
    /// came before any task adopted it).
    fn grant_abandoned(&self, partition: u32, epoch: u64) {
        let name = LeaseName::Partition {
            pipeline: PIPELINE.into(),
            partition,
        };
        let clock: Arc<dyn GuardClock> = self.clock.clone();
        let (control, guard) = LeaseGuard::issue(name, epoch, clock.now() + LONG, clock);
        assert!(control.abandon());
        self.controls.lock().unwrap().insert(partition, control);
        self.guards.send_modify(|map| {
            map.insert(partition.to_string(), guard);
        });
    }

    fn revoke(&self, partition: u32) {
        self.controls.lock().unwrap()[&partition].request_revoke();
    }

    fn mark_lost(&self, partition: u32) {
        self.controls.lock().unwrap()[&partition].mark_lost();
    }

    /// Moves this member's clock past every guard's deadline (a stalled process).
    fn expire(&self) {
        self.clock.advance(LONG * 2);
    }

    fn halted(&self, partition: u32) -> Option<String> {
        self.status
            .borrow()
            .get(&partition)
            .and_then(|s| s.halted.clone())
    }

    async fn stop(self) -> Result<(), WorkerError> {
        self.shutdown.cancel();
        tokio::time::timeout(Duration::from_secs(5), self.task)
            .await
            .expect("the worker stops")
            .expect("no panic")
    }
}

async fn wait_for_call(member: &Member, partition: u32) -> Call {
    wait_until("a handback call", Duration::from_secs(5), async || {
        !member.handback.of(partition).is_empty()
    })
    .await;
    member.handback.of(partition)[0].clone()
}

fn plain(
    log: &Arc<MemoryLog>,
    parking: Arc<dyn ParkingStore>,
    sink: Arc<dyn Sink>,
) -> impl FnOnce(Assignment) -> Worker {
    plain_with(log, parking, sink, |_| {})
}

fn plain_with(
    log: &Arc<MemoryLog>,
    parking: Arc<dyn ParkingStore>,
    sink: Arc<dyn Sink>,
    tweak: impl FnOnce(&mut WorkerConfig),
) -> impl FnOnce(Assignment) -> Worker {
    let log: Arc<dyn LogStore> = log.clone();
    move |assignment| {
        let mut cfg = config(assignment);
        tweak(&mut cfg);
        Worker::new(
            log,
            parking,
            Arc::new(MemorySchemaRegistry::new()),
            sink,
            cfg,
        )
    }
}

fn fenced_parking(log: &Arc<MemoryLog>) -> Arc<MemoryParking> {
    Arc::new(MemoryParking::fenced_by(log.clone()))
}

async fn all_parked(parking: &dyn ParkingStore) -> Vec<Parked> {
    parking
        .list(
            PIPELINE,
            ParkedFilter {
                status: None,
                partition: None,
                after: None,
                limit: 1000,
            },
        )
        .await
        .unwrap()
}

#[tokio::test]
async fn leased_worker_delivers_only_held_partitions() {
    let log = Arc::new(MemoryLog::new(PARTITIONS));
    let parking = fenced_parking(&log);
    let sink = TestSink::ok();
    let a = Member::start("a", plain(&log, parking.clone(), sink.clone()));
    // A member holding nothing is ready once its first (empty) map is applied.
    wait_until(
        "ready with no partitions",
        Duration::from_secs(2),
        async || a.ready.is_ready(),
    )
    .await;
    for p in 0..PARTITIONS {
        fill(&log, p, &keys_in(p, 3)).await;
    }
    a.grant(0, 10);
    a.grant(2, 10);
    wait_until(
        "held partitions delivered",
        Duration::from_secs(2),
        async || committed_to_end(&log, 0).await && committed_to_end(&log, 2).await,
    )
    .await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    let delivered = sink.delivered();
    assert_eq!(delivered.len(), 6);
    assert!(
        delivered
            .iter()
            .all(|(k, _)| matches!(partition_of(*k), 0 | 2)),
        "{delivered:?}"
    );
    assert_eq!(committed(&log, 1).await, None, "never claimed");
    assert_eq!(committed(&log, 3).await, None, "never claimed");
    assert_eq!(
        a.status.borrow().keys().copied().collect::<Vec<_>>(),
        vec![0, 2]
    );

    // Granting another partition starts it.
    a.grant(1, 10);
    wait_until(
        "partition 1 delivered",
        Duration::from_secs(2),
        async || committed_to_end(&log, 1).await,
    )
    .await;
    assert!(a.handback.calls().is_empty());
    a.stop().await.unwrap();
}

/// Leased mode tells its Python step how many partitions it runs (R7, plan 16e): the count
/// follows each adopted and lost partition, and is 0 as soon as the worker stops (before its
/// tasks are joined, so a call waiting for a pool's worker process is released) and again after.
#[tokio::test]
async fn hold_follows_leased_partitions() {
    let log = Arc::new(MemoryLog::new(PARTITIONS));
    let parking = fenced_parking(&log);
    let python = Arc::new(
        FakePython::new().function("tag", Duration::from_secs(5), |c| {
            Ok(vec![python_out(c.clone())])
        }),
    );
    let step = Arc::clone(&python);
    let a = Member::start(
        "a",
        plain_with(&log, parking, TestSink::ok(), move |cfg| {
            cfg.python = Some(step);
        }),
    );
    a.grant(0, 10);
    wait_until("one held", Duration::from_secs(2), async || {
        python.holds().last() == Some(&1)
    })
    .await;
    a.grant(2, 10);
    wait_until("two held", Duration::from_secs(2), async || {
        python.holds().last() == Some(&2)
    })
    .await;
    a.mark_lost(2);
    wait_until("one lost", Duration::from_secs(5), async || {
        python.holds().last() == Some(&1)
    })
    .await;
    a.stop().await.unwrap();
    let holds = python.holds();
    assert!(holds.ends_with(&[1, 2, 1, 0, 0]), "{holds:?}");
}

#[tokio::test]
async fn revoke_stops_at_tick_boundary_then_releases() {
    let log = Arc::new(MemoryLog::new(PARTITIONS));
    let parking = fenced_parking(&log);
    let sink = TestSink::ok();
    let a = Member::start("a", plain(&log, parking.clone(), sink.clone()));
    a.grant(0, 10);
    wait_until("claimed", Duration::from_secs(2), async || {
        committed(&log, 0).await.is_some()
    })
    .await;
    sink.gate.arm();
    let keys = keys_in(0, 3);
    fill(&log, 0, &keys).await;
    sink.gate.wait_entered(1).await;

    // Revoked mid-batch: the batch finishes and commits, then the lease is released.
    a.revoke(0);
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(a.handback.calls().is_empty(), "not released mid-batch");
    assert_eq!(committed(&log, 0).await, Some(Offset(0)));
    sink.gate.open();
    let call = wait_for_call(&a, 0).await;
    assert_eq!(
        call,
        Call::Release {
            partition: 0,
            epoch: 10
        }
    );
    assert_eq!(committed(&log, 0).await, Some(Offset(3)));
    assert_eq!(sink.delivered().len(), 3);

    // Nothing more is delivered for the released partition, and the release is made once.
    fill(&log, 0, &keys).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(sink.delivered().len(), 3);
    assert_eq!(a.handback.calls().len(), 1);
    assert!(a.status.borrow().is_empty());
    a.stop().await.unwrap();
}

#[tokio::test]
async fn lost_guard_stops_before_next_sink_call() {
    let log = Arc::new(MemoryLog::new(PARTITIONS));
    let parking = fenced_parking(&log);
    // Every change fails: a batch that completed would be parked and committed past.
    let sink = TestSink::new(|_| Some(SinkError::retryable("down")));
    let a = Member::start("a", plain(&log, parking.clone(), sink.clone()));
    a.grant(0, 10);
    sink.gate.arm();
    fill(&log, 0, &keys_in(0, 3)).await;
    sink.gate.wait_entered(1).await;

    // The member stalls past its guard's deadline while the batch is in the sink.
    a.expire();
    let call = wait_for_call(&a, 0).await;
    assert!(
        matches!(
            call,
            Call::Relinquish {
                partition: 0,
                epoch: 10,
                ..
            }
        ),
        "{call:?}"
    );
    sink.gate.open();
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(sink.calls(), 1, "no further sink call");
    assert_eq!(committed(&log, 0).await, Some(Offset(0)), "no commit");
    assert!(
        all_parked(parking.as_ref()).await.is_empty(),
        "nothing parked"
    );
    assert!(!a.task.is_finished(), "the worker keeps running");
    a.stop().await.unwrap();
}

/// Delegates to a parking store; `park` waits at `gate` (after the worker's guard check, before
/// the write), and pipeline-wide maintenance calls are counted.
struct GatedParking {
    inner: Arc<MemoryParking>,
    gate: Arc<Gate>,
    expire_calls: AtomicUsize,
    purge_calls: AtomicUsize,
    fenced: AtomicUsize,
}

impl GatedParking {
    fn new(inner: Arc<MemoryParking>) -> Arc<Self> {
        Arc::new(Self {
            inner,
            gate: Gate::new(),
            expire_calls: AtomicUsize::new(0),
            purge_calls: AtomicUsize::new(0),
            fenced: AtomicUsize::new(0),
        })
    }
}

#[async_trait]
impl ParkingStore for GatedParking {
    async fn park(
        &self,
        p: &str,
        e: Vec<NewParked>,
        now: i64,
        fence: Option<&OwnerFence>,
    ) -> Result<(), ParkError> {
        self.gate.pass().await;
        let parked = self.inner.park(p, e, now, fence).await;
        if matches!(parked, Err(ParkError::Fenced { .. })) {
            self.fenced.fetch_add(1, Ordering::SeqCst);
        }
        parked
    }
    async fn any_parked(&self, p: &str, partition: u32) -> Result<bool, ParkError> {
        self.inner.any_parked(p, partition).await
    }
    async fn blocked_keys(
        &self,
        p: &str,
        partition: u32,
        keys: &[Bytes],
        b: Blocking,
    ) -> Result<Vec<Bytes>, ParkError> {
        self.inner.blocked_keys(p, partition, keys, b).await
    }
    #[allow(clippy::too_many_arguments)]
    async fn due(
        &self,
        p: &str,
        partition: u32,
        now: i64,
        b: Blocking,
        max_keys: usize,
        run_len: usize,
        max_total: usize,
    ) -> Result<Vec<Vec<Parked>>, ParkError> {
        self.inner
            .due(p, partition, now, b, max_keys, run_len, max_total)
            .await
    }
    async fn delivered(&self, id: ParkedId, fence: Option<&OwnerFence>) -> Result<(), ParkError> {
        self.inner.delivered(id, fence).await
    }
    async fn failed(
        &self,
        id: ParkedId,
        s: ParkedStatus,
        attempts: u32,
        next: Option<i64>,
        error: String,
        info: ErrorInfo,
        now: i64,
        fence: Option<&OwnerFence>,
    ) -> Result<(), ParkError> {
        self.inner
            .failed(id, s, attempts, next, error, info, now, fence)
            .await
    }
    async fn usage(&self, p: &str) -> Result<ParkedUsage, ParkError> {
        self.inner.usage(p).await
    }
    async fn stats(&self, p: &str) -> Result<ParkedStats, ParkError> {
        self.inner.stats(p).await
    }
    async fn purge_oldest(
        &self,
        p: &str,
        m: u64,
        b: u64,
        reason: &str,
        now: i64,
    ) -> Result<u64, ParkError> {
        self.purge_calls.fetch_add(1, Ordering::SeqCst);
        self.inner.purge_oldest(p, m, b, reason, now).await
    }
    async fn expire_dead(&self, p: &str, before: i64, now: i64) -> Result<u64, ParkError> {
        self.expire_calls.fetch_add(1, Ordering::SeqCst);
        self.inner.expire_dead(p, before, now).await
    }
    async fn list(&self, p: &str, f: ParkedFilter) -> Result<Vec<Parked>, ParkError> {
        self.inner.list(p, f).await
    }
    async fn get(&self, p: &str, id: ParkedId) -> Result<Option<Parked>, ParkError> {
        self.inner.get(p, id).await
    }
    async fn retry_now(
        &self,
        p: &str,
        ids: Option<&[ParkedId]>,
        now: i64,
    ) -> Result<u64, ParkError> {
        self.inner.retry_now(p, ids, now).await
    }
    async fn remove(
        &self,
        p: &str,
        ids: &[ParkedId],
        reason: &str,
        now: i64,
        fence: Option<&OwnerFence>,
    ) -> Result<u64, ParkError> {
        self.inner.remove(p, ids, reason, now, fence).await
    }
    async fn remove_where(
        &self,
        p: &str,
        status: Option<ParkedStatus>,
        reason: &str,
        now: i64,
    ) -> Result<u64, ParkError> {
        self.inner.remove_where(p, status, reason, now).await
    }
    async fn tombstone(
        &self,
        e: Vec<Tombstone>,
        fence: Option<&OwnerFence>,
    ) -> Result<(), ParkError> {
        self.inner.tombstone(e, fence).await
    }
    async fn tombstones(&self, p: &str, limit: usize) -> Result<Vec<Tombstone>, ParkError> {
        self.inner.tombstones(p, limit).await
    }
    async fn begin_redelivery(
        &self,
        p: &str,
        partition: u32,
        seq: u64,
        epoch: u64,
        ids: &[ParkedId],
        fence: Option<&OwnerFence>,
    ) -> Result<(), ParkError> {
        self.inner
            .begin_redelivery(p, partition, seq, epoch, ids, fence)
            .await
    }
    async fn pending_redelivery(
        &self,
        p: &str,
        partition: u32,
    ) -> Result<Option<PendingRedelivery>, ParkError> {
        self.inner.pending_redelivery(p, partition).await
    }
    async fn finish_redelivery(
        &self,
        p: &str,
        partition: u32,
        seq: u64,
        epoch: u64,
        fence: Option<&OwnerFence>,
    ) -> Result<u64, ParkError> {
        self.inner
            .finish_redelivery(p, partition, seq, epoch, fence)
            .await
    }
    async fn abandon_redelivery(
        &self,
        p: &str,
        partition: u32,
        seq: u64,
        epoch: u64,
        fence: Option<&OwnerFence>,
    ) -> Result<(), ParkError> {
        self.inner
            .abandon_redelivery(p, partition, seq, epoch, fence)
            .await
    }
}

/// Delegates to a `MemoryLog`, recording every commit and claim as `(partition, epoch, offset)`
/// (a claim records the offset it returned).
struct TaggedLog {
    inner: Arc<MemoryLog>,
    commits: Mutex<Vec<(u32, u64, u64)>>,
    /// While set, every claim fails with a backend error (counted in `failed_claims`).
    fail_claims: AtomicBool,
    failed_claims: AtomicUsize,
}

impl TaggedLog {
    fn new(inner: Arc<MemoryLog>) -> Arc<Self> {
        Arc::new(Self {
            inner,
            commits: Mutex::default(),
            fail_claims: AtomicBool::new(false),
            failed_claims: AtomicUsize::new(0),
        })
    }

    fn commits(&self) -> Vec<(u32, u64, u64)> {
        self.commits.lock().unwrap().clone()
    }
}

#[async_trait]
impl LogStore for TaggedLog {
    fn partitions(&self) -> u32 {
        self.inner.partitions()
    }

    async fn identity(
        &self,
        group: &walle_core::log::ConsumerGroup,
    ) -> Result<walle_core::log::LogIdentity, walle_core::log::LogError> {
        self.inner.identity(group).await
    }

    async fn shared_end(
        &self,
        partition: u32,
    ) -> Result<walle_core::log::Offset, walle_core::log::LogError> {
        self.inner.shared_end(partition).await
    }
    async fn append(
        &self,
        lease: &WriterLease,
        partition: u32,
        batch: Vec<Change>,
    ) -> Result<OffsetRange, LogError> {
        self.inner.append(lease, partition, batch).await
    }
    async fn read(
        &self,
        partition: u32,
        from: Offset,
        max: usize,
    ) -> Result<Vec<LogEntry>, LogError> {
        self.inner.read(partition, from, max).await
    }
    async fn end(&self, partition: u32) -> Result<Offset, LogError> {
        self.inner.end(partition).await
    }
    async fn wait_for(
        &self,
        partition: u32,
        after: Offset,
        timeout: Duration,
    ) -> Result<bool, LogError> {
        self.inner.wait_for(partition, after, timeout).await
    }
    async fn commit(
        &self,
        group: &ConsumerGroup,
        lease: &ConsumerLease,
        partition: u32,
        next: Offset,
    ) -> Result<(), LogError> {
        self.inner.commit(group, lease, partition, next).await?;
        self.commits
            .lock()
            .unwrap()
            .push((partition, lease.epoch, next.0));
        Ok(())
    }
    async fn committed(
        &self,
        group: &ConsumerGroup,
        partition: u32,
    ) -> Result<Option<Offset>, LogError> {
        self.inner.committed(group, partition).await
    }
    async fn join(
        &self,
        group: &ConsumerGroup,
        lease: &ConsumerLease,
        partition: u32,
    ) -> Result<Offset, LogError> {
        self.inner.join(group, lease, partition).await
    }
    async fn claim(
        &self,
        group: &ConsumerGroup,
        lease: &ConsumerLease,
        partition: u32,
    ) -> Result<Offset, LogError> {
        if self.fail_claims.load(Ordering::SeqCst) {
            self.failed_claims.fetch_add(1, Ordering::SeqCst);
            return Err(LogError::Backend("transient".into()));
        }
        let start = self.inner.claim(group, lease, partition).await?;
        self.commits
            .lock()
            .unwrap()
            .push((partition, lease.epoch, start.0));
        Ok(start)
    }

    async fn join_at(
        &self,
        group: &ConsumerGroup,
        lease: &ConsumerLease,
        partition: u32,
        at: Offset,
    ) -> Result<Offset, LogError> {
        self.inner.join_at(group, lease, partition, at).await
    }

    async fn claim_existing(
        &self,
        group: &ConsumerGroup,
        lease: &ConsumerLease,
        partition: u32,
    ) -> Result<Option<Offset>, LogError> {
        self.inner.claim_existing(group, lease, partition).await
    }

    async fn commit_existing(
        &self,
        group: &ConsumerGroup,
        lease: &ConsumerLease,
        partition: u32,
        next: Offset,
    ) -> Result<(), LogError> {
        self.inner
            .commit_existing(group, lease, partition, next)
            .await
    }

    async fn first_offset_at(&self, partition: u32, at_us: i64) -> Result<Offset, LogError> {
        self.inner.first_offset_at(partition, at_us).await
    }

    async fn oldest(&self, partition: u32) -> Result<OldestRetained, LogError> {
        self.inner.oldest(partition).await
    }

    async fn floor(
        &self,
        group: &ConsumerGroup,
        partition: u32,
    ) -> Result<Option<Floor>, LogError> {
        self.inner.floor(group, partition).await
    }
}

/// The scenario of D14 and D4 for a stalled holder: member A passes its guard checks, then
/// stalls (here: blocked by gates) past its deadline, both inside a park (partition 0) and inside
/// a sink call (partition 1). B takes both partitions over. When A resumes, its park is fenced in
/// the store, its sink call has lost the race (and was abandoned), and none of its commits lands.
#[tokio::test]
async fn stalled_member_resumes_without_acting_on_lost_partitions() {
    let memory = Arc::new(MemoryLog::new(PARTITIONS));
    let store = fenced_parking(&memory);
    let a_parking = GatedParking::new(store.clone());
    let a_log = TaggedLog::new(memory.clone());
    let k0 = keys_in(0, 2);
    let k1 = keys_in(1, 2);
    // A fails partition 0's first key (so it parks), and blocks in the sink on partition 1.
    let failing = k0[0];
    let a_sink = TestSink::new(move |c| (key_of(c) == failing).then(|| SinkError::retryable("x")));
    let a_log_dyn: Arc<dyn LogStore> = a_log.clone();
    let a_parking_dyn: Arc<dyn ParkingStore> = a_parking.clone();
    let a_sink_dyn: Arc<dyn Sink> = a_sink.clone();
    let a = Member::start("a", move |assignment| {
        Worker::new(
            a_log_dyn,
            a_parking_dyn,
            Arc::new(MemorySchemaRegistry::new()),
            a_sink_dyn,
            config(assignment),
        )
    });
    a.grant(0, 10);
    a.grant(1, 10);
    wait_until("both claimed", Duration::from_secs(2), async || {
        committed(&memory, 0).await.is_some() && committed(&memory, 1).await.is_some()
    })
    .await;
    a_parking.gate.arm();
    fill(&memory, 0, &k0).await;
    a_parking.gate.wait_entered(1).await;
    a_sink.gate.arm();
    let calls_before = a_sink.calls();
    fill(&memory, 1, &k1).await;
    a_sink.gate.wait_entered(1).await;

    // A stalls past its deadline; its sink call loses the race at once.
    a.expire();
    let call = wait_for_call(&a, 1).await;
    assert!(
        matches!(
            call,
            Call::Relinquish {
                partition: 1,
                epoch: 10,
                ..
            }
        ),
        "{call:?}"
    );

    // B takes both partitions over and delivers everything.
    let b_sink = TestSink::ok();
    let b = Member::start("b", plain(&memory, store.clone(), b_sink.clone()));
    b.grant(0, 20);
    b.grant(1, 20);
    wait_until("B delivered both", Duration::from_secs(2), async || {
        committed_to_end(&memory, 0).await && committed_to_end(&memory, 1).await
    })
    .await;
    let a_commits_before = a_log.commits();

    // A resumes: its park is fenced, its sink call long abandoned.
    a_parking.gate.open();
    a_sink.gate.open();
    let call = wait_for_call(&a, 0).await;
    assert!(
        matches!(&call, Call::Relinquish { partition: 0, epoch: 10, reason } if reason.contains("fenced")),
        "{call:?}"
    );
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(
        a_parking.fenced.load(Ordering::SeqCst),
        1,
        "A's park was fenced"
    );
    assert!(
        all_parked(store.as_ref()).await.is_empty(),
        "nothing parked"
    );
    assert_eq!(
        a_log.commits(),
        a_commits_before,
        "no commit of A after B took over"
    );
    assert!(
        a_log.commits().iter().all(|(_, _, offset)| *offset == 0),
        "A never committed past the start: {:?}",
        a_log.commits()
    );
    assert_eq!(
        a_sink.calls(),
        calls_before + 1,
        "A made no further sink call"
    );
    assert_eq!(committed(&memory, 0).await, Some(Offset(2)));
    assert_eq!(committed(&memory, 1).await, Some(Offset(2)));
    assert_eq!(b_sink.lsns_of(k0[0]), vec![0]);
    assert_eq!(b_sink.lsns_of(k1[0]), vec![0]);
    assert!(b.handback.calls().is_empty());
    assert!(!a.task.is_finished(), "A keeps running");
    a.stop().await.unwrap();
    b.stop().await.unwrap();
}

#[tokio::test]
async fn consumer_fenced_stops_one_partition_not_the_worker() {
    let log = Arc::new(MemoryLog::new(PARTITIONS));
    let parking = fenced_parking(&log);
    let sink = TestSink::ok();
    let a = Member::start("a", plain(&log, parking.clone(), sink.clone()));
    a.grant(0, 10);
    a.grant(1, 10);
    wait_until("both claimed", Duration::from_secs(2), async || {
        committed(&log, 0).await.is_some() && committed(&log, 1).await.is_some()
    })
    .await;
    // A newer owner claims partition 0.
    let newer = ConsumerLease {
        member: "b".into(),
        epoch: 20,
    };
    log.claim(&group(), &newer, 0).await.unwrap();
    fill(&log, 0, &keys_in(0, 2)).await;
    fill(&log, 1, &keys_in(1, 2)).await;
    let call = wait_for_call(&a, 0).await;
    assert!(
        matches!(&call, Call::Relinquish { partition: 0, epoch: 10, reason } if reason.contains("fenced")),
        "{call:?}"
    );
    wait_until(
        "partition 1 keeps flowing",
        Duration::from_secs(2),
        async || committed_to_end(&log, 1).await,
    )
    .await;
    assert_eq!(committed(&log, 0).await, Some(Offset(0)));
    fill(&log, 1, &keys_in(1, 3)[2..]).await;
    wait_until(
        "partition 1 still flowing",
        Duration::from_secs(2),
        async || committed_to_end(&log, 1).await,
    )
    .await;
    assert!(!a.task.is_finished());
    assert!(a.handback.of(1).is_empty());
    let handback = a.handback.clone();
    a.stop().await.unwrap();
    assert_eq!(
        handback.of(1),
        vec![Call::Release {
            partition: 1,
            epoch: 10
        }],
        "a shutdown releases a valid lease"
    );
}

/// A store on tokio's (paused) clock, in unix microseconds.
fn lease_store() -> Arc<MemoryLeases> {
    let start = tokio::time::Instant::now();
    let base: i64 = 1_800_000_000_000_000;
    Arc::new(MemoryLeases::with_clock(Arc::new(move || {
        base + i64::try_from(start.elapsed().as_micros()).unwrap()
    })))
}

/// A sink call longer than `lease_ttl` succeeds while the coordinator keeps renewing: the race
/// is against the guard's loss, not a timeout fixed at the call's start.
#[tokio::test(start_paused = true)]
async fn slow_sink_call_succeeds_while_renewals_succeed() {
    let log = Arc::new(MemoryLog::new(1));
    let parking = fenced_parking(&log);
    let sink = Arc::new(TestSink {
        delay: Duration::from_secs(20),
        ..Arc::into_inner(TestSink::ok()).unwrap()
    });
    let stop = CancellationToken::new();
    let settings = ClusterSettings {
        lease_ttl: Duration::from_secs(10),
        renew_interval: Duration::from_secs(2),
        safety_margin: Duration::from_secs(2),
        shutdown_timeout: Duration::from_secs(5),
    };
    let scope = ScopeSpec {
        scope: "workers:p".into(),
        items: vec!["0".into()],
        kind: ScopeKind::Partitions {
            pipeline: PIPELINE.into(),
        },
        digest: String::new(),
    };
    let (handle, coordinator) = Coordinator::spawn(
        lease_store(),
        MemberId(Uuid::from_u128(1)),
        settings,
        vec![scope],
        stop.clone(),
    )
    .unwrap();
    let guards = handle.subscribe("workers:p");
    let worker = Worker::new(
        log.clone(),
        parking,
        Arc::new(MemorySchemaRegistry::new()),
        sink.clone(),
        config(Assignment::Leased {
            member: "a".into(),
            guards: guards.clone(),
            handback: Arc::new(handle.clone()),
        }),
    );
    let worker_stop = stop.child_token();
    let task = tokio::spawn({
        let token = worker_stop.clone();
        async move { worker.run(token).await }
    });
    let mut granted = guards.clone();
    granted
        .wait_for(|g| g.contains_key("0"))
        .await
        .expect("granted");
    let epoch = granted.borrow()["0"].epoch();
    fill(&log, 0, &[1, 2, 3]).await;
    let started = tokio::time::Instant::now();
    wait_until(
        "the slow batch committed",
        Duration::from_secs(60),
        async || committed(&log, 0).await == Some(Offset(3)),
    )
    .await;
    assert!(started.elapsed() >= Duration::from_secs(20));
    assert_eq!(sink.delivered().len(), 3);
    assert_eq!(sink.calls(), 1, "delivered in one call, not retried");
    assert_eq!(
        guards.borrow()["0"].epoch(),
        epoch,
        "the same lease throughout"
    );
    assert_eq!(handle.status().relinquished, 0);
    stop.cancel();
    task.await.unwrap().unwrap();
    coordinator.await.unwrap();
}

#[tokio::test]
async fn sink_call_loses_race_when_guard_is_lost() {
    let log = Arc::new(MemoryLog::new(PARTITIONS));
    let parking = fenced_parking(&log);
    let sink = TestSink::new(|_| Some(SinkError::retryable("down")));
    let a = Member::start("a", plain(&log, parking.clone(), sink.clone()));
    a.grant(0, 10);
    sink.gate.arm();
    fill(&log, 0, &keys_in(0, 2)).await;
    sink.gate.wait_entered(1).await;
    // The coordinator marks the lease lost (a failed renewal past the deadline).
    a.mark_lost(0);
    let call = wait_for_call(&a, 0).await;
    assert!(
        matches!(&call, Call::Relinquish { partition: 0, epoch: 10, reason } if reason.contains("lost")),
        "{call:?}"
    );
    // The call is abandoned: a retryable failure of the batch, nothing committed or parked.
    sink.gate.open();
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(sink.calls(), 1);
    assert_eq!(committed(&log, 0).await, Some(Offset(0)));
    assert!(all_parked(parking.as_ref()).await.is_empty());
    assert_eq!(a.handback.calls().len(), 1);
    a.stop().await.unwrap();
}

#[tokio::test]
async fn fatal_partition_error_halts_without_cascade() {
    let log = Arc::new(MemoryLog::new(PARTITIONS));
    let parking = fenced_parking(&log);
    let poison = keys_in(1, 1)[0];
    let short = move |c: &Change| key_of(c) == poison;
    let sink_a = Arc::new(TestSink {
        short: Box::new(short),
        ..Arc::into_inner(TestSink::ok()).unwrap()
    });
    let a = Member::start("a", plain(&log, parking.clone(), sink_a.clone()));
    for p in 0..PARTITIONS {
        a.grant(p, 10);
        fill(&log, p, &keys_in(p, 2)).await;
    }
    wait_until(
        "partition 1 halted on A",
        Duration::from_secs(2),
        async || a.halted(1).is_some(),
    )
    .await;
    assert!(
        a.halted(1).unwrap().contains("returned 0 results"),
        "{:?}",
        a.halted(1)
    );
    for p in [0, 2, 3] {
        wait_until("the others flow", Duration::from_secs(2), async || {
            committed_to_end(&log, p).await
        })
        .await;
        assert_eq!(a.halted(p), None);
    }
    for p in [0, 2, 3] {
        fill(&log, p, &keys_in(p, 3)[2..]).await;
    }
    wait_until(
        "the others keep flowing",
        Duration::from_secs(2),
        async || {
            committed_to_end(&log, 0).await
                && committed_to_end(&log, 2).await
                && committed_to_end(&log, 3).await
        },
    )
    .await;
    assert!(!a.task.is_finished(), "A keeps running");
    assert!(
        a.handback.calls().is_empty(),
        "a halted partition keeps its lease"
    );

    // Kill A: B takes everything over, halts partition 1 too, and keeps running.
    a.task.abort();
    let sink_b = Arc::new(TestSink {
        short: Box::new(short),
        ..Arc::into_inner(TestSink::ok()).unwrap()
    });
    let b = Member::start("b", plain(&log, parking.clone(), sink_b.clone()));
    for p in 0..PARTITIONS {
        b.grant(p, 20);
        fill(&log, p, &keys_in(p, 4)[3..]).await;
    }
    wait_until(
        "partition 1 halted on B",
        Duration::from_secs(2),
        async || b.halted(1).is_some(),
    )
    .await;
    wait_until(
        "B delivers the others",
        Duration::from_secs(2),
        async || {
            committed_to_end(&log, 0).await
                && committed_to_end(&log, 2).await
                && committed_to_end(&log, 3).await
        },
    )
    .await;
    assert!(!b.task.is_finished(), "B keeps running");
    assert_eq!(b.status.borrow()[&1].epoch, 20);
    // A halted partition revoked while it waits to restart releases its lease.
    b.revoke(1);
    assert_eq!(
        wait_for_call(&b, 1).await,
        Call::Release {
            partition: 1,
            epoch: 20
        }
    );
    b.stop().await.unwrap();
}

/// A partition task that panics (here: its sink) halts that partition, like a fatal error: the
/// member keeps its lease and the other partitions, and does not crash.
#[tokio::test]
async fn panicking_partition_halts_without_crashing_the_member() {
    let log = Arc::new(MemoryLog::new(PARTITIONS));
    let parking = fenced_parking(&log);
    let poison = keys_in(1, 1)[0];
    let sink = TestSink::new(move |c| {
        assert_ne!(key_of(c), poison, "the sink panics on the poison key");
        None
    });
    let a = Member::start("a", plain(&log, parking.clone(), sink.clone()));
    for p in 0..PARTITIONS {
        a.grant(p, 10);
        fill(&log, p, &keys_in(p, 2)).await;
    }
    wait_until(
        "partition 1 halted on A",
        Duration::from_secs(2),
        async || a.halted(1).is_some(),
    )
    .await;
    let halted = a.halted(1).unwrap();
    assert!(
        halted.contains("panicked") && halted.contains("poison key"),
        "{halted}"
    );
    for p in [0, 2, 3] {
        wait_until("the others flow", Duration::from_secs(2), async || {
            committed_to_end(&log, p).await
        })
        .await;
        assert_eq!(a.halted(p), None);
    }
    assert!(!a.task.is_finished(), "A keeps running");
    assert!(
        a.handback.calls().is_empty(),
        "a halted partition keeps its lease"
    );
    // Revoked while it waits to restart: it releases its lease as usual.
    a.revoke(1);
    assert_eq!(
        wait_for_call(&a, 1).await,
        Call::Release {
            partition: 1,
            epoch: 10
        }
    );
    a.stop().await.unwrap();
}

/// Pipeline-wide maintenance does not depend on partition 0: with partition 0 halted on one
/// member, another member's partition keeps the parked store within its limits under
/// `discard: old` (purging for its own parks) and expires dead entries on its own schedule.
#[tokio::test]
async fn halted_partition_zero_does_not_stop_limits_or_expiry() {
    let log = Arc::new(MemoryLog::new(PARTITIONS));
    let store = fenced_parking(&log);
    let tweak = |cfg: &mut WorkerConfig| {
        cfg.failure.limits.max_messages = 2;
        cfg.failure.limits.max_age = Some(Duration::from_secs(60));
        cfg.failure.discard = Discard::Old;
    };
    // A halts partition 0 (every batch gets a wrong-length outcome).
    let a_sink = Arc::new(TestSink {
        short: Box::new(|_| true),
        ..Arc::into_inner(TestSink::ok()).unwrap()
    });
    let a = Member::start("a", plain_with(&log, store.clone(), a_sink, tweak));
    a.grant(0, 10);
    fill(&log, 0, &keys_in(0, 1)).await;
    wait_until("partition 0 halted", Duration::from_secs(2), async || {
        a.halted(0).is_some()
    })
    .await;

    // B holds partition 1: its first key is fatal (parked dead), the others always retryable.
    let keys = keys_in(1, 4);
    let dead = keys[0];
    let b_parking = GatedParking::new(store.clone());
    let now = Arc::new(std::sync::atomic::AtomicI64::new(1_800_000_000_000_000));
    let b_sink = TestSink::new(move |c| {
        Some(if key_of(c) == dead {
            SinkError::fatal("poison")
        } else {
            SinkError::retryable("down")
        })
    });
    let build = {
        let log: Arc<dyn LogStore> = log.clone();
        let parking: Arc<dyn ParkingStore> = b_parking.clone();
        let now = now.clone();
        move |assignment| {
            let mut cfg = config(assignment);
            tweak(&mut cfg);
            Worker::new(
                log,
                parking,
                Arc::new(MemorySchemaRegistry::new()),
                b_sink,
                cfg,
            )
            .with_clock(Arc::new(move || now.load(Ordering::SeqCst)))
        }
    };
    let b = Member::start("b", build);
    b.grant(1, 10);
    fill(&log, 1, &[dead]).await;
    wait_until(
        "the dead change parked",
        Duration::from_secs(2),
        async || committed_to_end(&log, 1).await,
    )
    .await;
    assert_eq!(all_parked(store.as_ref()).await.len(), 1);
    // Two minutes later (worker clock) the dead entry is older than `max_age`: B expires it.
    now.fetch_add(120_000_000, Ordering::SeqCst);
    wait_until(
        "the dead entry expired",
        Duration::from_secs(3),
        async || all_parked(store.as_ref()).await.is_empty(),
    )
    .await;
    assert!(b_parking.expire_calls.load(Ordering::SeqCst) > 0);

    // B's parks stay within the limit: it purges the oldest to make room.
    for key in &keys[1..] {
        fill(&log, 1, &[*key]).await;
        wait_until("parked", Duration::from_secs(2), async || {
            committed_to_end(&log, 1).await
        })
        .await;
        assert!(store.usage(PIPELINE).await.unwrap().messages <= 2);
    }
    let stones = store.tombstones(PIPELINE, 100).await.unwrap();
    let reasons: Vec<&str> = stones.iter().map(|s| s.reason.as_str()).collect();
    assert_eq!(
        reasons.iter().filter(|r| **r == "expired").count(),
        1,
        "{reasons:?}"
    );
    assert_eq!(
        reasons.iter().filter(|r| **r == "discarded_old").count(),
        1,
        "{reasons:?}"
    );
    assert!(b_parking.purge_calls.load(Ordering::SeqCst) > 0);
    assert!(a.halted(0).is_some(), "partition 0 is still halted");
    a.stop().await.unwrap();
    b.stop().await.unwrap();
}

/// A halted partition whose guard is both revoked and lost while it waits to restart hands the
/// lease back as lost (relinquish), not released.
#[tokio::test]
async fn halted_partition_lost_while_revoked_relinquishes() {
    let log = Arc::new(MemoryLog::new(PARTITIONS));
    let parking = fenced_parking(&log);
    let sink = Arc::new(TestSink {
        short: Box::new(|_| true),
        ..Arc::into_inner(TestSink::ok()).unwrap()
    });
    let a = Member::start("a", plain(&log, parking.clone(), sink));
    a.grant(0, 10);
    fill(&log, 0, &keys_in(0, 1)).await;
    wait_until("halted", Duration::from_secs(2), async || {
        a.halted(0).is_some()
    })
    .await;
    a.revoke(0);
    a.mark_lost(0);
    let call = wait_for_call(&a, 0).await;
    assert!(
        matches!(
            call,
            Call::Relinquish {
                partition: 0,
                epoch: 10,
                ..
            }
        ),
        "{call:?}"
    );
    assert_eq!(a.handback.calls().len(), 1);
    a.stop().await.unwrap();
}

/// A revoke while the partition is still starting (its claim keeps failing transiently) stops
/// it between the retries and releases the lease.
#[tokio::test]
async fn revoke_during_start_up_retries_releases() {
    let memory = Arc::new(MemoryLog::new(PARTITIONS));
    let log = TaggedLog::new(memory.clone());
    log.fail_claims.store(true, Ordering::SeqCst);
    let parking = fenced_parking(&memory);
    let build = {
        let log: Arc<dyn LogStore> = log.clone();
        let parking: Arc<dyn ParkingStore> = parking.clone();
        move |assignment| {
            Worker::new(
                log,
                parking,
                Arc::new(MemorySchemaRegistry::new()),
                TestSink::ok(),
                config(assignment),
            )
        }
    };
    let a = Member::start("a", build);
    a.grant(0, 10);
    wait_until("claim retried", Duration::from_secs(3), async || {
        log.failed_claims.load(Ordering::SeqCst) >= 2
    })
    .await;
    a.revoke(0);
    let call = tokio::time::timeout(Duration::from_secs(1), wait_for_call(&a, 0))
        .await
        .expect("released without waiting out the retry backoff");
    assert_eq!(
        call,
        Call::Release {
            partition: 0,
            epoch: 10
        }
    );
    assert_eq!(committed(&memory, 0).await, None, "never claimed");
    a.stop().await.unwrap();
}

#[tokio::test]
async fn parked_runs_follow_the_partition_to_its_new_owner() {
    let log = Arc::new(MemoryLog::new(PARTITIONS));
    let parking = fenced_parking(&log);
    let keys = keys_in(0, 2);
    let (bad, good) = (keys[0], keys[1]);
    let a_sink = TestSink::new(move |c| (key_of(c) == bad).then(|| SinkError::retryable("down")));
    let a = Member::start("a", plain(&log, parking.clone(), a_sink.clone()));
    a.grant(0, 10);
    fill(&log, 0, &[bad, good, bad, bad]).await;
    wait_until("A parked the bad key", Duration::from_secs(2), async || {
        committed_to_end(&log, 0).await
    })
    .await;
    assert_eq!(all_parked(parking.as_ref()).await.len(), 3);
    a.revoke(0);
    assert_eq!(
        wait_for_call(&a, 0).await,
        Call::Release {
            partition: 0,
            epoch: 10
        }
    );

    // B takes the partition: the parked run is redelivered in order, ahead of the key's newer
    // changes.
    let b_sink = TestSink::ok();
    let b = Member::start("b", plain(&log, parking.clone(), b_sink.clone()));
    b.grant(0, 20);
    fill(&log, 0, &[bad]).await;
    wait_until("B redelivered", Duration::from_secs(3), async || {
        b_sink.lsns_of(bad).len() == 4
    })
    .await;
    assert_eq!(b_sink.lsns_of(bad), vec![0, 2, 3, 4]);
    assert_eq!(a_sink.lsns_of(good), vec![1]);
    assert!(b_sink.lsns_of(good).is_empty());
    wait_until(
        "the parked store drained",
        Duration::from_secs(2),
        async || all_parked(parking.as_ref()).await.is_empty(),
    )
    .await;
    a.stop().await.unwrap();
    b.stop().await.unwrap();
}

#[tokio::test]
async fn sink_fenced_with_valid_guard_reopens() {
    let log = Arc::new(MemoryLog::new(PARTITIONS));
    let parking = fenced_parking(&log);
    let sink = Arc::new(MemoryTxnSink::new());
    let build = {
        let log: Arc<dyn LogStore> = log.clone();
        let parking: Arc<dyn ParkingStore> = parking.clone();
        let sink = sink.clone();
        move |assignment| {
            Worker::exactly_once(
                log,
                parking,
                Arc::new(MemorySchemaRegistry::new()),
                sink,
                WorkerConfig {
                    delivery: DeliveryGuarantee::ExactlyOnce,
                    ..config(assignment)
                },
            )
        }
    };
    let a = Member::start("a", build);
    a.grant(0, 10);
    wait_until("opened", Duration::from_secs(2), async || {
        sink.opens(0) == 1
    })
    .await;
    // Fenced at the sink while the guard is valid (a sink-side timeout, or a stale holder's
    // reopen): the partition reopens after a backoff and carries on.
    drop(sink.open(0).await.unwrap());
    let keys = keys_in(0, 3);
    fill(&log, 0, &keys).await;
    wait_until(
        "delivered after the reopen",
        Duration::from_secs(5),
        async || sink.visible(0).len() == 3,
    )
    .await;
    assert_eq!(sink.opens(0), 3, "one reopen");
    assert_eq!(
        sink.committed(0).map(|c| (c.next, c.epoch)),
        Some((Offset(3), 10))
    );
    wait_until("walle caught up", Duration::from_secs(2), async || {
        committed(&log, 0).await == Some(Offset(3))
    })
    .await;
    assert!(a.handback.calls().is_empty(), "the lease is kept");
    assert_eq!(a.halted(0), None);
    a.stop().await.unwrap();
}

/// The guard expires while a sink call is in flight, but the call returns first (it wins the
/// race): the commit after it (and, for a failed change, the park) checks the guard and does not
/// happen. The batch is delivered again by the next owner (at-least-once).
#[tokio::test]
async fn guard_is_checked_before_the_commit_and_park_after_a_sink_call() {
    for fails in [false, true] {
        let log = Arc::new(MemoryLog::new(PARTITIONS));
        let parking = fenced_parking(&log);
        let clock = Arc::new(ManualClock::new());
        let expired = AtomicBool::new(false);
        let sink = Arc::new(TestSink {
            hook: Box::new({
                let clock = clock.clone();
                move || {
                    if !expired.swap(true, Ordering::SeqCst) {
                        clock.advance(LONG * 2);
                    }
                }
            }),
            ..Arc::into_inner(TestSink::new(move |_| {
                fails.then(|| SinkError::retryable("down"))
            }))
            .unwrap()
        });
        let a = Member::start_with_clock("a", clock, plain(&log, parking.clone(), sink.clone()));
        a.grant(0, 10);
        wait_until("claimed", Duration::from_secs(2), async || {
            committed(&log, 0).await.is_some()
        })
        .await;
        fill(&log, 0, &keys_in(0, 2)).await;
        let call = wait_for_call(&a, 0).await;
        assert!(
            matches!(
                call,
                Call::Relinquish {
                    partition: 0,
                    epoch: 10,
                    ..
                }
            ),
            "{call:?}"
        );
        assert_eq!(sink.calls(), 1);
        assert_eq!(sink.delivered().len(), if fails { 0 } else { 2 });
        assert_eq!(committed(&log, 0).await, Some(Offset(0)), "no commit");
        assert!(
            all_parked(parking.as_ref()).await.is_empty(),
            "nothing parked"
        );
        a.stop().await.unwrap();
    }
}

/// A partition granted as the member stops (the coordinator's acquire was in flight when the
/// shared stop fired): the worker exits at once without running it, and the lease is handed back
/// at once, not renewed until the shutdown timeout.
#[tokio::test(start_paused = true)]
async fn guard_granted_as_the_worker_stops_is_handed_back() {
    let log = Arc::new(MemoryLog::new(1));
    let parking = fenced_parking(&log);
    let sink = TestSink::ok();
    let stop = CancellationToken::new();
    let settings = ClusterSettings {
        lease_ttl: Duration::from_secs(10),
        renew_interval: Duration::from_secs(2),
        safety_margin: Duration::from_secs(2),
        shutdown_timeout: Duration::from_secs(5),
    };
    let scope = ScopeSpec {
        scope: "workers:p".into(),
        items: vec!["0".into()],
        kind: ScopeKind::Partitions {
            pipeline: PIPELINE.into(),
        },
        digest: String::new(),
    };
    let gated = Arc::new(GatedLeases::new(lease_store(), Duration::from_millis(10)));
    let (handle, coordinator) = Coordinator::spawn(
        gated.clone(),
        MemberId(Uuid::from_u128(1)),
        settings,
        vec![scope],
        stop.clone(),
    )
    .unwrap();
    let worker = Worker::new(
        log.clone(),
        parking,
        Arc::new(MemorySchemaRegistry::new()),
        sink.clone(),
        config(Assignment::Leased {
            member: "a".into(),
            guards: handle.subscribe("workers:p"),
            handback: Arc::new(handle.clone()),
        }),
    );
    let task = tokio::spawn({
        let token = stop.clone();
        async move { worker.run(token).await }
    });
    wait_until(
        "the acquire is in flight",
        Duration::from_secs(10),
        async || gated.acquires() == 1,
    )
    .await;
    let start = tokio::time::Instant::now();
    stop.cancel();
    gated.open();
    tokio::time::timeout(Duration::from_secs(1), task)
        .await
        .expect("the worker exits promptly")
        .unwrap()
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), coordinator)
        .await
        .expect("the coordinator leaves")
        .unwrap();
    assert!(
        start.elapsed() < Duration::from_secs(1),
        "stopped after {:?}",
        start.elapsed()
    );
    let view = gated.list().await.unwrap();
    assert!(
        view.leases.iter().all(|l| l.holder.is_none()),
        "{:?}",
        view.leases
    );
}

/// A guard the coordinator abandoned is never started (no claim, no delivery, no handback), and
/// a guard the worker started can no longer be abandoned.
#[tokio::test]
async fn abandoned_guard_is_never_started() {
    let log = Arc::new(MemoryLog::new(PARTITIONS));
    let parking = fenced_parking(&log);
    let sink = TestSink::ok();
    let a = Member::start("a", plain(&log, parking.clone(), sink.clone()));
    for p in 0..2 {
        fill(&log, p, &keys_in(p, 3)).await;
    }
    a.grant_abandoned(0, 10);
    a.grant(1, 10);
    wait_until(
        "partition 1 delivered",
        Duration::from_secs(2),
        async || committed_to_end(&log, 1).await,
    )
    .await;
    assert!(
        !a.controls.lock().unwrap()[&1].abandon(),
        "a started guard was abandoned"
    );
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(committed(&log, 0).await, None, "never claimed");
    assert!(sink.delivered().iter().all(|(k, _)| partition_of(*k) == 1));
    assert_eq!(
        a.status.borrow().keys().copied().collect::<Vec<_>>(),
        vec![1]
    );
    assert!(a.handback.of(0).is_empty(), "{:?}", a.handback.calls());
    // A later epoch of the same partition (a fresh grant) runs.
    a.grant(0, 11);
    wait_until(
        "partition 0 delivered at the next epoch",
        Duration::from_secs(2),
        async || committed_to_end(&log, 0).await,
    )
    .await;
    let handback = a.handback.clone();
    a.stop().await.unwrap();
    assert_eq!(
        handback.of(0),
        [Call::Release {
            partition: 0,
            epoch: 11
        }]
    );
}

/// A worker whose group already reads another namespace (decision N9: the pipeline's source
/// changed) cannot join or claim through its source's view. Single mode: `run` fails with the
/// error, naming the group and both namespaces. Leased: the partition halts with it; the other
/// partitions and the process keep running.
#[tokio::test]
async fn namespace_mismatch_halts_the_partition() {
    use walle_core::SourceId;
    use walle_core::log::LogNamespaces as _;

    let log = Arc::new(MemoryLog::new(PARTITIONS));
    let a = log.open(&SourceId::from("a")).await.unwrap();
    let b = log.open(&SourceId::from("b")).await.unwrap();
    let recorded = ConsumerLease {
        member: "before".into(),
        epoch: 1,
    };
    // The group read source a's namespace on partition 1 before.
    a.join(&group(), &recorded, 1).await.unwrap();
    let mismatch = "consumer group p partition 1 reads namespace \"a\", not \"b\"";

    // Single mode: the run stops with the error.
    let worker = Worker::new(
        Arc::clone(&b),
        Arc::new(MemoryParking::new()),
        Arc::new(MemorySchemaRegistry::new()),
        TestSink::ok(),
        WorkerConfig {
            assignment: Assignment::Static {
                partitions: (0..PARTITIONS).collect(),
                lease: ConsumerLease {
                    member: "single".into(),
                    epoch: 2,
                },
            },
            ..config(Assignment::Static {
                partitions: Vec::new(),
                lease: recorded.clone(),
            })
        },
    );
    let error = tokio::time::timeout(Duration::from_secs(3), worker.run(CancellationToken::new()))
        .await
        .expect("the run stops on its own")
        .expect_err("the run fails");
    assert!(
        matches!(
            &error,
            WorkerError::Log(LogError::NamespaceMismatch { group, partition: 1, stored, requested })
                if group == "p" && stored == "a" && requested == "b"
        ),
        "{error:?}"
    );
    assert_eq!(error.to_string(), mismatch);

    // Leased: partition 1 halts with the error; the others deliver through b's view.
    let sink = TestSink::ok();
    let view = Arc::clone(&b);
    let member = Member::start("m", move |assignment| {
        Worker::new(
            view,
            Arc::new(MemoryParking::new()),
            Arc::new(MemorySchemaRegistry::new()),
            sink,
            config(assignment),
        )
    });
    for p in 0..PARTITIONS {
        member.grant(p, 10);
    }
    wait_until("partition 1 halted", Duration::from_secs(3), async || {
        member.halted(1).is_some()
    })
    .await;
    assert!(
        member.halted(1).unwrap().contains(mismatch),
        "{:?}",
        member.halted(1)
    );
    let lease = WriterLease {
        writer: "reader:b".into(),
        epoch: 1,
    };
    for p in [0, 2, 3] {
        let batch = keys_in(p, 2)
            .iter()
            .enumerate()
            .map(|(i, k)| change("b", i as u64, *k))
            .collect();
        b.append(&lease, p, batch).await.unwrap();
    }
    for p in [0, 2, 3] {
        wait_until(
            "the other partitions flow",
            Duration::from_secs(3),
            async || b.committed(&group(), p).await.unwrap() == Some(b.end(p).await.unwrap()),
        )
        .await;
        assert_eq!(member.halted(p), None);
    }
    assert!(!member.task.is_finished(), "the process keeps running");
    assert_eq!(
        a.committed(&group(), 1).await.unwrap(),
        Some(Offset(0)),
        "nothing recorded through b"
    );
    member.stop().await.unwrap();
}
