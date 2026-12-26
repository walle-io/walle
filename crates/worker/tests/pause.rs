//! Pausing a worker (D19): the gate is checked between ticks, so an in-flight batch finishes and
//! commits first, a paused worker reads, delivers and redelivers nothing and stays ready, and
//! the resume delivers the backlog once, in order. One partition throughout; the lsn of a change
//! equals its offset.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;
use walle_core::control::PauseGate;
use walle_core::health::ReadyFlag;
use walle_core::log::{
    ConsumerGroup, ConsumerLease, Floor, LogEntry, LogError, LogStore, Offset, OffsetRange,
    OldestRetained, WriterLease,
};
use walle_core::parking::{ParkedFilter, ParkingStore};
use walle_core::sink::{
    BatchOutcome, DeliveryGuarantee, Sink, SinkCommit, SinkError, SinkSession, TransactionalSink,
    TxnOutcome,
};
use walle_core::{Change, Value};
use walle_testkit::{MemoryLog, MemoryParking, MemorySchemaRegistry, MemoryTxnSink, change};
use walle_worker::{FailurePolicy, RetryPolicy, Worker, WorkerConfig, WorkerError};

const PIPELINE: &str = "p";

fn key_of(c: &Change) -> i64 {
    match c.key.0[0] {
        Value::Int(k) => k,
        ref other => panic!("unexpected key {other:?}"),
    }
}

fn lsn_of(c: &Change) -> u64 {
    c.position.as_postgres().expect("postgres position").0
}

fn group() -> ConsumerGroup {
    ConsumerGroup("g".into())
}

fn config() -> WorkerConfig {
    WorkerConfig {
        failure: FailurePolicy {
            retry: RetryPolicy {
                initial: Duration::from_millis(300),
                max: Duration::from_millis(300),
                max_attempts: None,
                jitter: 0.0,
            },
            ..FailurePolicy::default()
        },
        ..WorkerConfig::new(
            PIPELINE,
            group(),
            ConsumerLease {
                member: "w1".into(),
                epoch: 1,
            },
            vec![0],
        )
    }
}

/// Appends changes with `keys` (in order) to partition 0, with lsn == offset.
async fn fill(log: &MemoryLog, keys: &[i64]) {
    let lease = WriterLease {
        writer: "test".into(),
        epoch: 1,
    };
    let start = log.end(0).await.unwrap().0;
    let batch = keys
        .iter()
        .enumerate()
        .map(|(i, k)| change("s", start + i as u64, *k))
        .collect();
    log.append(&lease, 0, batch).await.unwrap();
}

async fn committed(log: &MemoryLog) -> Option<Offset> {
    log.committed(&group(), 0).await.unwrap()
}

async fn wait_until(what: &str, timeout: Duration, mut cond: impl AsyncFnMut() -> bool) {
    let deadline = Instant::now() + timeout;
    while !cond().await {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// A pause gate and the sender that drives it.
fn gate(paused: bool) -> (watch::Sender<bool>, PauseGate) {
    let (tx, rx) = watch::channel(paused);
    (tx, PauseGate::new(rx))
}

type FailFn = dyn Fn(&Change, usize) -> bool + Send + Sync;

/// Records delivered `(key, lsn)` pairs after sleeping `delay` in `deliver`; `fail` decides per
/// change and attempt (from 0) whether it fails, retryably.
struct RecordingSink {
    delay: Mutex<Duration>,
    calls: AtomicUsize,
    attempts: Mutex<Vec<(i64, u64)>>,
    delivered: Mutex<Vec<(i64, u64)>>,
    fail: Box<FailFn>,
}

impl RecordingSink {
    fn new(fail: impl Fn(&Change, usize) -> bool + Send + Sync + 'static) -> Arc<Self> {
        Arc::new(Self {
            delay: Mutex::new(Duration::ZERO),
            calls: AtomicUsize::new(0),
            attempts: Mutex::default(),
            delivered: Mutex::default(),
            fail: Box::new(fail),
        })
    }

    fn ok() -> Arc<Self> {
        Self::new(|_, _| false)
    }

    fn set_delay(&self, delay: Duration) {
        *self.delay.lock().unwrap() = delay;
    }

    fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }

    fn delivered(&self) -> Vec<(i64, u64)> {
        self.delivered.lock().unwrap().clone()
    }

    fn attempts(&self) -> usize {
        self.attempts.lock().unwrap().len()
    }
}

#[async_trait]
impl Sink for RecordingSink {
    fn kind(&self) -> &'static str {
        "recording"
    }

    async fn deliver(&self, batch: &[Change]) -> BatchOutcome {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let delay = *self.delay.lock().unwrap();
        tokio::time::sleep(delay).await;
        batch
            .iter()
            .map(|c| {
                let id = (key_of(c), lsn_of(c));
                let attempt = {
                    let mut attempts = self.attempts.lock().unwrap();
                    let n = attempts.iter().filter(|a| **a == id).count();
                    attempts.push(id);
                    n
                };
                if (self.fail)(c, attempt) {
                    return Err(SinkError::retryable("not yet"));
                }
                self.delivered.lock().unwrap().push(id);
                Ok(())
            })
            .collect()
    }
}

type Handle = tokio::task::JoinHandle<Result<(), WorkerError>>;

struct Running {
    log: Arc<MemoryLog>,
    parking: Arc<MemoryParking>,
    ready: ReadyFlag,
    shutdown: CancellationToken,
    handle: Handle,
}

impl Running {
    async fn stop(self) {
        self.shutdown.cancel();
        tokio::time::timeout(Duration::from_secs(2), self.handle)
            .await
            .expect("run returns after shutdown")
            .unwrap()
            .unwrap();
    }

    async fn parked(&self) -> usize {
        let filter = ParkedFilter {
            status: None,
            partition: None,
            after: None,
            limit: usize::MAX,
        };
        self.parking.list(PIPELINE, filter).await.unwrap().len()
    }
}

fn start(log: Arc<MemoryLog>, sink: Arc<dyn Sink>, pause: PauseGate) -> Running {
    let parking = Arc::new(MemoryParking::new());
    let ready = ReadyFlag::detached();
    let worker = Worker::new(
        log.clone(),
        parking.clone(),
        Arc::new(MemorySchemaRegistry::new()),
        sink,
        config(),
    )
    .with_readiness(ready.clone())
    .with_pause(pause);
    let shutdown = CancellationToken::new();
    let token = shutdown.clone();
    Running {
        log,
        parking,
        ready,
        shutdown,
        handle: tokio::spawn(async move { worker.run(token).await }),
    }
}

/// `(key, lsn)` of `n` changes from lsn `from`, keys cycling over 0..5.
fn expected(from: u64, n: u64) -> Vec<(i64, u64)> {
    (from..from + n)
        .map(|lsn| ((lsn % 5) as i64, lsn))
        .collect()
}

fn keys(from: u64, n: u64) -> Vec<i64> {
    expected(from, n).into_iter().map(|(k, _)| k).collect()
}

#[tokio::test]
async fn pause_applies_after_inflight_batch() {
    let log = Arc::new(MemoryLog::new(1));
    let sink = RecordingSink::ok();
    sink.set_delay(Duration::from_millis(300));
    fill(&log, &keys(0, 3)).await;
    let (pause, gate) = gate(false);
    let w = start(log.clone(), sink.clone(), gate);

    wait_until(
        "the batch is in the sink",
        Duration::from_secs(2),
        async || sink.calls() == 1,
    )
    .await;
    pause.send(true).unwrap();
    fill(&log, &keys(3, 3)).await;
    // The batch inside `deliver` finishes and commits.
    wait_until("the batch commits", Duration::from_secs(2), async || {
        committed(&w.log).await == Some(Offset(3))
    })
    .await;
    assert_eq!(sink.delivered(), expected(0, 3));
    // No new batch starts.
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(sink.calls(), 1);
    assert_eq!(committed(&w.log).await, Some(Offset(3)));

    pause.send(false).unwrap();
    wait_until(
        "the rest is delivered",
        Duration::from_secs(3),
        async || committed(&w.log).await == Some(Offset(6)),
    )
    .await;
    assert_eq!(sink.delivered(), expected(0, 6));
    w.stop().await;
}

#[tokio::test]
async fn paused_worker_delivers_nothing_and_stays_ready() {
    let log = Arc::new(MemoryLog::new(1));
    let sink = RecordingSink::ok();
    fill(&log, &keys(0, 5)).await;
    let (_pause, gate) = gate(true);
    let w = start(log.clone(), sink.clone(), gate);

    wait_until("the worker is ready", Duration::from_secs(2), async || {
        w.ready.is_ready()
    })
    .await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    fill(&log, &keys(5, 5)).await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(sink.calls(), 0, "nothing delivered");
    // The join registered the group at the log start; nothing more was committed.
    assert_eq!(committed(&log).await, Some(Offset(0)), "nothing committed");
    assert!(w.ready.is_ready(), "paused is healthy");
    w.stop().await;
}

#[tokio::test]
async fn resume_delivers_backlog_in_order_once() {
    let log = Arc::new(MemoryLog::new(1));
    let sink = RecordingSink::ok();
    let (pause, gate) = gate(true);
    let w = start(log.clone(), sink.clone(), gate);
    // The backlog grows while paused, over several batches' worth.
    for chunk in 0..4 {
        fill(&log, &keys(chunk * 300, 300)).await;
    }
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(sink.calls(), 0);

    pause.send(false).unwrap();
    wait_until(
        "the backlog is delivered",
        Duration::from_secs(5),
        async || committed(&w.log).await == Some(Offset(1_200)),
    )
    .await;
    // Exactly once each, in log order (so in per-key order).
    assert_eq!(sink.delivered(), expected(0, 1_200));
    w.stop().await;
}

#[tokio::test]
async fn pause_holds_redelivery_of_due_parked() {
    let log = Arc::new(MemoryLog::new(1));
    // Key 1's first attempt fails: it is parked, due 300 ms later.
    let sink = RecordingSink::new(|c, attempt| key_of(c) == 1 && attempt == 0);
    fill(&log, &[1]).await;
    let (pause, gate) = gate(false);
    let w = start(log.clone(), sink.clone(), gate);
    wait_until("key 1 is parked", Duration::from_secs(2), async || {
        w.parked().await == 1
    })
    .await;
    pause.send(true).unwrap();

    // Well past its due time: still parked, never redelivered.
    tokio::time::sleep(Duration::from_millis(900)).await;
    assert_eq!(sink.attempts(), 1, "no redelivery while paused");
    assert_eq!(w.parked().await, 1);
    assert!(sink.delivered().is_empty());

    pause.send(false).unwrap();
    wait_until("key 1 is redelivered", Duration::from_secs(3), async || {
        w.parked().await == 0
    })
    .await;
    assert_eq!(sink.delivered(), [(1, 0)]);
    w.stop().await;
}

/// `MemoryLog`, counting `read` calls.
struct CountingLog {
    inner: Arc<MemoryLog>,
    reads: AtomicUsize,
}

#[async_trait]
impl LogStore for CountingLog {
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
        self.reads.fetch_add(1, Ordering::SeqCst);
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
        self.inner.commit(group, lease, partition, next).await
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
        self.inner.claim(group, lease, partition).await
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

/// A pause that arrives while a parked change is being redelivered stops the tick before its
/// log read: the change appended meanwhile is neither read nor delivered until the resume.
#[tokio::test]
async fn pause_during_redelivery_reads_no_log_batch() {
    let memory = Arc::new(MemoryLog::new(1));
    let log = Arc::new(CountingLog {
        inner: Arc::clone(&memory),
        reads: AtomicUsize::new(0),
    });
    // Key 1's first attempt fails: it is parked, due 300 ms later.
    let sink = RecordingSink::new(|c, attempt| key_of(c) == 1 && attempt == 0);
    fill(&memory, &[1]).await;
    let parking = Arc::new(MemoryParking::new());
    let (pause, gate) = gate(false);
    let worker = Worker::new(
        log.clone(),
        parking.clone(),
        Arc::new(MemorySchemaRegistry::new()),
        sink.clone(),
        config(),
    )
    .with_pause(gate);
    let shutdown = CancellationToken::new();
    let token = shutdown.clone();
    let handle = tokio::spawn(async move { worker.run(token).await });
    let parked = async || {
        let filter = ParkedFilter {
            status: None,
            partition: None,
            after: None,
            limit: usize::MAX,
        };
        parking.list(PIPELINE, filter).await.unwrap().len()
    };
    wait_until("key 1 is parked", Duration::from_secs(2), async || {
        parked().await == 1
    })
    .await;

    // The redelivery takes 400 ms in the sink; pause while it is there.
    sink.set_delay(Duration::from_millis(400));
    wait_until(
        "the redelivery is in the sink",
        Duration::from_secs(2),
        async || sink.calls() == 2,
    )
    .await;
    let reads = log.reads.load(Ordering::SeqCst);
    pause.send(true).unwrap();
    fill(&memory, &[2]).await;
    wait_until(
        "the redelivery finishes",
        Duration::from_secs(2),
        async || parked().await == 0,
    )
    .await;
    assert_eq!(sink.delivered(), [(1, 0)]);
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(
        log.reads.load(Ordering::SeqCst),
        reads,
        "no log read after the pause"
    );
    assert_eq!(sink.calls(), 2, "key 2 was not sent");
    assert_eq!(committed(&memory).await, Some(Offset(1)));

    pause.send(false).unwrap();
    wait_until("key 2 is delivered", Duration::from_secs(3), async || {
        committed(&memory).await == Some(Offset(2))
    })
    .await;
    assert_eq!(sink.delivered(), [(1, 0), (2, 1)]);
    shutdown.cancel();
    tokio::time::timeout(Duration::from_secs(2), handle)
        .await
        .expect("run returns after shutdown")
        .unwrap()
        .unwrap();
}

/// Delays every write of `inner`'s sessions by `delay`, counting the writes as they start.
struct SlowTxn {
    inner: Arc<MemoryTxnSink>,
    delay: Duration,
    writes: Arc<AtomicUsize>,
}

#[async_trait]
impl TransactionalSink for SlowTxn {
    fn kind(&self) -> &'static str {
        self.inner.kind()
    }

    async fn open(
        &self,
        partition: u32,
    ) -> Result<(Box<dyn SinkSession>, Option<SinkCommit>), SinkError> {
        let (inner, committed) = self.inner.open(partition).await?;
        let session = SlowSession {
            inner,
            delay: self.delay,
            writes: Arc::clone(&self.writes),
        };
        Ok((Box::new(session), committed))
    }
}

struct SlowSession {
    inner: Box<dyn SinkSession>,
    delay: Duration,
    writes: Arc<AtomicUsize>,
}

#[async_trait]
impl SinkSession for SlowSession {
    async fn write(&mut self, batch: &[Change], commit: SinkCommit) -> TxnOutcome {
        self.writes.fetch_add(1, Ordering::SeqCst);
        tokio::time::sleep(self.delay).await;
        self.inner.write(batch, commit).await
    }
}

#[tokio::test]
async fn exactly_once_pauses_between_transactions() {
    let log = Arc::new(MemoryLog::new(1));
    let memory = Arc::new(MemoryTxnSink::new());
    let writes = Arc::new(AtomicUsize::new(0));
    let sink = Arc::new(SlowTxn {
        inner: Arc::clone(&memory),
        delay: Duration::from_millis(300),
        writes: Arc::clone(&writes),
    });
    fill(&log, &keys(0, 3)).await;
    let (pause, gate) = gate(false);
    let parking = Arc::new(MemoryParking::new());
    let worker = Worker::exactly_once(
        log.clone(),
        parking,
        Arc::new(MemorySchemaRegistry::new()),
        sink,
        WorkerConfig {
            delivery: DeliveryGuarantee::ExactlyOnce,
            ..config()
        },
    )
    .with_pause(gate);
    let shutdown = CancellationToken::new();
    let token = shutdown.clone();
    let handle = tokio::spawn(async move { worker.run(token).await });

    // The first transaction carries the 3 changes; pause while it is open.
    wait_until(
        "a transaction is open",
        Duration::from_secs(2),
        async || writes.load(Ordering::SeqCst) == 1,
    )
    .await;
    pause.send(true).unwrap();
    fill(&log, &keys(3, 3)).await;
    wait_until("it commits", Duration::from_secs(2), async || {
        memory.committed(0).map(|c| c.next) == Some(Offset(3))
    })
    .await;
    let lsns = |m: &MemoryTxnSink| m.visible(0).iter().map(lsn_of).collect::<Vec<_>>();
    assert_eq!(lsns(&memory), [0, 1, 2]);
    // No next transaction while paused.
    tokio::time::sleep(Duration::from_millis(600)).await;
    assert_eq!(writes.load(Ordering::SeqCst), 1);
    assert_eq!(lsns(&memory), [0, 1, 2]);

    pause.send(false).unwrap();
    wait_until("the rest commits", Duration::from_secs(3), async || {
        memory.committed(0).map(|c| c.next) == Some(Offset(6))
    })
    .await;
    assert_eq!(lsns(&memory), [0, 1, 2, 3, 4, 5], "once each, in order");
    shutdown.cancel();
    tokio::time::timeout(Duration::from_secs(2), handle)
        .await
        .expect("run returns after shutdown")
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn shutdown_while_paused_exits() {
    let log = Arc::new(MemoryLog::new(1));
    let sink = RecordingSink::ok();
    fill(&log, &keys(0, 5)).await;
    let (_pause, gate) = gate(true);
    let w = start(log, sink.clone(), gate);
    wait_until("the worker is ready", Duration::from_secs(2), async || {
        w.ready.is_ready()
    })
    .await;
    // `stop` fails unless `run` returns within 2 s of the shutdown.
    w.stop().await;
    assert_eq!(sink.calls(), 0);
}
