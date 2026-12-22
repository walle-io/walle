//! Per-key parking: retries, dead letters, limits and delivery guarantees, against `MemoryLog`
//! and `MemoryParking`. Every test uses one partition; keys are plain integers and the lsn of a
//! change equals its offset.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use bytes::Bytes;
use tokio_util::sync::CancellationToken;
use walle_core::log::{
    ConsumerGroup, ConsumerLease, Floor, LogEntry, LogError, LogStore, Offset, OffsetRange,
    OldestRetained, WriterLease,
};
use walle_core::parking::{
    Blocking, ErrorInfo, ErrorKind, NewParked, OwnerFence, ParkError, Parked, ParkedFilter,
    ParkedId, ParkedStats, ParkedStatus, ParkedUsage, ParkingStore, PendingRedelivery, Tombstone,
};
use walle_core::schema::SchemaRegistry as _;
use walle_core::sink::{BatchOutcome, DeliveryGuarantee, Sink, SinkError};
use walle_core::{Change, Value};
use walle_testkit::{MemoryLog, MemoryParking, MemorySchemaRegistry, change};
use walle_worker::{
    Assignment, Clock, Discard, Exhausted, FailurePolicy, ParkLimits, RetryPolicy, Worker,
    WorkerConfig, WorkerError, backoff,
};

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

fn group_key(key: i64) -> Bytes {
    change("s", 0, key).group_key()
}

/// Appends `keys` (in order) to partition 0, with lsn == offset.
async fn fill(log: &dyn LogStore, keys: &[i64]) {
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

fn group() -> ConsumerGroup {
    ConsumerGroup("g".into())
}

fn lease(epoch: u64) -> ConsumerLease {
    ConsumerLease {
        member: format!("w{epoch}"),
        epoch,
    }
}

fn retry(initial_ms: u64, max_ms: u64) -> RetryPolicy {
    RetryPolicy {
        initial: Duration::from_millis(initial_ms),
        max: Duration::from_millis(max_ms),
        max_attempts: None,
        jitter: 0.0,
    }
}

fn config() -> WorkerConfig {
    WorkerConfig {
        failure: FailurePolicy {
            retry: retry(10, 50),
            ..FailurePolicy::default()
        },
        ..WorkerConfig::new(PIPELINE, group(), lease(1), vec![0])
    }
}

/// The log watched by a sink, and the committed offset it saw at each deliver call.
type Observed = (Arc<MemoryLog>, Mutex<Vec<Option<Offset>>>);

type FailFn = dyn Fn(&Change, usize) -> Option<SinkError> + Send + Sync;

/// Records delivered `(key, lsn)` pairs and deliver calls. `fail` decides per message (given how
/// many times that message was attempted before) whether to fail it.
///
/// Per-message mode honours the sink ordering contract (after a failure, later messages of the
/// same key fail too). All-or-nothing mode fails the whole batch, delivering nothing, when any
/// message fails.
struct ScriptedSink {
    delivered: Mutex<Vec<(i64, u64)>>,
    attempts: Mutex<BTreeMap<(i64, u64), usize>>,
    calls: AtomicUsize,
    /// The length of each deliver call's batch.
    batch_sizes: Mutex<Vec<usize>>,
    all_or_nothing: bool,
    fail: Box<FailFn>,
    /// When set, records `committed(group, 0)` at the start of every deliver call.
    observe: Option<Observed>,
    /// When set, every deliver call first removes all of the pipeline's parked entries.
    remove_all: Option<Arc<MemoryParking>>,
    /// How long each deliver call takes.
    delay: Duration,
}

impl ScriptedSink {
    fn build(fail: impl Fn(&Change, usize) -> Option<SinkError> + Send + Sync + 'static) -> Self {
        Self {
            delivered: Mutex::default(),
            attempts: Mutex::default(),
            calls: AtomicUsize::new(0),
            batch_sizes: Mutex::default(),
            all_or_nothing: false,
            fail: Box::new(fail),
            observe: None,
            remove_all: None,
            delay: Duration::ZERO,
        }
    }

    fn new(
        fail: impl Fn(&Change, usize) -> Option<SinkError> + Send + Sync + 'static,
    ) -> Arc<Self> {
        Arc::new(Self::build(fail))
    }

    fn delivered(&self) -> Vec<(i64, u64)> {
        self.delivered.lock().unwrap().clone()
    }

    fn lsns_of(&self, key: i64) -> Vec<u64> {
        self.delivered()
            .into_iter()
            .filter(|(k, _)| *k == key)
            .map(|(_, l)| l)
            .collect()
    }

    fn attempts(&self, key: i64, lsn: u64) -> usize {
        self.attempts
            .lock()
            .unwrap()
            .get(&(key, lsn))
            .copied()
            .unwrap_or(0)
    }

    fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl Sink for ScriptedSink {
    fn kind(&self) -> &'static str {
        "scripted"
    }

    async fn deliver(&self, batch: &[Change]) -> BatchOutcome {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.batch_sizes.lock().unwrap().push(batch.len());
        tokio::time::sleep(self.delay).await;
        if let Some((log, seen)) = &self.observe {
            let committed = log.committed(&group(), 0).await.unwrap();
            seen.lock().unwrap().push(committed);
        }
        if let Some(parking) = &self.remove_all {
            let ids = all_parked(parking)
                .await
                .iter()
                .map(|e| e.id)
                .collect::<Vec<_>>();
            parking
                .remove(PIPELINE, &ids, "skipped", 0, None)
                .await
                .unwrap();
        }
        let results: Vec<Option<SinkError>> = {
            let mut attempts = self.attempts.lock().unwrap();
            batch
                .iter()
                .map(|c| {
                    let n = attempts.entry((key_of(c), lsn_of(c))).or_default();
                    *n += 1;
                    (self.fail)(c, *n - 1)
                })
                .collect()
        };
        if self.all_or_nothing {
            if let Some(err) = results.iter().flatten().next() {
                return batch.iter().map(|_| Err(err.clone())).collect();
            }
            let mut delivered = self.delivered.lock().unwrap();
            delivered.extend(batch.iter().map(|c| (key_of(c), lsn_of(c))));
            return batch.iter().map(|_| Ok(())).collect();
        }
        let mut failed_keys = Vec::new();
        batch
            .iter()
            .zip(results)
            .map(|(c, failure)| {
                let key = key_of(c);
                if failed_keys.contains(&key) {
                    return Err(SinkError::retryable("earlier message of this key failed"));
                }
                if let Some(err) = failure {
                    failed_keys.push(key);
                    return Err(err);
                }
                self.delivered.lock().unwrap().push((key, lsn_of(c)));
                Ok(())
            })
            .collect()
    }
}

type Handle = tokio::task::JoinHandle<Result<(), WorkerError>>;

fn spawn(worker: Worker) -> (CancellationToken, Handle) {
    let shutdown = CancellationToken::new();
    let token = shutdown.clone();
    (
        shutdown,
        tokio::spawn(async move { worker.run(token).await }),
    )
}

async fn stop(shutdown: CancellationToken, handle: Handle) {
    shutdown.cancel();
    tokio::time::timeout(Duration::from_secs(2), handle)
        .await
        .expect("run returns after shutdown")
        .unwrap()
        .unwrap();
}

async fn wait_until(what: &str, timeout: Duration, mut cond: impl AsyncFnMut() -> bool) {
    let deadline = Instant::now() + timeout;
    while !cond().await {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

async fn committed(log: &dyn LogStore) -> Option<Offset> {
    log.committed(&group(), 0).await.unwrap()
}

async fn all_parked(parking: &MemoryParking) -> Vec<Parked> {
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

/// `(key, offset)` of every parked entry, in id order.
async fn parked_keys(parking: &MemoryParking) -> Vec<(Bytes, u64)> {
    all_parked(parking)
        .await
        .into_iter()
        .map(|e| (e.group_key, e.log_offset.0))
        .collect()
}

async fn tombstones(parking: &MemoryParking) -> Vec<Tombstone> {
    parking.tombstones(PIPELINE, 100).await.unwrap()
}

fn assert_strictly_increasing(what: &str, lsns: &[u64]) {
    assert!(
        lsns.windows(2).all(|w| w[0] < w[1]),
        "{what} not delivered exactly once in log order: {lsns:?}"
    );
}

/// Wait until a (slow) sink's second deliver call, the split's first run, is in flight. The
/// count is bumped as a call starts, so the run then still has its full delay to go.
async fn wait_split_started(sink: &ScriptedSink) {
    wait_until("the split to start", Duration::from_secs(3), async || {
        sink.calls() >= 2
    })
    .await;
    assert_eq!(sink.calls(), 2, "inside the split's first run");
}

/// A clock the test moves by hand, in unix microseconds.
fn manual_clock(start: i64) -> (Arc<AtomicI64>, Clock) {
    let now = Arc::new(AtomicI64::new(start));
    let read = Arc::clone(&now);
    (now, Arc::new(move || read.load(Ordering::SeqCst)))
}

#[tokio::test]
async fn failing_key_parks_others_flow() {
    let log = Arc::new(MemoryLog::new(1));
    let parking = Arc::new(MemoryParking::new());
    let seq = [1, 7, 2, 3, 7, 4, 5, 7, 6];
    fill(log.as_ref(), &seq).await;
    let sink = ScriptedSink::new(|c, _| (key_of(c) == 7).then(|| SinkError::retryable("down")));
    let (shutdown, handle) = spawn(Worker::new(
        log.clone(),
        parking.clone(),
        Arc::new(MemorySchemaRegistry::new()),
        sink.clone(),
        config(),
    ));

    wait_until("all committed", Duration::from_secs(2), async || {
        committed(log.as_ref()).await == Some(Offset(seq.len() as u64))
    })
    .await;
    stop(shutdown, handle).await;

    let others: Vec<i64> = sink
        .delivered()
        .iter()
        .map(|(k, _)| *k)
        .filter(|k| *k != 7)
        .collect();
    assert_eq!(others, vec![1, 2, 3, 4, 5, 6]);
    assert!(sink.lsns_of(7).is_empty());
    let k7 = group_key(7);
    assert_eq!(
        parked_keys(&parking).await,
        vec![(k7.clone(), 1), (k7.clone(), 4), (k7, 7)]
    );
    let parked = all_parked(&parking).await;
    assert!(parked.iter().all(|e| e.status == ParkedStatus::Retrying));
    assert_eq!(parked[0].attempts, 1);
    assert_eq!(parked[0].last_error.as_deref(), Some("down"));
    assert_eq!(parked[0].error_info.kind, ErrorKind::Retryable);
}

#[tokio::test]
async fn parked_key_drains_in_order_after_recovery() {
    let log = Arc::new(MemoryLog::new(1));
    let parking = Arc::new(MemoryParking::new());
    fill(log.as_ref(), &[7, 1, 7, 2, 7]).await;
    // The first key-7 change fails its first two attempts.
    let sink = ScriptedSink::new(|c, attempt| {
        (key_of(c) == 7 && lsn_of(c) == 0 && attempt < 2).then(|| SinkError::retryable("down"))
    });
    let cfg = WorkerConfig {
        failure: FailurePolicy {
            retry: retry(100, 200),
            ..FailurePolicy::default()
        },
        ..config()
    };
    let (shutdown, handle) = spawn(Worker::new(
        log.clone(),
        parking.clone(),
        Arc::new(MemorySchemaRegistry::new()),
        sink.clone(),
        cfg,
    ));
    wait_until("key 7 parked", Duration::from_secs(2), async || {
        parked_keys(&parking).await.len() == 3
    })
    .await;
    // New key-7 changes arrive while key 7 is still parked.
    fill(log.as_ref(), &[7, 3]).await;
    wait_until(
        "drained and committed",
        Duration::from_secs(3),
        async || {
            committed(log.as_ref()).await == Some(Offset(7))
                && all_parked(&parking).await.is_empty()
                && sink.lsns_of(7).len() == 4
        },
    )
    .await;
    stop(shutdown, handle).await;

    assert_eq!(sink.lsns_of(7), vec![0, 2, 4, 5]);
    assert_eq!(sink.lsns_of(1), vec![1]);
    assert_eq!(sink.lsns_of(2), vec![3]);
    assert_eq!(sink.lsns_of(3), vec![6]);
    assert!(tombstones(&parking).await.is_empty());
}

/// A key written faster than one change per tick still drains after its sink recovers: the retry
/// path redelivers the key's whole due run, not one change per tick.
#[tokio::test]
async fn hot_key_drains_while_writes_continue() {
    let log = Arc::new(MemoryLog::new(1));
    let parking = Arc::new(MemoryParking::new());
    // Every deliver call takes 20 ms, so a tick costs ≥ 40 ms while key 7 is written every 5 ms.
    // The first key-7 change fails its first three attempts.
    let sink = Arc::new(ScriptedSink {
        delay: Duration::from_millis(20),
        ..ScriptedSink::build(|c, attempt| {
            (key_of(c) == 7 && lsn_of(c) == 0 && attempt < 3).then(|| SinkError::retryable("down"))
        })
    });
    let (shutdown, handle) = spawn(Worker::new(
        log.clone(),
        parking.clone(),
        Arc::new(MemorySchemaRegistry::new()),
        sink.clone(),
        config(),
    ));

    let writing = CancellationToken::new();
    let writer = {
        let (log, writing) = (log.clone(), writing.clone());
        tokio::spawn(async move {
            while !writing.is_cancelled() {
                fill(log.as_ref(), &[7]).await;
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
    };
    wait_until("key 7 parked", Duration::from_secs(2), async || {
        !all_parked(&parking).await.is_empty()
    })
    .await;
    // The parked store empties while key 7 is still being written.
    wait_until(
        "parked store drained under load",
        Duration::from_secs(3),
        async || sink.attempts(7, 0) > 3 && all_parked(&parking).await.is_empty(),
    )
    .await;
    writing.cancel();
    writer.await.unwrap();
    let end = log.end(0).await.unwrap();
    wait_until("all committed", Duration::from_secs(3), async || {
        committed(log.as_ref()).await == Some(end)
    })
    .await;
    stop(shutdown, handle).await;

    let lsns = sink.lsns_of(7);
    assert_eq!(
        lsns,
        (0..end.0).collect::<Vec<_>>(),
        "every change once, in log order"
    );
    assert!(all_parked(&parking).await.is_empty());
}

#[tokio::test]
async fn fatal_parks_dead_and_blocks_by_default() {
    let log = Arc::new(MemoryLog::new(1));
    let parking = Arc::new(MemoryParking::new());
    fill(log.as_ref(), &[7, 1, 7, 2]).await;
    let sink = ScriptedSink::new(|c, _| {
        (key_of(c) == 7 && lsn_of(c) == 0).then(|| SinkError::fatal("poison"))
    });
    let (shutdown, handle) = spawn(Worker::new(
        log.clone(),
        parking.clone(),
        Arc::new(MemorySchemaRegistry::new()),
        sink.clone(),
        config(),
    ));
    wait_until("committed", Duration::from_secs(2), async || {
        committed(log.as_ref()).await == Some(Offset(4))
    })
    .await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(
        !handle.is_finished(),
        "a fatal sink error must not stop the run"
    );
    stop(shutdown, handle).await;

    assert_eq!(sink.delivered(), vec![(1, 1), (2, 3)]);
    let parked = all_parked(&parking).await;
    assert_eq!(parked.len(), 2);
    assert_eq!(parked[0].log_offset, Offset(0));
    assert_eq!(parked[0].status, ParkedStatus::Dead);
    assert_eq!(parked[0].attempts, 1);
    assert_eq!(parked[0].last_error.as_deref(), Some("poison"));
    assert_eq!(parked[0].error_info.kind, ErrorKind::Fatal);
    assert_eq!(parked[1].log_offset, Offset(2));
    assert_eq!(parked[1].status, ParkedStatus::Retrying);
    assert_eq!(sink.attempts(7, 0), 1, "a dead entry is never retried");
}

#[tokio::test]
async fn exhausted_skip_unblocks_after_dead() {
    let log = Arc::new(MemoryLog::new(1));
    let parking = Arc::new(MemoryParking::new());
    fill(log.as_ref(), &[7, 1, 7, 2]).await;
    let sink = ScriptedSink::new(|c, _| {
        (key_of(c) == 7 && lsn_of(c) == 0).then(|| SinkError::fatal("poison"))
    });
    let mut cfg = config();
    cfg.failure.exhausted = Exhausted::Skip;
    let (shutdown, handle) = spawn(Worker::new(
        log.clone(),
        parking.clone(),
        Arc::new(MemorySchemaRegistry::new()),
        sink.clone(),
        cfg,
    ));
    wait_until("key 7 flows past", Duration::from_secs(2), async || {
        sink.lsns_of(7) == vec![2]
    })
    .await;
    fill(log.as_ref(), &[7]).await;
    wait_until("new key 7 delivered", Duration::from_secs(2), async || {
        sink.lsns_of(7) == vec![2, 4]
    })
    .await;
    stop(shutdown, handle).await;

    let parked = all_parked(&parking).await;
    assert_eq!(parked.len(), 1);
    assert_eq!(parked[0].log_offset, Offset(0));
    assert_eq!(parked[0].status, ParkedStatus::Dead);
    assert_eq!(committed(log.as_ref()).await, Some(Offset(5)));
}

#[tokio::test]
async fn max_attempts_moves_to_dead() {
    let log = Arc::new(MemoryLog::new(1));
    let parking = Arc::new(MemoryParking::new());
    fill(log.as_ref(), &[7]).await;
    let sink = ScriptedSink::new(|_, _| Some(SinkError::retryable("down")));
    let mut cfg = config();
    cfg.failure.retry = RetryPolicy {
        max_attempts: Some(3),
        ..retry(1, 5)
    };
    let (shutdown, handle) = spawn(Worker::new(
        log.clone(),
        parking.clone(),
        Arc::new(MemorySchemaRegistry::new()),
        sink.clone(),
        cfg,
    ));
    wait_until("dead", Duration::from_secs(2), async || {
        all_parked(&parking)
            .await
            .first()
            .is_some_and(|e| e.status == ParkedStatus::Dead)
    })
    .await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    stop(shutdown, handle).await;

    let parked = all_parked(&parking).await;
    assert_eq!(parked.len(), 1);
    assert_eq!(parked[0].attempts, 3);
    assert_eq!(parked[0].last_error.as_deref(), Some("down"));
    assert_eq!(sink.attempts(7, 0), 3);
}

#[test]
fn backoff_schedule_with_jitter() {
    let policy = RetryPolicy {
        initial: Duration::from_secs(1),
        max: Duration::from_secs(10),
        max_attempts: None,
        jitter: 0.15,
    };
    let bases = [1, 2, 4, 8, 10, 10, 10];
    for (i, base) in bases.iter().enumerate() {
        let attempt = i as u32 + 1;
        let base = Duration::from_secs(*base);
        assert_eq!(backoff(&policy, attempt, 0.5), base, "attempt {attempt}");
        assert_eq!(
            backoff(&policy, attempt, 0.0),
            base.mul_f64(0.85),
            "attempt {attempt}"
        );
        let high = backoff(&policy, attempt, 0.999_999);
        assert!(high <= base.mul_f64(1.15), "attempt {attempt}: {high:?}");
        assert!(high > base.mul_f64(1.14), "attempt {attempt}: {high:?}");
    }
    // The doubling never overflows; the cap holds.
    assert_eq!(backoff(&policy, 200, 0.5), Duration::from_secs(10));
    assert_eq!(backoff(&policy, u32::MAX, 0.5), Duration::from_secs(10));
    // Without jitter the random draw does not matter.
    let exact = RetryPolicy {
        jitter: 0.0,
        ..policy
    };
    assert_eq!(backoff(&exact, 3, 0.0), Duration::from_secs(4));
    assert_eq!(backoff(&exact, 3, 0.999), Duration::from_secs(4));
}

#[test]
fn failure_policy_defaults() {
    let p = FailurePolicy::default();
    assert_eq!(
        p.retry,
        RetryPolicy {
            initial: Duration::from_secs(1),
            max: Duration::from_secs(600),
            max_attempts: None,
            jitter: 0.15,
        }
    );
    assert_eq!(p.exhausted, Exhausted::Block);
    assert_eq!(
        p.limits,
        ParkLimits {
            max_messages: 100_000,
            max_bytes: 256 * 1024 * 1024,
            max_age: None,
        }
    );
    assert_eq!(p.discard, Discard::Block);
    let cfg = WorkerConfig::new(PIPELINE, group(), lease(1), vec![0]);
    assert_eq!(cfg.delivery, DeliveryGuarantee::AtLeastOnce);
    assert_eq!(cfg.pipeline, PIPELINE);
}

/// Delegates to a `MemoryLog`; the first `commit` fails with `ConsumerFenced`.
struct FencedOnceLog {
    inner: Arc<MemoryLog>,
    fenced: AtomicBool,
}

#[async_trait]
impl LogStore for FencedOnceLog {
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
        if !self.fenced.swap(true, Ordering::SeqCst) {
            return Err(LogError::ConsumerFenced {
                group: group.0.clone(),
                partition,
                member: lease.member.clone(),
                epoch: lease.epoch,
                current: lease.epoch + 1,
            });
        }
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

/// A worker whose lease was taken over stops before redelivering parked changes, even when the
/// log is idle and it therefore never commits.
#[tokio::test]
async fn fenced_worker_with_idle_log_does_not_redeliver_parked() {
    let log = Arc::new(MemoryLog::new(1));
    let parking = Arc::new(MemoryParking::new());
    let head = NewParked {
        partition: 0,
        log_offset: Offset(0),
        group_key: group_key(7),
        change: change("s", 0, 7),
        status: ParkedStatus::Retrying,
        attempts: 1,
        next_attempt_at: None,
        last_error: Some("down".into()),
        error_info: Default::default(),
    };
    parking.park(PIPELINE, vec![head], 0, None).await.unwrap();
    // A newer owner (epoch 2) has committed for the partition.
    log.commit(&group(), &lease(2), 0, Offset(0)).await.unwrap();

    let sink = ScriptedSink::new(|_, _| None);
    let worker = Worker::new(
        log.clone(),
        parking.clone(),
        Arc::new(MemorySchemaRegistry::new()),
        sink.clone(),
        config(),
    );
    let result = tokio::time::timeout(Duration::from_secs(2), worker.run(CancellationToken::new()))
        .await
        .expect("a fenced worker stops");
    assert!(
        matches!(
            result,
            Err(WorkerError::Log(LogError::ConsumerFenced { .. }))
        ),
        "got {result:?}"
    );
    assert_eq!(sink.calls(), 0, "nothing redelivered by the fenced worker");
    assert_eq!(all_parked(&parking).await.len(), 1);
}

/// Fails every change, but first lets a newer owner (epoch 2) claim partition 0: a takeover
/// that lands while this worker is past its lease check and inside a delivery.
struct TakeoverSink {
    log: Arc<MemoryLog>,
}

#[async_trait]
impl Sink for TakeoverSink {
    fn kind(&self) -> &'static str {
        "takeover"
    }

    async fn deliver(&self, batch: &[Change]) -> BatchOutcome {
        self.log.claim(&group(), &lease(2), 0).await.unwrap();
        batch
            .iter()
            .map(|_| Err(SinkError::retryable("down")))
            .collect()
    }
}

/// D14: a worker taken over after its lease check, while it delivers, cannot park what failed:
/// the park itself is fenced in the store (`ParkError::Fenced`, fatal in single mode, like
/// `ConsumerFenced`) and nothing is stored, so the new owner never redelivers a stale change.
#[tokio::test]
async fn park_after_takeover_is_fenced_in_the_store() {
    let log = Arc::new(MemoryLog::new(1));
    let parking = Arc::new(MemoryParking::fenced_by(log.clone()));
    fill(log.as_ref(), &[7]).await;
    let worker = Worker::new(
        log.clone(),
        parking.clone(),
        Arc::new(MemorySchemaRegistry::new()),
        Arc::new(TakeoverSink { log: log.clone() }),
        config(),
    );
    let result = tokio::time::timeout(Duration::from_secs(2), worker.run(CancellationToken::new()))
        .await
        .expect("a fenced park ends the run");
    assert!(
        matches!(
            &result,
            Err(WorkerError::Parking(ParkError::Fenced {
                group,
                partition: 0,
                epoch: 1,
                current: 2,
            })) if group == "g"
        ),
        "got {result:?}"
    );
    assert!(all_parked(&parking).await.is_empty());
    assert_eq!(log.committed(&group(), 0).await.unwrap(), Some(Offset(0)));
}

#[tokio::test]
async fn crash_between_park_and_commit_is_idempotent() {
    let memory = Arc::new(MemoryLog::new(1));
    let log = Arc::new(FencedOnceLog {
        inner: memory.clone(),
        fenced: AtomicBool::new(false),
    });
    let parking = Arc::new(MemoryParking::new());
    fill(log.as_ref(), &[7, 1, 7, 2]).await;

    let failing = ScriptedSink::new(|c, _| (key_of(c) == 7).then(|| SinkError::retryable("down")));
    let first = Worker::new(
        log.clone(),
        parking.clone(),
        Arc::new(MemorySchemaRegistry::new()),
        failing.clone(),
        config(),
    );
    let result = tokio::time::timeout(Duration::from_secs(2), first.run(CancellationToken::new()))
        .await
        .expect("a fenced commit ends the run");
    assert!(
        matches!(
            result,
            Err(WorkerError::Log(LogError::ConsumerFenced { .. }))
        ),
        "got {result:?}"
    );
    let k7 = group_key(7);
    assert_eq!(
        parked_keys(&parking).await,
        vec![(k7.clone(), 0), (k7.clone(), 2)]
    );
    // Only the join registered the group, at the log start: the batch was not committed past.
    assert_eq!(committed(log.as_ref()).await, Some(Offset(0)));

    // A new owner with a higher epoch re-reads the batch and parks it again.
    let healthy = ScriptedSink::new(|_, _| None);
    let cfg = WorkerConfig {
        assignment: Assignment::Static {
            partitions: vec![0],
            lease: lease(2),
        },
        ..config()
    };
    let (shutdown, handle) = spawn(Worker::new(
        log.clone(),
        parking.clone(),
        Arc::new(MemorySchemaRegistry::new()),
        healthy.clone(),
        cfg,
    ));
    wait_until(
        "drained and committed",
        Duration::from_secs(2),
        async || {
            committed(log.as_ref()).await == Some(Offset(4))
                && all_parked(&parking).await.is_empty()
        },
    )
    .await;
    stop(shutdown, handle).await;

    assert_eq!(healthy.lsns_of(7), vec![0, 2], "no duplicate parked rows");
    assert_eq!(healthy.lsns_of(1), vec![1]);
    assert_eq!(healthy.lsns_of(2), vec![3]);
    assert!(tombstones(&parking).await.is_empty());
}

#[tokio::test]
async fn all_or_nothing_sink_isolates_failing_key() {
    let log = Arc::new(MemoryLog::new(1));
    let parking = Arc::new(MemoryParking::new());
    fill(log.as_ref(), &[1, 7, 2, 7, 3]).await;
    let sink = Arc::new(ScriptedSink {
        all_or_nothing: true,
        ..ScriptedSink::build(|c, _| (key_of(c) == 7).then(|| SinkError::retryable("down")))
    });
    let cfg = WorkerConfig {
        per_message_outcome: false,
        ..config()
    };
    let (shutdown, handle) = spawn(Worker::new(
        log.clone(),
        parking.clone(),
        Arc::new(MemorySchemaRegistry::new()),
        sink.clone(),
        cfg,
    ));
    wait_until("committed", Duration::from_secs(2), async || {
        committed(log.as_ref()).await == Some(Offset(5))
    })
    .await;
    stop(shutdown, handle).await;

    assert_eq!(sink.delivered(), vec![(1, 0), (2, 2), (3, 4)]);
    let k7 = group_key(7);
    assert_eq!(parked_keys(&parking).await, vec![(k7.clone(), 1), (k7, 3)]);
}

#[tokio::test]
async fn all_or_nothing_fatal_is_attributed_to_its_key_only() {
    let log = Arc::new(MemoryLog::new(1));
    let parking = Arc::new(MemoryParking::new());
    fill(log.as_ref(), &[1, 7, 2]).await;
    let sink = Arc::new(ScriptedSink {
        all_or_nothing: true,
        ..ScriptedSink::build(|c, _| (key_of(c) == 7).then(|| SinkError::fatal("poison")))
    });
    let cfg = WorkerConfig {
        per_message_outcome: false,
        ..config()
    };
    let (shutdown, handle) = spawn(Worker::new(
        log.clone(),
        parking.clone(),
        Arc::new(MemorySchemaRegistry::new()),
        sink.clone(),
        cfg,
    ));
    wait_until("committed", Duration::from_secs(2), async || {
        committed(log.as_ref()).await == Some(Offset(3))
    })
    .await;
    stop(shutdown, handle).await;

    assert_eq!(sink.delivered(), vec![(1, 0), (2, 2)]);
    let parked = all_parked(&parking).await;
    assert_eq!(parked.len(), 1);
    assert_eq!(parked[0].group_key, group_key(7));
    assert_eq!(parked[0].status, ParkedStatus::Dead);
}

/// Shutdown during the per-key redelivery of a failed all-or-nothing batch: the remaining keys are
/// parked (not delivered, not lost) and the run returns promptly.
#[tokio::test]
async fn shutdown_during_split_parks_the_remaining_keys() {
    let log = Arc::new(MemoryLog::new(1));
    let parking = Arc::new(MemoryParking::new());
    fill(log.as_ref(), &[7, 1, 2, 3, 4]).await;
    let sink = Arc::new(ScriptedSink {
        all_or_nothing: true,
        delay: Duration::from_millis(300),
        ..ScriptedSink::build(|c, _| (key_of(c) == 7).then(|| SinkError::retryable("down")))
    });
    let cfg = WorkerConfig {
        per_message_outcome: false,
        ..config()
    };
    let (shutdown, handle) = spawn(Worker::new(
        log.clone(),
        parking.clone(),
        Arc::new(MemorySchemaRegistry::new()),
        sink.clone(),
        cfg,
    ));
    wait_split_started(&sink).await;
    let cancelled = Instant::now();
    stop(shutdown, handle).await;
    assert!(
        cancelled.elapsed() < Duration::from_millis(1000),
        "run took {:?} to return",
        cancelled.elapsed()
    );

    assert!(sink.delivered().is_empty(), "{:?}", sink.delivered());
    assert_eq!(sink.calls(), 2);
    let parked: Vec<u64> = parked_keys(&parking)
        .await
        .iter()
        .map(|(_, o)| *o)
        .collect();
    assert_eq!(parked, vec![0, 1, 2, 3, 4]);
    assert_eq!(committed(log.as_ref()).await, Some(Offset(5)));
}

/// Changes left unsent by a shutdown during a split were never attempted: they are parked without
/// being charged an attempt, so `max_attempts: 1` does not make them dead.
#[tokio::test]
async fn shutdown_during_split_does_not_charge_attempts() {
    let log = Arc::new(MemoryLog::new(1));
    let parking = Arc::new(MemoryParking::new());
    fill(log.as_ref(), &[7, 1, 2]).await;
    let sink = Arc::new(ScriptedSink {
        all_or_nothing: true,
        delay: Duration::from_millis(300),
        ..ScriptedSink::build(|c, _| (key_of(c) == 7).then(|| SinkError::retryable("down")))
    });
    let mut cfg = WorkerConfig {
        per_message_outcome: false,
        ..config()
    };
    cfg.failure.retry.max_attempts = Some(1);
    let (shutdown, handle) = spawn(Worker::new(
        log.clone(),
        parking.clone(),
        Arc::new(MemorySchemaRegistry::new()),
        sink.clone(),
        cfg,
    ));
    wait_split_started(&sink).await;
    stop(shutdown, handle).await;

    let parked = all_parked(&parking).await;
    assert_eq!(parked.len(), 3);
    assert_eq!(parked[0].group_key, group_key(7));
    assert_eq!(parked[0].status, ParkedStatus::Dead);
    assert_eq!(parked[0].attempts, 1);
    for e in &parked[1..] {
        assert_eq!(
            e.status,
            ParkedStatus::Retrying,
            "offset {}",
            e.log_offset.0
        );
        assert_eq!(e.attempts, 0, "offset {}", e.log_offset.0);
        assert_eq!(e.last_error, None, "offset {}", e.log_offset.0);
        assert!(e.next_attempt_at.is_some(), "offset {}", e.log_offset.0);
    }
    assert_eq!(committed(log.as_ref()).await, Some(Offset(3)));
}

/// A retry tick delivers at most `max_batch` changes in all, across every key's run; a run cut
/// short keeps its remaining entries parked for the next tick, and every key drains in order.
#[tokio::test]
async fn retry_tick_delivers_at_most_max_batch_changes() {
    let log = Arc::new(MemoryLog::new(1));
    let parking = Arc::new(MemoryParking::new());
    // Keys 1, 2, 3 with 400 parked changes each, interleaved in log order.
    let parked = (0..1200u64)
        .map(|i| {
            let k = (i % 3) as i64 + 1;
            NewParked {
                partition: 0,
                log_offset: Offset(i),
                group_key: group_key(k),
                change: change("s", i, k),
                status: ParkedStatus::Retrying,
                attempts: 1,
                next_attempt_at: None,
                last_error: Some("down".into()),
                error_info: Default::default(),
            }
        })
        .collect();
    parking.park(PIPELINE, parked, 0, None).await.unwrap();
    let sink = ScriptedSink::new(|_, _| None);
    let cfg = WorkerConfig {
        max_batch: 500,
        ..config()
    };
    let (shutdown, handle) = spawn(Worker::new(
        log.clone(),
        parking.clone(),
        Arc::new(MemorySchemaRegistry::new()),
        sink.clone(),
        cfg,
    ));
    wait_until("drained", Duration::from_secs(3), async || {
        all_parked(&parking).await.is_empty()
    })
    .await;
    stop(shutdown, handle).await;

    let sizes = sink.batch_sizes.lock().unwrap().clone();
    assert!(sizes.iter().all(|&n| n <= 500), "batch sizes {sizes:?}");
    for k in 1..=3 {
        let expected: Vec<u64> = (0..1200).filter(|i| (i % 3) as i64 + 1 == k).collect();
        assert_eq!(
            sink.lsns_of(k),
            expected,
            "key {k}: once each, in log order"
        );
    }
}

/// A redelivered run that fails part-way: the entries before the failure are delivered, the
/// failed one is charged an attempt, and the key's entries after it are left exactly as they were
/// (they were not delivered), for per-message and all-or-nothing sinks alike.
#[tokio::test]
async fn retry_run_charges_only_the_first_failure() {
    for all_or_nothing in [false, true] {
        let log = Arc::new(MemoryLog::new(1));
        let parking = Arc::new(MemoryParking::new());
        let run = (0..4)
            .map(|i| NewParked {
                partition: 0,
                log_offset: Offset(i),
                group_key: group_key(7),
                change: change("s", i, 7),
                status: ParkedStatus::Retrying,
                attempts: 2,
                next_attempt_at: None,
                last_error: Some("earlier".into()),
                error_info: Default::default(),
            })
            .collect();
        parking.park(PIPELINE, run, 0, None).await.unwrap();
        let before = all_parked(&parking).await;
        // Change 2 fails (an all-or-nothing sink then fails the whole run).
        let sink = Arc::new(ScriptedSink {
            all_or_nothing,
            ..ScriptedSink::build(|c, _| (lsn_of(c) == 2).then(|| SinkError::retryable("down")))
        });
        let cfg = WorkerConfig {
            per_message_outcome: !all_or_nothing,
            ..config()
        };
        // A frozen clock: the failed entry is never due again during the test.
        let (_, clock) = manual_clock(1_000);
        let worker = Worker::new(
            log.clone(),
            parking.clone(),
            Arc::new(MemorySchemaRegistry::new()),
            sink.clone(),
            cfg,
        )
        .with_clock(clock);
        let (shutdown, handle) = spawn(worker);
        wait_until("one redelivery", Duration::from_secs(2), async || {
            sink.calls() >= 1
        })
        .await;
        tokio::time::sleep(Duration::from_millis(100)).await;
        stop(shutdown, handle).await;
        assert_eq!(sink.calls(), 1, "all_or_nothing={all_or_nothing}");

        let after = all_parked(&parking).await;
        let first = if all_or_nothing { 0 } else { 2 };
        assert_eq!(
            sink.lsns_of(7),
            (0..first).collect::<Vec<_>>(),
            "all_or_nothing={all_or_nothing}"
        );
        assert_eq!(after.len(), 4 - first as usize);
        let failed = &after[0];
        assert_eq!(failed.log_offset, Offset(first));
        assert_eq!(failed.attempts, 3);
        assert_eq!(failed.last_error.as_deref(), Some("down"));
        assert_eq!(failed.error_info.kind, ErrorKind::Retryable);
        assert!(failed.next_attempt_at.is_some_and(|t| t > 1_000));
        assert_eq!(
            after[1..],
            before[first as usize + 1..],
            "all_or_nothing={all_or_nothing}: entries after the failure untouched"
        );
    }
}

/// A due head left unsent by a shutdown during a retry-path split is left exactly as it was.
#[tokio::test]
async fn shutdown_during_retry_split_leaves_unsent_heads_untouched() {
    let log = Arc::new(MemoryLog::new(1));
    let parking = Arc::new(MemoryParking::new());
    let heads = [7, 1, 2]
        .iter()
        .enumerate()
        .map(|(i, &k)| NewParked {
            partition: 0,
            log_offset: Offset(i as u64),
            group_key: group_key(k),
            change: change("s", i as u64, k),
            status: ParkedStatus::Retrying,
            attempts: 2,
            next_attempt_at: None,
            last_error: Some("earlier".into()),
            error_info: Default::default(),
        })
        .collect();
    parking.park(PIPELINE, heads, 0, None).await.unwrap();
    let before = all_parked(&parking).await;
    let sink = Arc::new(ScriptedSink {
        all_or_nothing: true,
        delay: Duration::from_millis(300),
        ..ScriptedSink::build(|c, _| (key_of(c) == 7).then(|| SinkError::retryable("down")))
    });
    let mut cfg = WorkerConfig {
        per_message_outcome: false,
        ..config()
    };
    cfg.failure.retry.max_attempts = Some(3);
    let (shutdown, handle) = spawn(Worker::new(
        log.clone(),
        parking.clone(),
        Arc::new(MemorySchemaRegistry::new()),
        sink.clone(),
        cfg,
    ));
    wait_split_started(&sink).await;
    stop(shutdown, handle).await;

    let after = all_parked(&parking).await;
    assert_eq!(after.len(), 3);
    assert_eq!(after[0].status, ParkedStatus::Dead, "key 7 was attempted");
    assert_eq!(after[0].attempts, 3);
    assert_eq!(after[1..], before[1..], "unsent heads untouched");
}

#[tokio::test]
async fn discard_block_holds_at_limit() {
    let log = Arc::new(MemoryLog::new(1));
    let parking = Arc::new(MemoryParking::new());
    let sink = ScriptedSink::new(|c, _| {
        [7, 8, 9]
            .contains(&key_of(c))
            .then(|| SinkError::retryable("down"))
    });
    let mut cfg = config();
    cfg.failure.retry = retry(200, 1000);
    cfg.failure.limits.max_messages = 2;
    cfg.failure.discard = Discard::Block;
    let (shutdown, handle) = spawn(Worker::new(
        log.clone(),
        parking.clone(),
        Arc::new(MemorySchemaRegistry::new()),
        sink.clone(),
        cfg,
    ));
    fill(log.as_ref(), &[7, 8]).await;
    wait_until("two parked", Duration::from_secs(2), async || {
        committed(log.as_ref()).await == Some(Offset(2))
    })
    .await;
    assert_eq!(parked_keys(&parking).await.len(), 2);

    // A third failure does not fit: the partition stops advancing, nothing is dropped.
    fill(log.as_ref(), &[9, 1]).await;
    wait_until("third failure seen", Duration::from_secs(2), async || {
        sink.attempts(9, 2) > 0
    })
    .await;
    let calls_before = sink.calls();
    tokio::time::sleep(Duration::from_secs(2)).await;
    let calls = sink.calls() - calls_before;
    assert!(calls <= 20, "busy loop: {calls} deliver calls in 2 s");
    assert_eq!(committed(log.as_ref()).await, Some(Offset(2)));
    assert_eq!(parked_keys(&parking).await.len(), 2);
    assert!(tombstones(&parking).await.is_empty());
    assert_eq!(sink.attempts(9, 2), 1, "the held batch is not redelivered");
    assert_eq!(sink.lsns_of(1), vec![3]);

    // An operator frees space: the held batch is parked and committed.
    let first = all_parked(&parking).await[0].id;
    parking
        .remove(PIPELINE, &[first], "skipped", 0, None)
        .await
        .unwrap();
    wait_until("advances", Duration::from_secs(3), async || {
        committed(log.as_ref()).await == Some(Offset(4))
    })
    .await;
    stop(shutdown, handle).await;
    assert_eq!(
        parked_keys(&parking).await,
        vec![(group_key(8), 1), (group_key(9), 2)]
    );
    assert_eq!(sink.lsns_of(1), vec![3]);
}

/// A batch whose own failures exceed the limits is still parked once the store is empty, rather
/// than holding the partition back forever.
#[tokio::test]
async fn discard_block_parks_an_oversized_batch_into_an_empty_store() {
    let log = Arc::new(MemoryLog::new(1));
    let parking = Arc::new(MemoryParking::new());
    let sink = ScriptedSink::new(|c, _| (key_of(c) == 7).then(|| SinkError::retryable("down")));
    let mut cfg = config();
    cfg.failure.retry = retry(200, 1000);
    cfg.failure.limits.max_messages = 2;
    cfg.failure.discard = Discard::Block;
    fill(log.as_ref(), &[7, 7, 1, 7]).await;
    let (shutdown, handle) = spawn(Worker::new(
        log.clone(),
        parking.clone(),
        Arc::new(MemorySchemaRegistry::new()),
        sink.clone(),
        cfg,
    ));
    wait_until("advances", Duration::from_secs(3), async || {
        committed(log.as_ref()).await == Some(Offset(4))
    })
    .await;
    stop(shutdown, handle).await;
    let k7 = group_key(7);
    assert_eq!(
        parked_keys(&parking).await,
        vec![(k7.clone(), 0), (k7.clone(), 1), (k7, 3)]
    );
    assert_eq!(sink.lsns_of(1), vec![2]);
    assert!(tombstones(&parking).await.is_empty());
}

#[tokio::test]
async fn discard_old_purges_and_tombstones() {
    let log = Arc::new(MemoryLog::new(1));
    let parking = Arc::new(MemoryParking::new());
    // Key 7 fails only its first change.
    let sink = ScriptedSink::new(|c, _| {
        let k = key_of(c);
        ((k == 7 && lsn_of(c) == 0) || k == 8 || k == 9).then(|| SinkError::retryable("down"))
    });
    let mut cfg = config();
    cfg.failure.retry = retry(200, 1000);
    cfg.failure.limits.max_messages = 2;
    cfg.failure.discard = Discard::Old;
    let (shutdown, handle) = spawn(Worker::new(
        log.clone(),
        parking.clone(),
        Arc::new(MemorySchemaRegistry::new()),
        sink.clone(),
        cfg,
    ));
    fill(log.as_ref(), &[7, 8]).await;
    wait_until("two parked", Duration::from_secs(2), async || {
        committed(log.as_ref()).await == Some(Offset(2))
    })
    .await;
    fill(log.as_ref(), &[9]).await;
    wait_until("third parked", Duration::from_secs(2), async || {
        committed(log.as_ref()).await == Some(Offset(3))
    })
    .await;
    assert_eq!(
        parked_keys(&parking).await,
        vec![(group_key(8), 1), (group_key(9), 2)]
    );
    let stones = tombstones(&parking).await;
    assert_eq!(stones.len(), 1);
    assert_eq!(stones[0].reason, "discarded_old");
    assert_eq!(stones[0].log_offset, Offset(0));
    assert_eq!(stones[0].group_key, group_key(7));

    // The purged key is unblocked.
    fill(log.as_ref(), &[7]).await;
    wait_until("key 7 delivered", Duration::from_secs(2), async || {
        sink.lsns_of(7) == vec![3]
    })
    .await;
    stop(shutdown, handle).await;
}

#[tokio::test]
async fn max_age_expires_dead_only() {
    let log = Arc::new(MemoryLog::new(1));
    let parking = Arc::new(MemoryParking::new());
    fill(log.as_ref(), &[7, 8]).await;
    let sink = ScriptedSink::new(|c, _| match key_of(c) {
        7 => Some(SinkError::fatal("poison")),
        _ => Some(SinkError::retryable("down")),
    });
    let mut cfg = config();
    cfg.failure.limits.max_age = Some(Duration::from_secs(60));
    let start = 1_700_000_000_000_000;
    let (now, clock) = manual_clock(start);
    let worker = Worker::new(
        log.clone(),
        parking.clone(),
        Arc::new(MemorySchemaRegistry::new()),
        sink.clone(),
        cfg,
    )
    .with_clock(clock);
    let (shutdown, handle) = spawn(worker);
    wait_until("both parked", Duration::from_secs(2), async || {
        committed(log.as_ref()).await == Some(Offset(2))
    })
    .await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(all_parked(&parking).await.len(), 2, "nothing is old yet");

    now.store(start + 91_000_000, Ordering::SeqCst);
    wait_until("dead entry expired", Duration::from_secs(3), async || {
        all_parked(&parking).await.len() == 1
    })
    .await;
    stop(shutdown, handle).await;

    let parked = all_parked(&parking).await;
    assert_eq!(parked[0].group_key, group_key(8));
    assert_eq!(parked[0].status, ParkedStatus::Retrying);
    let stones = tombstones(&parking).await;
    assert_eq!(stones.len(), 1);
    assert_eq!(stones[0].reason, "expired");
    assert_eq!(stones[0].group_key, group_key(7));
}

/// `max_age` counts from when a change went dead, not from when it was parked.
#[tokio::test]
async fn max_age_counts_from_death() {
    let log = Arc::new(MemoryLog::new(1));
    let parking = Arc::new(MemoryParking::new());
    fill(log.as_ref(), &[7]).await;
    let sink = ScriptedSink::new(|_, _| Some(SinkError::retryable("down")));
    let mut cfg = config();
    cfg.failure.retry.max_attempts = Some(2);
    cfg.failure.limits.max_age = Some(Duration::from_secs(60));
    let start = 1_700_000_000_000_000;
    let (now, clock) = manual_clock(start);
    let worker = Worker::new(
        log.clone(),
        parking.clone(),
        Arc::new(MemorySchemaRegistry::new()),
        sink.clone(),
        cfg,
    )
    .with_clock(clock);
    let (shutdown, handle) = spawn(worker);
    wait_until("parked", Duration::from_secs(2), async || {
        committed(log.as_ref()).await == Some(Offset(1))
    })
    .await;

    // Parked at `start`; the second attempt, 80 s later, makes it dead.
    now.store(start + 80_000_000, Ordering::SeqCst);
    wait_until("dead", Duration::from_secs(3), async || {
        all_parked(&parking)
            .await
            .first()
            .is_some_and(|e| e.status == ParkedStatus::Dead)
    })
    .await;

    // 115 s after parking but only 35 s after dying: not expired.
    now.store(start + 115_000_000, Ordering::SeqCst);
    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert_eq!(all_parked(&parking).await.len(), 1, "expired by park time");
    assert!(tombstones(&parking).await.is_empty());

    // 65 s after dying: expired.
    now.store(start + 145_000_000, Ordering::SeqCst);
    wait_until("expired", Duration::from_secs(3), async || {
        all_parked(&parking).await.is_empty()
    })
    .await;
    stop(shutdown, handle).await;
    let stones = tombstones(&parking).await;
    assert_eq!(stones.len(), 1);
    assert_eq!(stones[0].reason, "expired");
}

#[tokio::test]
async fn operator_remove_unblocks_running_worker() {
    let log = Arc::new(MemoryLog::new(1));
    let parking = Arc::new(MemoryParking::new());
    fill(log.as_ref(), &[7, 1, 7]).await;
    let sink = ScriptedSink::new(|c, _| {
        (key_of(c) == 7 && lsn_of(c) == 0).then(|| SinkError::fatal("poison"))
    });
    let (shutdown, handle) = spawn(Worker::new(
        log.clone(),
        parking.clone(),
        Arc::new(MemorySchemaRegistry::new()),
        sink.clone(),
        config(),
    ));
    wait_until("key 7 parked", Duration::from_secs(2), async || {
        committed(log.as_ref()).await == Some(Offset(3))
    })
    .await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(sink.lsns_of(7).is_empty(), "the dead head blocks key 7");
    fill(log.as_ref(), &[7]).await;

    let dead = all_parked(&parking).await[0].id;
    parking
        .remove(PIPELINE, &[dead], "skipped", 0, None)
        .await
        .unwrap();
    wait_until("key 7 delivered", Duration::from_secs(2), async || {
        sink.lsns_of(7).len() == 2
    })
    .await;
    stop(shutdown, handle).await;
    assert_eq!(sink.lsns_of(7), vec![2, 3]);
    assert!(all_parked(&parking).await.is_empty());
}

#[tokio::test]
async fn removal_during_retry_delivery_is_harmless() {
    let log = Arc::new(MemoryLog::new(1));
    let parking = Arc::new(MemoryParking::new());
    fill(log.as_ref(), &[7]).await;
    // Key 7's first attempt fails. Every deliver call first removes all parked entries, so the
    // retry succeeds on an entry an "operator" removed meanwhile: `delivered` finds nothing.
    let sink = Arc::new(ScriptedSink {
        remove_all: Some(parking.clone()),
        ..ScriptedSink::build(|c, attempt| {
            (lsn_of(c) == 0 && attempt == 0).then(|| SinkError::retryable("down"))
        })
    });
    let (shutdown, handle) = spawn(Worker::new(
        log.clone(),
        parking.clone(),
        Arc::new(MemorySchemaRegistry::new()),
        sink.clone(),
        config(),
    ));
    wait_until("retried", Duration::from_secs(2), async || {
        sink.lsns_of(7) == vec![0]
    })
    .await;
    fill(log.as_ref(), &[7]).await;
    wait_until(
        "later change delivered",
        Duration::from_secs(2),
        async || sink.lsns_of(7) == vec![0, 1],
    )
    .await;
    assert!(!handle.is_finished());
    stop(shutdown, handle).await;
}

#[tokio::test]
async fn at_most_once_commits_before_delivery_and_never_retries() {
    let log = Arc::new(MemoryLog::new(1));
    let parking = Arc::new(MemoryParking::new());
    fill(log.as_ref(), &[1, 7, 2]).await;
    let sink = Arc::new(ScriptedSink {
        observe: Some((log.clone(), Mutex::default())),
        ..ScriptedSink::build(|c, _| (key_of(c) == 7).then(|| SinkError::retryable("down")))
    });
    let cfg = WorkerConfig {
        delivery: DeliveryGuarantee::AtMostOnce,
        ..config()
    };
    let (shutdown, handle) = spawn(Worker::new(
        log.clone(),
        parking.clone(),
        Arc::new(MemorySchemaRegistry::new()),
        sink.clone(),
        cfg,
    ));
    wait_until("tombstoned", Duration::from_secs(2), async || {
        !tombstones(&parking).await.is_empty()
    })
    .await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    stop(shutdown, handle).await;

    let seen = sink.observe.as_ref().unwrap().1.lock().unwrap().clone();
    assert_eq!(
        seen,
        vec![Some(Offset(3))],
        "committed before the only delivery"
    );
    assert_eq!(sink.attempts(7, 1), 1, "never retried");
    assert_eq!(sink.delivered(), vec![(1, 0), (2, 2)]);
    assert!(all_parked(&parking).await.is_empty());
    let stones = tombstones(&parking).await;
    assert_eq!(stones.len(), 1);
    assert_eq!(stones[0].reason, "at_most_once_failed");
    assert_eq!(stones[0].log_offset, Offset(1));
    assert_eq!(stones[0].group_key, group_key(7));
    assert_eq!(committed(log.as_ref()).await, Some(Offset(3)));
}

/// Delegates to a `MemoryParking`, failing the first `failures` calls (of any method) with a
/// backend error.
struct FlakyParking {
    inner: Arc<MemoryParking>,
    failures: AtomicUsize,
}

impl FlakyParking {
    fn check(&self) -> Result<(), ParkError> {
        let left = self
            .failures
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1));
        match left {
            Ok(_) => Err(ParkError::Backend("transient".into())),
            Err(_) => Ok(()),
        }
    }
}

#[async_trait]
impl ParkingStore for FlakyParking {
    async fn park(
        &self,
        p: &str,
        e: Vec<NewParked>,
        now: i64,
        fence: Option<&OwnerFence>,
    ) -> Result<(), ParkError> {
        self.check()?;
        self.inner.park(p, e, now, fence).await
    }
    async fn any_parked(&self, p: &str, partition: u32) -> Result<bool, ParkError> {
        self.check()?;
        self.inner.any_parked(p, partition).await
    }
    async fn blocked_keys(
        &self,
        p: &str,
        partition: u32,
        keys: &[Bytes],
        b: Blocking,
    ) -> Result<Vec<Bytes>, ParkError> {
        self.check()?;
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
        self.check()?;
        self.inner
            .due(p, partition, now, b, max_keys, run_len, max_total)
            .await
    }
    async fn delivered(&self, id: ParkedId, fence: Option<&OwnerFence>) -> Result<(), ParkError> {
        self.check()?;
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
        self.check()?;
        self.inner
            .failed(id, s, attempts, next, error, info, now, fence)
            .await
    }
    async fn usage(&self, p: &str) -> Result<ParkedUsage, ParkError> {
        self.check()?;
        self.inner.usage(p).await
    }
    async fn stats(&self, p: &str) -> Result<ParkedStats, ParkError> {
        self.check()?;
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
        self.check()?;
        self.inner.purge_oldest(p, m, b, reason, now).await
    }
    async fn expire_dead(&self, p: &str, before: i64, now: i64) -> Result<u64, ParkError> {
        self.check()?;
        self.inner.expire_dead(p, before, now).await
    }
    async fn list(&self, p: &str, f: ParkedFilter) -> Result<Vec<Parked>, ParkError> {
        self.check()?;
        self.inner.list(p, f).await
    }
    async fn get(&self, p: &str, id: ParkedId) -> Result<Option<Parked>, ParkError> {
        self.check()?;
        self.inner.get(p, id).await
    }
    async fn retry_now(
        &self,
        p: &str,
        ids: Option<&[ParkedId]>,
        now: i64,
    ) -> Result<u64, ParkError> {
        self.check()?;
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
        self.check()?;
        self.inner.remove(p, ids, reason, now, fence).await
    }
    async fn remove_where(
        &self,
        p: &str,
        status: Option<ParkedStatus>,
        reason: &str,
        now: i64,
    ) -> Result<u64, ParkError> {
        self.check()?;
        self.inner.remove_where(p, status, reason, now).await
    }
    async fn tombstone(
        &self,
        e: Vec<Tombstone>,
        fence: Option<&OwnerFence>,
    ) -> Result<(), ParkError> {
        self.check()?;
        self.inner.tombstone(e, fence).await
    }
    async fn tombstones(&self, p: &str, limit: usize) -> Result<Vec<Tombstone>, ParkError> {
        self.check()?;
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
        self.check()?;
        self.inner
            .begin_redelivery(p, partition, seq, epoch, ids, fence)
            .await
    }
    async fn pending_redelivery(
        &self,
        p: &str,
        partition: u32,
    ) -> Result<Option<PendingRedelivery>, ParkError> {
        self.check()?;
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
        self.check()?;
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
        self.check()?;
        self.inner
            .abandon_redelivery(p, partition, seq, epoch, fence)
            .await
    }
}

#[tokio::test]
async fn transient_parking_errors_are_retried() {
    let log = Arc::new(MemoryLog::new(1));
    let memory = Arc::new(MemoryParking::new());
    let parking = Arc::new(FlakyParking {
        inner: memory.clone(),
        // Each costs an infra backoff (100 ms doubling): 4 failures take about 1.5 s.
        failures: AtomicUsize::new(4),
    });
    fill(log.as_ref(), &[7, 1, 7, 2]).await;
    let sink = ScriptedSink::new(|c, attempt| {
        (key_of(c) == 7 && lsn_of(c) == 0 && attempt == 0).then(|| SinkError::retryable("down"))
    });
    let (shutdown, handle) = spawn(Worker::new(
        log.clone(),
        parking,
        Arc::new(MemorySchemaRegistry::new()),
        sink.clone(),
        config(),
    ));
    wait_until(
        "drained and committed",
        Duration::from_secs(5),
        async || {
            committed(log.as_ref()).await == Some(Offset(4)) && all_parked(&memory).await.is_empty()
        },
    )
    .await;
    stop(shutdown, handle).await;

    // Redelivery after a transient error is allowed (at-least-once); loss and reordering are not.
    let mut k7 = sink.lsns_of(7);
    k7.dedup();
    assert_eq!(k7, vec![0, 2]);
    assert_strictly_increasing("key 7", &k7);
    assert!(sink.lsns_of(1).contains(&1));
    assert!(sink.lsns_of(2).contains(&3));
}

/// Fails each change's first delivery, then records the schema version of what it delivers.
#[derive(Default)]
struct SchemaCheckSink {
    calls: AtomicUsize,
    versions: Mutex<Vec<Option<u32>>>,
}

#[async_trait]
impl Sink for SchemaCheckSink {
    fn kind(&self) -> &'static str {
        "schema-check"
    }

    async fn deliver(&self, batch: &[Change]) -> BatchOutcome {
        if self.calls.fetch_add(1, Ordering::SeqCst) == 0 {
            return vec![Err(SinkError::retryable("down")); batch.len()];
        }
        let mut versions = self.versions.lock().unwrap();
        versions.extend(batch.iter().map(|c| c.schema.as_ref().map(|s| s.version)));
        vec![Ok(()); batch.len()]
    }
}

#[tokio::test]
async fn retry_path_resolves_schema() {
    let log = Arc::new(MemoryLog::new(1));
    let parking = Arc::new(MemoryParking::new());
    let registry = Arc::new(MemorySchemaRegistry::new());
    let version = registry
        .register(walle_core::schema::NewSchema {
            source_id: walle_core::SourceId::from("s"),
            namespace: "public".into(),
            table: "t".into(),
            columns: vec![walle_core::schema::Column {
                name: "id".into(),
                type_name: "int8".into(),
                nullable: false,
                key_ordinal: Some(1),
                source: serde_json::Value::Null,
            }],
            first_position: walle_core::Position::postgres(0, 0),
        })
        .await
        .unwrap()
        .version;
    assert_eq!(version, 1, "the testkit change carries schema_version 1");
    fill(log.as_ref(), &[7]).await;

    let sink = Arc::new(SchemaCheckSink::default());
    let (shutdown, handle) = spawn(Worker::new(
        log.clone(),
        parking.clone(),
        registry,
        sink.clone(),
        config(),
    ));
    wait_until(
        "parked then redelivered",
        Duration::from_secs(3),
        async || !sink.versions.lock().unwrap().is_empty() && all_parked(&parking).await.is_empty(),
    )
    .await;
    stop(shutdown, handle).await;

    assert_eq!(*sink.versions.lock().unwrap(), vec![Some(1)]);
    assert!(
        sink.calls.load(Ordering::SeqCst) >= 2,
        "failed once, then retried"
    );
}

/// Delegates to a `MemoryParking`, counting the parking probes the partition loop makes.
struct CountingParking {
    inner: Arc<MemoryParking>,
    any_parked: AtomicUsize,
    due: AtomicUsize,
    blocked_keys: AtomicUsize,
    /// When set, the next `park` writes its entries and then fails with a backend error: the
    /// ambiguous outcome of a lost reply.
    fail_next_park: AtomicBool,
}

impl CountingParking {
    fn new(inner: Arc<MemoryParking>) -> Arc<Self> {
        Arc::new(Self {
            inner,
            any_parked: AtomicUsize::new(0),
            due: AtomicUsize::new(0),
            blocked_keys: AtomicUsize::new(0),
            fail_next_park: AtomicBool::new(false),
        })
    }

    /// `(any_parked, due, blocked_keys)` calls so far.
    fn probes(&self) -> (usize, usize, usize) {
        (
            self.any_parked.load(Ordering::SeqCst),
            self.due.load(Ordering::SeqCst),
            self.blocked_keys.load(Ordering::SeqCst),
        )
    }
}

#[async_trait]
impl ParkingStore for CountingParking {
    async fn park(
        &self,
        p: &str,
        e: Vec<NewParked>,
        now: i64,
        fence: Option<&OwnerFence>,
    ) -> Result<(), ParkError> {
        self.inner.park(p, e, now, fence).await?;
        if self.fail_next_park.swap(false, Ordering::SeqCst) {
            return Err(ParkError::Backend("reply lost".into()));
        }
        Ok(())
    }
    async fn any_parked(&self, p: &str, partition: u32) -> Result<bool, ParkError> {
        self.any_parked.fetch_add(1, Ordering::SeqCst);
        self.inner.any_parked(p, partition).await
    }
    async fn blocked_keys(
        &self,
        p: &str,
        partition: u32,
        keys: &[Bytes],
        b: Blocking,
    ) -> Result<Vec<Bytes>, ParkError> {
        self.blocked_keys.fetch_add(1, Ordering::SeqCst);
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
        self.due.fetch_add(1, Ordering::SeqCst);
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
        self.inner.purge_oldest(p, m, b, reason, now).await
    }
    async fn expire_dead(&self, p: &str, before: i64, now: i64) -> Result<u64, ParkError> {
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

/// The partition loop probes the parked store (`due`, `blocked_keys`) only while it may hold
/// something: while this worker knows the partition is empty it asks once (`any_parked`) per
/// `IDLE_WAIT` instead. A failure resets that knowledge before the batch commits, and an
/// operator's retry of dead entries is still redelivered within `IDLE_WAIT` and a tick.
#[tokio::test]
async fn skips_parking_probes_only_while_nothing_is_parked() {
    let log = Arc::new(MemoryLog::new(1));
    let memory = Arc::new(MemoryParking::new());
    let parking = CountingParking::new(memory.clone());
    // One change per batch, so ten changes are ten ticks.
    let cfg = WorkerConfig {
        max_batch: 1,
        ..config()
    };
    // Key 7's first change fails fatally, once: dead, blocking its key until retried.
    let sink = ScriptedSink::new(|c, attempt| {
        (key_of(c) == 7 && lsn_of(c) == 10 && attempt == 0).then(|| SinkError::fatal("poison"))
    });
    let (shutdown, handle) = spawn(Worker::new(
        log.clone(),
        parking.clone(),
        Arc::new(MemorySchemaRegistry::new()),
        sink.clone(),
        cfg,
    ));

    // 1. Ten batches without failures: a few `any_parked` checks, no `due` / `blocked_keys`.
    fill(log.as_ref(), &[1, 2, 3, 4, 5, 6, 8, 9, 10, 11]).await;
    wait_until("ten batches", Duration::from_secs(2), async || {
        committed(log.as_ref()).await == Some(Offset(10))
    })
    .await;
    assert_eq!(sink.delivered().len(), 10);
    // `any_parked` is asked once per IDLE_WAIT window; a loaded box may cross one boundary.
    let (any, due, blocked) = parking.probes();
    assert!(
        (1..=2).contains(&any),
        "any_parked over ten failure-free batches: {any}"
    );
    assert_eq!((due, blocked), (0, 0), "no due / blocked_keys while empty");

    // 2. Key 7 fails: parked as a dead head. The failure itself needed no probe.
    fill(log.as_ref(), &[7]).await;
    wait_until("key 7 parked", Duration::from_secs(2), async || {
        all_parked(&memory).await.len() == 1
    })
    .await;
    wait_until("committed", Duration::from_secs(2), async || {
        committed(log.as_ref()).await == Some(Offset(11))
    })
    .await;
    assert_eq!(all_parked(&memory).await[0].status, ParkedStatus::Dead);

    // 3. Key 7's next change arrives: the loop knows something may be parked, asks
    //    `blocked_keys`, and parks the change behind the head instead of delivering it.
    let (_, _, blocked_before) = parking.probes();
    fill(log.as_ref(), &[7]).await;
    wait_until("key 7 parked behind", Duration::from_secs(2), async || {
        all_parked(&memory).await.len() == 2
    })
    .await;
    wait_until("committed", Duration::from_secs(2), async || {
        committed(log.as_ref()).await == Some(Offset(12))
    })
    .await;
    assert!(
        parking.probes().2 > blocked_before,
        "a batch with the failed key is probed with blocked_keys"
    );
    assert!(sink.lsns_of(7).is_empty(), "key 7 stays blocked");
    assert_eq!(
        parked_keys(&memory)
            .await
            .iter()
            .map(|(_, o)| *o)
            .collect::<Vec<_>>(),
        vec![10, 11]
    );

    // 4. An operator retries the dead head: both of key 7's entries are redelivered in order
    //    within IDLE_WAIT (1 s) and a tick.
    assert_eq!(memory.retry_now(PIPELINE, None, 0).await.unwrap(), 1);
    wait_until("redelivered", Duration::from_millis(1_500), async || {
        sink.lsns_of(7) == vec![10, 11]
    })
    .await;
    wait_until("drained", Duration::from_secs(2), async || {
        all_parked(&memory).await.is_empty()
    })
    .await;
    stop(shutdown, handle).await;
}

/// Delegates to a `MemoryLog`; when `fail_next_read` is set, the next `read` fails with a
/// backend error (a transient log error: the partition loop restarts and reloads its lease).
struct ReadFailOnceLog {
    inner: Arc<MemoryLog>,
    fail_next_read: AtomicBool,
}

#[async_trait]
impl LogStore for ReadFailOnceLog {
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
        if self.fail_next_read.swap(false, Ordering::SeqCst) {
            return Err(LogError::Backend("transient".into()));
        }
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

/// A park whose reply is lost (the entries landed but the call errored) does not leave the loop
/// believing the partition is empty: the replayed batch asks `any_parked` again, sees the entry
/// and probes `blocked_keys`, so the key stays blocked.
#[tokio::test]
async fn ambiguous_park_ends_the_nothing_parked_window() {
    let log = Arc::new(MemoryLog::new(1));
    let memory = Arc::new(MemoryParking::new());
    let parking = CountingParking::new(memory.clone());
    let cfg = WorkerConfig {
        max_batch: 1,
        ..config()
    };
    let sink = ScriptedSink::new(|c, attempt| {
        (key_of(c) == 7 && attempt == 0).then(|| SinkError::fatal("poison"))
    });
    let (shutdown, handle) = spawn(Worker::new(
        log.clone(),
        parking.clone(),
        Arc::new(MemorySchemaRegistry::new()),
        sink.clone(),
        cfg,
    ));

    // A clean batch opens the window (`any_parked` said empty), no other probes.
    fill(log.as_ref(), &[1]).await;
    wait_until("first batch", Duration::from_secs(2), async || {
        committed(log.as_ref()).await == Some(Offset(1))
    })
    .await;
    let (any, due, blocked) = parking.probes();
    assert_eq!((any, due, blocked), (1, 0, 0));

    // Key 7 fails fatally; its park lands but reports an error. The worker restarts and replays
    // the batch against the parked entry.
    parking.fail_next_park.store(true, Ordering::SeqCst);
    fill(log.as_ref(), &[7]).await;
    wait_until("committed", Duration::from_secs(3), async || {
        committed(log.as_ref()).await == Some(Offset(2))
    })
    .await;
    stop(shutdown, handle).await;

    let (any_after, _, blocked_after) = parking.probes();
    assert!(any_after > any, "any_parked asked again after the park");
    assert!(blocked_after > 0, "the replayed batch probes blocked_keys");
    assert!(sink.lsns_of(7).is_empty(), "key 7 was never delivered");
    assert_eq!(all_parked(&memory).await.len(), 1, "parked once");
}

/// A transient log error restarts the partition loop, and the restart (a lease reload) ends the
/// nothing-parked window: the next tick asks `any_parked` again, well inside `IDLE_WAIT`.
#[tokio::test]
async fn transient_restart_ends_the_nothing_parked_window() {
    let log = Arc::new(ReadFailOnceLog {
        inner: Arc::new(MemoryLog::new(1)),
        fail_next_read: AtomicBool::new(false),
    });
    let parking = CountingParking::new(Arc::new(MemoryParking::new()));
    let cfg = WorkerConfig {
        max_batch: 1,
        ..config()
    };
    let sink = ScriptedSink::new(|_, _| None);
    let (shutdown, handle) = spawn(Worker::new(
        log.clone(),
        parking.clone(),
        Arc::new(MemorySchemaRegistry::new()),
        sink.clone(),
        cfg,
    ));

    // The first tick asks `any_parked` and opens a one-second window; stay inside it.
    fill(log.as_ref(), &[1]).await;
    wait_until("first batch", Duration::from_secs(2), async || {
        committed(log.as_ref()).await == Some(Offset(1))
    })
    .await;
    let (any, ..) = parking.probes();
    assert_eq!(any, 1, "one probe opened the window");

    // The next read fails once: a ~100 ms infra backoff, a lease reload, then the batch runs.
    log.fail_next_read.store(true, Ordering::SeqCst);
    fill(log.as_ref(), &[2]).await;
    wait_until("second batch", Duration::from_secs(3), async || {
        committed(log.as_ref()).await == Some(Offset(2))
    })
    .await;
    let (any_after, ..) = parking.probes();
    stop(shutdown, handle).await;
    assert!(
        any_after > any,
        "the restart asked any_parked again instead of keeping the window"
    );
}
