use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use tokio_util::sync::CancellationToken;
use walle_core::log::{
    ConsumerGroup, ConsumerLease, Floor, LogEntry, LogError, LogStore, Offset, OffsetRange,
    OldestRetained, WriterLease,
};
use walle_core::parking::{ParkedFilter, ParkingStore};
use walle_core::schema::SchemaRegistry as _;
use walle_core::sink::{BatchOutcome, Sink, SinkError};
use walle_core::{Change, Origin, SourceId, Value, partition_for};
use walle_testkit::{MemoryLog, MemoryParking, MemorySchemaRegistry, change};
use walle_worker::{Assignment, FailurePolicy, RetryPolicy, Worker, WorkerConfig, WorkerError};

const PARTITIONS: u32 = 4;

fn key_of(c: &Change) -> i64 {
    match c.key.0[0] {
        Value::Int(k) => k,
        ref other => panic!("unexpected key {other:?}"),
    }
}

fn lsn_of(c: &Change) -> u64 {
    // `change(.., lsn, ..)` encodes the lsn in the position; tests use lsn == offset in partition.
    c.position.as_postgres().expect("postgres position").0
}

fn partition_of(key: i64) -> u32 {
    partition_for(&change("s", 0, key).group_key(), PARTITIONS)
}

/// `n` distinct keys that all land in `partition`.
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
    ConsumerGroup("g".into())
}

fn lease() -> ConsumerLease {
    ConsumerLease {
        member: "w1".into(),
        epoch: 1,
    }
}

/// `config()`'s lease, on partition 0 only.
fn on_partition_0() -> Assignment {
    Assignment::Static {
        partitions: vec![0],
        lease: lease(),
    }
}

fn config() -> WorkerConfig {
    WorkerConfig {
        failure: FailurePolicy {
            retry: RetryPolicy {
                initial: Duration::from_millis(1),
                max: Duration::from_millis(10),
                max_attempts: None,
                jitter: 0.0,
            },
            ..FailurePolicy::default()
        },
        ..WorkerConfig::new(
            "p",
            group(),
            ConsumerLease {
                member: "w1".into(),
                epoch: 1,
            },
            (0..PARTITIONS).collect(),
        )
    }
}

/// A worker over `log` and `sink` with a fresh in-memory parking store.
fn worker(log: Arc<dyn LogStore>, sink: Arc<dyn Sink>, config: WorkerConfig) -> Worker {
    Worker::new(
        log,
        Arc::new(MemoryParking::new()),
        Arc::new(MemorySchemaRegistry::new()),
        sink,
        config,
    )
}

type FailFn = dyn Fn(&Change, usize) -> Option<SinkError> + Send + Sync;

/// Records delivered `(key, lsn)` pairs. `fail` decides per message (given how many times that
/// message was attempted before) whether to fail it. Honours the sink ordering contract: after a
/// failure, later messages with the same key fail too; other keys are still delivered.
struct TestSink {
    delivered: Mutex<Vec<(i64, u64)>>,
    attempts: Mutex<BTreeMap<(i64, u64), usize>>,
    fail: Box<FailFn>,
}

impl TestSink {
    fn new(
        fail: impl Fn(&Change, usize) -> Option<SinkError> + Send + Sync + 'static,
    ) -> Arc<Self> {
        Arc::new(Self {
            delivered: Mutex::default(),
            attempts: Mutex::default(),
            fail: Box::new(fail),
        })
    }

    fn ok() -> Arc<Self> {
        Self::new(|_, _| None)
    }

    fn delivered(&self) -> Vec<(i64, u64)> {
        self.delivered.lock().unwrap().clone()
    }
}

#[async_trait]
impl Sink for TestSink {
    fn kind(&self) -> &'static str {
        "test"
    }

    async fn deliver(&self, batch: &[Change]) -> BatchOutcome {
        let mut failed_keys = Vec::new();
        batch
            .iter()
            .map(|c| {
                let id = (key_of(c), lsn_of(c));
                let attempt = {
                    let mut attempts = self.attempts.lock().unwrap();
                    let n = attempts.entry(id).or_default();
                    *n += 1;
                    *n - 1
                };
                if failed_keys.contains(&id.0) {
                    return Err(SinkError::retryable("earlier message of this key failed"));
                }
                if let Some(err) = (self.fail)(c, attempt) {
                    failed_keys.push(id.0);
                    return Err(err);
                }
                self.delivered.lock().unwrap().push(id);
                Ok(())
            })
            .collect()
    }
}

fn spawn_worker(
    log: &Arc<MemoryLog>,
    sink: &Arc<TestSink>,
    config: WorkerConfig,
) -> (
    CancellationToken,
    tokio::task::JoinHandle<Result<(), WorkerError>>,
) {
    let worker = worker(log.clone(), sink.clone(), config);
    let shutdown = CancellationToken::new();
    let token = shutdown.clone();
    (
        shutdown,
        tokio::spawn(async move { worker.run(token).await }),
    )
}

async fn wait_until(what: &str, timeout: Duration, mut cond: impl AsyncFnMut() -> bool) {
    let deadline = Instant::now() + timeout;
    while !cond().await {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

async fn committed(log: &MemoryLog, partition: u32) -> Option<Offset> {
    log.committed(&group(), partition).await.unwrap()
}

async fn all_committed_to_end(log: &MemoryLog, partitions: &[u32]) -> bool {
    for p in partitions {
        let end = log.end(*p).await.unwrap();
        if committed(log, *p).await != Some(end) {
            return false;
        }
    }
    true
}

async fn stop(
    shutdown: CancellationToken,
    handle: tokio::task::JoinHandle<Result<(), WorkerError>>,
) -> Result<(), WorkerError> {
    shutdown.cancel();
    tokio::time::timeout(Duration::from_secs(2), handle)
        .await
        .expect("run returns after shutdown")
        .unwrap()
}

#[tokio::test]
async fn delivers_all_and_commits() {
    let log = Arc::new(MemoryLog::new(PARTITIONS));
    for k in 0..20 {
        fill(&log, partition_of(k), &[k]).await;
    }
    let sink = TestSink::ok();
    let (shutdown, handle) = spawn_worker(&log, &sink, config());

    let all: Vec<u32> = (0..PARTITIONS).collect();
    wait_until("all committed", Duration::from_secs(2), async || {
        all_committed_to_end(&log, &all).await
    })
    .await;
    stop(shutdown, handle).await.unwrap();

    let mut keys: Vec<i64> = sink.delivered().iter().map(|(k, _)| *k).collect();
    keys.sort_unstable();
    assert_eq!(keys, (0..20).collect::<Vec<_>>());
}

#[tokio::test]
async fn retryable_failure_retries_in_order() {
    let log = Arc::new(MemoryLog::new(PARTITIONS));
    // Partition 0: key 7 appears three times, interleaved with other keys.
    let others = keys_in(0, 4);
    let k7 = others[0];
    let seq = [k7, others[1], k7, others[2], others[3], k7];
    fill(&log, 0, &seq).await;
    // Fail the first delivery of the first k7 message only.
    let sink = TestSink::new(move |c, attempt| {
        (key_of(c) == k7 && lsn_of(c) == 0 && attempt == 0).then(|| SinkError::retryable("boom"))
    });
    // A slow retry, so the commit always comes before redelivery.
    let mut cfg = config();
    cfg.failure.retry.initial = Duration::from_millis(300);
    cfg.failure.retry.max = Duration::from_millis(300);
    let (shutdown, handle) = spawn_worker(&log, &sink, cfg);
    // The worker parks the failed change and commits past it (at_least_once), so the commit alone
    // does not mean the retry has redelivered: also wait for every change to be delivered.
    wait_until(
        "committed and every change delivered",
        Duration::from_secs(5),
        async || {
            if committed(&log, 0).await != Some(Offset(seq.len() as u64)) {
                return false;
            }
            let delivered = sink.delivered();
            seq.iter()
                .enumerate()
                .all(|(i, k)| delivered.contains(&(*k, i as u64)))
        },
    )
    .await;
    stop(shutdown, handle).await.unwrap();

    let delivered = sink.delivered();
    for key in &others {
        let log_order: Vec<u64> = seq
            .iter()
            .enumerate()
            .filter(|(_, k)| k == &key)
            .map(|(i, _)| i as u64)
            .collect();
        let mut seen: Vec<u64> = delivered
            .iter()
            .filter(|(k, _)| k == key)
            .map(|(_, l)| *l)
            .collect();
        assert!(
            seen.windows(2).all(|w| w[0] <= w[1]),
            "key {key} went out of order: {seen:?}"
        );
        for lsn in &log_order {
            let times = seen.iter().filter(|l| *l == lsn).count();
            assert!(
                (1..=2).contains(&times),
                "key {key} lsn {lsn} delivered {times}x"
            );
        }
        seen.dedup();
        assert_eq!(seen, log_order, "key {key}");
    }
}

#[tokio::test]
async fn failure_does_not_block_other_partitions() {
    let log = Arc::new(MemoryLog::new(PARTITIONS));
    for p in 0..PARTITIONS {
        fill(&log, p, &keys_in(p, 5)).await;
    }
    let sink = TestSink::new(|c, _| {
        (partition_of(key_of(c)) == 0).then(|| SinkError::retryable("partition 0 is down"))
    });
    let parking = Arc::new(MemoryParking::new());
    let worker = Worker::new(
        log.clone(),
        parking.clone(),
        Arc::new(MemorySchemaRegistry::new()),
        sink.clone(),
        config(),
    );
    let shutdown = CancellationToken::new();
    let token = shutdown.clone();
    let handle = tokio::spawn(async move { worker.run(token).await });
    let all: Vec<u32> = (0..PARTITIONS).collect();
    wait_until("all committed", Duration::from_secs(2), async || {
        all_committed_to_end(&log, &all).await
    })
    .await;
    stop(shutdown, handle).await.unwrap();
    // Partition 0's changes were parked, not delivered; the others were delivered.
    let parked = parking
        .list(
            "p",
            ParkedFilter {
                status: None,
                partition: None,
                after: None,
                limit: 100,
            },
        )
        .await
        .unwrap();
    assert_eq!(parked.len(), 5);
    assert!(parked.iter().all(|e| e.partition == 0));
    assert_eq!(sink.delivered().len(), 15);
}

#[tokio::test]
async fn fatal_sink_error_parks_and_the_run_continues() {
    let log = Arc::new(MemoryLog::new(PARTITIONS));
    for p in 0..PARTITIONS {
        fill(&log, p, &keys_in(p, 5)).await;
    }
    // The fourth message of partition 2 is poison.
    let poison = keys_in(2, 5)[3];
    let sink = TestSink::new(move |c, _| (key_of(c) == poison).then(|| SinkError::fatal("poison")));
    let (shutdown, handle) = spawn_worker(&log, &sink, config());
    let all: Vec<u32> = (0..PARTITIONS).collect();
    wait_until("all committed", Duration::from_secs(2), async || {
        all_committed_to_end(&log, &all).await
    })
    .await;

    // Every partition keeps consuming new data.
    fill(&log, 0, &keys_in(0, 7)[5..]).await;
    wait_until("new data committed", Duration::from_secs(2), async || {
        all_committed_to_end(&log, &all).await
    })
    .await;
    assert!(!handle.is_finished());
    stop(shutdown, handle).await.unwrap();
    assert_eq!(sink.delivered().len(), 4 * 5 - 1 + 2);
    assert!(!sink.delivered().iter().any(|(k, _)| *k == poison));
}

/// Delegates to a `MemoryLog`, failing the first `failures` calls to each of `commit` and
/// `committed`/`join` (one shared count) with a backend error.
struct FlakyLog {
    inner: MemoryLog,
    commit_failures: Mutex<usize>,
    committed_failures: Mutex<usize>,
    read_failures: Mutex<usize>,
    /// When each failed `read` was called (tokio time).
    failed_reads: Mutex<Vec<tokio::time::Instant>>,
}

impl FlakyLog {
    fn new(partitions: u32, commit_failures: usize, committed_failures: usize) -> Self {
        Self {
            inner: MemoryLog::new(partitions),
            commit_failures: Mutex::new(commit_failures),
            committed_failures: Mutex::new(committed_failures),
            read_failures: Mutex::new(0),
            failed_reads: Mutex::default(),
        }
    }
}

fn take_failure(counter: &Mutex<usize>) -> Result<(), LogError> {
    let mut left = counter.lock().unwrap();
    if *left > 0 {
        *left -= 1;
        return Err(LogError::Backend("transient".into()));
    }
    Ok(())
}

#[async_trait]
impl LogStore for FlakyLog {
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
        if take_failure(&self.read_failures).is_err() {
            self.failed_reads
                .lock()
                .unwrap()
                .push(tokio::time::Instant::now());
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
        take_failure(&self.commit_failures)?;
        self.inner.commit(group, lease, partition, next).await
    }
    async fn committed(
        &self,
        group: &ConsumerGroup,
        partition: u32,
    ) -> Result<Option<Offset>, LogError> {
        take_failure(&self.committed_failures)?;
        self.inner.committed(group, partition).await
    }

    async fn join(
        &self,
        group: &ConsumerGroup,
        lease: &ConsumerLease,
        partition: u32,
    ) -> Result<Offset, LogError> {
        take_failure(&self.committed_failures)?;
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

#[tokio::test]
async fn transient_commit_and_committed_errors_are_retried() {
    let log = Arc::new(FlakyLog::new(1, 3, 2));
    let lease = WriterLease {
        writer: "test".into(),
        epoch: 1,
    };
    let batch = (0..10).map(|i| change("s", i, i as i64)).collect();
    log.inner.append(&lease, 0, batch).await.unwrap();
    let cfg = WorkerConfig {
        assignment: on_partition_0(),
        ..config()
    };
    let sink = TestSink::ok();
    let worker = worker(log.clone(), sink.clone(), cfg);
    let shutdown = CancellationToken::new();
    let token = shutdown.clone();
    let handle = tokio::spawn(async move { worker.run(token).await });

    wait_until("all committed", Duration::from_secs(2), async || {
        log.inner.committed(&group(), 0).await.unwrap() == Some(Offset(10))
    })
    .await;
    stop(shutdown, handle).await.unwrap();
    // Redelivery after a failed commit is allowed (at-least-once), loss is not.
    let mut lsns: Vec<u64> = sink.delivered().iter().map(|(_, l)| *l).collect();
    lsns.dedup();
    lsns.sort_unstable();
    lsns.dedup();
    assert_eq!(lsns, (0..10).collect::<Vec<_>>());
}

/// Transient infrastructure errors back off on their own schedule (100 ms doubling, capped at
/// 30 s, ±15 % jitter), whatever the sink retry policy says.
#[tokio::test(start_paused = true)]
async fn transient_log_errors_use_the_infra_backoff() {
    const FAILURES: usize = 14;
    let log = Arc::new(FlakyLog::new(1, 0, 0));
    *log.read_failures.lock().unwrap() = FAILURES;
    let lease = WriterLease {
        writer: "test".into(),
        epoch: 1,
    };
    let batch = (0..3).map(|i| change("s", i, i as i64)).collect();
    log.inner.append(&lease, 0, batch).await.unwrap();
    let mut cfg = WorkerConfig {
        assignment: on_partition_0(),
        ..config()
    };
    // A sink retry schedule far slower than the infra one: it must not be used.
    cfg.failure.retry = RetryPolicy {
        initial: Duration::from_secs(3600),
        max: Duration::from_secs(3600),
        max_attempts: None,
        jitter: 0.0,
    };
    let sink = TestSink::ok();
    let worker = worker(log.clone(), sink.clone(), cfg).with_jitter_seed(7);
    let shutdown = CancellationToken::new();
    let token = shutdown.clone();
    let handle = tokio::spawn(async move { worker.run(token).await });

    let started = tokio::time::Instant::now();
    while log.inner.committed(&group(), 0).await.unwrap() != Some(Offset(3)) {
        assert!(
            started.elapsed() < Duration::from_secs(600),
            "did not recover from transient read errors"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    stop(shutdown, handle).await.unwrap();

    let reads = log.failed_reads.lock().unwrap().clone();
    assert_eq!(reads.len(), FAILURES);
    let gaps: Vec<Duration> = reads.windows(2).map(|w| w[1] - w[0]).collect();
    let slack = Duration::from_millis(50);
    assert!(
        gaps[0] >= Duration::from_millis(85) && gaps[0] <= Duration::from_millis(115) + slack,
        "first delay {:?}",
        gaps[0]
    );
    for gap in &gaps {
        assert!(
            *gap <= Duration::from_secs(30).mul_f64(1.15) + slack,
            "delay {gap:?} exceeds the 30 s cap"
        );
    }
    assert!(
        gaps.iter()
            .rev()
            .take(3)
            .all(|g| *g >= Duration::from_secs(25)),
        "the cap regime was reached: {gaps:?}"
    );
}

#[tokio::test]
async fn resumes_from_committed_offset() {
    let log = Arc::new(MemoryLog::new(1));
    fill(&log, 0, &(0..10).collect::<Vec<_>>()).await;
    let cfg = WorkerConfig {
        assignment: on_partition_0(),
        ..config()
    };
    log.commit(&cfg.group, &lease(), 0, Offset(5))
        .await
        .unwrap();
    let sink = TestSink::ok();
    let (shutdown, handle) = spawn_worker(&log, &sink, cfg);
    wait_until("committed", Duration::from_secs(2), async || {
        committed(&log, 0).await == Some(Offset(10))
    })
    .await;
    stop(shutdown, handle).await.unwrap();
    let lsns: Vec<u64> = sink.delivered().iter().map(|(_, l)| *l).collect();
    assert_eq!(lsns, (5..10).collect::<Vec<_>>());
}

#[tokio::test]
async fn shutdown_is_prompt() {
    let log = Arc::new(MemoryLog::new(PARTITIONS));
    let sink = TestSink::ok();
    let (shutdown, handle) = spawn_worker(&log, &sink, config());
    tokio::time::sleep(Duration::from_millis(100)).await;
    let started = Instant::now();
    shutdown.cancel();
    handle.await.unwrap().unwrap();
    assert!(started.elapsed() < Duration::from_millis(500));
}

/// Pins the `wait_for` argument: `after = from` (data is available iff `end > from`). An append
/// at exactly `from` must wake an idle worker well before the 1 s poll timeout.
#[tokio::test]
async fn idle_worker_wakes_on_append_at_next_offset() {
    let log = Arc::new(MemoryLog::new(1));
    let cfg = WorkerConfig {
        assignment: on_partition_0(),
        ..config()
    };
    let sink = TestSink::ok();
    let (shutdown, handle) = spawn_worker(&log, &sink, cfg);
    tokio::time::sleep(Duration::from_millis(100)).await;
    let started = Instant::now();
    fill(&log, 0, &[1]).await;
    wait_until("delivery", Duration::from_secs(2), async || {
        !sink.delivered().is_empty()
    })
    .await;
    assert!(started.elapsed() < Duration::from_millis(500));
    stop(shutdown, handle).await.unwrap();
}

#[tokio::test]
async fn fenced_consumer_stops_with_error() {
    let log = Arc::new(MemoryLog::new(1));
    fill(&log, 0, &[1, 2]).await;
    let cfg = WorkerConfig {
        assignment: on_partition_0(),
        ..config()
    };
    // A newer owner already committed with a higher epoch.
    let newer = ConsumerLease {
        member: "w2".into(),
        epoch: 5,
    };
    log.commit(&cfg.group, &newer, 0, Offset(0)).await.unwrap();
    let sink = TestSink::ok();
    let worker = worker(log.clone(), sink.clone(), cfg);
    let result = tokio::time::timeout(Duration::from_secs(2), worker.run(CancellationToken::new()))
        .await
        .expect("a fenced partition ends the run once all partitions stopped");
    assert!(matches!(result, Err(WorkerError::Log(_))), "got {result:?}");
}

/// Appends `(source, key)` changes (in order) to partition 0, with lsn == offset.
async fn fill_sources(log: &MemoryLog, changes: &[(&str, i64)]) {
    let lease = WriterLease {
        writer: "test".into(),
        epoch: 1,
    };
    let start = log.end(0).await.unwrap().0;
    let batch = changes
        .iter()
        .enumerate()
        .map(|(i, (source, k))| change(source, start + i as u64, *k))
        .collect();
    log.append(&lease, 0, batch).await.unwrap();
}

fn single_partition_for(source: &str) -> WorkerConfig {
    WorkerConfig {
        assignment: on_partition_0(),
        source: Some(SourceId::from(source)),
        ..config()
    }
}

#[tokio::test]
async fn delivers_only_its_source_and_commits_past_the_rest() {
    let log = Arc::new(MemoryLog::new(1));
    // Interleaved, and ending in a run of the other source.
    fill_sources(&log, &[("a", 1), ("b", 2), ("a", 3), ("b", 4), ("b", 5)]).await;
    let sink = TestSink::ok();
    let (shutdown, handle) = spawn_worker(&log, &sink, single_partition_for("a"));
    wait_until("committed to the end", Duration::from_secs(2), async || {
        committed(&log, 0).await == Some(Offset(5))
    })
    .await;
    // A batch of only the other source is committed past too.
    fill_sources(&log, &[("b", 6), ("b", 7)]).await;
    wait_until(
        "committed to the new end",
        Duration::from_secs(2),
        async || committed(&log, 0).await == Some(Offset(7)),
    )
    .await;
    stop(shutdown, handle).await.unwrap();
    assert_eq!(sink.delivered(), vec![(1, 0), (3, 2)]);
}

#[tokio::test]
async fn skips_backfill_rows_not_targeting_pipeline() {
    let log = Arc::new(MemoryLog::new(1));
    let backfill = |pipelines: Option<Vec<&str>>| Origin::Backfill {
        backfill_id: "bf-1".into(),
        pipelines: pipelines.map(|p| p.into_iter().map(str::to_owned).collect()),
    };
    // Offsets 0..5: stream, untargeted backfill row, row for another pipeline, row naming this
    // pipeline ("p") among others, and a last row for another pipeline.
    let origins = [
        Origin::Stream,
        backfill(None),
        backfill(Some(vec!["other"])),
        backfill(Some(vec!["other", "p"])),
        backfill(Some(vec!["other"])),
    ];
    let lease = WriterLease {
        writer: "test".into(),
        epoch: 1,
    };
    let batch = origins
        .into_iter()
        .enumerate()
        .map(|(i, origin)| Change {
            origin,
            ..change("s", i as u64, i as i64)
        })
        .collect();
    log.append(&lease, 0, batch).await.unwrap();

    let sink = TestSink::ok();
    let cfg = WorkerConfig {
        assignment: on_partition_0(),
        ..config()
    };
    let (shutdown, handle) = spawn_worker(&log, &sink, cfg);
    // Skipped rows are committed past, the trailing one included.
    wait_until("committed to the end", Duration::from_secs(2), async || {
        committed(&log, 0).await == Some(Offset(5))
    })
    .await;
    stop(shutdown, handle).await.unwrap();
    assert_eq!(sink.delivered(), vec![(0, 0), (1, 1), (3, 3)]);
}

#[tokio::test]
async fn failure_after_skipped_changes_resumes_at_the_failed_change() {
    let log = Arc::new(MemoryLog::new(1));
    fill_sources(&log, &[("a", 1), ("b", 2), ("a", 3), ("b", 4)]).await;
    // Key 3 (offset 2) fails once.
    let sink = TestSink::new(|c, attempt| {
        (key_of(c) == 3 && attempt == 0).then(|| SinkError::retryable("boom"))
    });
    let (shutdown, handle) = spawn_worker(&log, &sink, single_partition_for("a"));
    wait_until("committed to the end", Duration::from_secs(2), async || {
        committed(&log, 0).await == Some(Offset(4))
    })
    .await;
    // The failed change is parked before that commit and redelivered after it.
    wait_until(
        "the failed change redelivered",
        Duration::from_secs(2),
        async || sink.delivered().len() == 2,
    )
    .await;
    stop(shutdown, handle).await.unwrap();
    assert_eq!(sink.delivered(), vec![(1, 0), (3, 2)]);
}

/// Returns one result fewer than the batch has changes.
struct ShortOutcomeSink;

#[async_trait]
impl Sink for ShortOutcomeSink {
    fn kind(&self) -> &'static str {
        "short"
    }

    async fn deliver(&self, batch: &[Change]) -> BatchOutcome {
        vec![Ok(()); batch.len() - 1]
    }
}

#[tokio::test]
async fn outcome_of_the_wrong_length_is_fatal() {
    let log = Arc::new(MemoryLog::new(1));
    fill(&log, 0, &[1, 2, 3]).await;
    let cfg = WorkerConfig {
        assignment: on_partition_0(),
        ..config()
    };
    let worker = worker(log.clone(), Arc::new(ShortOutcomeSink), cfg);
    let result = tokio::time::timeout(Duration::from_secs(2), worker.run(CancellationToken::new()))
        .await
        .expect("a broken sink ends the run promptly");
    match result {
        Err(WorkerError::Fatal {
            partition: 0,
            offset: 0,
            message,
        }) => assert!(message.contains("2 results for 3 changes"), "{message}"),
        other => panic!("expected Fatal on partition 0 offset 0, got {other:?}"),
    }
    // Only the join's registration at the log start: nothing was committed past.
    assert_eq!(committed(&log, 0).await, Some(Offset(0)));
}

/// Records `(schema version, column names)` of every delivered change.
#[derive(Default)]
struct SchemaSink {
    seen: Mutex<Vec<(u32, Vec<String>)>>,
}

#[async_trait]
impl Sink for SchemaSink {
    fn kind(&self) -> &'static str {
        "schema"
    }

    async fn deliver(&self, batch: &[Change]) -> BatchOutcome {
        let mut seen = self.seen.lock().unwrap();
        for c in batch {
            let schema = c.schema.as_ref().expect("worker resolved the schema");
            let names = schema.columns.iter().map(|c| c.name.clone()).collect();
            seen.push((schema.version, names));
        }
        vec![Ok(()); batch.len()]
    }
}

fn column(name: &str) -> walle_core::schema::Column {
    walle_core::schema::Column {
        name: name.into(),
        type_name: "text".into(),
        nullable: true,
        key_ordinal: None,
        source: serde_json::Value::Null,
    }
}

/// A change of `s.public.t` at `version` whose `after` row is `width` wide.
fn wide_change(lsn: u64, version: u32, width: usize) -> Change {
    let mut c = change("s", lsn, 1);
    c.schema_version = version;
    c.after = Some(walle_core::Row(vec![Value::Int(1); width]));
    c
}

#[tokio::test]
async fn delivers_changes_with_resolved_schema() {
    let log = Arc::new(MemoryLog::new(1));
    let registry = Arc::new(MemorySchemaRegistry::new());
    let version = registry
        .register(walle_core::schema::NewSchema {
            source_id: SourceId::from("s"),
            namespace: "public".into(),
            table: "t".into(),
            columns: vec![column("id"), column("name")],
            first_position: walle_core::Position::postgres(0, 0),
        })
        .await
        .unwrap()
        .version;
    let lease = WriterLease {
        writer: "test".into(),
        epoch: 1,
    };
    log.append(&lease, 0, vec![wide_change(0, version, 2)])
        .await
        .unwrap();

    let sink = Arc::new(SchemaSink::default());
    let cfg = WorkerConfig {
        assignment: on_partition_0(),
        ..config()
    };
    let worker = Worker::new(
        log.clone(),
        Arc::new(MemoryParking::new()),
        registry,
        sink.clone(),
        cfg,
    );
    let shutdown = CancellationToken::new();
    let token = shutdown.clone();
    let handle = tokio::spawn(async move { worker.run(token).await });
    wait_until("committed", Duration::from_secs(2), async || {
        all_committed_to_end(&log, &[0]).await
    })
    .await;
    stop(shutdown, handle).await.unwrap();
    assert_eq!(
        *sink.seen.lock().unwrap(),
        vec![(1, vec!["id".to_owned(), "name".to_owned()])]
    );
}

/// A change written before schemas were recorded (version 0) is delivered with positional names,
/// not parked and not stalled.
#[tokio::test]
async fn unknown_version_uses_positional_names() {
    let log = Arc::new(MemoryLog::new(1));
    let lease = WriterLease {
        writer: "test".into(),
        epoch: 1,
    };
    log.append(
        &lease,
        0,
        vec![
            wide_change(0, 0, 3),
            wide_change(1, 7, 2),
            wide_change(2, 0, 3),
        ],
    )
    .await
    .unwrap();

    let sink = Arc::new(SchemaSink::default());
    let parking = Arc::new(MemoryParking::new());
    let cfg = WorkerConfig {
        assignment: on_partition_0(),
        ..config()
    };
    let worker = Worker::new(
        log.clone(),
        parking.clone(),
        Arc::new(MemorySchemaRegistry::new()),
        sink.clone(),
        cfg,
    );
    let shutdown = CancellationToken::new();
    let token = shutdown.clone();
    let handle = tokio::spawn(async move { worker.run(token).await });
    wait_until("committed", Duration::from_secs(2), async || {
        all_committed_to_end(&log, &[0]).await
    })
    .await;
    stop(shutdown, handle).await.unwrap();

    let names = |n: usize| (1..=n).map(|i| i.to_string()).collect::<Vec<_>>();
    assert_eq!(
        *sink.seen.lock().unwrap(),
        vec![(0, names(3)), (7, names(2)), (0, names(3))]
    );
    let parked = parking
        .list(
            "p",
            ParkedFilter {
                status: None,
                partition: None,
                after: None,
                limit: 100,
            },
        )
        .await
        .unwrap();
    assert!(parked.is_empty(), "{parked:?}");
}
