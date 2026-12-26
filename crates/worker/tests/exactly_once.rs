//! exactly_once delivery through a transactional sink: open, reconcile against the sink's
//! committed offset, the log path, and parked redelivery (the retry path and settling pending
//! redeliveries), against `MemoryLog`, `MemoryParking` and `MemoryTxnSink`.
//! Every test uses one partition; keys are plain integers and the lsn of a change equals its
//! offset.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use bytes::Bytes;
use tokio_util::sync::CancellationToken;
use walle_core::log::{
    ConsumerGroup, ConsumerLease, Floor, LogEntry, LogError, LogId, LogStore, Offset, OffsetRange,
    OldestRetained, WriterLease,
};
use walle_core::parking::{
    Blocking, ErrorInfo, ErrorKind, NewParked, OwnerFence, ParkError, Parked, ParkedFilter,
    ParkedId, ParkedStats, ParkedStatus, ParkedUsage, ParkingStore, PendingRedelivery, Tombstone,
};
use walle_core::retention::{FloorRaise, LimitKind, LogRetention as _};
use walle_core::schema::{Column, NewSchema, SchemaRegistry as _};
use walle_core::sink::{
    DeliveryGuarantee, SinkCommit, SinkError, SinkSession, TransactionalSink, TxnOutcome,
};
use walle_core::{
    Change, EnrichError, EnrichErrorKind, Enricher, Position, RouteField, RouteKind, Row, SourceId,
    Txn, Value,
};
use walle_telemetry::WorkerMetrics;
use walle_telemetry::testing::{MetricsCapture, Snapshot};
use walle_testkit::{
    MemoryEnricher, MemoryLog, MemoryParking, MemorySchemaRegistry, MemoryTxnSink, TxnScript,
    change,
};
use walle_transform::{
    ColumnRule, EnrichConfig, ExplodeSpec, OnTransformError, Transform, TransformConfig,
};
use walle_worker::{
    Assignment, Exhausted, FailurePolicy, RetryPolicy, Worker, WorkerConfig, WorkerError,
};

const PIPELINE: &str = "p";

fn lsn_of(c: &Change) -> u64 {
    c.position.as_postgres().expect("postgres position").0
}

fn group_key(key: i64) -> Bytes {
    change("s", 0, key).group_key()
}

/// A commit at `next`/`seq` by this test's worker (lease epoch `EPOCH`).
fn commit(next: u64, seq: u64) -> SinkCommit {
    SinkCommit {
        next: Offset(next),
        seq,
        epoch: EPOCH,
        log: None,
    }
}

/// The lease epoch of `lease()`.
const EPOCH: u64 = 1;

/// `commit(next, seq)` stamped with `log`, as the worker stamps every commit it writes.
fn commit_in(log: LogId, next: u64, seq: u64) -> SinkCommit {
    SinkCommit {
        log: Some(log),
        ..commit(next, seq)
    }
}

/// The identity of `log`.
async fn identity_of(log: &dyn LogStore) -> LogId {
    log.identity(&group()).await.unwrap().id
}

/// Appends changes of `source` with `keys` (in order) to partition 0, with lsn == offset.
async fn fill_from(log: &dyn LogStore, source: &str, keys: &[i64]) {
    let lease = WriterLease {
        writer: "test".into(),
        epoch: 1,
    };
    let start = log.end(0).await.unwrap().0;
    let batch = keys
        .iter()
        .enumerate()
        .map(|(i, k)| change(source, start + i as u64, *k))
        .collect();
    log.append(&lease, 0, batch).await.unwrap();
}

async fn fill(log: &dyn LogStore, keys: &[i64]) {
    fill_from(log, "s", keys).await;
}

fn group() -> ConsumerGroup {
    ConsumerGroup("g".into())
}

fn lease() -> ConsumerLease {
    ConsumerLease {
        member: "w1".into(),
        epoch: EPOCH,
    }
}

fn config() -> WorkerConfig {
    WorkerConfig {
        delivery: DeliveryGuarantee::ExactlyOnce,
        sink_kind: "memory_txn".into(),
        failure: FailurePolicy {
            retry: RetryPolicy {
                initial: Duration::from_millis(10),
                max: Duration::from_millis(50),
                max_attempts: None,
                jitter: 0.0,
            },
            ..FailurePolicy::default()
        },
        ..WorkerConfig::new(PIPELINE, group(), lease(), vec![0])
    }
}

fn with_exhausted(exhausted: Exhausted) -> WorkerConfig {
    let mut cfg = config();
    cfg.failure.exhausted = exhausted;
    cfg
}

/// What one `write` was handed.
#[derive(Debug, Clone)]
struct Write {
    lsns: Vec<u64>,
    commit: SinkCommit,
    /// walle's committed offset when the write started.
    walle: Option<Offset>,
}

/// Wraps a `MemoryTxnSink`, recording every `open` call (failed ones included) and every
/// `write` as it starts.
struct Probe {
    inner: Arc<MemoryTxnSink>,
    log: Arc<dyn LogStore>,
    open_calls: AtomicUsize,
    writes: Arc<Mutex<Vec<Write>>>,
}

impl Probe {
    fn new(inner: Arc<MemoryTxnSink>, log: Arc<dyn LogStore>) -> Arc<Self> {
        Arc::new(Self {
            inner,
            log,
            open_calls: AtomicUsize::new(0),
            writes: Arc::default(),
        })
    }

    fn writes(&self) -> Vec<Write> {
        self.writes.lock().unwrap().clone()
    }
}

#[async_trait]
impl TransactionalSink for Probe {
    fn kind(&self) -> &'static str {
        self.inner.kind()
    }

    async fn open(
        &self,
        partition: u32,
    ) -> Result<(Box<dyn SinkSession>, Option<SinkCommit>), SinkError> {
        self.open_calls.fetch_add(1, Ordering::SeqCst);
        let (inner, committed) = self.inner.open(partition).await?;
        let session = ProbeSession {
            inner,
            log: Arc::clone(&self.log),
            writes: Arc::clone(&self.writes),
        };
        Ok((Box::new(session), committed))
    }
}

struct ProbeSession {
    inner: Box<dyn SinkSession>,
    log: Arc<dyn LogStore>,
    writes: Arc<Mutex<Vec<Write>>>,
}

#[async_trait]
impl SinkSession for ProbeSession {
    async fn write(&mut self, batch: &[Change], commit: SinkCommit) -> TxnOutcome {
        let walle = self.log.committed(&group(), 0).await.unwrap();
        self.writes.lock().unwrap().push(Write {
            lsns: batch.iter().map(lsn_of).collect(),
            commit,
            walle,
        });
        self.inner.write(batch, commit).await
    }
}

type Handle = tokio::task::JoinHandle<Result<(), WorkerError>>;

fn eos_worker(
    log: Arc<dyn LogStore>,
    parking: Arc<dyn ParkingStore>,
    sink: Arc<dyn TransactionalSink>,
    config: WorkerConfig,
) -> Worker {
    Worker::exactly_once(
        log,
        parking,
        Arc::new(MemorySchemaRegistry::new()),
        sink,
        config,
    )
}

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

/// Abort the worker task, as a crash would.
async fn crash(handle: Handle) {
    handle.abort();
    assert!(handle.await.unwrap_err().is_cancelled());
}

/// The error `run` stopped with.
async fn stopped_with(handle: Handle) -> WorkerError {
    tokio::time::timeout(Duration::from_secs(3), handle)
        .await
        .expect("run stops on its own")
        .unwrap()
        .expect_err("run returns an error")
}

async fn wait_until(what: &str, timeout: Duration, mut cond: impl AsyncFnMut() -> bool) {
    let deadline = Instant::now() + timeout;
    while !cond().await {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

async fn walle(log: &dyn LogStore) -> Option<Offset> {
    log.committed(&group(), 0).await.unwrap()
}

async fn walle_commit(log: &dyn LogStore, next: u64) {
    log.commit(&group(), &lease(), 0, Offset(next))
        .await
        .unwrap();
}

fn visible_lsns(sink: &MemoryTxnSink) -> Vec<u64> {
    sink.visible(0).iter().map(lsn_of).collect()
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

/// `(key, offset, status)` of every parked entry, in offset order.
async fn parked(parking: &MemoryParking) -> Vec<(Bytes, u64, ParkedStatus)> {
    let mut entries: Vec<_> = all_parked(parking)
        .await
        .into_iter()
        .map(|e| (e.group_key, e.log_offset.0, e.status))
        .collect();
    entries.sort_by_key(|e| e.1);
    entries
}

/// Park the change at `lsn` with `key` as a dead head of its key.
async fn park_dead(parking: &MemoryParking, lsn: u64, key: i64) {
    let entry = NewParked {
        partition: 0,
        log_offset: Offset(lsn),
        group_key: group_key(key),
        change: change("s", lsn, key),
        status: ParkedStatus::Dead,
        attempts: 1,
        next_attempt_at: None,
        last_error: Some("dead before the test".into()),
        error_info: Default::default(),
    };
    parking.park(PIPELINE, vec![entry], 0, None).await.unwrap();
}

/// Waits until both sides committed `end`.
async fn wait_committed(log: &dyn LogStore, sink: &MemoryTxnSink, end: u64) {
    wait_until("both sides committed", Duration::from_secs(3), async || {
        sink.committed(0).map(|c| c.next) == Some(Offset(end))
            && walle(log).await == Some(Offset(end))
    })
    .await;
}

#[tokio::test]
async fn eos_delivers_and_commits_both_sides() {
    let log = Arc::new(MemoryLog::new(1));
    fill(log.as_ref(), &[1, 2, 3, 4, 5, 6, 7, 8, 9, 10]).await;
    let sink = Arc::new(MemoryTxnSink::new());
    let (shutdown, handle) = spawn(eos_worker(
        log.clone(),
        Arc::new(MemoryParking::new()),
        sink.clone(),
        config(),
    ));
    wait_committed(log.as_ref(), &sink, 10).await;
    stop(shutdown, handle).await;

    assert_eq!(visible_lsns(&sink), (0..10).collect::<Vec<_>>());
    let k = sink.committed(0).unwrap();
    assert_eq!(k.next, Offset(10));
    assert!(k.seq >= 1, "seq {}", k.seq);
    assert_eq!(walle(log.as_ref()).await, Some(Offset(10)));
}

#[tokio::test]
async fn eos_fresh_start_at_zero() {
    let log = Arc::new(MemoryLog::new(1));
    fill(log.as_ref(), &[1, 2, 3]).await;
    let sink = Arc::new(MemoryTxnSink::new());
    let probe = Probe::new(sink.clone(), log.clone());
    let (shutdown, handle) = spawn(eos_worker(
        log.clone(),
        Arc::new(MemoryParking::new()),
        probe.clone(),
        config(),
    ));
    wait_committed(log.as_ref(), &sink, 3).await;
    stop(shutdown, handle).await;

    let first = &probe.writes()[0];
    assert_eq!(
        first.commit,
        commit_in(identity_of(log.as_ref()).await, 3, 1)
    );
    assert_eq!(first.lsns, vec![0, 1, 2]);
}

#[tokio::test]
async fn eos_walle_commit_behind_sink_catches_up() {
    let log = Arc::new(MemoryLog::new(1));
    fill(log.as_ref(), &[1, 2, 3, 4, 5, 6, 7, 8, 9, 10]).await;
    walle_commit(log.as_ref(), 2).await;
    let sink = Arc::new(MemoryTxnSink::new());
    sink.set_committed(0, Some(commit(6, 3)));
    let probe = Probe::new(sink.clone(), log.clone());
    let (shutdown, handle) = spawn(eos_worker(
        log.clone(),
        Arc::new(MemoryParking::new()),
        probe.clone(),
        config(),
    ));
    wait_committed(log.as_ref(), &sink, 10).await;
    stop(shutdown, handle).await;

    let writes = probe.writes();
    assert_eq!(
        writes[0].walle,
        Some(Offset(6)),
        "W reached K before any write"
    );
    assert_eq!(
        writes[0].commit,
        commit_in(identity_of(log.as_ref()).await, 10, 4)
    );
    assert_eq!(visible_lsns(&sink), vec![6, 7, 8, 9]);
}

#[tokio::test]
async fn eos_walle_commit_ahead_of_sink_stops() {
    let log = Arc::new(MemoryLog::new(1));
    fill(log.as_ref(), &[1, 2, 3, 4, 5, 6, 7, 8, 9, 10]).await;
    walle_commit(log.as_ref(), 6).await;
    let sink = Arc::new(MemoryTxnSink::new());
    sink.set_committed(0, Some(commit(2, 1)));
    let (_shutdown, handle) = spawn(eos_worker(
        log.clone(),
        Arc::new(MemoryParking::new()),
        sink.clone(),
        config(),
    ));
    match stopped_with(handle).await {
        WorkerError::SinkDiverged { partition, detail } => {
            assert_eq!(partition, 0);
            assert_eq!(
                detail,
                "the sink has offset 2, walle has committed 6: walle is ahead of the sink (a \
                 reset consumer group, another cluster, or deleted offsets); resolve it before \
                 restarting"
            );
        }
        other => panic!("expected SinkDiverged, got {other:?}"),
    }
    assert!(sink.writes().is_empty());
    assert_eq!(walle(log.as_ref()).await, Some(Offset(6)));
}

/// A sink offset past the log's end was stored against another log (a fresh or restored system
/// DB): the partition refuses before delivering or committing anything.
#[tokio::test]
async fn eos_sink_ahead_of_log_end_refuses() {
    let log = Arc::new(MemoryLog::new(1));
    fill(log.as_ref(), &[1, 2, 3]).await;
    let sink = Arc::new(MemoryTxnSink::new());
    sink.set_committed(0, Some(commit(7, 4)));
    let (_shutdown, handle) = spawn(eos_worker(
        log.clone(),
        Arc::new(MemoryParking::new()),
        sink.clone(),
        config(),
    ));
    let error = stopped_with(handle).await;
    match &error {
        WorkerError::SinkAheadOfLog {
            pipeline,
            partition,
            sink,
            walle,
            end,
        } => {
            assert_eq!(
                (pipeline.as_str(), *partition, *sink, *walle, *end),
                (PIPELINE, 0, 7, 0, 3)
            );
        }
        other => panic!("expected SinkAheadOfLog, got {other:?}"),
    }
    assert_eq!(
        error.to_string(),
        "pipeline p, partition 0: the sink has committed offset 7 but walle's log ends at 3 \
         (walle has committed 0): the sink's position belongs to another log (a new or restored \
         system DB), and resuming at it would skip entries; nothing was delivered. Give the \
         pipeline a new sink position (Kafka: new `transactions.group_prefix` and \
         `transactions.transactional_id_prefix`; NATS: a new `transactions.offsets_prefix`), \
         then restart"
    );
    assert!(sink.writes().is_empty(), "nothing was delivered");
    assert_eq!(
        sink.committed(0),
        Some(commit(7, 4)),
        "the sink is untouched"
    );
    // The group joined at the log start and nothing moved it: no entry was skipped.
    assert_eq!(walle(log.as_ref()).await.unwrap_or(Offset(0)), Offset(0));
}

/// A sink offset ahead of walle's but within the log (here exactly at its end) is a crash after
/// the sink's commit: the worker catches up as before.
#[tokio::test]
async fn eos_sink_at_log_end_ahead_of_walle_catches_up() {
    let log = Arc::new(MemoryLog::new(1));
    fill(log.as_ref(), &[1, 2, 3, 4]).await;
    walle_commit(log.as_ref(), 1).await;
    let sink = Arc::new(MemoryTxnSink::new());
    sink.set_committed(0, Some(commit(4, 2)));
    let (shutdown, handle) = spawn(eos_worker(
        log.clone(),
        Arc::new(MemoryParking::new()),
        sink.clone(),
        config(),
    ));
    wait_until("walle caught up", Duration::from_secs(3), async || {
        walle(log.as_ref()).await == Some(Offset(4))
    })
    .await;
    fill(log.as_ref(), &[5, 6]).await;
    wait_committed(log.as_ref(), &sink, 6).await;
    stop(shutdown, handle).await;
    assert_eq!(visible_lsns(&sink), vec![4, 5]);
}

#[tokio::test]
async fn eos_missing_sink_offsets_falls_back_to_walle() {
    let logs = walle_testkit::logs::Capture::start();

    let log = Arc::new(MemoryLog::new(1));
    fill(log.as_ref(), &[1, 2, 3, 4, 5, 6, 7, 8, 9, 10]).await;
    walle_commit(log.as_ref(), 4).await;
    let sink = Arc::new(MemoryTxnSink::new());
    let probe = Probe::new(sink.clone(), log.clone());
    let (shutdown, handle) = spawn(eos_worker(
        log.clone(),
        Arc::new(MemoryParking::new()),
        probe.clone(),
        config(),
    ));
    wait_committed(log.as_ref(), &sink, 10).await;
    stop(shutdown, handle).await;

    assert_eq!(visible_lsns(&sink), vec![4, 5, 6, 7, 8, 9]);
    assert_eq!(
        probe.writes()[0].commit,
        commit_in(identity_of(log.as_ref()).await, 10, 1)
    );
    let text = logs.text();
    assert!(text.contains("WARN"), "{text}");
    assert!(
        text.contains(
            "sink has no committed offsets for partition 0; starting at walle's offset 4"
        ),
        "{text}"
    );
    assert_eq!(text.matches("starting at walle's offset").count(), 1);
}

/// A log whose [0, 5) another pipeline let retention trim: `[5, 10)` in two batches.
async fn trimmed_log() -> Arc<MemoryLog> {
    let log = Arc::new(MemoryLog::new(1));
    fill(log.as_ref(), &[1, 2, 3, 4, 5]).await;
    fill(log.as_ref(), &[6, 7, 8, 9, 10]).await;
    let other = ConsumerGroup("other".into());
    log.commit(&other, &lease(), 0, Offset(5)).await.unwrap();
    let trimmed = log
        .trim(log.default_physical(0).await, Duration::ZERO, 100, None)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(trimmed.start, Offset(5));
    log
}

/// D5: a group with no committed offset joins at the log start, which is *W*; with no *K* the
/// worker starts there, without the "no committed offsets" warning meant for existing groups.
#[tokio::test]
async fn eos_fresh_pipeline_joins_at_log_start() {
    let logs = walle_testkit::logs::Capture::start();

    let log = trimmed_log().await;
    let sink = Arc::new(MemoryTxnSink::new());
    let probe = Probe::new(sink.clone(), log.clone());
    let (shutdown, handle) = spawn(eos_worker(
        log.clone(),
        Arc::new(MemoryParking::new()),
        probe.clone(),
        config(),
    ));
    wait_committed(log.as_ref(), &sink, 10).await;
    stop(shutdown, handle).await;

    assert_eq!(visible_lsns(&sink), vec![5, 6, 7, 8, 9]);
    assert_eq!(probe.writes()[0].walle, Some(Offset(5)));
    assert_eq!(
        probe.writes()[0].commit,
        commit_in(identity_of(log.as_ref()).await, 10, 1)
    );
    let text = logs.text();
    assert!(!text.contains("no committed offsets"), "{text}");
}

/// A sink *K* below the joined *W* (the log start) is still a divergence.
#[tokio::test]
async fn eos_sink_behind_joined_log_start_diverges() {
    let log = trimmed_log().await;
    let sink = Arc::new(MemoryTxnSink::new());
    sink.set_committed(0, Some(commit(2, 1)));
    let (_shutdown, handle) = spawn(eos_worker(
        log.clone(),
        Arc::new(MemoryParking::new()),
        sink.clone(),
        config(),
    ));
    match stopped_with(handle).await {
        WorkerError::SinkDiverged { partition, detail } => {
            assert_eq!(partition, 0);
            assert!(
                detail.starts_with("the sink has offset 2, walle has committed 5"),
                "{detail}"
            );
        }
        other => panic!("expected SinkDiverged, got {other:?}"),
    }
    assert!(sink.writes().is_empty());
}

#[tokio::test]
async fn eos_worker_restart_mid_batch_delivers_once() {
    let log = Arc::new(MemoryLog::new(1));
    fill(log.as_ref(), &[1, 2, 3, 4, 5, 6, 7, 8, 9, 10]).await;
    let parking = Arc::new(MemoryParking::new());
    let sink = Arc::new(MemoryTxnSink::new());
    sink.script([TxnScript::Hang]);
    let probe = Probe::new(sink.clone(), log.clone());
    let (_shutdown, handle) = spawn(eos_worker(
        log.clone(),
        parking.clone(),
        probe.clone(),
        config(),
    ));
    wait_until("the write started", Duration::from_secs(2), async || {
        !probe.writes().is_empty()
    })
    .await;
    crash(handle).await;
    assert!(sink.visible(0).is_empty());

    let (shutdown, handle) = spawn(eos_worker(log.clone(), parking, sink.clone(), config()));
    wait_committed(log.as_ref(), &sink, 10).await;
    stop(shutdown, handle).await;
    assert_eq!(visible_lsns(&sink), (0..10).collect::<Vec<_>>());
    assert_eq!(sink.opens(0), 2);
}

#[tokio::test]
async fn eos_crash_after_sink_commit_before_walle_commit() {
    let log = Arc::new(MemoryLog::new(1));
    fill(log.as_ref(), &[1, 2, 3, 4, 5, 6, 7, 8, 9, 10]).await;
    let parking = Arc::new(MemoryParking::new());
    let sink = Arc::new(MemoryTxnSink::new());
    sink.script([TxnScript::CommitThenHang]);
    let (_shutdown, handle) = spawn(eos_worker(
        log.clone(),
        parking.clone(),
        sink.clone(),
        config(),
    ));
    wait_until("the sink committed", Duration::from_secs(2), async || {
        sink.committed(0).is_some()
    })
    .await;
    crash(handle).await;
    assert_eq!(
        walle(log.as_ref()).await,
        Some(Offset(0)),
        "walle committed only the start (recording its lease)"
    );

    let (shutdown, handle) = spawn(eos_worker(log.clone(), parking, sink.clone(), config()));
    wait_committed(log.as_ref(), &sink, 10).await;
    stop(shutdown, handle).await;
    assert_eq!(visible_lsns(&sink), (0..10).collect::<Vec<_>>());
    assert_eq!(walle(log.as_ref()).await, sink.committed(0).map(|c| c.next));
    assert_eq!(sink.writes().get("committed"), Some(&1), "nothing re-sent");
}

#[tokio::test]
async fn eos_fenced_session_stops_worker() {
    let log = Arc::new(MemoryLog::new(1));
    let sink = Arc::new(MemoryTxnSink::new());
    let (_shutdown, handle) = spawn(eos_worker(
        log.clone(),
        Arc::new(MemoryParking::new()),
        sink.clone(),
        config(),
    ));
    wait_until("the worker opened", Duration::from_secs(2), async || {
        sink.opens(0) == 1
    })
    .await;
    let (_newer, _) = sink.open(0).await.unwrap();
    fill(log.as_ref(), &[1, 2, 3]).await;

    match stopped_with(handle).await {
        WorkerError::SinkFenced { partition, message } => {
            assert_eq!(partition, 0);
            assert_eq!(message, "fenced by a newer session");
        }
        other => panic!("expected SinkFenced, got {other:?}"),
    }
    assert!(sink.visible(0).is_empty());
    // Only the start's commit, which records the worker's lease.
    assert_eq!(walle(log.as_ref()).await, Some(Offset(0)));
}

async fn unknown_commit_resolves(script: TxnScript) {
    let log = Arc::new(MemoryLog::new(1));
    fill(log.as_ref(), &[1, 2, 3, 4, 5, 6, 7, 8, 9, 10]).await;
    let sink = Arc::new(MemoryTxnSink::new());
    sink.script([script]);
    let (shutdown, handle) = spawn(eos_worker(
        log.clone(),
        Arc::new(MemoryParking::new()),
        sink.clone(),
        config(),
    ));
    wait_committed(log.as_ref(), &sink, 10).await;
    stop(shutdown, handle).await;
    assert_eq!(visible_lsns(&sink), (0..10).collect::<Vec<_>>());
    assert_eq!(sink.opens(0), 2);
    assert_eq!(
        sink.committed(0),
        Some(commit_in(identity_of(log.as_ref()).await, 10, 1))
    );
}

#[tokio::test(start_paused = true)]
async fn eos_unknown_commit_resolved_committed() {
    unknown_commit_resolves(TxnScript::UnknownCommitted).await;
}

#[tokio::test(start_paused = true)]
async fn eos_unknown_commit_resolved_aborted() {
    unknown_commit_resolves(TxnScript::UnknownAborted).await;
}

#[tokio::test(start_paused = true)]
async fn eos_unknown_commit_with_unexpected_sequence_stops() {
    let log = Arc::new(MemoryLog::new(1));
    fill(log.as_ref(), &[1, 2, 3, 4, 5, 6, 7, 8, 9, 10]).await;
    let sink = Arc::new(MemoryTxnSink::new());
    sink.script([TxnScript::UnknownSetting(Some(commit(3, 9)))]);
    let (_shutdown, handle) = spawn(eos_worker(
        log.clone(),
        Arc::new(MemoryParking::new()),
        sink.clone(),
        config(),
    ));
    match stopped_with(handle).await {
        WorkerError::SinkDiverged { partition, detail } => {
            assert_eq!(partition, 0);
            assert_eq!(
                detail,
                "after an unknown commit outcome the sink reports offset 3 seq 9; expected \
                 offset 0 seq 0 or offset 10 seq 1"
            );
        }
        other => panic!("expected SinkDiverged, got {other:?}"),
    }
    assert!(sink.visible(0).is_empty());
    // Only the start's commit, which records the worker's lease.
    assert_eq!(walle(log.as_ref()).await, Some(Offset(0)));
}

#[tokio::test(start_paused = true)]
async fn eos_retryable_sink_error_blocks_partition_without_parking() {
    let log = Arc::new(MemoryLog::new(1));
    fill(log.as_ref(), &[1, 2, 1, 3, 1]).await;
    let parking = Arc::new(MemoryParking::new());
    let sink = Arc::new(MemoryTxnSink::new());
    sink.script([
        TxnScript::Retry("down".into()),
        TxnScript::Retry("down".into()),
        TxnScript::Commit,
    ]);
    let mut cfg = config();
    cfg.failure.retry.max_attempts = Some(1);
    let probe = Probe::new(sink.clone(), log.clone());
    let (shutdown, handle) = spawn(eos_worker(log.clone(), parking.clone(), probe.clone(), cfg));
    wait_committed(log.as_ref(), &sink, 5).await;
    stop(shutdown, handle).await;

    assert_eq!(visible_lsns(&sink), vec![0, 1, 2, 3, 4]);
    assert!(all_parked(&parking).await.is_empty());
    assert_eq!(sink.writes().get("retry"), Some(&2));
    // The same batch and commit each time.
    let writes = probe.writes();
    assert_eq!(writes.len(), 3);
    for w in &writes {
        assert_eq!(w.lsns, vec![0, 1, 2, 3, 4]);
        assert_eq!(w.commit, commit_in(identity_of(log.as_ref()).await, 5, 1));
    }
}

#[tokio::test]
async fn eos_rejected_change_is_dead_parked_rest_committed() {
    let log = Arc::new(MemoryLog::new(1));
    fill(log.as_ref(), &[1, 2, 1, 3, 1]).await;
    let parking = Arc::new(MemoryParking::new());
    let sink = Arc::new(MemoryTxnSink::new());
    sink.reject_if(|c| lsn_of(c) == 3);
    let (shutdown, handle) = spawn(eos_worker(
        log.clone(),
        parking.clone(),
        sink.clone(),
        with_exhausted(Exhausted::Block),
    ));
    wait_committed(log.as_ref(), &sink, 5).await;
    stop(shutdown, handle).await;

    assert_eq!(
        parked(&parking).await,
        vec![(group_key(3), 3, ParkedStatus::Dead)]
    );
    let entry = &all_parked(&parking).await[0];
    assert_eq!(entry.attempts, 1);
    assert_eq!(entry.last_error.as_deref(), Some("rejected by the sink"));
    assert_eq!(entry.error_info.kind, ErrorKind::Fatal);
    assert_eq!(visible_lsns(&sink), vec![0, 1, 2, 4]);
    assert_eq!(sink.committed(0).unwrap().next, Offset(5));
}

#[tokio::test]
async fn eos_rejected_change_blocks_its_key_under_block() {
    let log = Arc::new(MemoryLog::new(1));
    fill(log.as_ref(), &[1, 1, 1]).await;
    let parking = Arc::new(MemoryParking::new());
    let sink = Arc::new(MemoryTxnSink::new());
    sink.reject_if(|c| lsn_of(c) == 1);
    let (shutdown, handle) = spawn(eos_worker(
        log.clone(),
        parking.clone(),
        sink.clone(),
        with_exhausted(Exhausted::Block),
    ));
    wait_committed(log.as_ref(), &sink, 3).await;
    stop(shutdown, handle).await;

    assert_eq!(
        parked(&parking).await,
        vec![
            (group_key(1), 1, ParkedStatus::Dead),
            (group_key(1), 2, ParkedStatus::Retrying),
        ]
    );
    assert_eq!(visible_lsns(&sink), vec![0]);
}

#[tokio::test]
async fn eos_rejected_change_under_skip_lets_later_changes_flow() {
    let log = Arc::new(MemoryLog::new(1));
    fill(log.as_ref(), &[1, 1, 1]).await;
    let parking = Arc::new(MemoryParking::new());
    let sink = Arc::new(MemoryTxnSink::new());
    sink.reject_if(|c| lsn_of(c) == 1);
    let (shutdown, handle) = spawn(eos_worker(
        log.clone(),
        parking.clone(),
        sink.clone(),
        with_exhausted(Exhausted::Skip),
    ));
    wait_committed(log.as_ref(), &sink, 3).await;
    stop(shutdown, handle).await;

    assert_eq!(
        parked(&parking).await,
        vec![(group_key(1), 1, ParkedStatus::Dead)]
    );
    assert_eq!(visible_lsns(&sink), vec![0, 2]);
}

#[tokio::test]
async fn eos_crash_after_park_before_commit_no_duplicates() {
    let log = Arc::new(MemoryLog::new(1));
    // Offset 0 is key 1's head, already dead-parked and committed past on both sides.
    fill(log.as_ref(), &[1, 1, 2, 1, 2, 2]).await;
    let parking = Arc::new(MemoryParking::new());
    park_dead(&parking, 0, 1).await;
    walle_commit(log.as_ref(), 1).await;
    let sink = Arc::new(MemoryTxnSink::new());
    sink.set_committed(0, Some(commit(1, 1)));
    sink.script([TxnScript::Hang]);
    let probe = Probe::new(sink.clone(), log.clone());
    let (_shutdown, handle) = spawn(eos_worker(
        log.clone(),
        parking.clone(),
        probe.clone(),
        config(),
    ));
    wait_until("the write started", Duration::from_secs(2), async || {
        !probe.writes().is_empty()
    })
    .await;
    crash(handle).await;
    // Parked before the write.
    assert_eq!(all_parked(&parking).await.len(), 3);

    let (shutdown, handle) = spawn(eos_worker(
        log.clone(),
        parking.clone(),
        sink.clone(),
        config(),
    ));
    wait_committed(log.as_ref(), &sink, 6).await;
    stop(shutdown, handle).await;

    let k1 = group_key(1);
    assert_eq!(
        parked(&parking).await,
        vec![
            (k1.clone(), 0, ParkedStatus::Dead),
            (k1.clone(), 1, ParkedStatus::Retrying),
            (k1, 3, ParkedStatus::Retrying),
        ]
    );
    assert_eq!(visible_lsns(&sink), vec![2, 4, 5]);
    assert_eq!(sink.committed(0).unwrap().next, Offset(6));
}

#[tokio::test]
async fn eos_offset_only_transaction_for_filtered_batch() {
    let log = Arc::new(MemoryLog::new(1));
    fill_from(log.as_ref(), "b", &[1, 2, 3, 4]).await;
    let sink = Arc::new(MemoryTxnSink::new());
    let probe = Probe::new(sink.clone(), log.clone());
    let cfg = WorkerConfig {
        source: Some(SourceId::from("a")),
        ..config()
    };
    let (shutdown, handle) = spawn(eos_worker(
        log.clone(),
        Arc::new(MemoryParking::new()),
        probe.clone(),
        cfg,
    ));
    wait_committed(log.as_ref(), &sink, 4).await;
    stop(shutdown, handle).await;

    assert!(sink.visible(0).is_empty());
    assert_eq!(sink.committed(0).unwrap().next, Offset(4));
    assert_eq!(walle(log.as_ref()).await, Some(Offset(4)));
    assert!(probe.writes()[0].lsns.is_empty());
}

#[tokio::test]
async fn eos_all_blocked_batch_is_offset_only() {
    let log = Arc::new(MemoryLog::new(1));
    // Offsets 0 and 1 are the dead heads of keys 1 and 2, committed past on both sides.
    fill(log.as_ref(), &[1, 2, 1, 2, 1, 2]).await;
    let parking = Arc::new(MemoryParking::new());
    park_dead(&parking, 0, 1).await;
    park_dead(&parking, 1, 2).await;
    walle_commit(log.as_ref(), 2).await;
    let sink = Arc::new(MemoryTxnSink::new());
    sink.set_committed(0, Some(commit(2, 1)));
    let probe = Probe::new(sink.clone(), log.clone());
    let (shutdown, handle) = spawn(eos_worker(
        log.clone(),
        parking.clone(),
        probe.clone(),
        config(),
    ));
    wait_committed(log.as_ref(), &sink, 6).await;
    stop(shutdown, handle).await;

    let offsets: Vec<u64> = parked(&parking).await.iter().map(|e| e.1).collect();
    assert_eq!(offsets, vec![0, 1, 2, 3, 4, 5]);
    assert!(sink.visible(0).is_empty());
    assert_eq!(
        sink.committed(0),
        Some(commit_in(identity_of(log.as_ref()).await, 6, 2))
    );
    assert!(probe.writes()[0].lsns.is_empty());
}

/// A `MemoryLog` whose first `commit_failures` commits fail with a backend error.
struct FlakyLog {
    inner: MemoryLog,
    commit_failures: Mutex<usize>,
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
        {
            let mut left = self.commit_failures.lock().unwrap();
            if *left > 0 {
                *left -= 1;
                return Err(LogError::Backend("transient".into()));
            }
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

#[tokio::test(start_paused = true)]
async fn eos_walle_commit_failure_is_caught_up() {
    let log = Arc::new(FlakyLog {
        inner: MemoryLog::new(1),
        commit_failures: Mutex::new(1),
    });
    fill(log.as_ref(), &[1, 2, 3, 4, 5, 6, 7, 8, 9, 10]).await;
    let sink = Arc::new(MemoryTxnSink::new());
    let (shutdown, handle) = spawn(eos_worker(
        log.clone(),
        Arc::new(MemoryParking::new()),
        sink.clone(),
        config(),
    ));
    wait_committed(log.as_ref(), &sink, 10).await;
    stop(shutdown, handle).await;

    assert_eq!(visible_lsns(&sink), (0..10).collect::<Vec<_>>());
    assert_eq!(sink.writes().get("committed"), Some(&1));
    assert_eq!(walle(log.as_ref()).await, Some(Offset(10)));
}

#[tokio::test(start_paused = true)]
async fn eos_open_retryable_error_retries_then_starts() {
    let log = Arc::new(MemoryLog::new(1));
    fill(log.as_ref(), &[1, 2, 3]).await;
    let sink = Arc::new(MemoryTxnSink::new());
    sink.fail_opens(2, SinkError::retryable("broker down"));
    let probe = Probe::new(sink.clone(), log.clone());
    let (shutdown, handle) = spawn(eos_worker(
        log.clone(),
        Arc::new(MemoryParking::new()),
        probe.clone(),
        config(),
    ));
    wait_committed(log.as_ref(), &sink, 3).await;
    stop(shutdown, handle).await;

    assert_eq!(visible_lsns(&sink), vec![0, 1, 2]);
    // Three open calls; `MemoryTxnSink::opens` counts only the one that succeeded.
    assert_eq!(probe.open_calls.load(Ordering::SeqCst), 3);
    assert_eq!(sink.opens(0), 1);
}

#[tokio::test]
async fn eos_open_fatal_error_stops() {
    let log = Arc::new(MemoryLog::new(1));
    let sink = Arc::new(MemoryTxnSink::new());
    sink.fail_opens(1, SinkError::fatal("bad credentials"));
    let (_shutdown, handle) = spawn(eos_worker(
        log.clone(),
        Arc::new(MemoryParking::new()),
        sink.clone(),
        config(),
    ));
    match stopped_with(handle).await {
        WorkerError::SinkOpen { partition, message } => {
            assert_eq!(partition, 0);
            assert_eq!(message, "bad credentials");
        }
        other => panic!("expected SinkOpen, got {other:?}"),
    }
}

/// A plain sink that must never be called.
struct NeverSink;

#[async_trait]
impl walle_core::sink::Sink for NeverSink {
    fn kind(&self) -> &'static str {
        "never"
    }
    async fn deliver(&self, _batch: &[Change]) -> walle_core::sink::BatchOutcome {
        panic!("a misconfigured worker must not deliver");
    }
}

#[tokio::test]
async fn eos_misconfigured_worker_is_rejected() {
    let log = Arc::new(MemoryLog::new(1));
    fill(log.as_ref(), &[1]).await;

    let plain = Worker::new(
        log.clone(),
        Arc::new(MemoryParking::new()),
        Arc::new(MemorySchemaRegistry::new()),
        Arc::new(NeverSink),
        config(),
    );
    match plain.run(CancellationToken::new()).await {
        Err(WorkerError::Misconfigured(message)) => {
            assert!(message.contains("pipeline p"), "{message}");
            assert!(message.contains("exactly_once"), "{message}");
        }
        other => panic!("expected Misconfigured, got {other:?}"),
    }

    let sink = Arc::new(MemoryTxnSink::new());
    let transactional = eos_worker(
        log.clone(),
        Arc::new(MemoryParking::new()),
        sink.clone(),
        WorkerConfig {
            delivery: DeliveryGuarantee::AtLeastOnce,
            ..config()
        },
    );
    match transactional.run(CancellationToken::new()).await {
        Err(WorkerError::Misconfigured(message)) => {
            assert!(message.contains("pipeline p"), "{message}");
            assert!(message.contains("at_least_once"), "{message}");
        }
        other => panic!("expected Misconfigured, got {other:?}"),
    }
    assert_eq!(sink.opens(0), 0);
    assert_eq!(walle(log.as_ref()).await, None);
}

#[tokio::test(start_paused = true)]
async fn eos_transactions_are_counted() {
    let log = Arc::new(MemoryLog::new(1));
    fill(log.as_ref(), &[1, 2, 3]).await;
    let sink = Arc::new(MemoryTxnSink::new());
    sink.script([TxnScript::Retry("down".into()), TxnScript::Commit]);
    let capture = MetricsCapture::new();
    let worker = eos_worker(
        log.clone(),
        Arc::new(MemoryParking::new()),
        sink.clone(),
        config(),
    )
    .with_metrics(WorkerMetrics::new(&capture.meter()));
    let (shutdown, handle) = spawn(worker);
    wait_committed(log.as_ref(), &sink, 3).await;
    stop(shutdown, handle).await;

    let snapshot = capture.collect().await;
    let attrs = |outcome| {
        [
            ("pipeline", PIPELINE),
            ("sink", "memory_txn"),
            ("path", "log"),
            ("outcome", outcome),
        ]
    };
    assert_eq!(
        snapshot.counter("walle.transactions", &attrs("retry")),
        Some(1.0)
    );
    assert!(
        snapshot
            .counter("walle.transactions", &attrs("committed"))
            .is_some_and(|n| n >= 1.0)
    );
    let deliveries = |outcome| {
        [
            ("pipeline", PIPELINE),
            ("sink", "memory_txn"),
            ("outcome", outcome),
        ]
    };
    assert_eq!(
        snapshot.counter("walle.deliveries", &deliveries("ok")),
        Some(3.0)
    );
    assert_eq!(
        snapshot.counter("walle.deliveries", &deliveries("retryable")),
        Some(3.0)
    );
    assert_eq!(
        snapshot.histogram_count(
            "walle.delivery.duration",
            &[("pipeline", PIPELINE), ("sink", "memory_txn")]
        ),
        Some(2)
    );
}

/// A write whose outcome was unknown but turned out committed delivered its changes: they count
/// as `ok`, never as failed.
#[tokio::test(start_paused = true)]
async fn eos_unknown_resolved_committed_counts_deliveries_ok() {
    let log = Arc::new(MemoryLog::new(1));
    fill(log.as_ref(), &[1, 2, 3, 4, 5, 6, 7, 8, 9, 10]).await;
    let sink = Arc::new(MemoryTxnSink::new());
    sink.script([TxnScript::UnknownCommitted]);
    let capture = MetricsCapture::new();
    let worker = eos_worker(
        log.clone(),
        Arc::new(MemoryParking::new()),
        sink.clone(),
        config(),
    )
    .with_metrics(WorkerMetrics::new(&capture.meter()));
    let (shutdown, handle) = spawn(worker);
    wait_committed(log.as_ref(), &sink, 10).await;
    stop(shutdown, handle).await;

    let snapshot = capture.collect().await;
    let deliveries = |outcome| {
        [
            ("pipeline", PIPELINE),
            ("sink", "memory_txn"),
            ("outcome", outcome),
        ]
    };
    assert_eq!(
        snapshot.counter("walle.deliveries", &deliveries("ok")),
        Some(10.0)
    );
    assert_eq!(
        snapshot.counter("walle.deliveries", &deliveries("retryable")),
        None
    );
    assert_eq!(
        snapshot.counter(
            "walle.transactions",
            &[
                ("pipeline", PIPELINE),
                ("sink", "memory_txn"),
                ("path", "log"),
                ("outcome", "unknown"),
            ]
        ),
        Some(1.0)
    );
}

// ---- Parked redelivery under exactly_once ----

/// A pending-redelivery call (or a `failed` update) a worker made on the parking store.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Call {
    Begin(u64, Vec<ParkedId>),
    Finish(u64),
    Abandon(u64),
    Failed(ParkedId),
}

/// Wraps a `MemoryParking`, recording the redelivery calls and `failed` updates, and failing the
/// next calls named in `fail` (once each) with a backend error, before they reach the store.
struct ParkingProbe {
    inner: Arc<MemoryParking>,
    calls: Mutex<Vec<Call>>,
    fail: Mutex<Vec<&'static str>>,
}

impl ParkingProbe {
    fn new(inner: Arc<MemoryParking>) -> Arc<Self> {
        Arc::new(Self {
            inner,
            calls: Mutex::default(),
            fail: Mutex::default(),
        })
    }

    fn calls(&self) -> Vec<Call> {
        self.calls.lock().unwrap().clone()
    }

    /// Fail the next call to `op` ("finish" or "abandon").
    fn fail_next(&self, op: &'static str) {
        self.fail.lock().unwrap().push(op);
    }

    /// Record `call`; a backend error if `op` was due to fail.
    fn call(&self, op: &'static str, call: Call) -> Result<(), ParkError> {
        self.calls.lock().unwrap().push(call);
        let mut fail = self.fail.lock().unwrap();
        if let Some(i) = fail.iter().position(|f| *f == op) {
            fail.remove(i);
            return Err(ParkError::Backend(format!("{op} failed").into()));
        }
        Ok(())
    }
}

#[async_trait]
impl ParkingStore for ParkingProbe {
    async fn park(
        &self,
        pipeline: &str,
        entries: Vec<NewParked>,
        now: i64,
        fence: Option<&OwnerFence>,
    ) -> Result<(), ParkError> {
        self.inner.park(pipeline, entries, now, fence).await
    }
    async fn any_parked(&self, pipeline: &str, partition: u32) -> Result<bool, ParkError> {
        self.inner.any_parked(pipeline, partition).await
    }
    async fn blocked_keys(
        &self,
        pipeline: &str,
        partition: u32,
        keys: &[Bytes],
        blocking: Blocking,
    ) -> Result<Vec<Bytes>, ParkError> {
        self.inner
            .blocked_keys(pipeline, partition, keys, blocking)
            .await
    }
    async fn due(
        &self,
        pipeline: &str,
        partition: u32,
        now: i64,
        blocking: Blocking,
        max_keys: usize,
        run_len: usize,
        max_total: usize,
    ) -> Result<Vec<Vec<Parked>>, ParkError> {
        self.inner
            .due(
                pipeline, partition, now, blocking, max_keys, run_len, max_total,
            )
            .await
    }
    async fn delivered(&self, id: ParkedId, fence: Option<&OwnerFence>) -> Result<(), ParkError> {
        self.inner.delivered(id, fence).await
    }
    async fn failed(
        &self,
        id: ParkedId,
        status: ParkedStatus,
        attempts: u32,
        next_attempt_at: Option<i64>,
        error: String,
        info: ErrorInfo,
        now: i64,
        fence: Option<&OwnerFence>,
    ) -> Result<(), ParkError> {
        self.call("failed", Call::Failed(id))?;
        self.inner
            .failed(
                id,
                status,
                attempts,
                next_attempt_at,
                error,
                info,
                now,
                fence,
            )
            .await
    }
    async fn usage(&self, pipeline: &str) -> Result<ParkedUsage, ParkError> {
        self.inner.usage(pipeline).await
    }
    async fn stats(&self, pipeline: &str) -> Result<ParkedStats, ParkError> {
        self.inner.stats(pipeline).await
    }
    async fn purge_oldest(
        &self,
        pipeline: &str,
        max_messages: u64,
        max_bytes: u64,
        reason: &str,
        now: i64,
    ) -> Result<u64, ParkError> {
        self.inner
            .purge_oldest(pipeline, max_messages, max_bytes, reason, now)
            .await
    }
    async fn expire_dead(&self, pipeline: &str, before: i64, now: i64) -> Result<u64, ParkError> {
        self.inner.expire_dead(pipeline, before, now).await
    }
    async fn list(&self, pipeline: &str, filter: ParkedFilter) -> Result<Vec<Parked>, ParkError> {
        self.inner.list(pipeline, filter).await
    }
    async fn get(&self, pipeline: &str, id: ParkedId) -> Result<Option<Parked>, ParkError> {
        self.inner.get(pipeline, id).await
    }
    async fn retry_now(
        &self,
        pipeline: &str,
        ids: Option<&[ParkedId]>,
        now: i64,
    ) -> Result<u64, ParkError> {
        self.inner.retry_now(pipeline, ids, now).await
    }
    async fn remove(
        &self,
        pipeline: &str,
        ids: &[ParkedId],
        reason: &str,
        now: i64,
        fence: Option<&OwnerFence>,
    ) -> Result<u64, ParkError> {
        self.inner.remove(pipeline, ids, reason, now, fence).await
    }
    async fn remove_where(
        &self,
        pipeline: &str,
        status: Option<ParkedStatus>,
        reason: &str,
        now: i64,
    ) -> Result<u64, ParkError> {
        self.inner.remove_where(pipeline, status, reason, now).await
    }
    async fn tombstone(
        &self,
        entries: Vec<Tombstone>,
        fence: Option<&OwnerFence>,
    ) -> Result<(), ParkError> {
        self.inner.tombstone(entries, fence).await
    }
    async fn tombstones(&self, pipeline: &str, limit: usize) -> Result<Vec<Tombstone>, ParkError> {
        self.inner.tombstones(pipeline, limit).await
    }
    async fn begin_redelivery(
        &self,
        pipeline: &str,
        partition: u32,
        seq: u64,
        epoch: u64,
        ids: &[ParkedId],
        fence: Option<&OwnerFence>,
    ) -> Result<(), ParkError> {
        self.call("begin", Call::Begin(seq, ids.to_vec()))?;
        self.inner
            .begin_redelivery(pipeline, partition, seq, epoch, ids, fence)
            .await
    }
    async fn pending_redelivery(
        &self,
        pipeline: &str,
        partition: u32,
    ) -> Result<Option<PendingRedelivery>, ParkError> {
        self.inner.pending_redelivery(pipeline, partition).await
    }
    async fn finish_redelivery(
        &self,
        pipeline: &str,
        partition: u32,
        seq: u64,
        epoch: u64,
        fence: Option<&OwnerFence>,
    ) -> Result<u64, ParkError> {
        self.call("finish", Call::Finish(seq))?;
        self.inner
            .finish_redelivery(pipeline, partition, seq, epoch, fence)
            .await
    }
    async fn abandon_redelivery(
        &self,
        pipeline: &str,
        partition: u32,
        seq: u64,
        epoch: u64,
        fence: Option<&OwnerFence>,
    ) -> Result<(), ParkError> {
        self.call("abandon", Call::Abandon(seq))?;
        self.inner
            .abandon_redelivery(pipeline, partition, seq, epoch, fence)
            .await
    }
}

/// Park the change at `lsn` with `key` as `Retrying`, due now, with `attempts` already charged
/// (as an at_least_once run would have left it). Returns its id.
async fn park_due(parking: &MemoryParking, lsn: u64, key: i64, attempts: u32) -> ParkedId {
    let entry = NewParked {
        partition: 0,
        log_offset: Offset(lsn),
        group_key: group_key(key),
        change: change("s", lsn, key),
        status: ParkedStatus::Retrying,
        attempts,
        next_attempt_at: None,
        last_error: Some("failed before the test".into()),
        error_info: Default::default(),
    };
    parking.park(PIPELINE, vec![entry], 0, None).await.unwrap();
    id_at(parking, lsn).await
}

/// The id of the parked entry at `lsn`.
async fn id_at(parking: &MemoryParking, lsn: u64) -> ParkedId {
    all_parked(parking)
        .await
        .into_iter()
        .find(|e| e.log_offset == Offset(lsn))
        .map(|e| e.id)
        .expect("an entry at that lsn")
}

async fn pending(parking: &MemoryParking) -> Option<PendingRedelivery> {
    parking.pending_redelivery(PIPELINE, 0).await.unwrap()
}

/// Waits until nothing is parked and no redelivery is pending.
async fn wait_drained(parking: &MemoryParking) {
    wait_until(
        "the parked store drained",
        Duration::from_secs(3),
        async || all_parked(parking).await.is_empty() && pending(parking).await.is_none(),
    )
    .await;
}

/// The log holds lsn 0 (key 1), committed past on both sides (`K = W = 1`, `S = 0`); lsn 0 is
/// parked, due. Its redelivery transaction does `script` (which hangs) and the worker crashes
/// there; a restarted worker settles it.
async fn redelivery_across_crash(
    script: TxnScript,
) -> (
    Arc<MemoryLog>,
    Arc<MemoryParking>,
    Arc<MemoryTxnSink>,
    Arc<ParkingProbe>,
    ParkedId,
) {
    let log = Arc::new(MemoryLog::new(1));
    fill(log.as_ref(), &[1]).await;
    walle_commit(log.as_ref(), 1).await;
    let parking = Arc::new(MemoryParking::new());
    let id = park_due(&parking, 0, 1, 0).await;
    let probe = ParkingProbe::new(parking.clone());
    let sink = Arc::new(MemoryTxnSink::new());
    sink.set_committed(0, Some(commit(1, 0)));
    sink.script([script]);
    let txn = Probe::new(sink.clone(), log.clone());
    let (_shutdown, handle) = spawn(eos_worker(
        log.clone(),
        probe.clone(),
        txn.clone(),
        config(),
    ));
    wait_until(
        "the redelivery started",
        Duration::from_secs(2),
        async || !txn.writes().is_empty(),
    )
    .await;
    crash(handle).await;
    assert_eq!(txn.writes()[0].lsns, vec![0]);
    assert_eq!(
        txn.writes()[0].commit,
        commit_in(identity_of(log.as_ref()).await, 1, 1),
        "K unchanged, S moves"
    );
    assert_eq!(pending(&parking).await.map(|p| p.seq), Some(1));

    let (shutdown, handle) = spawn(eos_worker(
        log.clone(),
        probe.clone(),
        sink.clone(),
        config(),
    ));
    wait_drained(&parking).await;
    stop(shutdown, handle).await;
    assert_eq!(walle(log.as_ref()).await, Some(Offset(1)));
    (log, parking, sink, probe, id)
}

#[tokio::test]
async fn eos_parked_redelivery_exactly_once_across_crash_committed() {
    let (_log, parking, sink, probe, id) = redelivery_across_crash(TxnScript::CommitThenHang).await;
    assert_eq!(visible_lsns(&sink), vec![0]);
    assert!(all_parked(&parking).await.is_empty());
    assert_eq!(pending(&parking).await, None);
    assert_eq!(sink.committed(0).unwrap().seq, 1);
    // Finished at the restart's open, never sent again.
    assert_eq!(
        probe.calls(),
        vec![Call::Begin(1, vec![id]), Call::Finish(1)]
    );
    assert_eq!(sink.writes().get("committed"), Some(&1));
}

#[tokio::test]
async fn eos_parked_redelivery_exactly_once_across_crash_not_committed() {
    let (log, parking, sink, probe, id) = redelivery_across_crash(TxnScript::Hang).await;
    assert_eq!(visible_lsns(&sink), vec![0]);
    assert_eq!(pending(&parking).await, None);
    assert_eq!(
        sink.committed(0),
        Some(commit_in(identity_of(log.as_ref()).await, 1, 1))
    );
    // The restart abandons the record at open, then redelivers.
    assert_eq!(
        probe.calls(),
        vec![
            Call::Begin(1, vec![id]),
            Call::Abandon(1),
            Call::Begin(1, vec![id]),
            Call::Finish(1),
        ]
    );
}

#[tokio::test]
async fn eos_parked_redelivery_rejected_marks_dead_and_retries_rest() {
    let log = Arc::new(MemoryLog::new(1));
    fill(log.as_ref(), &[1, 1, 2]).await;
    walle_commit(log.as_ref(), 3).await;
    let parking = Arc::new(MemoryParking::new());
    let a = park_due(&parking, 0, 1, 0).await;
    let b = park_due(&parking, 1, 1, 0).await;
    let c = park_due(&parking, 2, 2, 0).await;
    let probe = ParkingProbe::new(parking.clone());
    let sink = Arc::new(MemoryTxnSink::new());
    sink.set_committed(0, Some(commit(3, 1)));
    sink.reject_if(|c| lsn_of(c) == 0);
    let (shutdown, handle) = spawn(eos_worker(
        log.clone(),
        probe.clone(),
        sink.clone(),
        with_exhausted(Exhausted::Block),
    ));
    wait_until("lsn 2 delivered", Duration::from_secs(3), async || {
        visible_lsns(&sink) == vec![2] && pending(&parking).await.is_none()
    })
    .await;
    stop(shutdown, handle).await;

    let k1 = group_key(1);
    assert_eq!(
        parked(&parking).await,
        vec![
            (k1.clone(), 0, ParkedStatus::Dead),
            (k1, 1, ParkedStatus::Retrying),
        ]
    );
    let dead = &all_parked(&parking).await[0];
    assert_eq!(dead.attempts, 1);
    assert_eq!(dead.last_error.as_deref(), Some("rejected by the sink"));
    assert_eq!(dead.error_info.kind, ErrorKind::Fatal);
    assert_eq!(visible_lsns(&sink), vec![2]);
    assert_eq!(pending(&parking).await, None);
    assert_eq!(
        sink.committed(0),
        Some(commit_in(identity_of(log.as_ref()).await, 3, 2))
    );
    assert_eq!(
        probe.calls(),
        vec![
            Call::Begin(2, vec![a, b, c]),
            Call::Abandon(2),
            Call::Failed(a),
            Call::Begin(2, vec![c]),
            Call::Finish(2),
        ]
    );
}

#[tokio::test]
async fn eos_parked_redelivery_rejected_under_skip_keeps_later_changes_of_the_key() {
    let log = Arc::new(MemoryLog::new(1));
    fill(log.as_ref(), &[1, 1, 2]).await;
    walle_commit(log.as_ref(), 3).await;
    let parking = Arc::new(MemoryParking::new());
    park_due(&parking, 0, 1, 0).await;
    park_due(&parking, 1, 1, 0).await;
    park_due(&parking, 2, 2, 0).await;
    let sink = Arc::new(MemoryTxnSink::new());
    sink.set_committed(0, Some(commit(3, 1)));
    sink.reject_if(|c| lsn_of(c) == 0);
    let (shutdown, handle) = spawn(eos_worker(
        log.clone(),
        parking.clone(),
        sink.clone(),
        with_exhausted(Exhausted::Skip),
    ));
    wait_until(
        "lsns 1 and 2 delivered",
        Duration::from_secs(3),
        async || visible_lsns(&sink) == vec![1, 2] && pending(&parking).await.is_none(),
    )
    .await;
    stop(shutdown, handle).await;

    assert_eq!(
        parked(&parking).await,
        vec![(group_key(1), 0, ParkedStatus::Dead)]
    );
    assert_eq!(
        sink.committed(0),
        Some(commit_in(identity_of(log.as_ref()).await, 3, 2))
    );
}

#[tokio::test(start_paused = true)]
async fn eos_parked_redelivery_retry_backs_off_without_charging() {
    let log = Arc::new(MemoryLog::new(1));
    fill(log.as_ref(), &[1]).await;
    walle_commit(log.as_ref(), 1).await;
    let parking = Arc::new(MemoryParking::new());
    // Two attempts charged under at_least_once before the switch.
    let id = park_due(&parking, 0, 1, 2).await;
    let probe = ParkingProbe::new(parking.clone());
    let sink = Arc::new(MemoryTxnSink::new());
    sink.set_committed(0, Some(commit(1, 1)));
    sink.script([TxnScript::Retry("down".into()), TxnScript::Commit]);
    let mut cfg = config();
    cfg.failure.retry.max_attempts = Some(1);
    let (shutdown, handle) = spawn(eos_worker(log.clone(), probe.clone(), sink.clone(), cfg));
    wait_drained(&parking).await;
    stop(shutdown, handle).await;

    assert_eq!(visible_lsns(&sink), vec![0]);
    assert_eq!(
        sink.committed(0),
        Some(commit_in(identity_of(log.as_ref()).await, 1, 2))
    );
    assert_eq!(sink.writes().get("retry"), Some(&1));
    // No `failed` update: the attempts were never charged, nor the entry made dead.
    assert_eq!(
        probe.calls(),
        vec![
            Call::Begin(2, vec![id]),
            Call::Abandon(2),
            Call::Begin(2, vec![id]),
            Call::Finish(2),
        ]
    );
}

async fn redelivery_unknown_resolves(script: TxnScript) -> Vec<Call> {
    let log = Arc::new(MemoryLog::new(1));
    fill(log.as_ref(), &[1]).await;
    walle_commit(log.as_ref(), 1).await;
    let parking = Arc::new(MemoryParking::new());
    park_due(&parking, 0, 1, 0).await;
    let probe = ParkingProbe::new(parking.clone());
    let sink = Arc::new(MemoryTxnSink::new());
    sink.set_committed(0, Some(commit(1, 1)));
    sink.script([script]);
    let (shutdown, handle) = spawn(eos_worker(
        log.clone(),
        probe.clone(),
        sink.clone(),
        config(),
    ));
    wait_drained(&parking).await;
    stop(shutdown, handle).await;
    assert_eq!(visible_lsns(&sink), vec![0]);
    assert_eq!(
        sink.committed(0),
        Some(commit_in(identity_of(log.as_ref()).await, 1, 2))
    );
    assert_eq!(sink.opens(0), 2);
    probe.calls()
}

#[tokio::test(start_paused = true)]
async fn eos_parked_redelivery_unknown_resolved_by_sequence_committed() {
    let calls = redelivery_unknown_resolves(TxnScript::UnknownCommitted).await;
    assert!(
        matches!(calls.as_slice(), [Call::Begin(2, _), Call::Finish(2)]),
        "{calls:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn eos_parked_redelivery_unknown_resolved_by_sequence_aborted() {
    let calls = redelivery_unknown_resolves(TxnScript::UnknownAborted).await;
    assert!(
        matches!(
            calls.as_slice(),
            [
                Call::Begin(2, _),
                Call::Abandon(2),
                Call::Begin(2, _),
                Call::Finish(2)
            ]
        ),
        "{calls:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn eos_parked_redelivery_unknown_with_unexpected_sequence_stops() {
    let log = Arc::new(MemoryLog::new(1));
    fill(log.as_ref(), &[1]).await;
    walle_commit(log.as_ref(), 1).await;
    let parking = Arc::new(MemoryParking::new());
    park_due(&parking, 0, 1, 0).await;
    let sink = Arc::new(MemoryTxnSink::new());
    sink.set_committed(0, Some(commit(1, 1)));
    sink.script([TxnScript::UnknownSetting(Some(commit(1, 7)))]);
    let (_shutdown, handle) = spawn(eos_worker(
        log.clone(),
        parking.clone(),
        sink.clone(),
        config(),
    ));
    match stopped_with(handle).await {
        WorkerError::SinkDiverged { partition, detail } => {
            assert_eq!(partition, 0);
            assert_eq!(
                detail,
                "after an unknown commit outcome the sink reports offset 1 seq 7; expected \
                 offset 1 seq 1 or offset 1 seq 2"
            );
        }
        other => panic!("expected SinkDiverged, got {other:?}"),
    }
    assert!(sink.visible(0).is_empty());
    assert_eq!(all_parked(&parking).await.len(), 1, "still parked");
}

#[tokio::test]
async fn eos_retry_path_ignores_entries_at_or_after_sink_offset() {
    let log = Arc::new(MemoryLog::new(1));
    // Offset 0 is key 1's dead head, committed past on both sides.
    fill(log.as_ref(), &[1, 1, 2, 3]).await;
    let parking = Arc::new(MemoryParking::new());
    park_dead(&parking, 0, 1).await;
    walle_commit(log.as_ref(), 1).await;
    let sink = Arc::new(MemoryTxnSink::new());
    sink.set_committed(0, Some(commit(1, 1)));
    sink.script([TxnScript::Hang]);
    let txn = Probe::new(sink.clone(), log.clone());
    let (_shutdown, handle) = spawn(eos_worker(
        log.clone(),
        parking.clone(),
        txn.clone(),
        with_exhausted(Exhausted::Block),
    ));
    wait_until(
        "the log write started",
        Duration::from_secs(2),
        async || !txn.writes().is_empty(),
    )
    .await;
    // lsn 1 is parked behind the head, at an offset >= K = 1: its transaction never committed.
    assert_eq!(
        txn.writes()[0].commit,
        commit_in(identity_of(log.as_ref()).await, 4, 2)
    );
    assert_eq!(
        parked(&parking).await,
        vec![
            (group_key(1), 0, ParkedStatus::Dead),
            (group_key(1), 1, ParkedStatus::Retrying),
        ]
    );
    let head = id_at(&parking, 0).await;
    assert_eq!(
        parking.retry_now(PIPELINE, Some(&[head]), 0).await.unwrap(),
        1
    );
    crash(handle).await;

    let (shutdown, handle) = spawn(eos_worker(
        log.clone(),
        parking.clone(),
        sink.clone(),
        with_exhausted(Exhausted::Block),
    ));
    wait_committed(log.as_ref(), &sink, 4).await;
    wait_drained(&parking).await;
    stop(shutdown, handle).await;

    let visible = visible_lsns(&sink);
    let mut sorted = visible.clone();
    sorted.sort_unstable();
    assert_eq!(sorted, vec![0, 1, 2, 3], "each once: {visible:?}");
    let at = |lsn| visible.iter().position(|l| *l == lsn).unwrap();
    assert!(at(0) < at(1), "{visible:?}");
}

#[tokio::test]
async fn eos_operator_retry_of_dead_entry_delivers_once() {
    let log = Arc::new(MemoryLog::new(1));
    fill(log.as_ref(), &[1, 1, 1]).await;
    let parking = Arc::new(MemoryParking::new());
    let sink = Arc::new(MemoryTxnSink::new());
    sink.reject_if(|c| lsn_of(c) == 1);
    let (shutdown, handle) = spawn(eos_worker(
        log.clone(),
        parking.clone(),
        sink.clone(),
        with_exhausted(Exhausted::Block),
    ));
    wait_committed(log.as_ref(), &sink, 3).await;
    assert_eq!(
        parked(&parking).await,
        vec![
            (group_key(1), 1, ParkedStatus::Dead),
            (group_key(1), 2, ParkedStatus::Retrying),
        ]
    );
    assert_eq!(visible_lsns(&sink), vec![0]);

    sink.reject_if(|_| false);
    let id = id_at(&parking, 1).await;
    assert_eq!(
        parking.retry_now(PIPELINE, Some(&[id]), 0).await.unwrap(),
        1
    );
    wait_drained(&parking).await;
    stop(shutdown, handle).await;

    assert_eq!(visible_lsns(&sink), vec![0, 1, 2]);
    assert_eq!(sink.committed(0).unwrap().next, Offset(3));
}

#[tokio::test]
async fn eos_pending_redelivery_with_ahead_sequence_stops() {
    let log = Arc::new(MemoryLog::new(1));
    let parking = Arc::new(MemoryParking::new());
    parking
        .begin_redelivery(PIPELINE, 0, 2, EPOCH, &[], None)
        .await
        .unwrap();
    let sink = Arc::new(MemoryTxnSink::new());
    sink.set_committed(0, Some(commit(0, 5)));
    let (_shutdown, handle) = spawn(eos_worker(
        log.clone(),
        parking.clone(),
        sink.clone(),
        config(),
    ));
    match stopped_with(handle).await {
        WorkerError::SinkDiverged { partition, detail } => {
            assert_eq!(partition, 0);
            assert_eq!(
                detail,
                "a parked redelivery with seq 2 is pending but the sink is at seq 5"
            );
        }
        other => panic!("expected SinkDiverged, got {other:?}"),
    }
    assert!(sink.writes().is_empty());
    assert_eq!(pending(&parking).await.map(|p| p.seq), Some(2));
}

#[tokio::test]
async fn eos_pending_redelivery_without_sink_offsets_warns_and_resends() {
    let logs = walle_testkit::logs::Capture::start();

    let log = Arc::new(MemoryLog::new(1));
    fill(log.as_ref(), &[1]).await;
    walle_commit(log.as_ref(), 1).await;
    let parking = Arc::new(MemoryParking::new());
    let id = park_due(&parking, 0, 1, 0).await;
    parking
        .begin_redelivery(PIPELINE, 0, 3, EPOCH, &[id], None)
        .await
        .unwrap();
    let probe = ParkingProbe::new(parking.clone());
    let sink = Arc::new(MemoryTxnSink::new());
    let (shutdown, handle) = spawn(eos_worker(
        log.clone(),
        probe.clone(),
        sink.clone(),
        config(),
    ));
    wait_drained(&parking).await;
    stop(shutdown, handle).await;

    assert_eq!(visible_lsns(&sink), vec![0]);
    assert_eq!(
        probe.calls(),
        vec![Call::Abandon(3), Call::Begin(1, vec![id]), Call::Finish(1)]
    );
    let text = logs.text();
    assert!(
        text.contains(
            "cannot tell whether parked redelivery seq 3 committed; its changes will be sent again"
        ),
        "{text}"
    );
}

/// A failed `abandon` (or `finish`) leaves the record in place: it is settled before the
/// partition's next transaction, so neither a later transaction's sequence is mistaken for it nor
/// does the next redelivery find it pending.
async fn failed_settle_is_retried(fail: &'static str, script: TxnScript, expected: Vec<Call>) {
    let log = Arc::new(MemoryLog::new(1));
    fill(log.as_ref(), &[1, 1]).await;
    walle_commit(log.as_ref(), 2).await;
    let parking = Arc::new(MemoryParking::new());
    park_due(&parking, 0, 1, 0).await;
    park_due(&parking, 1, 1, 0).await;
    let probe = ParkingProbe::new(parking.clone());
    probe.fail_next(fail);
    let sink = Arc::new(MemoryTxnSink::new());
    sink.set_committed(0, Some(commit(2, 1)));
    sink.script([script]);
    let (shutdown, handle) = spawn(eos_worker(
        log.clone(),
        probe.clone(),
        sink.clone(),
        config(),
    ));
    wait_drained(&parking).await;
    // Something more for the log path once the record is settled.
    fill(log.as_ref(), &[2]).await;
    wait_committed(log.as_ref(), &sink, 3).await;
    stop(shutdown, handle).await;

    assert_eq!(visible_lsns(&sink), vec![0, 1, 2]);
    let shape: Vec<Call> = probe
        .calls()
        .into_iter()
        .map(|c| match c {
            Call::Begin(seq, _) => Call::Begin(seq, vec![]),
            c => c,
        })
        .collect();
    assert_eq!(shape, expected);
}

#[tokio::test(start_paused = true)]
async fn eos_failed_abandon_is_settled_before_the_next_transaction() {
    failed_settle_is_retried(
        "abandon",
        TxnScript::Retry("down".into()),
        vec![
            Call::Begin(2, vec![]),
            Call::Abandon(2),
            Call::Abandon(2),
            Call::Begin(2, vec![]),
            Call::Finish(2),
        ],
    )
    .await;
}

#[tokio::test(start_paused = true)]
async fn eos_failed_finish_is_settled_before_the_next_transaction() {
    failed_settle_is_retried(
        "finish",
        TxnScript::Commit,
        vec![Call::Begin(2, vec![]), Call::Finish(2), Call::Finish(2)],
    )
    .await;
}

/// A redelivery whose outcome is `Unknown`, and whose reopen is cut short by shutdown, leaves its
/// record pending and the old session unused: no log transaction may take the record's sequence.
#[tokio::test]
async fn eos_unknown_redelivery_then_shutdown_during_reopen_writes_nothing_more() {
    let log = Arc::new(MemoryLog::new(1));
    fill(log.as_ref(), &[1]).await;
    let parking = Arc::new(MemoryParking::new());
    // Key 1's head, not due until the test moves the worker clock.
    let entry = NewParked {
        partition: 0,
        log_offset: Offset(0),
        group_key: group_key(1),
        change: change("s", 0, 1),
        status: ParkedStatus::Retrying,
        attempts: 0,
        next_attempt_at: Some(100),
        last_error: None,
        error_info: Default::default(),
    };
    parking.park(PIPELINE, vec![entry], 0, None).await.unwrap();
    let sink = Arc::new(MemoryTxnSink::new());
    sink.script([TxnScript::Commit, TxnScript::UnknownAborted]);
    let txn = Probe::new(sink.clone(), log.clone());
    let now = Arc::new(std::sync::atomic::AtomicI64::new(0));
    let clock = Arc::clone(&now);
    let worker = eos_worker(log.clone(), parking.clone(), txn.clone(), config())
        .with_clock(Arc::new(move || clock.load(Ordering::SeqCst)));
    let (shutdown, handle) = spawn(worker);
    // The log path commits past lsn 0 (blocked: offset-only).
    wait_committed(log.as_ref(), &sink, 1).await;
    assert_eq!(
        sink.committed(0),
        Some(commit_in(identity_of(log.as_ref()).await, 1, 1))
    );

    sink.fail_opens(usize::MAX, SinkError::retryable("broker down"));
    now.store(100, Ordering::SeqCst);
    wait_until(
        "the reopen is retrying",
        Duration::from_secs(3),
        async || txn.open_calls.load(Ordering::SeqCst) >= 3,
    )
    .await;
    assert_eq!(sink.writes().get("unknown"), Some(&1));
    // Work for the log path, then shut down while the reopen is still failing.
    fill(log.as_ref(), &[2]).await;
    stop(shutdown, handle).await;

    assert_eq!(txn.writes().len(), 2, "{:?}", txn.writes());
    assert!(sink.visible(0).is_empty());
    assert_eq!(
        sink.committed(0),
        Some(commit_in(identity_of(log.as_ref()).await, 1, 1))
    );
    assert_eq!(pending(&parking).await.map(|p| p.seq), Some(2));
    assert_eq!(all_parked(&parking).await.len(), 1);
}

// Overlapping workers of one pipeline (a rolling update): a worker the sink fenced (a zombie)
// still reaches the parking store until its lease check fails.

/// `config()` with the lease of epoch `epoch`.
fn with_lease(epoch: u64) -> WorkerConfig {
    WorkerConfig {
        assignment: Assignment::Static {
            partitions: vec![0],
            lease: ConsumerLease {
                member: format!("w{epoch}"),
                epoch,
            },
        },
        ..config()
    }
}

/// A commit at `next`/`seq` by the worker with lease `epoch`.
fn commit_by(next: u64, seq: u64, epoch: u64) -> SinkCommit {
    SinkCommit {
        next: Offset(next),
        seq,
        epoch,
        log: None,
    }
}

/// The log holds lsn 0 (key 1), committed past on both sides by the zombie (`K = W = 1`,
/// `S = 0`, lease `EPOCH`); lsn 0 is parked as `x`, due once the shared clock reaches 100. The
/// zombie has its sink session open; any worker started afterwards fences it at the sink.
struct Overlap {
    log: Arc<MemoryLog>,
    parking: Arc<MemoryParking>,
    sink: Arc<MemoryTxnSink>,
    clock: Arc<std::sync::atomic::AtomicI64>,
    x: ParkedId,
    zombie: Box<dyn SinkSession>,
}

impl Overlap {
    async fn new() -> Self {
        let log = Arc::new(MemoryLog::new(1));
        fill(log.as_ref(), &[1]).await;
        walle_commit(log.as_ref(), 1).await;
        let parking = Arc::new(MemoryParking::new());
        let entry = NewParked {
            partition: 0,
            log_offset: Offset(0),
            group_key: group_key(1),
            change: change("s", 0, 1),
            status: ParkedStatus::Retrying,
            attempts: 1,
            next_attempt_at: Some(100),
            last_error: Some("failed before the test".into()),
            error_info: Default::default(),
        };
        parking.park(PIPELINE, vec![entry], 0, None).await.unwrap();
        let x = id_at(&parking, 0).await;
        let sink = Arc::new(MemoryTxnSink::new());
        sink.set_committed(0, Some(commit(1, 0)));
        let (zombie, reported) = sink.open(0).await.unwrap();
        assert_eq!(reported, Some(commit(1, 0)));
        Self {
            log,
            parking,
            sink,
            clock: Arc::default(),
            x,
            zombie,
        }
    }

    /// A worker with lease `epoch` on the shared log, sink and clock.
    fn worker(&self, epoch: u64, parking: Arc<dyn ParkingStore>) -> Worker {
        let clock = Arc::clone(&self.clock);
        eos_worker(
            self.log.clone(),
            parking,
            self.sink.clone(),
            with_lease(epoch),
        )
        .with_clock(Arc::new(move || clock.load(Ordering::SeqCst)))
    }

    /// The zombie, whose lease check passed before a newer worker recorded its lease, begins the
    /// redelivery of `x` with its own `S + 1 = 1` and epoch, and its write is fenced. It stops
    /// without abandoning the record (as a zombie that crashes before its write would).
    async fn zombie_redelivers(&mut self) {
        self.parking
            .begin_redelivery(PIPELINE, 0, 1, EPOCH, &[self.x], None)
            .await
            .unwrap();
        let outcome = self.zombie.write(&[change("s", 0, 1)], commit(1, 1)).await;
        assert!(matches!(outcome, TxnOutcome::Fenced(_)), "{outcome:?}");
    }

    fn make_due(&self) {
        self.clock.store(100, Ordering::SeqCst);
    }
}

/// The interleaving of the review: N opens (fencing the zombie) and its log path commits
/// `S + 1`; the zombie then begins a record with that same seq and is fenced. A restart finds
/// the sink at the record's seq, but by N's epoch: the record never committed, so `x` stays
/// parked (it used to be finished: deleted, never delivered) and is then delivered once.
#[tokio::test]
async fn eos_zombie_redelivery_row_is_not_finished() {
    let mut o = Overlap::new().await;
    let (shutdown, handle) = spawn(o.worker(EPOCH + 1, o.parking.clone()));
    fill(o.log.as_ref(), &[2]).await;
    wait_committed(o.log.as_ref(), &o.sink, 2).await;
    assert_eq!(
        o.sink.committed(0),
        Some(SinkCommit {
            log: Some(identity_of(o.log.as_ref()).await),
            ..commit_by(2, 1, EPOCH + 1)
        })
    );
    o.zombie_redelivers().await;
    stop(shutdown, handle).await;
    assert_eq!(
        pending(&o.parking).await.map(|p| (p.seq, p.epoch)),
        Some((1, EPOCH))
    );

    let probe = ParkingProbe::new(o.parking.clone());
    let (shutdown, handle) = spawn(o.worker(EPOCH + 2, probe.clone()));
    wait_until(
        "the record is settled",
        Duration::from_secs(3),
        async || pending(&o.parking).await.is_none(),
    )
    .await;
    let ids: Vec<ParkedId> = all_parked(&o.parking).await.iter().map(|e| e.id).collect();
    assert_eq!(ids, vec![o.x], "x is still parked");
    assert_eq!(probe.calls(), vec![Call::Abandon(1)]);

    o.make_due();
    wait_drained(&o.parking).await;
    stop(shutdown, handle).await;
    assert_eq!(
        visible_lsns(&o.sink),
        vec![1, 0],
        "x delivered exactly once"
    );
    assert_eq!(
        o.sink.committed(0),
        Some(SinkCommit {
            log: Some(identity_of(o.log.as_ref()).await),
            ..commit_by(2, 2, EPOCH + 2)
        })
    );
    assert_eq!(
        probe.calls(),
        vec![Call::Abandon(1), Call::Begin(2, vec![o.x]), Call::Finish(2)]
    );
}

/// As above, but N committed twice before the zombie's record, so a restart finds the sink past
/// it: a record of another writer behind the sink is a fenced worker's, abandoned, not a
/// divergence.
#[tokio::test]
async fn eos_zombie_row_with_ahead_sequence_is_abandoned() {
    let mut o = Overlap::new().await;
    let (shutdown, handle) = spawn(o.worker(EPOCH + 1, o.parking.clone()));
    fill(o.log.as_ref(), &[2]).await;
    wait_committed(o.log.as_ref(), &o.sink, 2).await;
    fill(o.log.as_ref(), &[3]).await;
    wait_committed(o.log.as_ref(), &o.sink, 3).await;
    assert_eq!(
        o.sink.committed(0),
        Some(SinkCommit {
            log: Some(identity_of(o.log.as_ref()).await),
            ..commit_by(3, 2, EPOCH + 1)
        })
    );
    o.zombie_redelivers().await;
    stop(shutdown, handle).await;

    o.make_due();
    let (shutdown, handle) = spawn(o.worker(EPOCH + 2, o.parking.clone()));
    wait_drained(&o.parking).await;
    stop(shutdown, handle).await;
    assert_eq!(
        visible_lsns(&o.sink),
        vec![1, 2, 0],
        "x delivered exactly once"
    );
    assert_eq!(
        o.sink.committed(0),
        Some(SinkCommit {
            log: Some(identity_of(o.log.as_ref()).await),
            ..commit_by(3, 3, EPOCH + 2)
        })
    );
}

/// The zombie's record appears while N runs (after N's open settled): N's next redelivery finds
/// it in its way, abandons it (its epoch is below N's) and goes on, instead of stopping.
#[tokio::test]
async fn eos_foreign_pending_row_in_run_phase_is_abandoned() {
    let mut o = Overlap::new().await;
    let probe = ParkingProbe::new(o.parking.clone());
    let (shutdown, handle) = spawn(o.worker(EPOCH + 1, probe.clone()));
    fill(o.log.as_ref(), &[2]).await;
    wait_committed(o.log.as_ref(), &o.sink, 2).await;
    o.zombie_redelivers().await;

    o.make_due();
    wait_drained(&o.parking).await;
    fill(o.log.as_ref(), &[3]).await;
    wait_committed(o.log.as_ref(), &o.sink, 3).await;
    stop(shutdown, handle).await;

    assert_eq!(visible_lsns(&o.sink), vec![1, 0, 2]);
    assert_eq!(
        o.sink.committed(0),
        Some(SinkCommit {
            log: Some(identity_of(o.log.as_ref()).await),
            ..commit_by(3, 3, EPOCH + 1)
        })
    );
    assert_eq!(
        probe.calls(),
        vec![
            Call::Begin(2, vec![o.x]),
            Call::Abandon(1),
            Call::Begin(2, vec![o.x]),
            Call::Finish(2),
        ]
    );
}

/// A record in the way whose epoch is above this worker's belongs to a newer worker, which owns
/// the partition: it is left alone and this worker stops.
#[tokio::test]
async fn eos_newer_workers_pending_row_in_run_phase_stops() {
    let o = Overlap::new().await;
    let (_shutdown, handle) = spawn(o.worker(EPOCH + 1, o.parking.clone()));
    fill(o.log.as_ref(), &[2]).await;
    wait_committed(o.log.as_ref(), &o.sink, 2).await;
    o.parking
        .begin_redelivery(PIPELINE, 0, 2, EPOCH + 2, &[o.x], None)
        .await
        .unwrap();

    o.make_due();
    match stopped_with(handle).await {
        WorkerError::Parking(ParkError::RedeliveryPending { seq, .. }) => assert_eq!(seq, 2),
        other => panic!("expected RedeliveryPending, got {other:?}"),
    }
    assert_eq!(
        pending(&o.parking).await.map(|p| (p.seq, p.epoch)),
        Some((2, EPOCH + 2))
    );
    assert_eq!(visible_lsns(&o.sink), vec![1]);
}

/// The open commits walle's offset even when it equals the sink's (`K == W`): that records the
/// worker's lease, so the lease check of the worker it fenced at the sink fails from then on.
#[tokio::test]
async fn eos_open_records_lease_epoch() {
    let log = Arc::new(MemoryLog::new(1));
    fill(log.as_ref(), &[1]).await;
    walle_commit(log.as_ref(), 1).await;
    let sink = Arc::new(MemoryTxnSink::new());
    sink.set_committed(0, Some(commit(1, 0)));
    let (shutdown, handle) = spawn(eos_worker(
        log.clone(),
        Arc::new(MemoryParking::new()),
        sink.clone(),
        with_lease(EPOCH + 1),
    ));
    wait_until(
        "the older lease is fenced",
        Duration::from_secs(3),
        async || {
            matches!(
                log.commit(&group(), &lease(), 0, Offset(1)).await,
                Err(LogError::ConsumerFenced { .. })
            )
        },
    )
    .await;
    stop(shutdown, handle).await;
    assert!(sink.writes().is_empty(), "nothing to write: K == W");
    assert_eq!(walle(log.as_ref()).await, Some(Offset(1)));
}

/// A redelivery whose write is `Fenced` abandons its own record before the worker stops: a
/// fenced transaction never commits, and the newer worker must not find the record in its way.
#[tokio::test]
async fn eos_fenced_session_abandons_its_row() {
    let o = Overlap::new().await;
    let probe = ParkingProbe::new(o.parking.clone());
    let (_shutdown, handle) = spawn(o.worker(EPOCH + 1, probe.clone()));
    wait_until("the worker opened", Duration::from_secs(2), async || {
        o.sink.opens(0) == 2
    })
    .await;
    // A newer session fences the worker's at the sink only; its lease check still passes.
    let (_newer, _) = o.sink.open(0).await.unwrap();

    o.make_due();
    match stopped_with(handle).await {
        WorkerError::SinkFenced { partition, .. } => assert_eq!(partition, 0),
        other => panic!("expected SinkFenced, got {other:?}"),
    }
    assert_eq!(pending(&o.parking).await, None);
    let ids: Vec<ParkedId> = all_parked(&o.parking).await.iter().map(|e| e.id).collect();
    assert_eq!(ids, vec![o.x]);
    assert_eq!(
        probe.calls(),
        vec![Call::Begin(1, vec![o.x]), Call::Abandon(1)]
    );
    assert!(o.sink.visible(0).is_empty());
}

/// Under exactly_once every park is preceded by a lease check: once another worker recorded a
/// newer lease, a worker that would park a change behind a blocked key stops before parking it
/// (it could otherwise park a change behind a head the newer worker has already delivered).
#[tokio::test]
async fn eos_lease_is_checked_before_parking() {
    let o = Overlap::new().await;
    let (_shutdown, handle) = spawn(o.worker(EPOCH + 1, o.parking.clone()));
    fill(o.log.as_ref(), &[2]).await;
    wait_committed(o.log.as_ref(), &o.sink, 2).await;
    // A newer worker took the log lease.
    let newer = ConsumerLease {
        member: "w9".into(),
        epoch: EPOCH + 2,
    };
    o.log.commit(&group(), &newer, 0, Offset(2)).await.unwrap();
    // Key 1 is blocked behind x: this change would be parked behind it.
    fill(o.log.as_ref(), &[1]).await;

    match stopped_with(handle).await {
        WorkerError::Log(LogError::ConsumerFenced { .. }) => {}
        other => panic!("expected ConsumerFenced, got {other:?}"),
    }
    let ids: Vec<ParkedId> = all_parked(&o.parking).await.iter().map(|e| e.id).collect();
    assert_eq!(ids, vec![o.x], "nothing parked behind x");
    assert_eq!(
        o.sink.committed(0),
        Some(SinkCommit {
            log: Some(identity_of(o.log.as_ref()).await),
            ..commit_by(2, 1, EPOCH + 1)
        })
    );
}

/// A redelivery whose outcome is unknown, where the reopened sink reports this worker's own
/// position (`K`, `S + 1`) but written by another worker's lease: another worker took the
/// sequence, so this worker's transaction did not commit. It must not finish its record (that
/// would delete `x`, never delivered); it abandons it and stops, as a fenced worker.
#[tokio::test]
async fn eos_unknown_redelivery_taken_by_another_writer_is_not_finished() {
    let o = Overlap::new().await;
    o.sink
        .script([TxnScript::UnknownSetting(Some(commit_by(1, 1, EPOCH + 9)))]);
    let probe = ParkingProbe::new(o.parking.clone());
    let (_shutdown, handle) = spawn(o.worker(EPOCH + 1, probe.clone()));

    o.make_due();
    match stopped_with(handle).await {
        WorkerError::SinkFenced { partition, message } => {
            assert_eq!(partition, 0);
            assert!(message.contains("another worker"), "{message}");
        }
        other => panic!("expected SinkFenced, got {other:?}"),
    }
    let ids: Vec<ParkedId> = all_parked(&o.parking).await.iter().map(|e| e.id).collect();
    assert_eq!(ids, vec![o.x], "x is still parked");
    assert_eq!(pending(&o.parking).await, None);
    assert_eq!(
        probe.calls(),
        vec![Call::Begin(1, vec![o.x]), Call::Abandon(1)]
    );
    assert!(o.sink.visible(0).is_empty());
}

/// The same on the log path: the reopened sink reports the batch's position written by another
/// worker. This worker stops as fenced instead of taking the other worker's commit for its own.
#[tokio::test]
async fn eos_unknown_log_write_taken_by_another_writer_stops() {
    let o = Overlap::new().await;
    o.sink
        .script([TxnScript::UnknownSetting(Some(commit_by(2, 1, EPOCH + 9)))]);
    let (_shutdown, handle) = spawn(o.worker(EPOCH + 1, o.parking.clone()));
    fill(o.log.as_ref(), &[2]).await;

    match stopped_with(handle).await {
        WorkerError::SinkFenced { partition, .. } => assert_eq!(partition, 0),
        other => panic!("expected SinkFenced, got {other:?}"),
    }
    assert_eq!(walle(o.log.as_ref()).await, Some(Offset(1)), "W not moved");
}

// ---------------------------------------------------------------------------------------------
// The pipeline transform under exactly_once: filters, routes and columns on the log path and on
// parked redelivery.

/// The `n` column of a change's `after`, if it has one.
fn n_of(c: &Change) -> Option<i64> {
    match c.after.as_ref()?.0.get(1)? {
        Value::Int(n) => Some(*n),
        other => panic!("unexpected n {other:?}"),
    }
}

/// A `public.t` insert: `after` is `(id, n, secret)`, or only `(id)` when `n` is `None`.
fn row(lsn: u64, key: i64, n: Option<i64>) -> Change {
    let after = match n {
        Some(n) => vec![Value::Int(key), Value::Int(n), Value::Text("s3cret".into())],
        None => vec![Value::Int(key)],
    };
    Change {
        after: Some(Row(after)),
        ..change("s", lsn, key)
    }
}

/// Registers `public.t (id key, n, secret)` as version 1, the version testkit changes carry.
async fn registry() -> Arc<MemorySchemaRegistry> {
    let registry = Arc::new(MemorySchemaRegistry::new());
    let column = |name: &str, key: Option<u16>| Column {
        name: name.into(),
        type_name: "int8".into(),
        nullable: key.is_none(),
        key_ordinal: key,
        source: serde_json::Value::Null,
    };
    let version = registry
        .register(NewSchema {
            source_id: SourceId::from("s"),
            namespace: "public".into(),
            table: "t".into(),
            columns: vec![
                column("id", Some(1)),
                column("n", None),
                column("secret", None),
            ],
            first_position: Position::postgres(0, 0),
        })
        .await
        .unwrap()
        .version;
    assert_eq!(version, 1);
    registry
}

/// Appends `changes` to partition 0; each change's lsn must equal its offset.
async fn append(log: &dyn LogStore, changes: Vec<Change>) {
    let lease = WriterLease {
        writer: "test".into(),
        epoch: 1,
    };
    let start = log.end(0).await.unwrap().0;
    for (i, c) in changes.iter().enumerate() {
        assert_eq!(lsn_of(c), start + i as u64, "lsn == offset");
    }
    log.append(&lease, 0, changes).await.unwrap();
}

fn compile(config: TransformConfig) -> Arc<Transform> {
    Arc::new(
        Transform::compile(
            &config,
            &[RouteField {
                name: "topic",
                kind: RouteKind::Text,
            }],
        )
        .unwrap(),
    )
}

fn filter(expr: &str) -> TransformConfig {
    TransformConfig {
        filter: Some(expr.into()),
        ..TransformConfig::default()
    }
}

fn transformed(transform: Arc<Transform>) -> WorkerConfig {
    WorkerConfig {
        transform,
        ..config()
    }
}

/// An exactly_once worker with `registry()`'s schema and metrics into `capture`.
async fn transform_worker(
    log: Arc<dyn LogStore>,
    parking: Arc<dyn ParkingStore>,
    sink: Arc<dyn TransactionalSink>,
    config: WorkerConfig,
    capture: &MetricsCapture,
) -> Worker {
    Worker::exactly_once(log, parking, registry().await, sink, config)
        .with_metrics(WorkerMetrics::new(&capture.meter()))
}

fn filtered(snapshot: &Snapshot, reason: &str) -> Option<f64> {
    snapshot.counter(
        "walle.filtered",
        &[("pipeline", PIPELINE), ("reason", reason)],
    )
}

fn transform_errors(snapshot: &Snapshot, stage: &str, action: &str) -> Option<f64> {
    snapshot.counter(
        "walle.transform.errors",
        &[("pipeline", PIPELINE), ("stage", stage), ("action", action)],
    )
}

async fn tombstones(parking: &MemoryParking) -> Vec<Tombstone> {
    parking.tombstones(PIPELINE, 100).await.unwrap()
}

/// Park `change` (key `key`) as `Retrying`, due now, with `attempts` already charged. Returns its
/// id.
async fn park_due_change(parking: &MemoryParking, change: Change, attempts: u32) -> ParkedId {
    let lsn = lsn_of(&change);
    let entry = NewParked {
        partition: 0,
        log_offset: Offset(lsn),
        group_key: change.group_key(),
        change,
        status: ParkedStatus::Retrying,
        attempts,
        next_attempt_at: None,
        last_error: Some("failed before the test".into()),
        error_info: Default::default(),
    };
    parking.park(PIPELINE, vec![entry], 0, None).await.unwrap();
    id_at(parking, lsn).await
}

/// Review focus 4: a batch the filter drops entirely still advances *K* (and *W*) through an
/// offset-only transaction.
#[tokio::test]
async fn eos_filtered_batch_is_offset_only_transaction() {
    let log = Arc::new(MemoryLog::new(1));
    append(
        log.as_ref(),
        (0..4).map(|i| row(i, i as i64, Some(1))).collect(),
    )
    .await;
    let sink = Arc::new(MemoryTxnSink::new());
    let probe = Probe::new(sink.clone(), log.clone());
    let capture = MetricsCapture::new();
    let (shutdown, handle) = spawn(
        transform_worker(
            log.clone(),
            Arc::new(MemoryParking::new()),
            probe.clone(),
            transformed(compile(filter("after.n > 100"))),
            &capture,
        )
        .await,
    );
    wait_committed(log.as_ref(), &sink, 4).await;
    stop(shutdown, handle).await;

    assert!(sink.visible(0).is_empty(), "the sink saw no changes");
    assert_eq!(
        sink.committed(0),
        Some(commit_in(identity_of(log.as_ref()).await, 4, 1))
    );
    assert_eq!(walle(log.as_ref()).await, Some(Offset(4)));
    let writes = probe.writes();
    assert_eq!(writes.len(), 1);
    assert!(writes[0].lsns.is_empty(), "offset-only");
    let snapshot = capture.collect().await;
    assert_eq!(filtered(&snapshot, "filter"), Some(4.0));
}

#[tokio::test]
async fn eos_partially_filtered_batch_carries_only_kept() {
    let log = Arc::new(MemoryLog::new(1));
    append(
        log.as_ref(),
        (0..6)
            .map(|i| row(i, i as i64 % 2, Some(i as i64)))
            .collect(),
    )
    .await;
    let sink = Arc::new(MemoryTxnSink::new());
    let probe = Probe::new(sink.clone(), log.clone());
    let capture = MetricsCapture::new();
    let parking = Arc::new(MemoryParking::new());
    let (shutdown, handle) = spawn(
        transform_worker(
            log.clone(),
            parking.clone(),
            probe.clone(),
            transformed(compile(filter("after.n % 3 != 1"))),
            &capture,
        )
        .await,
    );
    wait_committed(log.as_ref(), &sink, 6).await;
    stop(shutdown, handle).await;

    assert_eq!(visible_lsns(&sink), vec![0, 2, 3, 5]);
    let writes = probe.writes();
    assert_eq!(writes.len(), 1, "one transaction for the batch");
    assert_eq!(writes[0].lsns, vec![0, 2, 3, 5]);
    assert_eq!(
        writes[0].commit,
        commit_in(identity_of(log.as_ref()).await, 6, 1)
    );
    assert!(all_parked(&parking).await.is_empty());
    let snapshot = capture.collect().await;
    assert_eq!(filtered(&snapshot, "filter"), Some(2.0));
}

/// key 1: n=1, (no n), n=2; key 2: n=1, n=2.
fn eval_error_log() -> Vec<Change> {
    vec![
        row(0, 1, Some(1)),
        row(1, 1, None),
        row(2, 2, Some(1)),
        row(3, 1, Some(2)),
        row(4, 2, Some(2)),
    ]
}

/// Review focus 4: an eval-failed change is parked dead before the transaction (a crash in the
/// transaction finds it parked; the redo parks nothing twice), the transaction commits without
/// it, and *K* moves past it. Under `exhausted: block` its key's later change parks behind it.
#[tokio::test]
async fn eos_eval_error_dead_parked_before_transaction() {
    let log = Arc::new(MemoryLog::new(1));
    append(log.as_ref(), eval_error_log()).await;
    let parking = Arc::new(MemoryParking::new());
    let sink = Arc::new(MemoryTxnSink::new());
    sink.script([TxnScript::Hang]);
    let probe = Probe::new(sink.clone(), log.clone());
    let cfg = || transformed(compile(filter("after.n > 0")));
    // One capture for both runs: the error is counted by the first, whose park lands.
    let capture = MetricsCapture::new();
    let (_shutdown, handle) =
        spawn(transform_worker(log.clone(), parking.clone(), probe.clone(), cfg(), &capture).await);
    wait_until("the write started", Duration::from_secs(2), async || {
        !probe.writes().is_empty()
    })
    .await;
    crash(handle).await;
    assert_eq!(probe.writes()[0].lsns, vec![0, 2, 4]);
    let k1 = group_key(1);
    let expected = vec![
        (k1.clone(), 1, ParkedStatus::Dead),
        (k1, 3, ParkedStatus::Retrying),
    ];
    assert_eq!(parked(&parking).await, expected, "parked before the write");
    assert_eq!(sink.committed(0), None);

    let (shutdown, handle) =
        spawn(transform_worker(log.clone(), parking.clone(), sink.clone(), cfg(), &capture).await);
    // The redo finds key 1 blocked by its dead change, so offset 0 is parked ahead of it (as
    // the key's head) and redelivered once K is past it: still once, still in key order.
    wait_committed(log.as_ref(), &sink, 5).await;
    wait_until("offset 0 redelivered", Duration::from_secs(3), async || {
        sink.visible(0).len() == 3 && pending(&parking).await.is_none()
    })
    .await;
    stop(shutdown, handle).await;

    assert_eq!(visible_lsns(&sink), vec![2, 4, 0]);
    assert_eq!(
        sink.committed(0),
        Some(commit_in(identity_of(log.as_ref()).await, 5, 2))
    );
    assert_eq!(parked(&parking).await, expected, "nothing parked twice");
    let dead = &all_parked(&parking).await[0];
    assert_eq!(dead.attempts, 0);
    let error = dead.last_error.as_deref().unwrap();
    assert!(error.starts_with("filter: "), "{error}");
    assert_eq!(dead.error_info, ErrorInfo::transform());
    assert_eq!(dead.change, row(1, 1, None), "parked as read");
    let snapshot = capture.collect().await;
    assert_eq!(transform_errors(&snapshot, "filter", "dead"), Some(1.0));
    assert_eq!(
        snapshot.counter(
            "walle.parked",
            &[("pipeline", PIPELINE), ("status", "dead")]
        ),
        Some(1.0)
    );
    assert!(tombstones(&parking).await.is_empty());
}

#[tokio::test]
async fn eos_eval_error_skip_tombstones() {
    let log = Arc::new(MemoryLog::new(1));
    append(log.as_ref(), eval_error_log()).await;
    let parking = Arc::new(MemoryParking::new());
    let sink = Arc::new(MemoryTxnSink::new());
    let capture = MetricsCapture::new();
    let transform = compile(TransformConfig {
        on_transform_error: OnTransformError::Skip,
        ..filter("after.n > 0")
    });
    let (shutdown, handle) = spawn(
        transform_worker(
            log.clone(),
            parking.clone(),
            sink.clone(),
            transformed(transform),
            &capture,
        )
        .await,
    );
    wait_committed(log.as_ref(), &sink, 5).await;
    stop(shutdown, handle).await;

    assert_eq!(visible_lsns(&sink), vec![0, 2, 3, 4]);
    assert!(all_parked(&parking).await.is_empty());
    let stones = tombstones(&parking).await;
    assert_eq!(stones.len(), 1);
    assert_eq!(stones[0].reason, "transform_skipped");
    assert_eq!(stones[0].log_offset, Offset(1));
    assert_eq!(stones[0].group_key, group_key(1));
    let snapshot = capture.collect().await;
    assert_eq!(transform_errors(&snapshot, "filter", "skip"), Some(1.0));
    assert_eq!(
        snapshot.counter(
            "walle.tombstones",
            &[("pipeline", PIPELINE), ("reason", "transform_skipped")]
        ),
        Some(1.0)
    );
}

/// Review focus 3 (R4): a parked entry the current filter drops is removed at redelivery and
/// counted, with no pending record and no transaction.
#[tokio::test]
async fn eos_redelivery_reapplies_filter() {
    let log = Arc::new(MemoryLog::new(1));
    append(log.as_ref(), vec![row(0, 7, Some(1))]).await;
    walle_commit(log.as_ref(), 1).await;
    let parking = Arc::new(MemoryParking::new());
    park_due_change(&parking, row(0, 7, Some(1)), 1).await;
    let probe = ParkingProbe::new(parking.clone());
    let sink = Arc::new(MemoryTxnSink::new());
    sink.set_committed(0, Some(commit(1, 0)));
    let txn = Probe::new(sink.clone(), log.clone());
    let capture = MetricsCapture::new();
    let (shutdown, handle) = spawn(
        transform_worker(
            log.clone(),
            probe.clone(),
            txn.clone(),
            transformed(compile(filter("op == 'delete'"))),
            &capture,
        )
        .await,
    );
    wait_drained(&parking).await;
    stop(shutdown, handle).await;

    assert!(txn.writes().is_empty(), "no transaction");
    assert!(probe.calls().is_empty(), "no pending record");
    assert_eq!(sink.committed(0), Some(commit(1, 0)));
    assert!(tombstones(&parking).await.is_empty());
    let snapshot = capture.collect().await;
    assert_eq!(filtered(&snapshot, "filter"), Some(1.0));
}

/// R4 on a mixed redelivery: key 7's entry is filtered (removed), key 8's head fails the filter
/// (marked dead, its next entry untouched), key 9's is delivered. The pending record and the
/// transaction cover key 9's entry only, and the sink gets it projected.
#[tokio::test]
async fn eos_redelivery_record_covers_only_delivered() {
    let log = Arc::new(MemoryLog::new(1));
    let changes = vec![
        row(0, 7, Some(0)),
        row(1, 8, None),
        row(2, 8, Some(5)),
        row(3, 9, Some(3)),
    ];
    append(log.as_ref(), changes.clone()).await;
    walle_commit(log.as_ref(), 4).await;
    let parking = Arc::new(MemoryParking::new());
    let mut ids = Vec::new();
    for c in changes {
        ids.push(park_due_change(&parking, c, 1).await);
    }
    let probe = ParkingProbe::new(parking.clone());
    let sink = Arc::new(MemoryTxnSink::new());
    sink.set_committed(0, Some(commit(4, 0)));
    let capture = MetricsCapture::new();
    let transform = compile(TransformConfig {
        columns: vec![ColumnRule {
            tables: vec!["public.t".into()],
            include: None,
            exclude: vec!["secret".into()],
            rename: BTreeMap::new(),
            ..Default::default()
        }],
        ..filter("after.n > 0")
    });
    let (shutdown, handle) = spawn(
        transform_worker(
            log.clone(),
            probe.clone(),
            sink.clone(),
            transformed(transform),
            &capture,
        )
        .await,
    );
    wait_until("key 9 redelivered", Duration::from_secs(3), async || {
        !sink.visible(0).is_empty() && pending(&parking).await.is_none()
    })
    .await;
    stop(shutdown, handle).await;

    let visible = sink.visible(0);
    assert_eq!(visible.iter().map(lsn_of).collect::<Vec<_>>(), vec![3]);
    assert_eq!(
        visible[0].after,
        Some(Row(vec![Value::Int(9), Value::Int(3)]))
    );
    assert_eq!(
        probe.calls(),
        vec![
            Call::Failed(ids[1]),
            Call::Begin(1, vec![ids[3]]),
            Call::Finish(1)
        ]
    );
    let left: Vec<(u64, ParkedStatus, u32)> = all_parked(&parking)
        .await
        .iter()
        .map(|e| (e.log_offset.0, e.status, e.attempts))
        .collect();
    assert_eq!(
        left,
        vec![(1, ParkedStatus::Dead, 2), (2, ParkedStatus::Retrying, 1)]
    );
    assert_eq!(
        sink.committed(0),
        Some(commit_in(identity_of(log.as_ref()).await, 4, 1)),
        "S moves, K does not"
    );
    let snapshot = capture.collect().await;
    assert_eq!(filtered(&snapshot, "filter"), Some(1.0));
    assert_eq!(transform_errors(&snapshot, "filter", "dead"), Some(1.0));
}

/// A redelivered run under `skip`: the failing entry is removed with a tombstone before the
/// pending record; the rest of the run is delivered in order.
#[tokio::test]
async fn eos_redelivery_eval_failure_skip_tombstones() {
    let log = Arc::new(MemoryLog::new(1));
    let changes = vec![row(0, 7, Some(1)), row(1, 7, None), row(2, 7, Some(2))];
    append(log.as_ref(), changes.clone()).await;
    walle_commit(log.as_ref(), 3).await;
    let parking = Arc::new(MemoryParking::new());
    let mut ids = Vec::new();
    for c in changes {
        ids.push(park_due_change(&parking, c, 1).await);
    }
    let probe = ParkingProbe::new(parking.clone());
    let sink = Arc::new(MemoryTxnSink::new());
    sink.set_committed(0, Some(commit(3, 0)));
    let transform = compile(TransformConfig {
        on_transform_error: OnTransformError::Skip,
        ..filter("after.n > 0")
    });
    let (shutdown, handle) = spawn(
        transform_worker(
            log.clone(),
            probe.clone(),
            sink.clone(),
            transformed(transform),
            &MetricsCapture::new(),
        )
        .await,
    );
    wait_drained(&parking).await;
    stop(shutdown, handle).await;

    assert_eq!(visible_lsns(&sink), vec![0, 2]);
    assert_eq!(
        probe.calls(),
        vec![Call::Begin(1, vec![ids[0], ids[2]]), Call::Finish(1)]
    );
    let stones = tombstones(&parking).await;
    assert_eq!(stones.len(), 1);
    assert_eq!(stones[0].reason, "transform_skipped");
    assert_eq!(stones[0].log_offset, Offset(1));
}

#[tokio::test]
async fn eos_projected_record_shape() {
    let log = Arc::new(MemoryLog::new(1));
    append(log.as_ref(), vec![row(0, 1, Some(5))]).await;
    let sink = Arc::new(MemoryTxnSink::new());
    let transform = compile(TransformConfig {
        columns: vec![ColumnRule {
            tables: vec!["public.t".into()],
            include: None,
            exclude: vec!["secret".into()],
            rename: BTreeMap::new(),
            ..Default::default()
        }],
        route: [(
            "topic".to_owned(),
            "'cdc.' + schema + '.' + table".to_owned(),
        )]
        .into(),
        ..TransformConfig::default()
    });
    let (shutdown, handle) = spawn(
        transform_worker(
            log.clone(),
            Arc::new(MemoryParking::new()),
            sink.clone(),
            transformed(transform),
            &MetricsCapture::new(),
        )
        .await,
    );
    wait_committed(log.as_ref(), &sink, 1).await;
    stop(shutdown, handle).await;

    let visible = sink.visible(0);
    assert_eq!(visible.len(), 1);
    assert_eq!(
        visible[0].after,
        Some(Row(vec![Value::Int(1), Value::Int(5)]))
    );
    let names: Vec<&str> = visible[0]
        .schema
        .as_ref()
        .unwrap()
        .columns
        .iter()
        .map(|c| c.name.as_str())
        .collect();
    assert_eq!(names, vec!["id", "n"]);
    assert_eq!(n_of(&visible[0]), Some(5));
    let route = visible[0].route.as_ref().expect("routed");
    assert_eq!(route.text("topic"), Some("cdc.public.t"));
}

// Leased partitions (D5): an exactly_once partition moving between members of a cluster.

/// A lease handback that records `(epoch, released)` per call (`false`: relinquished).
#[derive(Default)]
struct Handback(Mutex<Vec<(u64, bool)>>);

impl walle_worker::LeaseHandback for Handback {
    fn release(&self, _: &walle_core::cluster::LeaseName, epoch: u64) {
        self.0.lock().unwrap().push((epoch, true));
    }

    fn relinquish(&self, _: &walle_core::cluster::LeaseName, epoch: u64, _: &str) {
        self.0.lock().unwrap().push((epoch, false));
    }
}

/// A member of the cluster holding partition 0 at `epoch` under a guard on its own clock.
struct Member {
    clock: Arc<walle_core::cluster::ManualClock>,
    control: walle_core::cluster::GuardControl,
    handback: Arc<Handback>,
    shutdown: CancellationToken,
    task: Handle,
}

impl Member {
    fn start(
        log: &Arc<MemoryLog>,
        parking: &Arc<MemoryParking>,
        sink: &Arc<MemoryTxnSink>,
        epoch: u64,
    ) -> Self {
        use walle_core::cluster::{GuardClock, LeaseGuard, LeaseName, ManualClock};
        let clock = Arc::new(ManualClock::new());
        let guard_clock: Arc<dyn GuardClock> = clock.clone();
        let (control, guard) = LeaseGuard::issue(
            LeaseName::Partition {
                pipeline: PIPELINE.into(),
                partition: 0,
            },
            epoch,
            guard_clock.now() + Duration::from_secs(3600),
            guard_clock,
        );
        let guards = tokio::sync::watch::channel(BTreeMap::from([("0".to_owned(), guard)])).1;
        let handback = Arc::new(Handback::default());
        let worker = eos_worker(
            log.clone(),
            parking.clone(),
            sink.clone(),
            WorkerConfig {
                assignment: Assignment::Leased {
                    member: format!("m{epoch}"),
                    guards,
                    handback: handback.clone(),
                },
                ..config()
            },
        );
        let (shutdown, task) = spawn(worker);
        Self {
            clock,
            control,
            handback,
            shutdown,
            task,
        }
    }

    /// Stalls this member past its guard's deadline.
    fn expire(&self) {
        self.clock.advance(Duration::from_secs(7200));
    }

    async fn handed_back(&self) -> (u64, bool) {
        wait_until(
            "the lease handed back",
            Duration::from_secs(3),
            async || !self.handback.0.lock().unwrap().is_empty(),
        )
        .await;
        let calls = self.handback.0.lock().unwrap().clone();
        assert_eq!(calls.len(), 1, "{calls:?}");
        calls[0]
    }

    async fn stop(self) {
        self.shutdown.cancel();
        tokio::time::timeout(Duration::from_secs(3), self.task)
            .await
            .expect("the worker stops")
            .unwrap()
            .unwrap();
    }
}

/// The partition moves four times: on a revoke, then twice by a stalled holder losing its guard
/// mid-transaction (once after its transaction committed at the sink, once before), and finally
/// to a member whose open reconciles what the stalled one left. Every change reaches the sink
/// exactly once, in order, and no stalled holder reopens.
#[tokio::test]
async fn eos_partition_moves_between_members_exactly_once() {
    let log = Arc::new(MemoryLog::new(1));
    let parking = Arc::new(MemoryParking::fenced_by(log.clone()));
    let sink = Arc::new(MemoryTxnSink::new());
    fill(log.as_ref(), &[1, 2, 3, 4, 5]).await;

    // A: delivers, then is revoked and releases.
    let a = Member::start(&log, &parking, &sink, 10);
    wait_committed(log.as_ref(), &sink, 5).await;
    a.control.request_revoke();
    assert_eq!(a.handed_back().await, (10, true));

    // B: delivers, then stalls after its transaction committed at the sink.
    fill(log.as_ref(), &[6, 7, 8, 9, 10]).await;
    let b = Member::start(&log, &parking, &sink, 20);
    wait_committed(log.as_ref(), &sink, 10).await;
    sink.script([TxnScript::CommitThenHang]);
    fill(log.as_ref(), &[11, 12, 13]).await;
    wait_until(
        "B's write committed at the sink",
        Duration::from_secs(3),
        async || sink.committed(0).map(|c| c.next) == Some(Offset(13)),
    )
    .await;
    let opens = sink.opens(0);
    b.expire();
    assert_eq!(b.handed_back().await, (20, false));
    assert_eq!(sink.opens(0), opens, "a lost holder does not reopen");
    assert_eq!(
        walle(log.as_ref()).await,
        Some(Offset(10)),
        "B's walle commit never landed"
    );

    // C: its open catches walle up to the sink, then it stalls before its transaction commits.
    let c = Member::start(&log, &parking, &sink, 30);
    wait_committed(log.as_ref(), &sink, 13).await;
    sink.script([TxnScript::Hang]);
    fill(log.as_ref(), &[14, 15]).await;
    // C's write hangs without committing.
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(sink.committed(0).map(|c| c.next), Some(Offset(13)));
    assert_eq!(visible_lsns(&sink), (0..13).collect::<Vec<_>>());
    let opens = sink.opens(0);
    c.expire();
    assert_eq!(c.handed_back().await, (30, false));
    assert_eq!(sink.opens(0), opens, "a lost holder does not reopen");

    // D: redoes C's batch.
    let d = Member::start(&log, &parking, &sink, 40);
    wait_committed(log.as_ref(), &sink, 15).await;
    assert_eq!(visible_lsns(&sink), (0..15).collect::<Vec<_>>());
    assert_eq!(sink.committed(0).map(|c| c.epoch), Some(40));
    for member in [a, b, c, d] {
        member.stop().await;
    }
}

/// A holder loses its guard during a parked redelivery's transaction, leaving its pending record:
/// the new owner's open settles it by the sink's seq and epoch (finished if that transaction
/// committed, abandoned and redelivered if not), so the parked change reaches the sink once.
#[tokio::test]
async fn eos_pending_redelivery_settled_by_new_owner() {
    for (script, committed) in [(TxnScript::CommitThenHang, true), (TxnScript::Hang, false)] {
        let log = Arc::new(MemoryLog::new(1));
        let parking = Arc::new(MemoryParking::fenced_by(log.clone()));
        let sink = Arc::new(MemoryTxnSink::new());
        fill(log.as_ref(), &[7, 8]).await;
        // An earlier owner (epoch 5) committed past both and parked key 7's change for retry.
        let earlier = ConsumerLease {
            member: "m5".into(),
            epoch: 5,
        };
        log.commit(&group(), &earlier, 0, Offset(2)).await.unwrap();
        sink.set_committed(
            0,
            Some(SinkCommit {
                next: Offset(2),
                seq: 1,
                epoch: 5,
                log: None,
            }),
        );
        let entry = NewParked {
            partition: 0,
            log_offset: Offset(0),
            group_key: group_key(7),
            change: change("s", 0, 7),
            status: ParkedStatus::Retrying,
            attempts: 1,
            next_attempt_at: Some(0),
            last_error: Some("down".into()),
            error_info: Default::default(),
        };
        parking.park(PIPELINE, vec![entry], 0, None).await.unwrap();

        sink.script([script]);
        let a = Member::start(&log, &parking, &sink, 10);
        wait_until(
            "A's redelivery record",
            Duration::from_secs(3),
            async || {
                parking
                    .pending_redelivery(PIPELINE, 0)
                    .await
                    .unwrap()
                    .is_some()
            },
        )
        .await;
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(
            sink.committed(0).map(|c| (c.seq, c.epoch)),
            Some(if committed { (2, 10) } else { (1, 5) })
        );
        a.expire();
        assert_eq!(a.handed_back().await, (10, false));
        let pending = parking.pending_redelivery(PIPELINE, 0).await.unwrap();
        assert_eq!(
            pending.map(|p| (p.seq, p.epoch)),
            Some((2, 10)),
            "left for B"
        );
        assert_eq!(sink.opens(0), 1, "A never reopened");

        let b = Member::start(&log, &parking, &sink, 20);
        wait_drained(&parking).await;
        wait_until("settled", Duration::from_secs(3), async || {
            parking
                .pending_redelivery(PIPELINE, 0)
                .await
                .unwrap()
                .is_none()
        })
        .await;
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(visible_lsns(&sink), vec![0], "committed: {committed}");
        assert_eq!(
            sink.committed(0).map(|c| (c.next, c.seq, c.epoch)),
            Some(if committed {
                (Offset(2), 2, 10)
            } else {
                (Offset(2), 2, 20)
            })
        );
        assert!(b.handback.0.lock().unwrap().is_empty());
        a.stop().await;
        b.stop().await;
    }
}

// Log identity (decisions L3, L6, L7): the start refuses a sink position of another walle log.

/// This test's walle log.
const LOG_A: LogId = LogId::from_u128(0xa);
/// Another walle log.
const LOG_B: LogId = LogId::from_u128(0xb);

/// A log with identity `LOG_A`. `legacy`: the groups it held when it gained its identity
/// (`None`: every group, as `MemoryLog::new`).
fn log_a(legacy: Option<&[&str]>) -> Arc<MemoryLog> {
    let groups = legacy.map(|g| g.iter().map(|s| (*s).to_owned()).collect::<BTreeSet<_>>());
    Arc::new(MemoryLog::new(1).with_identity(LOG_A, groups))
}

/// The remedy every refusal of a sink position ends with (E8).
const REMEDY: &str = "Give the pipeline a new sink position (Kafka: new \
                      `transactions.group_prefix` and `transactions.transactional_id_prefix`; \
                      NATS: a new `transactions.offsets_prefix`), then restart";

/// A sink *K* inside the log (here `W < K < end`, which would otherwise catch up) written by
/// another walle log is refused before anything is delivered or committed.
#[tokio::test]
async fn eos_sink_from_another_log_refuses_even_inside_the_log() {
    let log = log_a(None);
    fill(log.as_ref(), &[1, 2, 3, 4, 5, 6, 7, 8, 9, 10]).await;
    walle_commit(log.as_ref(), 2).await;
    let sink = Arc::new(MemoryTxnSink::new());
    sink.set_committed(0, Some(commit_in(LOG_B, 5, 3)));
    let probe = Probe::new(sink.clone(), log.clone());
    let (_shutdown, handle) = spawn(eos_worker(
        log.clone(),
        Arc::new(MemoryParking::new()),
        probe.clone(),
        config(),
    ));
    let error = stopped_with(handle).await;
    match &error {
        WorkerError::SinkLogMismatch {
            pipeline,
            partition,
            sink,
            sink_log,
            walle_log,
        } => assert_eq!(
            (pipeline.as_str(), *partition, *sink, *sink_log, *walle_log),
            (PIPELINE, 0, 5, LOG_B, LOG_A)
        ),
        other => panic!("expected SinkLogMismatch, got {other:?}"),
    }
    assert_eq!(
        error.to_string(),
        format!(
            "pipeline p, partition 0: the sink's committed position (offset 5) belongs to walle \
             log 00000000-0000-0000-0000-00000000000b, but this system DB's log is \
             00000000-0000-0000-0000-00000000000a (a new, moved or replaced system DB); \
             resuming at it would skip or misattribute entries; nothing was delivered. {REMEDY}"
        )
    );
    assert!(probe.writes().is_empty(), "nothing was delivered");
    assert_eq!(sink.committed(0), Some(commit_in(LOG_B, 5, 3)));
    assert_eq!(
        walle(log.as_ref()).await,
        Some(Offset(2)),
        "nothing committed"
    );
}

/// L6, step 1: a mismatched identity explains a divergence, so it is reported first.
#[tokio::test]
async fn eos_identity_mismatch_is_reported_before_divergence() {
    let log = log_a(None);
    fill(log.as_ref(), &[1, 2, 3, 4, 5, 6, 7, 8, 9, 10]).await;
    walle_commit(log.as_ref(), 6).await;
    let sink = Arc::new(MemoryTxnSink::new());
    sink.set_committed(0, Some(commit_in(LOG_B, 2, 1)));
    let (_shutdown, handle) = spawn(eos_worker(
        log.clone(),
        Arc::new(MemoryParking::new()),
        sink.clone(),
        config(),
    ));
    match stopped_with(handle).await {
        WorkerError::SinkLogMismatch {
            sink: 2,
            sink_log: LOG_B,
            walle_log: LOG_A,
            ..
        } => {}
        other => panic!("expected SinkLogMismatch, got {other:?}"),
    }
    assert!(sink.writes().is_empty());
    assert_eq!(walle(log.as_ref()).await, Some(Offset(6)));
}

/// L3: an unidentified *K* of a group the log held when it gained its identity is this log's:
/// the worker resumes at it, and its first transaction stamps the identity.
#[tokio::test]
async fn eos_unidentified_position_on_a_legacy_group_resumes_and_stamps() {
    let log = log_a(Some(&["g"]));
    fill(log.as_ref(), &[1, 2, 3, 4, 5, 6, 7, 8, 9, 10]).await;
    let sink = Arc::new(MemoryTxnSink::new());
    sink.set_committed(0, Some(commit(5, 2)));
    let probe = Probe::new(sink.clone(), log.clone());
    let (shutdown, handle) = spawn(eos_worker(
        log.clone(),
        Arc::new(MemoryParking::new()),
        probe.clone(),
        config(),
    ));
    wait_committed(log.as_ref(), &sink, 10).await;
    stop(shutdown, handle).await;

    assert_eq!(visible_lsns(&sink), vec![5, 6, 7, 8, 9]);
    assert_eq!(probe.writes()[0].commit, commit_in(LOG_A, 10, 3));
    assert_eq!(sink.committed(0), Some(commit_in(LOG_A, 10, 3)));
}

/// L3: an unidentified *K* of a group the log did not hold when it gained its identity may be
/// another log's: refused before anything is delivered or committed.
#[tokio::test]
async fn eos_unidentified_position_on_a_new_group_refuses() {
    let log = log_a(Some(&[]));
    fill(log.as_ref(), &[1, 2, 3, 4, 5, 6, 7, 8, 9, 10]).await;
    walle_commit(log.as_ref(), 2).await;
    let sink = Arc::new(MemoryTxnSink::new());
    sink.set_committed(0, Some(commit(5, 2)));
    let probe = Probe::new(sink.clone(), log.clone());
    let (_shutdown, handle) = spawn(eos_worker(
        log.clone(),
        Arc::new(MemoryParking::new()),
        probe.clone(),
        config(),
    ));
    let error = stopped_with(handle).await;
    match &error {
        WorkerError::SinkPositionUnidentified {
            pipeline,
            partition,
            sink,
            walle_log,
        } => assert_eq!(
            (pipeline.as_str(), *partition, *sink, *walle_log),
            (PIPELINE, 0, 5, LOG_A)
        ),
        other => panic!("expected SinkPositionUnidentified, got {other:?}"),
    }
    assert_eq!(
        error.to_string(),
        format!(
            "pipeline p, partition 0: the sink's committed position (offset 5) was written \
             before walle recorded log identities, and walle log \
             00000000-0000-0000-0000-00000000000a did not hold this pipeline's offsets when it \
             gained its identity (a new or replaced system DB); resuming at it could skip \
             entries; nothing was delivered. {REMEDY}"
        )
    );
    assert!(probe.writes().is_empty(), "nothing was delivered");
    assert_eq!(sink.committed(0), Some(commit(5, 2)));
    assert_eq!(
        walle(log.as_ref()).await,
        Some(Offset(2)),
        "nothing committed"
    );
}

/// L6, step 3 before step 4: an unidentified *K* past the log's end gets E8's error.
#[tokio::test]
async fn eos_unidentified_position_past_the_end_still_reports_sink_ahead() {
    let log = log_a(Some(&[]));
    fill(log.as_ref(), &[1, 2, 3, 4, 5, 6, 7, 8, 9, 10]).await;
    let sink = Arc::new(MemoryTxnSink::new());
    sink.set_committed(0, Some(commit(100, 2)));
    let (_shutdown, handle) = spawn(eos_worker(
        log.clone(),
        Arc::new(MemoryParking::new()),
        sink.clone(),
        config(),
    ));
    match stopped_with(handle).await {
        WorkerError::SinkAheadOfLog {
            sink: 100, end: 10, ..
        } => {}
        other => panic!("expected SinkAheadOfLog, got {other:?}"),
    }
    assert!(sink.writes().is_empty());
}

/// A restart resumes at the position its own log stamped, on a group the log did not hold when
/// it gained its identity: every entry is delivered once.
#[tokio::test]
async fn eos_restart_with_the_same_identity_resumes() {
    let log = log_a(Some(&[]));
    fill(log.as_ref(), &[1, 2, 3]).await;
    let sink = Arc::new(MemoryTxnSink::new());
    let (shutdown, handle) = spawn(eos_worker(
        log.clone(),
        Arc::new(MemoryParking::new()),
        sink.clone(),
        config(),
    ));
    wait_committed(log.as_ref(), &sink, 3).await;
    stop(shutdown, handle).await;
    assert_eq!(sink.committed(0).and_then(|c| c.log), Some(LOG_A));

    fill(log.as_ref(), &[4, 5]).await;
    let (shutdown, handle) = spawn(eos_worker(
        log.clone(),
        Arc::new(MemoryParking::new()),
        sink.clone(),
        config(),
    ));
    wait_committed(log.as_ref(), &sink, 5).await;
    stop(shutdown, handle).await;
    assert_eq!(visible_lsns(&sink), vec![0, 1, 2, 3, 4]);
    assert_eq!(sink.committed(0).and_then(|c| c.log), Some(LOG_A));
}

/// Review Focus 4: one run starts with no sink commit, skips a trimmed range (`discard: old`),
/// delivers a batch with a rejected change (parked dead, its key's next change parked behind
/// it) and redelivers both after an operator retry. Every commit the sink is handed carries the
/// log's identity.
#[tokio::test]
async fn eos_every_commit_carries_the_log_identity() {
    let log = log_a(None);
    fill(log.as_ref(), &[1, 2, 3, 4, 5]).await;
    walle_commit(log.as_ref(), 0).await;
    log.raise_floors(
        "g",
        &[FloorRaise {
            group: "g".into(),
            partition: 0,
            to: Offset(5),
            reason: LimitKind::Messages,
        }],
    )
    .await
    .unwrap()
    .unwrap();
    let trimmed = log
        .trim(log.default_physical(0).await, Duration::ZERO, 100, None)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(trimmed.start, Offset(5));
    fill(log.as_ref(), &[1, 1, 1]).await;
    let parking = Arc::new(MemoryParking::new());
    let sink = Arc::new(MemoryTxnSink::new());
    sink.reject_if(|c| lsn_of(c) == 6);
    let probe = Probe::new(sink.clone(), log.clone());
    let worker = eos_worker(
        log.clone(),
        parking.clone(),
        probe.clone(),
        with_exhausted(Exhausted::Block),
    )
    .with_retention(log.clone());
    let (shutdown, handle) = spawn(worker);
    wait_committed(log.as_ref(), &sink, 8).await;
    assert_eq!(
        parked(&parking).await,
        vec![
            (group_key(1), 6, ParkedStatus::Dead),
            (group_key(1), 7, ParkedStatus::Retrying),
        ]
    );
    sink.reject_if(|_| false);
    let id = id_at(&parking, 6).await;
    assert_eq!(
        parking.retry_now(PIPELINE, Some(&[id]), 0).await.unwrap(),
        1
    );
    wait_drained(&parking).await;
    stop(shutdown, handle).await;

    assert_eq!(visible_lsns(&sink), vec![5, 6, 7]);
    let writes = probe.writes();
    let shapes: Vec<(Vec<u64>, u64)> = writes
        .iter()
        .map(|w| (w.lsns.clone(), w.commit.next.0))
        .collect();
    assert_eq!(shapes[0], (vec![], 5), "the skip comes first: {shapes:?}");
    assert!(
        shapes.contains(&(vec![5, 7], 8)) || shapes.contains(&(vec![5], 8)),
        "the log batch: {shapes:?}"
    );
    assert_eq!(
        shapes.last(),
        Some(&(vec![6, 7], 8)),
        "the redelivery: {shapes:?}"
    );
    for write in &writes {
        assert_eq!(write.commit.log, Some(LOG_A), "{write:?}");
    }
    assert_eq!(sink.committed(0).and_then(|c| c.log), Some(LOG_A));
}

/// Reports every committed state without its log identity, as a sink would that lost it.
struct ForgetfulSink {
    inner: Arc<MemoryTxnSink>,
}

#[async_trait]
impl TransactionalSink for ForgetfulSink {
    fn kind(&self) -> &'static str {
        self.inner.kind()
    }

    async fn open(
        &self,
        partition: u32,
    ) -> Result<(Box<dyn SinkSession>, Option<SinkCommit>), SinkError> {
        let (session, committed) = self.inner.open(partition).await?;
        Ok((session, committed.map(|c| SinkCommit { log: None, ..c })))
    }
}

/// Review Focus 3: a reopen after an `Unknown` outcome compares the position and epoch only.
/// The reopen reports this worker's commit without its identity; it still counts as committed,
/// and the run goes on with no duplicate and no error.
#[tokio::test(start_paused = true)]
async fn eos_unknown_outcome_reopen_keeps_running() {
    let log = log_a(None);
    fill(log.as_ref(), &[1, 2, 3, 4, 5]).await;
    let sink = Arc::new(MemoryTxnSink::new());
    sink.script([TxnScript::UnknownCommitted]);
    let forgetful = Arc::new(ForgetfulSink {
        inner: sink.clone(),
    });
    let (shutdown, handle) = spawn(eos_worker(
        log.clone(),
        Arc::new(MemoryParking::new()),
        forgetful,
        config(),
    ));
    wait_committed(log.as_ref(), &sink, 5).await;
    assert_eq!(sink.opens(0), 2, "reopened once");
    fill(log.as_ref(), &[6, 7]).await;
    wait_committed(log.as_ref(), &sink, 7).await;
    assert!(!handle.is_finished(), "the run goes on");
    stop(shutdown, handle).await;

    assert_eq!(visible_lsns(&sink), vec![0, 1, 2, 3, 4, 5, 6]);
    assert_eq!(sink.writes().get("committed"), Some(&2));
    assert_eq!(sink.committed(0), Some(commit_in(LOG_A, 7, 2)));
}

/// L6, step 4 with `K == W`: an unidentified *K* on a group the log did not hold when it gained
/// its identity is refused even though it matches walle's offset.
#[tokio::test]
async fn eos_unidentified_position_at_walle_on_a_new_group_refuses() {
    let log = log_a(Some(&[]));
    fill(log.as_ref(), &[1, 2, 3, 4, 5]).await;
    walle_commit(log.as_ref(), 2).await;
    let sink = Arc::new(MemoryTxnSink::new());
    sink.set_committed(0, Some(commit(2, 1)));
    let probe = Probe::new(sink.clone(), log.clone());
    let (_shutdown, handle) = spawn(eos_worker(
        log.clone(),
        Arc::new(MemoryParking::new()),
        probe.clone(),
        config(),
    ));
    match stopped_with(handle).await {
        WorkerError::SinkPositionUnidentified {
            sink: 2,
            walle_log: LOG_A,
            ..
        } => {}
        other => panic!("expected SinkPositionUnidentified, got {other:?}"),
    }
    assert!(probe.writes().is_empty(), "nothing was delivered");
    assert_eq!(sink.committed(0), Some(commit(2, 1)));
    assert_eq!(
        walle(log.as_ref()).await,
        Some(Offset(2)),
        "nothing committed"
    );
}

// ---------------------------------------------------------------------------------------------
// Fan-out under exactly_once (T6): the outputs of one input are one unit, in its slot, and a
// transaction holds at most `max_batch` outputs.

/// Registers `public.orders (id key, items, secret)` as version 1, next to `public.t`.
async fn orders_registry() -> Arc<MemorySchemaRegistry> {
    let registry = registry().await;
    let column = |name: &str, type_name: &str, key: Option<u16>| Column {
        name: name.into(),
        type_name: type_name.into(),
        nullable: key.is_none(),
        key_ordinal: key,
        source: serde_json::Value::Null,
    };
    let version = registry
        .register(NewSchema {
            source_id: SourceId::from("s"),
            namespace: "public".into(),
            table: "orders".into(),
            columns: vec![
                column("id", "int8", Some(1)),
                column("items", "int8[]", None),
                column("secret", "text", None),
            ],
            first_position: Position::postgres(0, 0),
        })
        .await
        .unwrap()
        .version;
    assert_eq!(version, 1);
    registry
}

/// A `public.orders` insert of `key` whose `after.items` is `items`.
fn order(lsn: u64, key: i64, items: &[i64]) -> Change {
    Change {
        table: "orders".into(),
        after: Some(Row(vec![
            Value::Int(key),
            Value::Array(items.iter().map(|i| Value::Int(*i)).collect()),
            Value::Text("s3cret".into()),
        ])),
        ..change("s", lsn, key)
    }
}

/// `config()` exploding `after.items` of `public.orders` into `item`, with `max_batch`.
fn exploding(max_batch: usize) -> WorkerConfig {
    let transform = compile(TransformConfig {
        columns: vec![ColumnRule {
            tables: vec!["public.orders".into()],
            explode: Some(ExplodeSpec {
                expr: "after.items".into(),
                r#as: "item".into(),
            }),
            ..ColumnRule::default()
        }],
        ..TransformConfig::default()
    });
    WorkerConfig {
        max_batch,
        ..transformed(transform)
    }
}

/// An exactly_once worker with `orders_registry()`'s schemas and metrics into `capture`.
async fn fanout_worker(
    log: Arc<dyn LogStore>,
    parking: Arc<dyn ParkingStore>,
    sink: Arc<dyn TransactionalSink>,
    config: WorkerConfig,
    capture: &MetricsCapture,
) -> Worker {
    Worker::exactly_once(log, parking, orders_registry().await, sink, config)
        .with_metrics(WorkerMetrics::new(&capture.meter()))
}

/// The `item` column an exploded output carries (the last of `after`).
fn item_of(c: &Change) -> i64 {
    match c.after.as_ref().unwrap().0.last() {
        Some(Value::Int(item)) => *item,
        other => panic!("unexpected item {other:?}"),
    }
}

/// `(lsn, output_index, item)` of each change.
fn slots(changes: &[Change]) -> Vec<Slot> {
    changes
        .iter()
        .map(|c| (lsn_of(c), c.output_index, item_of(c)))
        .collect()
}

/// `(lsn, output_index, item)` of one output.
type Slot = (u64, u32, i64);

/// One `write_fenced` call: its commit's `next` and `seq`, the slots it carried and the fencing
/// offset of each.
type Written = (u64, u64, Vec<Slot>, Vec<u64>);

/// Every `write_fenced` call, in order.
fn txns(sink: &MemoryTxnSink) -> Vec<Written> {
    sink.deliveries()
        .into_iter()
        .map(|(commit, d)| (commit.next.0, commit.seq, slots(&d.changes), d.offsets))
        .collect()
}

/// Review focus 1: the sink rejects A1 of A0 A1 A2 B0. A is parked dead once, as read (R2), and
/// the rewrite carries B0 alone: no sibling of A reaches the sink.
#[tokio::test]
async fn eos_rejected_output_rejects_siblings() {
    let log = Arc::new(MemoryLog::new(1));
    append(
        log.as_ref(),
        vec![order(0, 1, &[10, 11, 12]), order(1, 2, &[20])],
    )
    .await;
    let parking = Arc::new(MemoryParking::new());
    let sink = Arc::new(MemoryTxnSink::new());
    sink.reject_if(|c| lsn_of(c) == 0 && c.output_index == 1);
    let capture = MetricsCapture::new();
    let mut cfg = exploding(WorkerConfig::DEFAULT_MAX_BATCH);
    cfg.failure.exhausted = Exhausted::Block;
    let (shutdown, handle) =
        spawn(fanout_worker(log.clone(), parking.clone(), sink.clone(), cfg, &capture).await);
    wait_committed(log.as_ref(), &sink, 2).await;
    stop(shutdown, handle).await;

    let a = order(0, 1, &[]).group_key();
    assert_eq!(parked(&parking).await, vec![(a, 0, ParkedStatus::Dead)]);
    let entry = &all_parked(&parking).await[0];
    assert_eq!(entry.attempts, 1);
    assert_eq!(entry.last_error.as_deref(), Some("rejected by the sink"));
    assert_eq!(entry.change, order(0, 1, &[10, 11, 12]), "parked as read");
    let log_id = identity_of(log.as_ref()).await;
    assert_eq!(
        txns(&sink),
        vec![
            (
                2,
                1,
                vec![(0, 0, 10), (0, 1, 11), (0, 2, 12), (1, 0, 20)],
                vec![0, 0, 0, 1]
            ),
            (2, 1, vec![(1, 0, 20)], vec![1]),
        ]
    );
    assert_eq!(slots(&sink.visible(0)), vec![(1, 0, 20)]);
    assert_eq!(sink.committed(0), Some(commit_in(log_id, 2, 1)));
    let snapshot = capture.collect().await;
    assert_eq!(
        snapshot.counter(
            "walle.parked",
            &[("pipeline", PIPELINE), ("status", "dead")]
        ),
        Some(1.0)
    );
}

/// A0 A1 A2 B0 commit in one transaction whose offset is past B; a restart redelivers nothing.
#[tokio::test]
async fn eos_fanout_commit_offset_past_input() {
    let log = Arc::new(MemoryLog::new(1));
    append(
        log.as_ref(),
        vec![order(0, 1, &[10, 11, 12]), order(1, 2, &[20])],
    )
    .await;
    let parking = Arc::new(MemoryParking::new());
    let sink = Arc::new(MemoryTxnSink::new());
    let capture = MetricsCapture::new();
    let cfg = || exploding(WorkerConfig::DEFAULT_MAX_BATCH);
    let (shutdown, handle) =
        spawn(fanout_worker(log.clone(), parking.clone(), sink.clone(), cfg(), &capture).await);
    wait_committed(log.as_ref(), &sink, 2).await;
    stop(shutdown, handle).await;
    let log_id = identity_of(log.as_ref()).await;
    assert_eq!(sink.committed(0), Some(commit_in(log_id, 2, 1)));
    assert_eq!(
        txns(&sink),
        vec![(
            2,
            1,
            vec![(0, 0, 10), (0, 1, 11), (0, 2, 12), (1, 0, 20)],
            vec![0, 0, 0, 1]
        )]
    );

    let (shutdown, handle) =
        spawn(fanout_worker(log.clone(), parking.clone(), sink.clone(), cfg(), &capture).await);
    wait_until("the restart opened", Duration::from_secs(2), async || {
        sink.opens(0) == 2
    })
    .await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    stop(shutdown, handle).await;
    assert_eq!(txns(&sink).len(), 1, "nothing redelivered");
    assert_eq!(sink.visible(0).len(), 4);
    assert_eq!(sink.committed(0), Some(commit_in(log_id, 2, 1)));
    assert!(all_parked(&parking).await.is_empty());
}

/// A parked A redelivered on the retry path is written as A0 A1 A2 in one transaction that moves
/// *S* only.
#[tokio::test]
async fn eos_retry_path_fanout() {
    let log = Arc::new(MemoryLog::new(1));
    append(log.as_ref(), vec![order(0, 1, &[10, 11, 12])]).await;
    walle_commit(log.as_ref(), 1).await;
    let parking = Arc::new(MemoryParking::new());
    park_due_change(&parking, order(0, 1, &[10, 11, 12]), 1).await;
    let sink = Arc::new(MemoryTxnSink::new());
    sink.set_committed(0, Some(commit(1, 0)));
    let capture = MetricsCapture::new();
    let (shutdown, handle) = spawn(
        fanout_worker(
            log.clone(),
            parking.clone(),
            sink.clone(),
            exploding(WorkerConfig::DEFAULT_MAX_BATCH),
            &capture,
        )
        .await,
    );
    wait_drained(&parking).await;
    stop(shutdown, handle).await;

    assert_eq!(
        txns(&sink),
        vec![(
            1,
            1,
            vec![(0, 0, 10), (0, 1, 11), (0, 2, 12)],
            vec![0, 0, 0]
        )]
    );
    assert_eq!(slots(&sink.visible(0)).len(), 3);
    let snapshot = capture.collect().await;
    assert_eq!(
        snapshot.counter(
            "walle.retries",
            &[("pipeline", PIPELINE), ("outcome", "ok")]
        ),
        Some(1.0),
        "one retry per parked input"
    );
}

/// R10: a transaction carries at most `max_batch` outputs. Inputs are taken in order while their
/// outputs fit; *K* moves past those only, and the rest goes in the next transaction.
#[tokio::test]
async fn eos_fanout_transaction_capped_at_max_batch() {
    let log = Arc::new(MemoryLog::new(1));
    // With a commit timestamp, so read and delivery latencies are sampled.
    let timed = |c: Change| Change {
        txn: Some(Txn {
            id: 1,
            commit_ts: 1,
            seq: 0,
            last: true,
        }),
        ..c
    };
    append(
        log.as_ref(),
        vec![
            timed(order(0, 1, &[10, 11, 12])),
            timed(order(1, 2, &[20, 21])),
            timed(order(2, 3, &[30])),
        ],
    )
    .await;
    let parking = Arc::new(MemoryParking::new());
    let sink = Arc::new(MemoryTxnSink::new());
    let capture = MetricsCapture::new();
    let (shutdown, handle) = spawn(
        fanout_worker(
            log.clone(),
            parking.clone(),
            sink.clone(),
            exploding(4),
            &capture,
        )
        .await,
    );
    wait_committed(log.as_ref(), &sink, 3).await;
    stop(shutdown, handle).await;

    assert_eq!(
        txns(&sink),
        vec![
            (
                1,
                1,
                vec![(0, 0, 10), (0, 1, 11), (0, 2, 12)],
                vec![0, 0, 0]
            ),
            (
                3,
                2,
                vec![(1, 0, 20), (1, 1, 21), (2, 0, 30)],
                vec![1, 1, 2]
            ),
        ]
    );
    let snapshot = capture.collect().await;
    assert_eq!(
        snapshot.histogram_count("walle.worker.read.latency", &[("pipeline", PIPELINE)]),
        Some(3),
        "each input read once, its tail not again"
    );
    let sink_attrs = [("pipeline", PIPELINE), ("sink", "memory_txn")];
    assert_eq!(
        snapshot.histogram_count("walle.delivery.latency", &sink_attrs),
        Some(3),
        "one delivery latency per input"
    );
    assert_eq!(
        snapshot.counter(
            "walle.deliveries",
            &[
                ("pipeline", PIPELINE),
                ("sink", "memory_txn"),
                ("outcome", "ok")
            ]
        ),
        Some(6.0),
        "deliveries count messages"
    );
}

/// R10: an input whose own outputs exceed `max_batch` fails (stage `compute`) and is handled per
/// `on_transform_error`; the rest of the batch is delivered.
#[tokio::test]
async fn eos_fanout_over_max_batch_fails() {
    let log = Arc::new(MemoryLog::new(1));
    append(
        log.as_ref(),
        vec![order(0, 1, &[10, 11, 12]), order(1, 2, &[20])],
    )
    .await;
    let parking = Arc::new(MemoryParking::new());
    let sink = Arc::new(MemoryTxnSink::new());
    let capture = MetricsCapture::new();
    let (shutdown, handle) = spawn(
        fanout_worker(
            log.clone(),
            parking.clone(),
            sink.clone(),
            exploding(2),
            &capture,
        )
        .await,
    );
    wait_committed(log.as_ref(), &sink, 2).await;
    stop(shutdown, handle).await;

    let a = order(0, 1, &[]).group_key();
    assert_eq!(parked(&parking).await, vec![(a, 0, ParkedStatus::Dead)]);
    let entry = &all_parked(&parking).await[0];
    assert_eq!(
        entry.last_error.as_deref(),
        Some("compute: fan-out of 3 outputs exceeds max_batch 2")
    );
    assert_eq!(entry.error_info, ErrorInfo::transform());
    assert_eq!(slots(&sink.visible(0)), vec![(1, 0, 20)]);
    let snapshot = capture.collect().await;
    assert_eq!(transform_errors(&snapshot, "compute", "dead"), Some(1.0));
}

/// R10 on the retry path: due A (3 outputs) and B (2 outputs) under `max_batch: 4` are
/// redelivered in two transactions, A then B.
#[tokio::test]
async fn eos_retry_path_fanout_capped_at_max_batch() {
    let log = Arc::new(MemoryLog::new(1));
    let changes = vec![order(0, 1, &[10, 11, 12]), order(1, 2, &[20, 21])];
    append(log.as_ref(), changes.clone()).await;
    walle_commit(log.as_ref(), 2).await;
    let parking = Arc::new(MemoryParking::new());
    for c in changes {
        park_due_change(&parking, c, 1).await;
    }
    let sink = Arc::new(MemoryTxnSink::new());
    sink.set_committed(0, Some(commit(2, 0)));
    let capture = MetricsCapture::new();
    let (shutdown, handle) = spawn(
        fanout_worker(
            log.clone(),
            parking.clone(),
            sink.clone(),
            exploding(4),
            &capture,
        )
        .await,
    );
    wait_drained(&parking).await;
    stop(shutdown, handle).await;

    assert_eq!(
        txns(&sink),
        vec![
            (
                2,
                1,
                vec![(0, 0, 10), (0, 1, 11), (0, 2, 12)],
                vec![0, 0, 0]
            ),
            (2, 2, vec![(1, 0, 20), (1, 1, 21)], vec![1, 1]),
        ]
    );
}

/// `walle.transform.outputs` of the exploding rule (`columns[0]`).
fn rule_outputs(snapshot: &Snapshot) -> Option<f64> {
    snapshot.counter(
        "walle.transform.outputs",
        &[("pipeline", PIPELINE), ("function", "columns[0]")],
    )
}

/// R10 transforms lazily: each write transforms its inputs in order and stops at the first whose
/// outputs do not fit, so the tail past the cut is not transformed until the write that takes it.
/// Four inputs of 3 outputs under `max_batch: 4` take four writes, each transforming its input
/// and, at most, the next one (the cut): 7 inputs transformed, 21 outputs, never the whole tail
/// (eagerly, 4 + 3 + 2 + 1 inputs: 30 outputs).
#[tokio::test]
async fn eos_fanout_transform_stops_at_the_cut() {
    let log = Arc::new(MemoryLog::new(1));
    append(
        log.as_ref(),
        (0..4)
            .map(|i| order(i, i as i64 + 1, &[10, 11, 12]))
            .collect(),
    )
    .await;
    let parking = Arc::new(MemoryParking::new());
    let sink = Arc::new(MemoryTxnSink::new());
    let capture = MetricsCapture::new();
    let (shutdown, handle) = spawn(
        fanout_worker(
            log.clone(),
            parking.clone(),
            sink.clone(),
            exploding(4),
            &capture,
        )
        .await,
    );
    wait_committed(log.as_ref(), &sink, 4).await;
    stop(shutdown, handle).await;

    let written: Vec<(u64, usize)> = txns(&sink)
        .into_iter()
        .map(|(next, _, slots, _)| (next, slots.len()))
        .collect();
    assert_eq!(written, vec![(1, 3), (2, 3), (3, 3), (4, 3)]);
    let snapshot = capture.collect().await;
    assert_eq!(rule_outputs(&snapshot), Some(21.0));
    assert_eq!(
        snapshot.histogram_count(
            "walle.transform.duration",
            &[("pipeline", PIPELINE), ("function", "columns[0]")]
        ),
        Some(4),
        "one sample per batch"
    );
}

/// A (key 1, 3 outputs), B (key 2), then A' (key 1) in one batch; the sink rejects A1.
async fn rejected_fanout(exhausted: Exhausted) -> (Arc<MemoryParking>, Arc<MemoryTxnSink>) {
    let log = Arc::new(MemoryLog::new(1));
    append(
        log.as_ref(),
        vec![
            order(0, 1, &[10, 11, 12]),
            order(1, 2, &[20]),
            order(2, 1, &[30]),
        ],
    )
    .await;
    let parking = Arc::new(MemoryParking::new());
    let sink = Arc::new(MemoryTxnSink::new());
    sink.reject_if(|c| lsn_of(c) == 0 && c.output_index == 1);
    let capture = MetricsCapture::new();
    let mut cfg = exploding(WorkerConfig::DEFAULT_MAX_BATCH);
    cfg.failure.exhausted = exhausted;
    let (shutdown, handle) =
        spawn(fanout_worker(log.clone(), parking.clone(), sink.clone(), cfg, &capture).await);
    wait_committed(log.as_ref(), &sink, 3).await;
    stop(shutdown, handle).await;
    let entry = &all_parked(&parking).await[0];
    assert_eq!(entry.log_offset, Offset(0));
    assert_eq!(entry.status, ParkedStatus::Dead);
    assert_eq!(entry.attempts, 1, "A is marked dead once");
    assert_eq!(entry.change, order(0, 1, &[10, 11, 12]), "parked as read");
    (parking, sink)
}

/// Under `exhausted: skip` a later change of A's key in the same batch is delivered.
#[tokio::test]
async fn eos_rejected_fanout_dead_skips() {
    let (parking, sink) = rejected_fanout(Exhausted::Skip).await;
    let a = order(0, 1, &[]).group_key();
    assert_eq!(parked(&parking).await, vec![(a, 0, ParkedStatus::Dead)]);
    assert_eq!(slots(&sink.visible(0)), vec![(1, 0, 20), (2, 0, 30)]);
}

/// Under `exhausted: block` a later change of A's key is parked behind A, not delivered.
#[tokio::test]
async fn eos_rejected_fanout_blocks_follower() {
    let (parking, sink) = rejected_fanout(Exhausted::Block).await;
    let a = order(0, 1, &[]).group_key();
    assert_eq!(
        parked(&parking).await,
        vec![
            (a.clone(), 0, ParkedStatus::Dead),
            (a, 2, ParkedStatus::Retrying),
        ]
    );
    assert_eq!(slots(&sink.visible(0)), vec![(1, 0, 20)]);
}

/// A parked, fanned-out A redelivered on the retry path, with A2 rejected: A is marked dead once,
/// `walle.retries` counts one entry, and no output of A is committed.
#[tokio::test]
async fn eos_retry_path_fanout_rejected() {
    let log = Arc::new(MemoryLog::new(1));
    append(log.as_ref(), vec![order(0, 1, &[10, 11, 12])]).await;
    walle_commit(log.as_ref(), 1).await;
    let parking = Arc::new(MemoryParking::new());
    park_due_change(&parking, order(0, 1, &[10, 11, 12]), 1).await;
    let sink = Arc::new(MemoryTxnSink::new());
    sink.set_committed(0, Some(commit(1, 0)));
    sink.reject_if(|c| lsn_of(c) == 0 && c.output_index == 2);
    let capture = MetricsCapture::new();
    let (shutdown, handle) = spawn(
        fanout_worker(
            log.clone(),
            parking.clone(),
            sink.clone(),
            exploding(WorkerConfig::DEFAULT_MAX_BATCH),
            &capture,
        )
        .await,
    );
    wait_until("A marked dead", Duration::from_secs(3), async || {
        all_parked(&parking)
            .await
            .first()
            .is_some_and(|e| e.status == ParkedStatus::Dead)
            && pending(&parking).await.is_none()
    })
    .await;
    stop(shutdown, handle).await;

    let a = order(0, 1, &[]).group_key();
    assert_eq!(parked(&parking).await, vec![(a, 0, ParkedStatus::Dead)]);
    let entry = &all_parked(&parking).await[0];
    assert_eq!(entry.attempts, 2, "one attempt charged");
    assert_eq!(entry.last_error.as_deref(), Some("rejected by the sink"));
    let written = txns(&sink);
    assert_eq!(
        written[0].2,
        vec![(0, 0, 10), (0, 1, 11), (0, 2, 12)],
        "A's outputs in one transaction"
    );
    assert!(sink.visible(0).is_empty(), "no output of A committed");
    let snapshot = capture.collect().await;
    let retries = |outcome| {
        snapshot.counter(
            "walle.retries",
            &[("pipeline", PIPELINE), ("outcome", outcome)],
        )
    };
    assert_eq!(retries("fatal"), Some(1.0), "one retry per parked input");
    assert_eq!(retries("ok"), None);
    assert_eq!(retries("retryable"), None);
    assert_eq!(
        rule_outputs(&snapshot),
        Some(3.0),
        "retry path records rules"
    );
}

// ---------------------------------------------------------------------------------------------
// SQL enrichment under exactly_once: a lookup error makes the write a retry (nothing written,
// parked or committed; K stays), after the backoff a sink transaction retry waits.

/// The `label` enrichment of `public.t`, joined on `after.n`.
fn labelled(required: bool) -> TransformConfig {
    TransformConfig {
        enrich: vec![EnrichConfig {
            name: "label".into(),
            tables: vec!["public.t".into()],
            query: "SELECT id, label FROM labels WHERE id = ANY($1::int8[])".into(),
            key: "id".into(),
            join_on: "after.n".into(),
            required,
            dsn: None,
            timeout: EnrichConfig::default_timeout(),
            max_connections: EnrichConfig::default_max_connections(),
        }],
        ..TransformConfig::default()
    }
}

fn lookup_down() -> EnrichError {
    EnrichError {
        kind: EnrichErrorKind::Connect,
        message: "connection refused".into(),
    }
}

/// What the sink had when one lookup started.
#[derive(Debug, Clone)]
struct Lookup {
    at: tokio::time::Instant,
    /// Transactions written so far.
    writes: usize,
    committed: Option<SinkCommit>,
}

/// Wraps a `MemoryEnricher` (labels 1 and 2) and records, at every lookup, the time and what the
/// sink had (through `txn`).
struct EnrichProbe {
    inner: MemoryEnricher,
    txn: Arc<Probe>,
    lookups: Mutex<Vec<Lookup>>,
}

impl EnrichProbe {
    fn new(txn: Arc<Probe>) -> Arc<Self> {
        let inner = MemoryEnricher::new();
        inner.insert("label", "1", serde_json::json!({"id": 1, "label": "one"}));
        inner.insert("label", "2", serde_json::json!({"id": 2, "label": "two"}));
        Arc::new(Self {
            inner,
            txn,
            lookups: Mutex::default(),
        })
    }

    fn lookups(&self) -> Vec<Lookup> {
        self.lookups.lock().unwrap().clone()
    }
}

#[async_trait]
impl Enricher for EnrichProbe {
    async fn lookup(
        &self,
        name: &str,
        keys: &[String],
    ) -> Result<std::collections::HashMap<String, serde_json::Value>, EnrichError> {
        self.lookups.lock().unwrap().push(Lookup {
            at: tokio::time::Instant::now(),
            writes: self.txn.writes().len(),
            committed: self.txn.inner.committed(0),
        });
        self.inner.lookup(name, keys).await
    }
}

fn enriching(transform: TransformConfig, enricher: &Arc<EnrichProbe>) -> WorkerConfig {
    WorkerConfig {
        enricher: Some(Arc::clone(enricher) as _),
        ..transformed(compile(transform))
    }
}

/// The `label` of a change's enrichment, or `None` for a null row.
fn label_of(c: &Change) -> Option<String> {
    let enriched = c.enriched.as_ref().expect("the change is enriched");
    let row = enriched.get("label").expect("an entry for `label`");
    row.as_ref()
        .map(|r| r["label"].as_str().unwrap().to_owned())
}

fn enrich_errors(snapshot: &Snapshot) -> Option<f64> {
    snapshot.counter(
        "walle.enrich.errors",
        &[
            ("pipeline", PIPELINE),
            ("enrichment", "label"),
            ("kind", "connect"),
        ],
    )
}

/// Review focus 2: the first lookup fails and the second works. No transaction is written for
/// the failed attempt, and the sink's position moves past the batch only after the success.
#[tokio::test(start_paused = true)]
async fn eos_enrich_error_retries_without_commit() {
    let log = Arc::new(MemoryLog::new(1));
    append(
        log.as_ref(),
        vec![row(0, 1, Some(1)), row(1, 2, Some(2)), row(2, 3, Some(9))],
    )
    .await;
    let parking = Arc::new(MemoryParking::new());
    let sink = Arc::new(MemoryTxnSink::new());
    let txn = Probe::new(sink.clone(), log.clone());
    let enricher = EnrichProbe::new(txn.clone());
    enricher.inner.fail_next(lookup_down());
    let capture = MetricsCapture::new();
    let (shutdown, handle) = spawn(
        transform_worker(
            log.clone(),
            parking.clone(),
            txn.clone(),
            enriching(labelled(false), &enricher),
            &capture,
        )
        .await,
    );
    wait_committed(log.as_ref(), &sink, 3).await;
    stop(shutdown, handle).await;

    let lookups = enricher.lookups();
    assert_eq!(lookups.len(), 2, "{lookups:?}");
    assert_eq!(
        lookups[1].writes, 0,
        "no transaction for the failed attempt"
    );
    assert_eq!(
        lookups[1].committed, None,
        "nothing committed before the success"
    );
    let writes = txn.writes();
    assert_eq!(writes.len(), 1);
    assert_eq!(writes[0].lsns, vec![0, 1, 2]);
    assert_eq!(
        writes[0].commit,
        commit_in(identity_of(log.as_ref()).await, 3, 1)
    );
    let labels: Vec<_> = sink.visible(0).iter().map(label_of).collect();
    assert_eq!(labels, vec![Some("one".into()), Some("two".into()), None]);
    assert!(all_parked(&parking).await.is_empty());
    assert!(tombstones(&parking).await.is_empty());
    let snapshot = capture.collect().await;
    assert_eq!(enrich_errors(&snapshot), Some(1.0));
}

/// The lookup fails twice, then works. Before the success nothing is written or committed and
/// K stays; the retries wait the backoff a sink transaction retry waits (E5): the
/// infrastructure backoff, 100 ms then 200 ms (±15 %), not the pipeline's `failure.retry`
/// (10 ms then 20 ms here).
#[tokio::test(start_paused = true)]
async fn eos_enrich_error_keeps_k_and_writes_nothing() {
    let log = Arc::new(MemoryLog::new(1));
    append(log.as_ref(), vec![row(0, 1, Some(1)), row(1, 2, Some(2))]).await;
    let parking = Arc::new(MemoryParking::new());
    let sink = Arc::new(MemoryTxnSink::new());
    let txn = Probe::new(sink.clone(), log.clone());
    let enricher = EnrichProbe::new(txn.clone());
    enricher.inner.fail_next(lookup_down());
    enricher.inner.fail_next(lookup_down());
    let capture = MetricsCapture::new();
    let (shutdown, handle) = spawn(
        transform_worker(
            log.clone(),
            parking.clone(),
            txn.clone(),
            enriching(labelled(false), &enricher),
            &capture,
        )
        .await,
    );
    wait_committed(log.as_ref(), &sink, 2).await;
    stop(shutdown, handle).await;

    let lookups = enricher.lookups();
    assert_eq!(lookups.len(), 3, "{lookups:?}");
    for lookup in &lookups {
        assert_eq!(lookup.writes, 0, "no transaction before the success");
        assert_eq!(lookup.committed, None, "K unchanged before the success");
    }
    let gaps: Vec<Duration> = lookups.windows(2).map(|w| w[1].at - w[0].at).collect();
    assert!(
        gaps[0] >= Duration::from_millis(85) && gaps[0] <= Duration::from_millis(116),
        "{gaps:?}"
    );
    assert!(
        gaps[1] >= Duration::from_millis(170) && gaps[1] <= Duration::from_millis(231),
        "backs off: {gaps:?}"
    );
    let writes = txn.writes();
    assert_eq!(writes.len(), 1, "one transaction, after the success");
    assert_eq!(writes[0].lsns, vec![0, 1]);
    assert_eq!(
        writes[0].commit,
        commit_in(identity_of(log.as_ref()).await, 2, 1)
    );
    assert_eq!(walle(log.as_ref()).await, Some(Offset(2)));
    assert!(all_parked(&parking).await.is_empty());
    let snapshot = capture.collect().await;
    assert_eq!(enrich_errors(&snapshot), Some(2.0));
    assert_eq!(
        snapshot.counter(
            "walle.transactions",
            &[
                ("pipeline", PIPELINE),
                ("sink", "memory_txn"),
                ("path", "log"),
                ("outcome", "retry")
            ]
        ),
        None,
        "no sink transaction was tried"
    );
}

/// A parked entry redelivered on the retry path is enriched. Its first lookup fails: no
/// pending record and no transaction until the second works, and no attempt charged.
#[tokio::test(start_paused = true)]
async fn eos_retry_path_enriches() {
    let log = Arc::new(MemoryLog::new(1));
    append(log.as_ref(), vec![row(0, 7, Some(2))]).await;
    walle_commit(log.as_ref(), 1).await;
    let parking = Arc::new(MemoryParking::new());
    let id = park_due_change(&parking, row(0, 7, Some(2)), 1).await;
    let probe = ParkingProbe::new(parking.clone());
    let sink = Arc::new(MemoryTxnSink::new());
    sink.set_committed(0, Some(commit(1, 0)));
    let txn = Probe::new(sink.clone(), log.clone());
    let enricher = EnrichProbe::new(txn.clone());
    enricher.inner.fail_next(lookup_down());
    let capture = MetricsCapture::new();
    let (shutdown, handle) = spawn(
        transform_worker(
            log.clone(),
            probe.clone(),
            txn.clone(),
            enriching(labelled(false), &enricher),
            &capture,
        )
        .await,
    );
    wait_drained(&parking).await;
    stop(shutdown, handle).await;

    let lookups = enricher.lookups();
    assert_eq!(lookups.len(), 2, "{lookups:?}");
    assert_eq!(
        lookups[1].writes, 0,
        "no transaction for the failed attempt"
    );
    assert_eq!(
        probe.calls(),
        vec![Call::Begin(1, vec![id]), Call::Finish(1)],
        "no pending record for the failed attempt, no attempt charged"
    );
    let visible = sink.visible(0);
    assert_eq!(visible.iter().map(lsn_of).collect::<Vec<_>>(), vec![0]);
    assert_eq!(label_of(&visible[0]), Some("two".into()));
    assert_eq!(
        sink.committed(0),
        Some(commit_in(identity_of(log.as_ref()).await, 1, 1))
    );
    let snapshot = capture.collect().await;
    assert_eq!(enrich_errors(&snapshot), Some(1.0));
    let retries = |outcome| {
        snapshot.counter(
            "walle.retries",
            &[("pipeline", PIPELINE), ("outcome", outcome)],
        )
    };
    assert_eq!(retries("retryable"), Some(1.0));
    assert_eq!(retries("ok"), Some(1.0));
}

/// A `required` enrichment with no row for a change parks it dead once (never retried); the
/// rest of the batch commits.
#[tokio::test]
async fn eos_required_missing_dead_parks() {
    let log = Arc::new(MemoryLog::new(1));
    append(
        log.as_ref(),
        vec![row(0, 1, Some(1)), row(1, 2, Some(9)), row(2, 3, Some(2))],
    )
    .await;
    let parking = Arc::new(MemoryParking::new());
    let sink = Arc::new(MemoryTxnSink::new());
    let txn = Probe::new(sink.clone(), log.clone());
    let enricher = EnrichProbe::new(txn.clone());
    let capture = MetricsCapture::new();
    let (shutdown, handle) = spawn(
        transform_worker(
            log.clone(),
            parking.clone(),
            txn.clone(),
            enriching(labelled(true), &enricher),
            &capture,
        )
        .await,
    );
    wait_committed(log.as_ref(), &sink, 3).await;
    stop(shutdown, handle).await;

    let visible = sink.visible(0);
    assert_eq!(visible.iter().map(lsn_of).collect::<Vec<_>>(), vec![0, 2]);
    let labels: Vec<_> = visible.iter().map(label_of).collect();
    assert_eq!(labels, vec![Some("one".into()), Some("two".into())]);
    assert_eq!(txn.writes().len(), 1, "one transaction");
    assert_eq!(
        parked(&parking).await,
        vec![(group_key(2), 1, ParkedStatus::Dead)]
    );
    let dead = &all_parked(&parking).await[0];
    assert_eq!(dead.attempts, 0);
    assert_eq!(
        dead.last_error.as_deref(),
        Some("enrich: enrich label: no row for key 9")
    );
    assert_eq!(dead.error_info, ErrorInfo::transform());
    assert_eq!(dead.change, row(1, 2, Some(9)), "parked as read");
    assert_eq!(enricher.lookups().len(), 1, "one lookup, never retried");
    let snapshot = capture.collect().await;
    assert_eq!(transform_errors(&snapshot, "enrich", "dead"), Some(1.0));
    assert_eq!(enrich_errors(&snapshot), None);
}

/// R10 with a lookup failure past the cut: order 1 explodes into 3 outputs, which fill
/// `max_batch` (3), and only the two `public.t` changes past the cut need the failing lookup. The
/// prefix commits at once, without the lookup's retry; the rest are looked up again (and
/// delivered) at the next write, which reads them again from K.
#[tokio::test(start_paused = true)]
async fn eos_lookup_failure_past_the_cut_lets_the_prefix_commit() {
    let log = Arc::new(MemoryLog::new(1));
    append(
        log.as_ref(),
        vec![
            order(0, 1, &[10, 11, 12]),
            row(1, 2, Some(1)),
            row(2, 3, Some(2)),
        ],
    )
    .await;
    let parking = Arc::new(MemoryParking::new());
    let sink = Arc::new(MemoryTxnSink::new());
    let txn = Probe::new(sink.clone(), log.clone());
    let enricher = EnrichProbe::new(txn.clone());
    enricher.inner.fail_next(lookup_down());
    let capture = MetricsCapture::new();
    let mut config = enriching(
        TransformConfig {
            columns: vec![ColumnRule {
                tables: vec!["public.orders".into()],
                explode: Some(ExplodeSpec {
                    expr: "after.items".into(),
                    r#as: "item".into(),
                }),
                ..ColumnRule::default()
            }],
            ..labelled(false)
        },
        &enricher,
    );
    config.max_batch = 3;
    let (shutdown, handle) =
        spawn(fanout_worker(log.clone(), parking.clone(), txn.clone(), config, &capture).await);
    wait_committed(log.as_ref(), &sink, 3).await;
    stop(shutdown, handle).await;

    let lookups = enricher.lookups();
    let writes_at: Vec<usize> = lookups.iter().map(|l| l.writes).collect();
    assert_eq!(
        writes_at,
        vec![0, 1],
        "the prefix is written before the lookup runs again: {lookups:?}"
    );
    let writes = txn.writes();
    let got: Vec<(Vec<u64>, u64)> = writes
        .iter()
        .map(|w| (w.lsns.clone(), w.commit.next.0))
        .collect();
    assert_eq!(got, vec![(vec![0, 0, 0], 1), (vec![1, 2], 3)]);
    let labels: Vec<_> = sink.visible(0)[3..].iter().map(label_of).collect();
    assert_eq!(labels, vec![Some("one".into()), Some("two".into())]);
    assert!(all_parked(&parking).await.is_empty());
    let snapshot = capture.collect().await;
    assert_eq!(enrich_errors(&snapshot), Some(1.0));
}
