//! Workers and log retention (D5, D9, D10): a fresh pipeline starts at the log start, a worker
//! whose next offset was trimmed below a `discard: old` floor skips exactly to the floor and
//! records the range it skipped, and a trim no floor explains stops the partition. One
//! partition; batches of ten entries; the lsn of a change equals its offset and its key is
//! `offset % 10`.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use tokio::sync::{Notify, watch};
use tokio_util::sync::CancellationToken;
use walle_core::Change;
use walle_core::control::PauseGate;
use walle_core::log::{ConsumerGroup, ConsumerLease, LogStore, Offset, WriterLease};
use walle_core::parking::{ParkedFilter, ParkedStatus, ParkingStore};
use walle_core::retention::{Discard, DiscardKind, FloorRaise, LimitKind, LogRetention};
use walle_core::sink::{
    BatchOutcome, DeliveryGuarantee, Sink, SinkCommit, SinkError, SinkSession, TransactionalSink,
    TxnOutcome,
};
use walle_telemetry::WorkerMetrics;
use walle_telemetry::testing::MetricsCapture;
use walle_testkit::{MemoryLog, MemoryParking, MemorySchemaRegistry, MemoryTxnSink, change};
use walle_worker::{Worker, WorkerConfig, WorkerError};

/// The pipeline and its consumer group share a name, as in `walle run`.
const PIPELINE: &str = "p";
const WAIT: Duration = Duration::from_secs(5);

fn group() -> ConsumerGroup {
    ConsumerGroup(PIPELINE.into())
}

fn lease() -> ConsumerLease {
    ConsumerLease {
        member: "w1".into(),
        epoch: 1,
    }
}

fn config(delivery: DeliveryGuarantee) -> WorkerConfig {
    WorkerConfig {
        max_batch: 10,
        delivery,
        ..WorkerConfig::new(PIPELINE, group(), lease(), vec![0])
    }
}

fn lsn_of(c: &Change) -> u64 {
    c.position.as_postgres().expect("postgres position").0
}

/// Append offsets `[from, to)` to partition 0 in batches of ten.
async fn fill(log: &MemoryLog, from: u64, to: u64) {
    assert_eq!(log.end(0).await.unwrap().0, from);
    let lease = WriterLease {
        writer: "test".into(),
        epoch: 1,
    };
    let mut at = from;
    while at < to {
        let end = (at + 10).min(to);
        let batch = (at..end).map(|o| change("s", o, (o % 10) as i64)).collect();
        log.append(&lease, 0, batch).await.unwrap();
        at = end;
    }
}

async fn committed(log: &MemoryLog) -> Option<Offset> {
    log.committed(&group(), 0).await.unwrap()
}

async fn wait_until(what: &str, mut cond: impl AsyncFnMut() -> bool) {
    let deadline = Instant::now() + WAIT;
    while !cond().await {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

async fn wait_committed(log: &MemoryLog, next: u64) {
    wait_until(&format!("committed {next}"), async || {
        committed(log).await == Some(Offset(next))
    })
    .await;
}

fn gate(paused: bool) -> (watch::Sender<bool>, PauseGate) {
    let (tx, rx) = watch::channel(paused);
    (tx, PauseGate::new(rx))
}

/// Records the lsns it delivered; fails the changes whose key `fail_key` names (fatal) while
/// `failing` is set.
struct RecordingSink {
    delivered: Mutex<Vec<u64>>,
    fail_key: Option<i64>,
    failing: AtomicBool,
}

impl RecordingSink {
    fn new(fail_key: Option<i64>) -> Arc<Self> {
        Arc::new(Self {
            delivered: Mutex::default(),
            fail_key,
            failing: AtomicBool::new(fail_key.is_some()),
        })
    }

    fn delivered(&self) -> Vec<u64> {
        self.delivered.lock().unwrap().clone()
    }
}

#[async_trait]
impl Sink for RecordingSink {
    fn kind(&self) -> &'static str {
        "recording"
    }

    async fn deliver(&self, batch: &[Change]) -> BatchOutcome {
        batch
            .iter()
            .map(|c| {
                let lsn = lsn_of(c);
                let key = (lsn % 10) as i64;
                if self.failing.load(Ordering::SeqCst) && Some(key) == self.fail_key {
                    return Err(SinkError::fatal("poison"));
                }
                self.delivered.lock().unwrap().push(lsn);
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
    tokio::time::timeout(WAIT, handle)
        .await
        .expect("run returns after shutdown")
        .unwrap()
        .unwrap();
}

fn plain_worker(
    log: &Arc<MemoryLog>,
    parking: Arc<dyn ParkingStore>,
    sink: Arc<dyn Sink>,
    config: WorkerConfig,
) -> Worker {
    Worker::new(
        log.clone(),
        parking,
        Arc::new(MemorySchemaRegistry::new()),
        sink,
        config,
    )
    .with_retention(log.clone())
}

/// Raise the group's floor to `to` (as `discard: old` over `max_messages` would) and trim.
async fn raise_and_trim(log: &MemoryLog, to: u64) {
    log.raise_floors(
        PIPELINE,
        &[FloorRaise {
            group: PIPELINE.into(),
            partition: 0,
            to: Offset(to),
            reason: LimitKind::Messages,
        }],
    )
    .await
    .unwrap()
    .unwrap();
    let trimmed = log
        .trim(log.default_physical(0).await, Duration::ZERO, 1000, None)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(trimmed.start, Offset(to), "{trimmed:?}");
}

async fn discards(log: &MemoryLog, kind: DiscardKind) -> Vec<(u64, u64, u64, LimitKind)> {
    log.discards(PIPELINE, None, 100)
        .await
        .unwrap()
        .into_iter()
        .map(|(_, d)| d)
        .filter(|d: &Discard| d.kind == kind)
        .map(|d| {
            assert_eq!((d.pipeline.as_str(), d.partition), (PIPELINE, 0));
            (d.from.0, d.to.0, d.entries, d.reason)
        })
        .collect()
}

fn discarded(capture: &walle_telemetry::testing::Snapshot) -> Option<f64> {
    capture.counter(
        "walle.log.discarded",
        &[("pipeline", PIPELINE), ("reason", "max_messages")],
    )
}

/// D5: a pipeline with no committed offset starts at the log start, not at 0.
#[tokio::test]
async fn fresh_pipeline_starts_at_log_start() {
    let log = Arc::new(MemoryLog::new(1));
    fill(&log, 0, 100).await;
    // Another pipeline is past 50, so retention trims [0, 50) before this one exists.
    let other = ConsumerGroup("other".into());
    log.commit(&other, &lease(), 0, Offset(50)).await.unwrap();
    let trimmed = log
        .trim(log.default_physical(0).await, Duration::ZERO, 1000, None)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(trimmed.start, Offset(50));

    let sink = RecordingSink::new(None);
    let (shutdown, handle) = spawn(plain_worker(
        &log,
        Arc::new(MemoryParking::new()),
        sink.clone(),
        config(DeliveryGuarantee::AtLeastOnce),
    ));
    wait_committed(&log, 100).await;
    stop(shutdown, handle).await;
    assert_eq!(sink.delivered(), (50..100).collect::<Vec<_>>());
    assert!(log.discards(PIPELINE, None, 10).await.unwrap().is_empty());
}

/// D9: paused at 20, the floor raised to 60 and [0, 60) trimmed; on resume the worker records
/// `skipped [20, 60)` with the floor's reason, counts 40, commits 60 and delivers 60.. only.
async fn floor_raise_skips_and_records_exact_range(delivery: DeliveryGuarantee) {
    let capture = MetricsCapture::new();
    let log = Arc::new(MemoryLog::new(1));
    fill(&log, 0, 20).await;
    let sink = RecordingSink::new(None);
    let (pause, pause_gate) = gate(false);
    let worker = plain_worker(
        &log,
        Arc::new(MemoryParking::new()),
        sink.clone(),
        config(delivery),
    )
    .with_pause(pause_gate)
    .with_metrics(WorkerMetrics::new(&capture.meter()));
    let (shutdown, handle) = spawn(worker);
    wait_committed(&log, 20).await;
    pause.send(true).unwrap();
    // Let the idle worker reach the gate before anything new is appended.
    tokio::time::sleep(Duration::from_millis(100)).await;
    fill(&log, 20, 100).await;
    raise_and_trim(&log, 60).await;
    assert_eq!(
        discards(&log, DiscardKind::FloorRaised).await,
        vec![(20, 60, 40, LimitKind::Messages)]
    );
    assert_eq!(
        committed(&log).await,
        Some(Offset(20)),
        "paused worker moved"
    );

    pause.send(false).unwrap();
    wait_committed(&log, 100).await;
    stop(shutdown, handle).await;

    assert_eq!(
        discards(&log, DiscardKind::Skipped).await,
        vec![(20, 60, 40, LimitKind::Messages)]
    );
    let expected: Vec<u64> = (0..20).chain(60..100).collect();
    assert_eq!(sink.delivered(), expected);
    assert_eq!(discarded(&capture.collect().await), Some(40.0));
}

#[tokio::test]
async fn floor_raise_skips_and_records_exact_range_at_least_once() {
    floor_raise_skips_and_records_exact_range(DeliveryGuarantee::AtLeastOnce).await;
}

#[tokio::test]
async fn floor_raise_skips_and_records_exact_range_at_most_once() {
    floor_raise_skips_and_records_exact_range(DeliveryGuarantee::AtMostOnce).await;
}

/// Every write a [`HoldingSink`] was handed: its lsns and commit.
type Writes = Arc<Mutex<Vec<(Vec<u64>, SinkCommit)>>>;

/// Holds the write whose batch starts at `hold_at` until released, and records every write.
struct HoldingSink {
    inner: Arc<MemoryTxnSink>,
    hold_at: u64,
    holding: Arc<Notify>,
    release: Arc<Notify>,
    writes: Writes,
}

#[async_trait]
impl TransactionalSink for HoldingSink {
    fn kind(&self) -> &'static str {
        self.inner.kind()
    }

    async fn open(
        &self,
        partition: u32,
    ) -> Result<(Box<dyn SinkSession>, Option<SinkCommit>), SinkError> {
        let (inner, committed) = self.inner.open(partition).await?;
        let session = HoldingSession {
            inner,
            hold_at: self.hold_at,
            holding: Arc::clone(&self.holding),
            release: Arc::clone(&self.release),
            writes: Arc::clone(&self.writes),
        };
        Ok((Box::new(session), committed))
    }
}

struct HoldingSession {
    inner: Box<dyn SinkSession>,
    hold_at: u64,
    holding: Arc<Notify>,
    release: Arc<Notify>,
    writes: Writes,
}

#[async_trait]
impl SinkSession for HoldingSession {
    async fn write(&mut self, batch: &[Change], commit: SinkCommit) -> TxnOutcome {
        let lsns: Vec<u64> = batch.iter().map(lsn_of).collect();
        self.writes.lock().unwrap().push((lsns.clone(), commit));
        if lsns.first() == Some(&self.hold_at) {
            let released = self.release.notified();
            self.holding.notify_one();
            released.await;
        }
        self.inner.write(batch, commit).await
    }
}

/// Review Focus 4: the floor is raised and the log trimmed while a write of [20, 30) is open.
/// The write commits; the next read at 30 is `Truncated`, so the worker records
/// `skipped [30, 60)` and commits an empty transaction to 60: the sink has [20, 30) and 60..
/// once each, and nothing of [30, 60).
#[tokio::test]
async fn eos_floor_raise_during_inflight_write_skips_exactly_the_range() {
    let log = Arc::new(MemoryLog::new(1));
    fill(&log, 0, 100).await;
    let sink = Arc::new(MemoryTxnSink::new());
    let holding = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let writes = Arc::default();
    let holder = Arc::new(HoldingSink {
        inner: sink.clone(),
        hold_at: 20,
        holding: holding.clone(),
        release: release.clone(),
        writes: Arc::clone(&writes),
    });
    let worker = Worker::exactly_once(
        log.clone(),
        Arc::new(MemoryParking::new()),
        Arc::new(MemorySchemaRegistry::new()),
        holder,
        config(DeliveryGuarantee::ExactlyOnce),
    )
    .with_retention(log.clone());
    let (shutdown, handle) = spawn(worker);
    tokio::time::timeout(WAIT, holding.notified())
        .await
        .expect("the write of [20, 30) starts");
    assert_eq!(committed(&log).await, Some(Offset(20)));
    raise_and_trim(&log, 60).await;
    release.notify_one();

    wait_until("both sides at 100", async || {
        sink.committed(0).map(|c| c.next) == Some(Offset(100))
            && committed(&log).await == Some(Offset(100))
    })
    .await;
    stop(shutdown, handle).await;

    assert_eq!(
        discards(&log, DiscardKind::Skipped).await,
        vec![(30, 60, 30, LimitKind::Messages)]
    );
    let visible: Vec<u64> = sink.visible(0).iter().map(lsn_of).collect();
    let expected: Vec<u64> = (0..30).chain(60..100).collect();
    assert_eq!(visible, expected);
    let writes = writes.lock().unwrap().clone();
    let skip = writes
        .iter()
        .position(|(lsns, commit)| lsns.is_empty() && commit.next == Offset(60))
        .unwrap_or_else(|| panic!("no empty transaction to 60 in {writes:?}"));
    // The empty transaction takes the next sequence after the [20, 30) write.
    assert_eq!(writes[skip - 1].1.next, Offset(30));
    assert_eq!(writes[skip].1.seq, writes[skip - 1].1.seq + 1);
}

/// A trim past the group's committed offset that no floor explains is a bug: the partition
/// stops with `LogTruncated`, never skipping silently.
#[tokio::test]
async fn truncated_without_floor_is_fatal() {
    let log = Arc::new(MemoryLog::new(1));
    fill(&log, 0, 100).await;
    log.commit(&group(), &lease(), 0, Offset(20)).await.unwrap();
    log.test_trim_unchecked(0, Offset(50)).await;
    let sink = RecordingSink::new(None);
    let (_shutdown, handle) = spawn(plain_worker(
        &log,
        Arc::new(MemoryParking::new()),
        sink.clone(),
        config(DeliveryGuarantee::AtLeastOnce),
    ));
    let error = tokio::time::timeout(WAIT, handle)
        .await
        .expect("run stops on its own")
        .unwrap()
        .expect_err("run returns an error");
    match &error {
        WorkerError::LogTruncated {
            partition,
            offset,
            start,
        } => assert_eq!((*partition, *offset, *start), (0, 20, 50)),
        other => panic!("expected LogTruncated, got {other:?}"),
    }
    assert_eq!(
        error.to_string(),
        "offset 20 of partition 0 was trimmed while this pipeline still needed it (the log \
         starts at 50); its consumer group was forgotten while it ran (`walle log \
         forget-group`, or the automatic forget of an orphaned group), or this is a bug, please \
         report it"
    );
    assert!(sink.delivered().is_empty());
    assert_eq!(committed(&log).await, Some(Offset(20)));
    assert!(log.discards(PIPELINE, None, 10).await.unwrap().is_empty());
}

/// A dead-parked key stays blocked across a skip: its changes after the floor park behind the
/// dead head, and an operator retry still redelivers the head and them, in order.
#[tokio::test]
async fn skip_keeps_parked_keys_blocked() {
    let log = Arc::new(MemoryLog::new(1));
    let parking = Arc::new(MemoryParking::new());
    fill(&log, 0, 20).await;
    // Key 7 fails fatally: 7 is parked dead, 17 behind it.
    let sink = RecordingSink::new(Some(7));
    let (pause, pause_gate) = gate(false);
    let worker = plain_worker(
        &log,
        parking.clone(),
        sink.clone(),
        config(DeliveryGuarantee::AtLeastOnce),
    )
    .with_pause(pause_gate);
    let (shutdown, handle) = spawn(worker);
    wait_committed(&log, 20).await;
    pause.send(true).unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    fill(&log, 20, 100).await;
    raise_and_trim(&log, 60).await;
    pause.send(false).unwrap();
    wait_committed(&log, 100).await;

    let parked = parking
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
        .unwrap();
    let mut parked: Vec<(u64, ParkedStatus)> =
        parked.iter().map(|e| (e.log_offset.0, e.status)).collect();
    parked.sort_unstable_by_key(|e| e.0);
    let behind = |o| (o, ParkedStatus::Retrying);
    assert_eq!(parked[0], (7, ParkedStatus::Dead));
    assert_eq!(
        parked[1..],
        [behind(17), behind(67), behind(77), behind(87), behind(97)],
        "key 7's changes after the floor park behind its dead head"
    );
    let delivered = sink.delivered();
    assert!(
        delivered
            .iter()
            .all(|o| !(20..60).contains(o) && o % 10 != 7),
        "{delivered:?}"
    );

    // The operator retries the dead head: it and the changes behind it flow, in order.
    sink.failing.store(false, Ordering::SeqCst);
    parking.retry_now(PIPELINE, None, 0).await.unwrap();
    wait_until("key 7 redelivered", async || {
        sink.delivered().iter().filter(|o| *o % 10 == 7).count() == 6
    })
    .await;
    stop(shutdown, handle).await;
    let sevens: Vec<u64> = sink
        .delivered()
        .into_iter()
        .filter(|o| o % 10 == 7)
        .collect();
    assert_eq!(sevens, vec![7, 17, 67, 77, 87, 97]);
    assert_eq!(
        discards(&log, DiscardKind::Skipped).await,
        vec![(20, 60, 40, LimitKind::Messages)]
    );
}
