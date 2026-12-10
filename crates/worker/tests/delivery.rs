//! The delivery context the worker hands its sink on every call ([`Delivery`]): the partition,
//! the delivering owner's epoch (the process's consumer lease epoch in static mode, the partition's
//! lease epoch in leased mode), one log offset per change (aligned with the batch), and the fence
//! (always valid in static mode, the partition's lease guard in leased mode). Covered on the log
//! path, the retry path, the per-key split, `at_most_once`, and both `exactly_once` paths.
//!
//! Every test runs on partition 2 of a 4-partition `MemoryLog`; the lsn of a change is its offset
//! in the partition, so an aligned `offsets` equals the lsns of the batch.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;
use walle_core::cluster::{GuardClock, LeaseGuard, LeaseHandback, LeaseName, ManualClock};
use walle_core::log::{ConsumerGroup, ConsumerLease, LogStore, Offset, WriterLease};
use walle_core::parking::{NewParked, ParkedStatus, ParkingStore};
use walle_core::sink::{
    BatchOutcome, DeliveryGuarantee, Sink, SinkCommit, SinkError, TransactionalSink,
};
use walle_core::{Change, Op, SourceId};
use walle_testkit::{
    MemoryLog, MemoryParking, MemorySchemaRegistry, MemoryTxnSink, RecordedDelivery, RecordingSink,
    change,
};
use walle_transform::{Transform, TransformConfig};
use walle_worker::{Assignment, FailurePolicy, RetryPolicy, Worker, WorkerConfig, WorkerError};

const PIPELINE: &str = "p";
const PARTITIONS: u32 = 4;
const PARTITION: u32 = 2;
/// The static lease's epoch.
const STATIC_EPOCH: u64 = 5;
/// The epoch of the guard leased tests grant.
const LEASED_EPOCH: u64 = 42;
const LONG: Duration = Duration::from_secs(3600);

fn lsn_of(c: &Change) -> u64 {
    c.position.as_postgres().expect("postgres position").0
}

fn group() -> ConsumerGroup {
    ConsumerGroup(PIPELINE.into())
}

fn static_lease() -> ConsumerLease {
    ConsumerLease {
        member: "w1".into(),
        epoch: STATIC_EPOCH,
    }
}

/// Appends `(source, key)` changes to [`PARTITION`] in order, lsn == offset.
async fn fill(log: &MemoryLog, changes: &[(&str, i64)]) {
    let lease = WriterLease {
        writer: "test".into(),
        epoch: 1,
    };
    let start = log.end(PARTITION).await.unwrap().0;
    let batch = changes
        .iter()
        .enumerate()
        .map(|(i, (source, key))| change(source, start + i as u64, *key))
        .collect();
    log.append(&lease, PARTITION, batch).await.unwrap();
}

/// Static mode on [`PARTITION`] under [`static_lease`], fast retries.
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
        ..WorkerConfig::new(PIPELINE, group(), static_lease(), vec![PARTITION])
    }
}

fn eos_config() -> WorkerConfig {
    WorkerConfig {
        delivery: DeliveryGuarantee::ExactlyOnce,
        sink_kind: "memory_txn".into(),
        ..config()
    }
}

/// Fails the change at `lsn` on its first attempt.
fn fail_first(lsn: u64) -> impl Fn(&Change, usize) -> Option<SinkError> + Send + Sync {
    move |c, earlier| (lsn_of(c) == lsn && earlier == 0).then(|| SinkError::retryable("once"))
}

async fn wait_until(what: &str, mut cond: impl FnMut() -> bool) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while !cond() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for {what}"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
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
    tokio::time::timeout(Duration::from_secs(5), handle)
        .await
        .expect("the worker stops")
        .expect("no panic")
        .expect("no error");
}

fn plain_worker(
    log: Arc<MemoryLog>,
    parking: Arc<dyn ParkingStore>,
    sink: Arc<dyn Sink>,
    config: WorkerConfig,
) -> Worker {
    Worker::new(
        log,
        parking,
        Arc::new(MemorySchemaRegistry::new()),
        sink,
        config,
    )
}

fn eos_worker(
    log: Arc<MemoryLog>,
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

/// Every recorded call is for [`PIPELINE`]'s [`PARTITION`] at `epoch`, its offsets aligned with
/// its changes (one per change, each the change's log offset), its fence valid when the call
/// started.
fn assert_context(deliveries: &[RecordedDelivery], epoch: u64) {
    assert!(!deliveries.is_empty(), "no fenced call");
    for d in deliveries {
        assert_eq!(d.pipeline, PIPELINE, "{d:?}");
        assert_eq!(d.partition, PARTITION, "{d:?}");
        assert_eq!(d.epoch, epoch, "{d:?}");
        assert_eq!(
            d.offsets,
            d.changes.iter().map(lsn_of).collect::<Vec<_>>(),
            "offsets aligned with the batch: {d:?}"
        );
        assert!(d.fence_valid, "{d:?}");
    }
}

fn offsets(deliveries: &[RecordedDelivery]) -> Vec<Vec<u64>> {
    deliveries.iter().map(|d| d.offsets.clone()).collect()
}

#[tokio::test]
async fn static_log_path_passes_partition_epoch_and_offsets() {
    let log = Arc::new(MemoryLog::new(PARTITIONS));
    // Offset 1 is another source's change: not wanted, so not in the batch or its offsets.
    fill(&log, &[("s", 1), ("other", 2), ("s", 3), ("s", 1)]).await;
    let sink = Arc::new(RecordingSink::new());
    let cfg = WorkerConfig {
        source: Some(SourceId::from("s")),
        ..config()
    };
    let (shutdown, handle) = spawn(plain_worker(
        log.clone(),
        Arc::new(MemoryParking::new()),
        sink.clone(),
        cfg,
    ));
    wait_until("the batch delivered", || !sink.deliveries().is_empty()).await;
    stop(shutdown, handle).await;
    let deliveries = sink.deliveries();
    assert_context(&deliveries, STATIC_EPOCH);
    assert_eq!(offsets(&deliveries), vec![vec![0, 2, 3]]);
    assert_eq!(
        sink.plain_calls(),
        0,
        "the worker always calls deliver_fenced"
    );
}

#[tokio::test]
async fn static_retry_path_passes_the_parked_offsets() {
    let log = Arc::new(MemoryLog::new(PARTITIONS));
    fill(&log, &[("s", 1), ("s", 1), ("s", 2)]).await;
    let sink = Arc::new(RecordingSink::new().failing(fail_first(1)));
    let (shutdown, handle) = spawn(plain_worker(
        log.clone(),
        Arc::new(MemoryParking::new()),
        sink.clone(),
        config(),
    ));
    wait_until("the redelivery", || sink.deliveries().len() >= 2).await;
    stop(shutdown, handle).await;
    let deliveries = sink.deliveries();
    assert_context(&deliveries, STATIC_EPOCH);
    assert_eq!(offsets(&deliveries)[..2], [vec![0, 1, 2], vec![1]]);
    assert_eq!(sink.plain_calls(), 0);
}

#[tokio::test]
async fn static_per_key_split_passes_each_runs_offsets() {
    let log = Arc::new(MemoryLog::new(PARTITIONS));
    fill(&log, &[("s", 1), ("s", 2), ("s", 1), ("s", 2)]).await;
    let sink = Arc::new(RecordingSink::new().failing(fail_first(0)).whole_batch());
    let cfg = WorkerConfig {
        per_message_outcome: false,
        ..config()
    };
    let (shutdown, handle) = spawn(plain_worker(
        log.clone(),
        Arc::new(MemoryParking::new()),
        sink.clone(),
        cfg,
    ));
    wait_until("the split", || sink.deliveries().len() >= 3).await;
    stop(shutdown, handle).await;
    let deliveries = sink.deliveries();
    assert_context(&deliveries, STATIC_EPOCH);
    assert_eq!(
        offsets(&deliveries)[..3],
        [vec![0, 1, 2, 3], vec![0, 2], vec![1, 3]]
    );
}

#[tokio::test]
async fn static_at_most_once_passes_the_context() {
    let log = Arc::new(MemoryLog::new(PARTITIONS));
    fill(&log, &[("s", 1), ("s", 2)]).await;
    let sink = Arc::new(RecordingSink::new());
    let cfg = WorkerConfig {
        delivery: DeliveryGuarantee::AtMostOnce,
        ..config()
    };
    let (shutdown, handle) = spawn(plain_worker(
        log.clone(),
        Arc::new(MemoryParking::new()),
        sink.clone(),
        cfg,
    ));
    wait_until("the batch delivered", || !sink.deliveries().is_empty()).await;
    stop(shutdown, handle).await;
    let deliveries = sink.deliveries();
    assert_context(&deliveries, STATIC_EPOCH);
    assert_eq!(offsets(&deliveries), vec![vec![0, 1]]);
    assert_eq!(sink.plain_calls(), 0);
}

/// With a transform, the offsets are those of the changes it lets through (filtered ones leave
/// gaps), on the log path and on the retry path.
#[tokio::test]
async fn transformed_batches_keep_offsets_aligned() {
    let log = Arc::new(MemoryLog::new(PARTITIONS));
    let lease = WriterLease {
        writer: "test".into(),
        epoch: 1,
    };
    let mut delete = change("s", 1, 1);
    delete.op = Op::Delete;
    delete.before = delete.after.take();
    let batch = vec![
        change("s", 0, 1),
        delete,
        change("s", 2, 1),
        change("s", 3, 2),
    ];
    log.append(&lease, PARTITION, batch).await.unwrap();
    let transform = Transform::compile(
        &TransformConfig {
            filter: Some("op == 'insert'".into()),
            ..TransformConfig::default()
        },
        &[],
    )
    .unwrap();
    let sink = Arc::new(RecordingSink::new().failing(fail_first(0)));
    let cfg = WorkerConfig {
        transform: Arc::new(transform),
        ..config()
    };
    let (shutdown, handle) = spawn(plain_worker(
        log.clone(),
        Arc::new(MemoryParking::new()),
        sink.clone(),
        cfg,
    ));
    wait_until("the redelivery", || sink.deliveries().len() >= 2).await;
    stop(shutdown, handle).await;
    let deliveries = sink.deliveries();
    assert_context(&deliveries, STATIC_EPOCH);
    assert_eq!(offsets(&deliveries)[..2], [vec![0, 2, 3], vec![0, 2]]);
}

/// A sink that implements only `deliver` (the default `deliver_fenced`) gets every change.
#[tokio::test]
async fn sink_with_only_deliver_behaves_as_before() {
    #[derive(Default)]
    struct PlainOnly(Mutex<Vec<u64>>);

    #[async_trait]
    impl Sink for PlainOnly {
        fn kind(&self) -> &'static str {
            "plain"
        }
        async fn deliver(&self, batch: &[Change]) -> BatchOutcome {
            self.0.lock().unwrap().extend(batch.iter().map(lsn_of));
            batch.iter().map(|_| Ok(())).collect()
        }
    }

    let log = Arc::new(MemoryLog::new(PARTITIONS));
    fill(&log, &[("s", 1), ("s", 2), ("s", 1)]).await;
    let sink = Arc::new(PlainOnly::default());
    let (shutdown, handle) = spawn(plain_worker(
        log.clone(),
        Arc::new(MemoryParking::new()),
        sink.clone(),
        config(),
    ));
    wait_until("every change delivered", || {
        sink.0.lock().unwrap().len() == 3
    })
    .await;
    stop(shutdown, handle).await;
    assert_eq!(*sink.0.lock().unwrap(), vec![0, 1, 2]);
}

#[derive(Default)]
struct Handback;

impl LeaseHandback for Handback {
    fn release(&self, _name: &LeaseName, _epoch: u64) {}
    fn relinquish(&self, _name: &LeaseName, _epoch: u64, _reason: &str) {}
}

/// A leased assignment holding [`PARTITION`] at [`LEASED_EPOCH`], its guard on `clock`.
fn leased(clock: &Arc<ManualClock>) -> (Assignment, watch::Sender<BTreeMap<String, LeaseGuard>>) {
    let name = LeaseName::Partition {
        pipeline: PIPELINE.into(),
        partition: PARTITION,
    };
    let clock: Arc<dyn GuardClock> = clock.clone();
    let (control, guard) = LeaseGuard::issue(name, LEASED_EPOCH, clock.now() + LONG, clock);
    // The guard stays valid until its deadline without its control.
    drop(control);
    let guards = watch::channel(BTreeMap::from([(PARTITION.to_string(), guard)])).0;
    let assignment = Assignment::Leased {
        member: "w1".into(),
        guards: guards.subscribe(),
        handback: Arc::new(Handback),
    };
    (assignment, guards)
}

#[tokio::test]
async fn leased_log_and_retry_paths_pass_the_lease_epoch() {
    let log = Arc::new(MemoryLog::new(PARTITIONS));
    fill(&log, &[("s", 1), ("s", 1), ("s", 2)]).await;
    let clock = Arc::new(ManualClock::new());
    let (assignment, _guards) = leased(&clock);
    let sink = Arc::new(RecordingSink::new().failing(fail_first(1)));
    let (shutdown, handle) = spawn(plain_worker(
        log.clone(),
        Arc::new(MemoryParking::fenced_by(log.clone())),
        sink.clone(),
        WorkerConfig {
            assignment,
            ..config()
        },
    ));
    wait_until("the redelivery", || sink.deliveries().len() >= 2).await;
    stop(shutdown, handle).await;
    let deliveries = sink.deliveries();
    assert_context(&deliveries, LEASED_EPOCH);
    assert_eq!(offsets(&deliveries)[..2], [vec![0, 1, 2], vec![1]]);
    assert_eq!(sink.plain_calls(), 0);
}

/// The fence a leased worker passes is the partition's guard: it turns invalid when the guard
/// expires during the call.
#[tokio::test]
async fn leased_fence_is_the_partition_guard() {
    let log = Arc::new(MemoryLog::new(PARTITIONS));
    fill(&log, &[("s", 1)]).await;
    let clock = Arc::new(ManualClock::new());
    let (assignment, _guards) = leased(&clock);
    let expire = clock.clone();
    let sink = Arc::new(RecordingSink::new().on_call(move || expire.advance(LONG * 2)));
    let (shutdown, handle) = spawn(plain_worker(
        log.clone(),
        Arc::new(MemoryParking::fenced_by(log.clone())),
        sink.clone(),
        WorkerConfig {
            assignment,
            ..config()
        },
    ));
    wait_until("the call", || !sink.deliveries().is_empty()).await;
    stop(shutdown, handle).await;
    let d = &sink.deliveries()[0];
    assert_eq!(
        (d.partition, d.epoch, d.offsets.clone()),
        (PARTITION, LEASED_EPOCH, vec![0])
    );
    assert!(!d.fence_valid, "the guard expired during the call");
}

/// `exactly_once`, static: the redelivery of a parked change and the log batch both carry the
/// context, its epoch equal to the commit's.
#[tokio::test]
async fn static_exactly_once_log_and_redelivery_paths_pass_the_context() {
    let log = Arc::new(MemoryLog::new(PARTITIONS));
    fill(&log, &[("s", 1), ("s", 2), ("s", 3)]).await;
    log.commit(&group(), &static_lease(), PARTITION, Offset(1))
        .await
        .unwrap();
    let parking = Arc::new(MemoryParking::new());
    let parked = NewParked {
        partition: PARTITION,
        log_offset: Offset(0),
        group_key: change("s", 0, 1).group_key(),
        change: change("s", 0, 1),
        status: ParkedStatus::Retrying,
        attempts: 1,
        next_attempt_at: None,
        last_error: Some("failed before the test".into()),
        error_info: Default::default(),
    };
    parking.park(PIPELINE, vec![parked], 0, None).await.unwrap();
    let sink = Arc::new(MemoryTxnSink::new());
    sink.set_committed(
        PARTITION,
        Some(SinkCommit {
            next: Offset(1),
            seq: 0,
            epoch: STATIC_EPOCH,
            log: None,
        }),
    );
    let (shutdown, handle) = spawn(eos_worker(
        log.clone(),
        parking.clone(),
        sink.clone(),
        eos_config(),
    ));
    wait_until("both transactions", || {
        sink.committed(PARTITION).is_some_and(|c| c.seq >= 2)
    })
    .await;
    stop(shutdown, handle).await;
    let writes = sink.deliveries();
    for (commit, d) in &writes {
        assert_eq!(commit.epoch, d.epoch, "{d:?}");
    }
    let deliveries: Vec<RecordedDelivery> = writes.into_iter().map(|(_, d)| d).collect();
    assert_context(&deliveries, STATIC_EPOCH);
    let mut sent = offsets(&deliveries);
    sent.sort();
    assert_eq!(sent, vec![vec![0], vec![1, 2]]);
}

#[tokio::test]
async fn leased_exactly_once_passes_the_lease_epoch() {
    let log = Arc::new(MemoryLog::new(PARTITIONS));
    fill(&log, &[("s", 1), ("s", 2)]).await;
    let clock = Arc::new(ManualClock::new());
    let (assignment, _guards) = leased(&clock);
    let sink = Arc::new(MemoryTxnSink::new());
    let (shutdown, handle) = spawn(eos_worker(
        log.clone(),
        Arc::new(MemoryParking::fenced_by(log.clone())),
        sink.clone(),
        WorkerConfig {
            assignment,
            ..eos_config()
        },
    ));
    wait_until("the batch committed", || sink.visible(PARTITION).len() == 2).await;
    stop(shutdown, handle).await;
    let writes = sink.deliveries();
    for (commit, d) in &writes {
        assert_eq!(commit.epoch, d.epoch, "{d:?}");
    }
    let deliveries: Vec<RecordedDelivery> = writes.into_iter().map(|(_, d)| d).collect();
    assert_context(&deliveries, LEASED_EPOCH);
    assert!(offsets(&deliveries).contains(&vec![0, 1]));
}
