//! The worker's metrics: deliveries, latencies, retries, parking, tombstones and stalls, read
//! back from an in-memory meter. One partition; the lsn of a change equals its offset.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use tokio_util::sync::CancellationToken;
use walle_core::log::{ConsumerGroup, ConsumerLease, LogStore, Offset, WriterLease};
use walle_core::parking::{ParkedFilter, ParkingStore};
use walle_core::sink::{BatchOutcome, DeliveryGuarantee, Sink, SinkError};
use walle_core::{Change, Txn, Value};
use walle_telemetry::WorkerMetrics;
use walle_telemetry::testing::{MetricsCapture, Snapshot};
use walle_testkit::{MemoryLog, MemoryParking, MemorySchemaRegistry, change};
use walle_worker::{Discard, FailurePolicy, RetryPolicy, Worker, WorkerConfig, WorkerError};

const PIPELINE: &str = "p";
const SINK: &str = "scripted";
const BASE: [(&str, &str); 2] = [("pipeline", PIPELINE), ("sink", SINK)];

fn key_of(c: &Change) -> i64 {
    match c.key.0[0] {
        Value::Int(k) => k,
        ref other => panic!("unexpected key {other:?}"),
    }
}

fn now_micros() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_micros() as i64
}

/// A change committed one second ago, so it carries a commit timestamp.
fn committed_change(lsn: u64, key: i64) -> Change {
    Change {
        txn: Some(Txn {
            id: lsn,
            commit_ts: now_micros() - 1_000_000,
            seq: 0,
            last: true,
        }),
        ..change("s", lsn, key)
    }
}

async fn fill(log: &dyn LogStore, keys: &[i64]) {
    let lease = WriterLease {
        writer: "test".into(),
        epoch: 1,
    };
    let start = log.end(0).await.unwrap().0;
    let batch = keys
        .iter()
        .enumerate()
        .map(|(i, k)| committed_change(start + i as u64, *k))
        .collect();
    log.append(&lease, 0, batch).await.unwrap();
}

/// Fails the keys listed in `failing`, for their first `times` attempts.
struct ScriptedSink {
    failing: Vec<i64>,
    times: usize,
    attempts: Mutex<BTreeMap<(i64, u64), usize>>,
    calls: AtomicUsize,
}

impl ScriptedSink {
    fn new(failing: &[i64], times: usize) -> Arc<Self> {
        Arc::new(Self {
            failing: failing.to_vec(),
            times,
            attempts: Mutex::default(),
            calls: AtomicUsize::new(0),
        })
    }
}

#[async_trait]
impl Sink for ScriptedSink {
    fn kind(&self) -> &'static str {
        SINK
    }

    async fn deliver(&self, batch: &[Change]) -> BatchOutcome {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let mut failed_keys = Vec::new();
        batch
            .iter()
            .map(|c| {
                let key = key_of(c);
                let id = (key, c.position.as_postgres().unwrap().0);
                let n = {
                    let mut attempts = self.attempts.lock().unwrap();
                    let n = attempts.entry(id).or_default();
                    *n += 1;
                    *n - 1
                };
                if failed_keys.contains(&key) {
                    return Err(SinkError::retryable("earlier message of this key failed"));
                }
                if self.failing.contains(&key) && n < self.times {
                    failed_keys.push(key);
                    return Err(SinkError::retryable("down"));
                }
                Ok(())
            })
            .collect()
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
        sink_kind: SINK.into(),
        failure: FailurePolicy {
            retry: retry(10, 50),
            ..FailurePolicy::default()
        },
        ..WorkerConfig::new(
            PIPELINE,
            ConsumerGroup("g".into()),
            ConsumerLease {
                member: "w".into(),
                epoch: 1,
            },
            vec![0],
        )
    }
}

struct Harness {
    log: Arc<MemoryLog>,
    parking: Arc<MemoryParking>,
    capture: MetricsCapture,
    shutdown: CancellationToken,
    handle: tokio::task::JoinHandle<Result<(), WorkerError>>,
}

fn start(log: Arc<MemoryLog>, sink: Arc<dyn Sink>, config: WorkerConfig) -> Harness {
    let parking = Arc::new(MemoryParking::new());
    let capture = MetricsCapture::new();
    let worker = Worker::new(
        log.clone(),
        parking.clone(),
        Arc::new(MemorySchemaRegistry::new()),
        sink,
        config,
    )
    .with_metrics(WorkerMetrics::new(&capture.meter()));
    let shutdown = CancellationToken::new();
    let token = shutdown.clone();
    let handle = tokio::spawn(async move { worker.run(token).await });
    Harness {
        log,
        parking,
        capture,
        shutdown,
        handle,
    }
}

impl Harness {
    async fn stop(self) -> (Snapshot, Arc<MemoryParking>) {
        self.shutdown.cancel();
        tokio::time::timeout(Duration::from_secs(2), self.handle)
            .await
            .expect("run returns after shutdown")
            .unwrap()
            .unwrap();
        (self.capture.collect().await, self.parking)
    }

    async fn committed(&self) -> Option<Offset> {
        self.log
            .committed(&ConsumerGroup("g".into()), 0)
            .await
            .unwrap()
    }
}

async fn wait_until(what: &str, mut cond: impl AsyncFnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(3);
    while !cond().await {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

fn outcome(name: &'static str) -> [(&'static str, &'static str); 3] {
    [("pipeline", PIPELINE), ("sink", SINK), ("outcome", name)]
}

#[tokio::test]
async fn delivered_changes_are_counted_and_timed() {
    let log = Arc::new(MemoryLog::new(1));
    fill(log.as_ref(), &[1, 2, 3, 4, 5, 6, 7, 8, 9, 10]).await;
    let harness = start(log, ScriptedSink::new(&[], 0), config());
    wait_until("committed", async || {
        harness.committed().await == Some(Offset(10))
    })
    .await;
    let (snapshot, _) = harness.stop().await;

    assert_eq!(
        snapshot.counter("walle.deliveries", &outcome("ok")),
        Some(10.0)
    );
    assert_eq!(
        snapshot.counter("walle.deliveries", &outcome("fatal")),
        None
    );
    assert_eq!(
        snapshot.histogram_count("walle.delivery.latency", &BASE),
        Some(10)
    );
    assert_eq!(
        snapshot.histogram_count("walle.worker.read.latency", &[("pipeline", PIPELINE)]),
        Some(10)
    );
    assert!(
        snapshot.histogram_count("walle.delivery.duration", &BASE) >= Some(1),
        "at least one sink call"
    );
    // Committed one second ago: every latency sample is at least that.
    let sum = snapshot
        .histogram_sum("walle.delivery.latency", &BASE)
        .unwrap();
    assert!((10.0..60.0).contains(&sum), "latency sum {sum}");
}

#[tokio::test]
async fn worker_phases_recorded() {
    let log = Arc::new(MemoryLog::new(1));
    fill(log.as_ref(), &[1, 2, 3]).await;
    let harness = start(log, ScriptedSink::new(&[], 0), config());
    wait_until("committed", async || {
        harness.committed().await == Some(Offset(3))
    })
    .await;
    let (snapshot, _) = harness.stop().await;

    for phase in ["read", "deliver", "commit"] {
        assert!(
            snapshot.histogram_count(
                "walle.worker.phase.duration",
                &[("pipeline", PIPELINE), ("phase", phase)]
            ) >= Some(1),
            "phase {phase}"
        );
    }
}

/// While the worker knows nothing is parked it skips the parking probes, and a skipped probe
/// records no phase sample: `retry` has only the `any_parked` check, `blocked` none.
#[tokio::test]
async fn skipped_parking_probes_record_no_phase_sample() {
    let log = Arc::new(MemoryLog::new(1));
    fill(log.as_ref(), &[1, 2, 3]).await;
    let harness = start(log, ScriptedSink::new(&[], 0), config());
    wait_until("committed", async || {
        harness.committed().await == Some(Offset(3))
    })
    .await;
    let (snapshot, _) = harness.stop().await;

    let count = |phase: &str| {
        snapshot
            .histogram_count(
                "walle.worker.phase.duration",
                &[("pipeline", PIPELINE), ("phase", phase)],
            )
            .unwrap_or(0)
    };
    assert_eq!(count("blocked"), 0, "no blocked_keys probe was made");
    // One `any_parked` check per IDLE_WAIT window (two at most, on a loaded box), not one per tick.
    assert!(
        (1..=2).contains(&count("retry")),
        "retry {}",
        count("retry")
    );
    assert!(count("read") >= 1);
}

#[tokio::test]
async fn changes_without_a_commit_timestamp_are_not_timed() {
    let log = Arc::new(MemoryLog::new(1));
    let lease = WriterLease {
        writer: "test".into(),
        epoch: 1,
    };
    log.append(&lease, 0, vec![change("s", 0, 1), change("s", 1, 2)])
        .await
        .unwrap();
    let harness = start(log, ScriptedSink::new(&[], 0), config());
    wait_until("committed", async || {
        harness.committed().await == Some(Offset(2))
    })
    .await;
    let (snapshot, _) = harness.stop().await;

    assert_eq!(
        snapshot.counter("walle.deliveries", &outcome("ok")),
        Some(2.0)
    );
    assert_eq!(
        snapshot.histogram_count("walle.delivery.latency", &BASE),
        None
    );
    assert_eq!(
        snapshot.histogram_count("walle.worker.read.latency", &[("pipeline", PIPELINE)]),
        None
    );
}

#[tokio::test]
async fn failures_count_by_outcome_and_park() {
    let log = Arc::new(MemoryLog::new(1));
    fill(log.as_ref(), &[1, 7, 2, 7]).await;
    // Key 7 never succeeds: its two changes are parked (the second behind the first).
    let harness = start(log, ScriptedSink::new(&[7], usize::MAX), config());
    wait_until("committed", async || {
        harness.committed().await == Some(Offset(4))
    })
    .await;
    let (snapshot, _) = harness.stop().await;

    assert_eq!(
        snapshot.counter("walle.deliveries", &outcome("ok")),
        Some(2.0)
    );
    // The log path delivered key 7's first change and the sink failed it; the second change of
    // the key follows it in the same batch and is failed by the sink contract too.
    assert!(snapshot.counter("walle.deliveries", &outcome("retryable")) >= Some(1.0));
    assert_eq!(
        snapshot.counter(
            "walle.parked",
            &[("pipeline", PIPELINE), ("status", "retrying")]
        ),
        Some(2.0)
    );
    assert_eq!(
        snapshot.counter("walle.parked", &[("status", "dead")]),
        None
    );
}

#[tokio::test]
async fn retries_counted() {
    let log = Arc::new(MemoryLog::new(1));
    fill(log.as_ref(), &[7]).await;
    // Fails its first two attempts: the log path's, then one retry; the second retry succeeds.
    let sink = ScriptedSink::new(&[7], 2);
    let harness = start(log, sink.clone(), config());
    wait_until("delivered on the third attempt", async || {
        sink.attempts.lock().unwrap().values().any(|n| *n >= 3)
    })
    .await;
    // The ack and the metrics write follow the sink call: let the retry path finish.
    wait_until("parked store empty", async || {
        harness
            .parking
            .list(
                PIPELINE,
                ParkedFilter {
                    status: None,
                    partition: None,
                    after: None,
                    limit: 10,
                },
            )
            .await
            .unwrap()
            .is_empty()
    })
    .await;
    let (snapshot, _) = harness.stop().await;

    let retries = |name: &str| {
        snapshot.counter(
            "walle.retries",
            &[("pipeline", PIPELINE), ("outcome", name)],
        )
    };
    assert_eq!(retries("retryable"), Some(1.0));
    assert_eq!(retries("ok"), Some(1.0));
    assert_eq!(retries("fatal"), None);
    // One log-path failure, one retry-path failure, one retry-path success.
    assert_eq!(
        snapshot.counter("walle.deliveries", &outcome("retryable")),
        Some(2.0)
    );
    assert_eq!(
        snapshot.counter("walle.deliveries", &outcome("ok")),
        Some(1.0)
    );
}

#[tokio::test]
async fn discard_old_counts_tombstones_by_reason() {
    let log = Arc::new(MemoryLog::new(1));
    // Keys 7, 8 and 9 never succeed; the store holds two entries, so parking key 9's change
    // purges the oldest.
    let mut cfg = config();
    cfg.failure.retry = retry(200, 1000);
    cfg.failure.limits.max_messages = 2;
    cfg.failure.discard = Discard::Old;
    fill(log.as_ref(), &[7, 8]).await;
    let harness = start(log, ScriptedSink::new(&[7, 8, 9], usize::MAX), cfg);
    wait_until("two parked", async || {
        harness.committed().await == Some(Offset(2))
    })
    .await;
    fill(harness.log.as_ref(), &[9]).await;
    wait_until("third parked", async || {
        harness.committed().await == Some(Offset(3))
    })
    .await;
    let (snapshot, _) = harness.stop().await;

    assert_eq!(
        snapshot.counter(
            "walle.tombstones",
            &[("pipeline", PIPELINE), ("reason", "discarded_old")]
        ),
        Some(1.0)
    );
    assert_eq!(
        snapshot.counter("walle.tombstones", &[("reason", "at_most_once_failed")]),
        None
    );
}

#[tokio::test]
async fn expired_dead_entries_count_as_expired_tombstones() {
    let log = Arc::new(MemoryLog::new(1));
    fill(log.as_ref(), &[7]).await;
    // A fatal error parks the change dead; with a tiny `max_age` the next expiry pass (the first
    // runs immediately, later ones every 30 s of worker clock) removes it.
    struct Fatal;
    #[async_trait]
    impl Sink for Fatal {
        fn kind(&self) -> &'static str {
            SINK
        }
        async fn deliver(&self, batch: &[Change]) -> BatchOutcome {
            batch
                .iter()
                .map(|_| Err(SinkError::fatal("poison")))
                .collect()
        }
    }
    let mut cfg = config();
    cfg.failure.limits.max_age = Some(Duration::from_millis(1));
    let clock_now = Arc::new(std::sync::atomic::AtomicI64::new(now_micros()));
    let read = Arc::clone(&clock_now);
    let parking = Arc::new(MemoryParking::new());
    let capture = MetricsCapture::new();
    let worker = Worker::new(
        log.clone(),
        parking.clone(),
        Arc::new(MemorySchemaRegistry::new()),
        Arc::new(Fatal),
        cfg,
    )
    .with_clock(Arc::new(move || read.load(Ordering::SeqCst)))
    .with_metrics(WorkerMetrics::new(&capture.meter()));
    let shutdown = CancellationToken::new();
    let token = shutdown.clone();
    let handle = tokio::spawn(async move { worker.run(token).await });

    wait_until("parked dead", async || {
        parking.stats(PIPELINE).await.unwrap().dead.messages == 1
    })
    .await;
    // Jump the worker clock past the expiry interval.
    clock_now.fetch_add(60_000_000, Ordering::SeqCst);
    wait_until("expired", async || {
        parking.stats(PIPELINE).await.unwrap().dead.messages == 0
    })
    .await;
    shutdown.cancel();
    handle.await.unwrap().unwrap();

    let snapshot = capture.collect().await;
    assert_eq!(
        snapshot.counter(
            "walle.tombstones",
            &[("pipeline", PIPELINE), ("reason", "expired")]
        ),
        Some(1.0)
    );
    assert_eq!(
        snapshot.counter(
            "walle.parked",
            &[("pipeline", PIPELINE), ("status", "dead")]
        ),
        Some(1.0)
    );
    assert_eq!(
        snapshot.counter("walle.deliveries", &outcome("fatal")),
        Some(1.0)
    );
}

#[tokio::test]
async fn discard_block_stall_counted_once_per_episode() {
    let log = Arc::new(MemoryLog::new(1));
    let mut cfg = config();
    cfg.failure.retry = retry(200, 1000);
    cfg.failure.limits.max_messages = 2;
    cfg.failure.discard = Discard::Block;
    fill(log.as_ref(), &[7, 8]).await;
    let harness = start(log, ScriptedSink::new(&[7, 8, 9], usize::MAX), cfg);
    wait_until("two parked", async || {
        harness.committed().await == Some(Offset(2))
    })
    .await;

    // The third failure does not fit: the partition is held back, however many ticks it takes.
    fill(harness.log.as_ref(), &[9]).await;
    wait_until("stalled", async || {
        harness
            .capture
            .collect()
            .await
            .counter("walle.partitions.stalled", &[])
            == Some(1.0)
    })
    .await;
    tokio::time::sleep(Duration::from_millis(800)).await;
    let during = harness.capture.collect().await;
    assert_eq!(
        during.counter("walle.discard.block.stalls", &[("pipeline", PIPELINE)]),
        Some(1.0),
        "one episode, however many held-back ticks"
    );
    assert_eq!(
        during.counter("walle.partitions.stalled", &[("pipeline", PIPELINE)]),
        Some(1.0)
    );

    // An operator frees room: the held batch is parked and the stall ends.
    let first = harness
        .parking
        .list(
            PIPELINE,
            ParkedFilter {
                status: None,
                partition: None,
                after: None,
                limit: 10,
            },
        )
        .await
        .unwrap()[0]
        .id;
    harness
        .parking
        .remove(PIPELINE, &[first], "skipped", 0, None)
        .await
        .unwrap();
    wait_until("advances", async || {
        harness.committed().await == Some(Offset(3))
    })
    .await;
    let (snapshot, _) = harness.stop().await;
    assert_eq!(
        snapshot.counter("walle.partitions.stalled", &[("pipeline", PIPELINE)]),
        Some(0.0)
    );
    assert_eq!(
        snapshot.counter("walle.discard.block.stalls", &[("pipeline", PIPELINE)]),
        Some(1.0)
    );
}

#[tokio::test]
async fn at_most_once_failure_tombstone_counted() {
    let log = Arc::new(MemoryLog::new(1));
    fill(log.as_ref(), &[1, 7, 2]).await;
    let cfg = WorkerConfig {
        delivery: DeliveryGuarantee::AtMostOnce,
        ..config()
    };
    let harness = start(log, ScriptedSink::new(&[7], usize::MAX), cfg);
    wait_until("tombstoned", async || {
        !harness
            .parking
            .tombstones(PIPELINE, 10)
            .await
            .unwrap()
            .is_empty()
    })
    .await;
    let (snapshot, _) = harness.stop().await;

    assert_eq!(
        snapshot.counter(
            "walle.tombstones",
            &[("pipeline", PIPELINE), ("reason", "at_most_once_failed")]
        ),
        Some(1.0)
    );
    assert_eq!(
        snapshot.counter("walle.deliveries", &outcome("ok")),
        Some(2.0)
    );
    assert_eq!(
        snapshot.counter("walle.deliveries", &outcome("retryable")),
        Some(1.0)
    );
    assert_eq!(
        snapshot.histogram_count("walle.delivery.latency", &BASE),
        Some(2)
    );
    assert_eq!(snapshot.counter("walle.parked", &[]), None);
}
