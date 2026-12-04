//! Workers reading a source's namespace view across the shared end `E_i` (plan 12c, decision
//! N2): the stream of logical partition `i` is the shared partition's entries below `E_i`, then
//! the namespace's from `E_i` on. Against a `MemoryLog` whose frozen shared range holds two
//! sources' entries; one partition; the lsn of a change equals its logical offset.

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use bytes::Bytes;
use tokio_util::sync::CancellationToken;
use walle_core::log::WriterLease;
use walle_core::log::{ConsumerGroup, ConsumerLease, LogNamespaces as _, LogStore, Offset};
use walle_core::parking::{ParkedFilter, ParkedStatus, ParkingStore as _};
use walle_core::sink::{
    BatchOutcome, DeliveryGuarantee, Sink, SinkCommit, SinkError, SinkSession, TransactionalSink,
    TxnOutcome,
};
use walle_core::{Change, SourceId, Value};
use walle_testkit::{
    MemoryLog, MemoryParking, MemorySchemaRegistry, MemoryTxnSink, TxnScript, change,
};
use walle_worker::{Exhausted, FailurePolicy, RetryPolicy, Worker, WorkerConfig, WorkerError};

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

fn lease() -> ConsumerLease {
    ConsumerLease {
        member: "w".into(),
        epoch: 1,
    }
}

/// Pipeline `p` of source `a` on partition 0, with fast retries.
fn config(exhausted: Exhausted) -> WorkerConfig {
    WorkerConfig {
        source: Some(SourceId::from("a")),
        failure: FailurePolicy {
            retry: RetryPolicy {
                initial: Duration::from_millis(10),
                max: Duration::from_millis(50),
                max_attempts: None,
                jitter: 0.0,
            },
            exhausted,
            ..FailurePolicy::default()
        },
        ..WorkerConfig::new(PIPELINE, group(), lease(), vec![0])
    }
}

/// A log whose shared partition 0 holds one entry per `(source, key)`, at offsets (and lsns)
/// 0, 1, ...; `E_0` is its length.
fn shared(entries: &[(&str, i64)]) -> Arc<MemoryLog> {
    Arc::new(MemoryLog::with_shared(
        1,
        entries
            .iter()
            .enumerate()
            .map(|(lsn, (source, key))| (0, change(source, lsn as u64, *key)))
            .collect(),
    ))
}

/// Appends changes of source `a` with `keys` to partition 0 of `view` as its reader would,
/// with lsn == logical offset.
async fn append_a(view: &dyn LogStore, keys: &[i64]) {
    let lease = WriterLease {
        writer: "reader:a".into(),
        epoch: 1,
    };
    let start = view.end(0).await.unwrap().0;
    let batch = keys
        .iter()
        .enumerate()
        .map(|(i, k)| change("a", start + i as u64, *k))
        .collect();
    view.append(&lease, 0, batch).await.unwrap();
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

/// Abort the worker task, as a crash would.
async fn crash(handle: Handle) {
    handle.abort();
    assert!(handle.await.unwrap_err().is_cancelled());
}

async fn wait_until(what: &str, timeout: Duration, mut cond: impl AsyncFnMut() -> bool) {
    let deadline = Instant::now() + timeout;
    while !cond().await {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

async fn committed(view: &dyn LogStore) -> Option<Offset> {
    view.committed(&group(), 0).await.unwrap()
}

/// Delivers every change except those `reject` matches, which fail fatally.
struct Rejecting {
    reject: fn(&Change) -> bool,
    delivered: Mutex<Vec<(i64, u64)>>,
}

impl Rejecting {
    fn delivered(&self) -> Vec<(i64, u64)> {
        self.delivered.lock().unwrap().clone()
    }
}

#[async_trait]
impl Sink for Rejecting {
    fn kind(&self) -> &'static str {
        "rejecting"
    }

    async fn deliver(&self, batch: &[Change]) -> BatchOutcome {
        batch
            .iter()
            .map(|c| {
                if (self.reject)(c) {
                    return Err(SinkError::fatal("rejected by the sink"));
                }
                self.delivered.lock().unwrap().push((key_of(c), lsn_of(c)));
                Ok(())
            })
            .collect()
    }
}

/// `(key, offset, status)` of every parked entry of the pipeline, in offset order.
async fn parked(parking: &MemoryParking) -> Vec<(Bytes, u64, ParkedStatus)> {
    let filter = ParkedFilter {
        status: None,
        partition: None,
        after: None,
        limit: 1000,
    };
    let mut entries: Vec<_> = parking
        .list(PIPELINE, filter)
        .await
        .unwrap()
        .into_iter()
        .map(|e| (e.group_key, e.log_offset.0, e.status))
        .collect();
    entries.sort_by_key(|e| e.1);
    entries
}

/// Review Focus 2: key 7's last shared entry is parked dead (`exhausted: block`) and its next
/// change lands in the namespace. That change parks behind the dead one (same logical
/// partition, same key) and is never delivered; the other keys flow past `E_0`.
#[tokio::test]
async fn dead_key_in_shared_range_blocks_its_namespace_changes() {
    // E_0 = 6. Source b's key 7 (offset 4) is another key and not this pipeline's.
    let log = shared(&[("a", 1), ("b", 2), ("a", 7), ("a", 3), ("b", 7), ("a", 4)]);
    let view = log.open(&SourceId::from("a")).await.unwrap();
    let parking = Arc::new(MemoryParking::new());
    let sink = Arc::new(Rejecting {
        reject: |c| key_of(c) == 7 && lsn_of(c) == 2,
        delivered: Mutex::default(),
    });
    let (shutdown, handle) = spawn(Worker::new(
        Arc::clone(&view),
        parking.clone(),
        Arc::new(MemorySchemaRegistry::new()),
        sink.clone(),
        config(Exhausted::Block),
    ));
    wait_until(
        "the shared range committed",
        Duration::from_secs(3),
        async || committed(view.as_ref()).await == Some(Offset(6)),
    )
    .await;
    let key7 = change("a", 0, 7).group_key();
    assert_eq!(
        parked(&parking).await,
        vec![(key7.clone(), 2, ParkedStatus::Dead)]
    );

    // The namespace: key 7 again, then key 5.
    append_a(view.as_ref(), &[7, 5]).await;
    wait_until(
        "the namespace committed",
        Duration::from_secs(3),
        async || committed(view.as_ref()).await == Some(Offset(8)),
    )
    .await;
    // Retries of the parked change come every 10-50 ms: give several a chance.
    tokio::time::sleep(Duration::from_millis(300)).await;
    stop(shutdown, handle).await;

    assert_eq!(
        parked(&parking).await,
        vec![
            (key7.clone(), 2, ParkedStatus::Dead),
            (key7, 6, ParkedStatus::Retrying),
        ],
        "key 7's namespace change parks behind its dead shared one"
    );
    assert_eq!(
        sink.delivered(),
        vec![(1, 0), (3, 3), (4, 5), (5, 7)],
        "the other keys of a flow past E_0; key 7 and b's entries never"
    );
}

/// What one transaction was handed.
#[derive(Debug, Clone)]
struct Write {
    lsns: Vec<u64>,
    commit: SinkCommit,
    /// walle's committed offset when the transaction started.
    walle: Option<Offset>,
}

/// Wraps a `MemoryTxnSink`, recording every transaction as it starts.
struct Probe {
    inner: Arc<MemoryTxnSink>,
    log: Arc<dyn LogStore>,
    writes: Arc<Mutex<Vec<Write>>>,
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

/// An `exactly_once` worker of pipeline `p` (source `a`) on `view`, three entries per batch.
fn eos_worker(view: &Arc<dyn LogStore>, parking: &Arc<MemoryParking>, sink: Arc<Probe>) -> Worker {
    let cfg = WorkerConfig {
        delivery: DeliveryGuarantee::ExactlyOnce,
        sink_kind: "memory_txn".into(),
        max_batch: 3,
        ..config(Exhausted::Block)
    };
    Worker::exactly_once(
        Arc::clone(view),
        parking.clone(),
        Arc::new(MemorySchemaRegistry::new()),
        sink,
        cfg,
    )
}

/// The shared range of the crossing tests: 10 entries, `a` owns 0, 2, 4 and 6. With three
/// entries per batch the last shared batch is offset 9 alone, one of `b`'s: the crossing
/// transaction is empty after the source filter.
const CROSSING: [(&str, i64); 10] = [
    ("a", 1),
    ("b", 1),
    ("a", 2),
    ("b", 2),
    ("a", 3),
    ("b", 3),
    ("a", 1),
    ("b", 4),
    ("b", 5),
    ("b", 1),
];

/// Review Focus 4, with a crash after each sink commit when `crash_each` (the sink commits, then
/// hangs until the worker is dropped, so walle's commit is behind and a new worker reconciles).
async fn crosses_the_shared_end_exactly_once(crash_each: bool) {
    let log = shared(&CROSSING);
    let view = log.open(&SourceId::from("a")).await.unwrap();
    append_a(view.as_ref(), &[4, 1, 5, 2, 6]).await;
    let end = 15; // E_0 + 5
    let parking = Arc::new(MemoryParking::new());
    let sink = Arc::new(MemoryTxnSink::new());
    let probe = Arc::new(Probe {
        inner: sink.clone(),
        log: Arc::clone(&view),
        writes: Arc::default(),
    });
    if crash_each {
        let mut crashes = 0;
        while sink.committed(0).map(|c| c.next) != Some(Offset(end)) {
            let before = sink.committed(0).map(|c| c.next);
            sink.script([TxnScript::CommitThenHang]);
            let (_shutdown, handle) = spawn(eos_worker(&view, &parking, probe.clone()));
            wait_until("the next sink commit", Duration::from_secs(3), async || {
                sink.committed(0).map(|c| c.next) != before
            })
            .await;
            crash(handle).await;
            crashes += 1;
            assert!(crashes <= 10, "more transactions than batches");
        }
        assert_eq!(crashes, 6, "one crash per transaction");
    }
    let (shutdown, handle) = spawn(eos_worker(&view, &parking, probe.clone()));
    wait_until(
        "both sides committed the end",
        Duration::from_secs(3),
        async || {
            sink.committed(0).map(|c| c.next) == Some(Offset(end))
                && committed(view.as_ref()).await == Some(Offset(end))
        },
    )
    .await;
    stop(shutdown, handle).await;

    let visible: Vec<u64> = sink.visible(0).iter().map(lsn_of).collect();
    assert_eq!(
        visible,
        vec![0, 2, 4, 6, 10, 11, 12, 13, 14],
        "a's 9 changes, each once, in order"
    );
    assert!(sink.visible(0).iter().all(|c| c.source_id.0 == "a"));
    let writes = probe.writes.lock().unwrap().clone();
    let batches: Vec<(Vec<u64>, u64)> = writes
        .iter()
        .map(|w| (w.lsns.clone(), w.commit.next.0))
        .collect();
    assert_eq!(
        batches,
        vec![
            (vec![0, 2], 3),
            (vec![4], 6),
            (vec![6], 9),
            (vec![], 10),
            (vec![10, 11, 12], 13),
            (vec![13, 14], 15),
        ],
        "the crossing transaction commits E_0 alone; nothing is written twice"
    );
    // K = W at every step: each transaction starts where both sides agree.
    let mut agreed = Offset(0);
    for write in &writes {
        assert_eq!(write.walle, Some(agreed), "walle at the start of {write:?}");
        agreed = write.commit.next;
    }
    assert_eq!(sink.committed(0).map(|c| c.next), Some(Offset(end)));
    assert_eq!(committed(view.as_ref()).await, Some(Offset(end)));
}

#[tokio::test]
async fn eos_partition_crosses_the_shared_end_exactly_once() {
    crosses_the_shared_end_exactly_once(false).await;
    crosses_the_shared_end_exactly_once(true).await;
}

/// The namespace `g`'s row in partition 0 records, from the log's usage.
async fn row_namespace(log: &MemoryLog) -> Option<String> {
    use walle_core::retention::LogRetention as _;
    log.usage()
        .await
        .unwrap()
        .groups
        .into_iter()
        .find(|g| g.group == group().0 && g.partition == 0)
        .expect("g has a row")
        .namespace
}

/// A single-mode `exactly_once` worker whose group's row was written before namespaces (no
/// namespace recorded) adopts its source's namespace when it starts, before it commits anything
/// (decision N9): it joins its partition, which records the namespace and returns the committed
/// offset unchanged.
#[tokio::test]
async fn eos_single_mode_adopts_its_namespace_at_start() {
    let log = shared(&[("a", 1), ("b", 2)]);
    let view = log.open(&SourceId::from("a")).await.unwrap();
    assert_eq!(view.join(&group(), &lease(), 0).await.unwrap(), Offset(0));
    view.commit(&group(), &lease(), 0, Offset(2)).await.unwrap();
    log.test_unadopt("g", 0).await;
    assert_eq!(row_namespace(&log).await, None);

    let parking = Arc::new(MemoryParking::new());
    let sink = Arc::new(MemoryTxnSink::new());
    sink.script([TxnScript::CommitThenHang]);
    let probe = Arc::new(Probe {
        inner: sink.clone(),
        log: Arc::clone(&view),
        writes: Arc::default(),
    });
    let (shutdown, handle) = spawn(eos_worker(&view, &parking, probe.clone()));
    wait_until("g adopts namespace a", Duration::from_secs(3), async || {
        row_namespace(&log).await.is_some()
    })
    .await;
    assert_eq!(row_namespace(&log).await.as_deref(), Some("a"));
    assert_eq!(committed(view.as_ref()).await, Some(Offset(2)));
    stop(shutdown, handle).await;
}
