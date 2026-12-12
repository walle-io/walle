//! Pipeline transforms in the worker (`at_least_once` and `at_most_once`): table/op selection,
//! CEL filters and routes, column projection, transform errors, redelivery under a changed
//! transform, and fan-out (`explode`) delivered as one unit per input. One partition,
//! `MemoryLog` + `MemoryParking`; the lsn of a change equals its offset.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use bytes::Bytes;
use tokio_util::sync::CancellationToken;
use walle_core::log::{ConsumerGroup, ConsumerLease, LogStore, Offset, WriterLease};
use walle_core::parking::{ErrorInfo, Parked, ParkedFilter, ParkedStatus, ParkingStore, Tombstone};
use walle_core::payload::ChangeV1;
use walle_core::schema::{Column, NewSchema, SchemaRegistry as _};
use walle_core::sink::{BatchOutcome, Delivery, DeliveryGuarantee, Sink, SinkError};
use walle_core::{Change, Op, Position, RouteField, RouteKind, Row, SourceId, Value};
use walle_telemetry::WorkerMetrics;
use walle_telemetry::testing::{MetricsCapture, Snapshot};
use walle_testkit::{MemoryLog, MemoryParking, MemorySchemaRegistry, change};
use walle_transform::{
    ColumnRule, ExplodeSpec, HashSpec, OnTransformError, Secret, TableSelection, Transform,
    TransformConfig,
};
use walle_worker::{Exhausted, FailurePolicy, RetryPolicy, Worker, WorkerConfig, WorkerError};

const PIPELINE: &str = "p";
const P: (&str, &str) = ("pipeline", PIPELINE);

fn key_of(c: &Change) -> i64 {
    match c.key.0[0] {
        Value::Int(k) => k,
        ref other => panic!("unexpected key {other:?}"),
    }
}

fn lsn_of(c: &Change) -> u64 {
    c.position.as_postgres().expect("postgres position").0
}

/// The `n` column of a change's `after`, if it has one.
fn n_of(c: &Change) -> Option<i64> {
    match c.after.as_ref()?.0.get(1)? {
        Value::Int(n) => Some(*n),
        other => panic!("unexpected n {other:?}"),
    }
}

fn group_key(key: i64) -> Bytes {
    change("s", 0, key).group_key()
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

fn config(transform: Arc<Transform>) -> WorkerConfig {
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
        transform,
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

type FailFn = dyn Fn(&Change, usize) -> Option<SinkError> + Send + Sync;

/// Records every delivered change, and every message sent with its fencing offset. `fail` decides
/// per message (given how many times that message, an output of a change, was attempted before)
/// whether to fail it; after a failure, later messages of the same key in the batch fail too (the
/// sink ordering contract).
struct RecordingSink {
    delivered: Mutex<Vec<Change>>,
    sent: Mutex<Vec<(Change, u64)>>,
    attempts: Mutex<BTreeMap<(i64, u64, u32), usize>>,
    calls: AtomicUsize,
    fail: Box<FailFn>,
}

impl RecordingSink {
    fn new(
        fail: impl Fn(&Change, usize) -> Option<SinkError> + Send + Sync + 'static,
    ) -> Arc<Self> {
        Arc::new(Self {
            delivered: Mutex::default(),
            sent: Mutex::default(),
            attempts: Mutex::default(),
            calls: AtomicUsize::new(0),
            fail: Box::new(fail),
        })
    }

    fn ok() -> Arc<Self> {
        Self::new(|_, _| None)
    }

    fn delivered(&self) -> Vec<Change> {
        self.delivered.lock().unwrap().clone()
    }

    /// `(key, lsn)` of every delivered change, in delivery order.
    fn delivered_keys(&self) -> Vec<(i64, u64)> {
        self.delivered()
            .iter()
            .map(|c| (key_of(c), lsn_of(c)))
            .collect()
    }

    fn lsns_of(&self, key: i64) -> Vec<u64> {
        self.delivered_keys()
            .into_iter()
            .filter(|(k, _)| *k == key)
            .map(|(_, l)| l)
            .collect()
    }

    fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }

    /// Every message sent, delivered or not, with the fencing offset it was sent with.
    fn sent(&self) -> Vec<(Change, u64)> {
        self.sent.lock().unwrap().clone()
    }
}

#[async_trait]
impl Sink for RecordingSink {
    fn kind(&self) -> &'static str {
        "recording"
    }

    async fn deliver_fenced(&self, batch: &[Change], delivery: Delivery<'_>) -> BatchOutcome {
        self.sent
            .lock()
            .unwrap()
            .extend(batch.iter().cloned().zip(delivery.offsets.iter().copied()));
        self.deliver(batch).await
    }

    async fn deliver(&self, batch: &[Change]) -> BatchOutcome {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let mut attempts = self.attempts.lock().unwrap();
        let mut failed_keys = Vec::new();
        batch
            .iter()
            .map(|c| {
                let key = key_of(c);
                let n = attempts
                    .entry((key, lsn_of(c), c.output_index))
                    .or_default();
                *n += 1;
                if failed_keys.contains(&key) {
                    return Err(SinkError::retryable("earlier message of this key failed"));
                }
                if let Some(err) = (self.fail)(c, *n - 1) {
                    failed_keys.push(key);
                    return Err(err);
                }
                self.delivered.lock().unwrap().push(c.clone());
                Ok(())
            })
            .collect()
    }
}

type Handle = tokio::task::JoinHandle<Result<(), WorkerError>>;

struct Running {
    shutdown: CancellationToken,
    handle: Handle,
}

fn spawn(worker: Worker) -> Running {
    let shutdown = CancellationToken::new();
    let token = shutdown.clone();
    Running {
        shutdown,
        handle: tokio::spawn(async move { worker.run(token).await }),
    }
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
}

fn worker(
    log: &Arc<MemoryLog>,
    parking: &Arc<MemoryParking>,
    registry: &Arc<MemorySchemaRegistry>,
    sink: &Arc<RecordingSink>,
    config: WorkerConfig,
    capture: &MetricsCapture,
) -> Worker {
    Worker::new(
        log.clone(),
        parking.clone(),
        registry.clone(),
        sink.clone(),
        config,
    )
    .with_metrics(WorkerMetrics::new(&capture.meter()))
}

async fn wait_until(what: &str, mut cond: impl AsyncFnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while !cond().await {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

async fn committed(log: &dyn LogStore) -> Option<Offset> {
    log.committed(&ConsumerGroup("g".into()), 0).await.unwrap()
}

async fn wait_committed(log: &dyn LogStore, end: u64) {
    wait_until("all committed", async || {
        committed(log).await == Some(Offset(end))
    })
    .await;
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

async fn tombstones(parking: &MemoryParking) -> Vec<Tombstone> {
    parking.tombstones(PIPELINE, 100).await.unwrap()
}

fn now_micros() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_micros() as i64
}

fn filtered(snapshot: &Snapshot, reason: &str) -> Option<f64> {
    snapshot.counter("walle.filtered", &[P, ("reason", reason)])
}

fn transform_errors(snapshot: &Snapshot, stage: &str, action: &str) -> Option<f64> {
    snapshot.counter(
        "walle.transform.errors",
        &[P, ("stage", stage), ("action", action)],
    )
}

fn phase_samples(snapshot: &Snapshot, phase: &str) -> Option<u64> {
    snapshot.histogram_count("walle.worker.phase.duration", &[P, ("phase", phase)])
}

#[tokio::test]
async fn table_and_op_selection_commits_past() {
    let log = Arc::new(MemoryLog::new(1));
    let parking = Arc::new(MemoryParking::new());
    let registry = registry().await;
    let table = |lsn: u64, key: i64, table: &str, op: Op| Change {
        table: table.into(),
        op,
        ..row(lsn, key, Some(1))
    };
    append(
        log.as_ref(),
        vec![
            table(0, 1, "a", Op::Insert),
            table(1, 2, "b", Op::Insert),
            table(2, 3, "a", Op::Insert),
            table(3, 4, "b", Op::Insert),
            table(4, 5, "a", Op::Delete),
            table(5, 6, "a", Op::Insert),
        ],
    )
    .await;
    let transform = compile(TransformConfig {
        tables: TableSelection {
            include: Some(vec!["public.a".into()]),
            exclude: Vec::new(),
        },
        ops: Some(vec![Op::Insert]),
        ..TransformConfig::default()
    });
    let sink = RecordingSink::ok();
    let capture = MetricsCapture::new();
    let running = spawn(worker(
        &log,
        &parking,
        &registry,
        &sink,
        config(transform),
        &capture,
    ));
    wait_committed(log.as_ref(), 6).await;
    running.stop().await;

    assert_eq!(sink.delivered_keys(), vec![(1, 0), (3, 2), (6, 5)]);
    assert!(sink.delivered().iter().all(|c| c.table == "a"));
    let snapshot = capture.collect().await;
    assert_eq!(filtered(&snapshot, "table"), Some(2.0));
    assert_eq!(filtered(&snapshot, "op"), Some(1.0));
    assert!(all_parked(&parking).await.is_empty());
}

#[tokio::test]
async fn filter_false_commits_past_and_counts() {
    let log = Arc::new(MemoryLog::new(1));
    let parking = Arc::new(MemoryParking::new());
    let registry = registry().await;
    append(
        log.as_ref(),
        (0..10)
            .map(|i| row(i, i as i64 % 3, Some(i as i64)))
            .collect(),
    )
    .await;
    let sink = RecordingSink::ok();
    let capture = MetricsCapture::new();
    let running = spawn(worker(
        &log,
        &parking,
        &registry,
        &sink,
        config(compile(filter("after.n % 2 == 0"))),
        &capture,
    ));
    wait_committed(log.as_ref(), 10).await;
    running.stop().await;

    let ns: Vec<i64> = sink.delivered().iter().filter_map(n_of).collect();
    assert_eq!(ns, vec![0, 2, 4, 6, 8]);
    let snapshot = capture.collect().await;
    assert_eq!(filtered(&snapshot, "filter"), Some(5.0));
    assert!(phase_samples(&snapshot, "transform").is_some());
    assert!(all_parked(&parking).await.is_empty());
    assert!(tombstones(&parking).await.is_empty());
}

#[tokio::test]
async fn all_filtered_batch_makes_no_sink_call() {
    let log = Arc::new(MemoryLog::new(1));
    let parking = Arc::new(MemoryParking::new());
    let registry = registry().await;
    append(log.as_ref(), (0..5).map(|i| row(i, 1, Some(1))).collect()).await;
    let sink = RecordingSink::ok();
    let capture = MetricsCapture::new();
    let running = spawn(worker(
        &log,
        &parking,
        &registry,
        &sink,
        config(compile(filter("op == 'delete'"))),
        &capture,
    ));
    wait_committed(log.as_ref(), 5).await;
    running.stop().await;

    assert_eq!(sink.calls(), 0);
    let snapshot = capture.collect().await;
    assert_eq!(filtered(&snapshot, "filter"), Some(5.0));
}

#[tokio::test]
async fn projected_change_reaches_sink_raw_change_is_parked() {
    let log = Arc::new(MemoryLog::new(1));
    let parking = Arc::new(MemoryParking::new());
    let registry = registry().await;
    append(log.as_ref(), vec![row(0, 1, Some(5))]).await;
    let transform = compile(TransformConfig {
        columns: vec![ColumnRule {
            tables: vec!["public.t".into()],
            include: None,
            exclude: vec!["secret".into()],
            rename: BTreeMap::new(),
            ..Default::default()
        }],
        ..TransformConfig::default()
    });
    // Fatal on the first attempt: the change stays parked (dead) until retried below.
    let sink = RecordingSink::new(|_, n| (n == 0).then(|| SinkError::fatal("rejected")));
    let capture = MetricsCapture::new();
    let running = spawn(worker(
        &log,
        &parking,
        &registry,
        &sink,
        config(transform),
        &capture,
    ));
    wait_committed(log.as_ref(), 1).await;

    let parked = all_parked(&parking).await;
    assert_eq!(parked.len(), 1);
    assert_eq!(parked[0].status, ParkedStatus::Dead);
    assert_eq!(
        parked[0].change.after,
        Some(Row(vec![
            Value::Int(1),
            Value::Int(5),
            Value::Text("s3cret".into())
        ])),
        "parked as read from the log"
    );

    let ids: Vec<_> = parked.iter().map(|e| e.id).collect();
    parking
        .retry_now(PIPELINE, Some(&ids), now_micros())
        .await
        .unwrap();
    wait_until("redelivered", async || !sink.delivered().is_empty()).await;
    running.stop().await;

    let delivered = sink.delivered();
    assert_eq!(delivered.len(), 1);
    assert_eq!(
        delivered[0].after,
        Some(Row(vec![Value::Int(1), Value::Int(5)])),
        "the redelivered change is projected"
    );
    let names: Vec<&str> = delivered[0]
        .schema
        .as_ref()
        .unwrap()
        .columns
        .iter()
        .map(|c| c.name.as_str())
        .collect();
    assert_eq!(names, vec!["id", "n"]);
    assert!(all_parked(&parking).await.is_empty());
}

/// `drop_if` and an empty `explode` filter (counted by reason); one output is delivered as
/// today; a fan-out to more than one output delivers every output, in order.
#[tokio::test]
async fn drop_if_explode_and_fan_out() {
    let log = Arc::new(MemoryLog::new(1));
    let parking = Arc::new(MemoryParking::new());
    let registry = registry().await;
    append(
        log.as_ref(),
        vec![
            row(0, 1, Some(1)),
            row(1, 2, Some(2)),
            row(2, 3, Some(0)),
            row(3, 4, Some(3)),
        ],
    )
    .await;
    let sink = RecordingSink::ok();
    let capture = MetricsCapture::new();
    let transform = compile(TransformConfig {
        columns: vec![ColumnRule {
            tables: vec!["public.t".into()],
            drop_if: Some("out.after.n == 0".into()),
            explode: Some(ExplodeSpec {
                expr: "after.n == 2 ? [1, 2] : after.n == 3 ? [] : [after.n]".into(),
                r#as: "item".into(),
            }),
            ..ColumnRule::default()
        }],
        on_transform_error: OnTransformError::Skip,
        ..TransformConfig::default()
    });
    let running = spawn(worker(
        &log,
        &parking,
        &registry,
        &sink,
        config(transform),
        &capture,
    ));
    wait_committed(log.as_ref(), 4).await;
    running.stop().await;

    let delivered = sink.delivered();
    let summary: Vec<(i64, u32, Value)> = delivered
        .iter()
        .map(|c| {
            (
                key_of(c),
                c.output_index,
                c.after.as_ref().unwrap().0[3].clone(),
            )
        })
        .collect();
    assert_eq!(
        summary,
        vec![
            (1, 0, Value::Int(1)),
            (2, 0, Value::Int(1)),
            (2, 1, Value::Int(2)),
        ]
    );
    assert!(tombstones(&parking).await.is_empty());
    assert!(all_parked(&parking).await.is_empty());
    let snapshot = capture.collect().await;
    assert_eq!(transform_errors(&snapshot, "compute", "skip"), None);
    assert_eq!(filtered(&snapshot, "drop_if"), Some(1.0));
    assert_eq!(filtered(&snapshot, "explode_empty"), Some(1.0));
}

/// key 1: n=1, (no n), n=2; key 2: n=1, n=2 — then, in a second batch, key 1 n=3.
fn eval_error_log() -> Vec<Change> {
    vec![
        row(0, 1, Some(1)),
        row(1, 1, None),
        row(2, 2, Some(1)),
        row(3, 1, Some(2)),
        row(4, 2, Some(2)),
    ]
}

#[tokio::test]
async fn eval_error_dead_parks_and_blocks_key() {
    let log = Arc::new(MemoryLog::new(1));
    let parking = Arc::new(MemoryParking::new());
    let registry = registry().await;
    append(log.as_ref(), eval_error_log()).await;
    let sink = RecordingSink::ok();
    let capture = MetricsCapture::new();
    let running = spawn(worker(
        &log,
        &parking,
        &registry,
        &sink,
        config(compile(filter("after.n > 0"))),
        &capture,
    ));
    wait_committed(log.as_ref(), 5).await;
    // A later batch: the key stays blocked behind its dead change.
    append(log.as_ref(), vec![row(5, 1, Some(3))]).await;
    wait_committed(log.as_ref(), 6).await;
    running.stop().await;

    assert_eq!(sink.lsns_of(1), vec![0]);
    assert_eq!(sink.lsns_of(2), vec![2, 4]);
    let parked = all_parked(&parking).await;
    let summary: Vec<(Bytes, u64, ParkedStatus, u32)> = parked
        .iter()
        .map(|e| (e.group_key.clone(), e.log_offset.0, e.status, e.attempts))
        .collect();
    let k1 = group_key(1);
    assert_eq!(
        summary,
        vec![
            (k1.clone(), 1, ParkedStatus::Dead, 0),
            (k1.clone(), 3, ParkedStatus::Retrying, 0),
            (k1, 5, ParkedStatus::Retrying, 0),
        ]
    );
    let error = parked[0].last_error.as_deref().unwrap();
    assert!(error.starts_with("filter: "), "{error}");
    assert_eq!(parked[0].error_info, ErrorInfo::transform());
    assert_eq!(parked[0].change, row(1, 1, None), "parked as read");
    let snapshot = capture.collect().await;
    assert_eq!(transform_errors(&snapshot, "filter", "dead"), Some(1.0));
    assert_eq!(
        snapshot.counter("walle.parked", &[P, ("status", "dead")]),
        Some(1.0)
    );
    assert!(tombstones(&parking).await.is_empty());
}

#[tokio::test]
async fn eval_error_dead_with_exhausted_skip_lets_key_flow() {
    let log = Arc::new(MemoryLog::new(1));
    let parking = Arc::new(MemoryParking::new());
    let registry = registry().await;
    append(log.as_ref(), eval_error_log()).await;
    let sink = RecordingSink::ok();
    let capture = MetricsCapture::new();
    let mut cfg = config(compile(filter("after.n > 0")));
    cfg.failure.exhausted = Exhausted::Skip;
    let running = spawn(worker(&log, &parking, &registry, &sink, cfg, &capture));
    wait_committed(log.as_ref(), 5).await;
    append(log.as_ref(), vec![row(5, 1, Some(3))]).await;
    wait_committed(log.as_ref(), 6).await;
    running.stop().await;

    assert_eq!(sink.lsns_of(1), vec![0, 3, 5]);
    assert_eq!(sink.lsns_of(2), vec![2, 4]);
    let parked = all_parked(&parking).await;
    assert_eq!(parked.len(), 1);
    assert_eq!(parked[0].log_offset, Offset(1));
    assert_eq!(parked[0].status, ParkedStatus::Dead);
    let snapshot = capture.collect().await;
    assert_eq!(transform_errors(&snapshot, "filter", "dead"), Some(1.0));
}

#[tokio::test]
async fn eval_error_skip_tombstones_and_counts() {
    let log = Arc::new(MemoryLog::new(1));
    let parking = Arc::new(MemoryParking::new());
    let registry = registry().await;
    append(log.as_ref(), eval_error_log()).await;
    let sink = RecordingSink::ok();
    let capture = MetricsCapture::new();
    let transform = compile(TransformConfig {
        on_transform_error: OnTransformError::Skip,
        ..filter("after.n > 0")
    });
    let running = spawn(worker(
        &log,
        &parking,
        &registry,
        &sink,
        config(transform),
        &capture,
    ));
    wait_committed(log.as_ref(), 5).await;
    running.stop().await;

    assert_eq!(sink.lsns_of(1), vec![0, 3]);
    assert_eq!(sink.lsns_of(2), vec![2, 4]);
    assert!(all_parked(&parking).await.is_empty());
    let stones = tombstones(&parking).await;
    assert_eq!(stones.len(), 1);
    assert_eq!(stones[0].reason, "transform_skipped");
    assert_eq!(stones[0].log_offset, Offset(1));
    assert_eq!(stones[0].group_key, group_key(1));
    let snapshot = capture.collect().await;
    assert_eq!(transform_errors(&snapshot, "filter", "skip"), Some(1.0));
    assert_eq!(
        snapshot.counter("walle.tombstones", &[P, ("reason", "transform_skipped")]),
        Some(1.0)
    );
}

/// Collects formatted `tracing` output.
#[derive(Clone, Default)]
struct Logs(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for Logs {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl Logs {
    fn text(&self) -> String {
        String::from_utf8(self.0.lock().unwrap().clone()).unwrap()
    }
}

/// The process-wide `tracing` output of this test binary. Global rather than per test
/// (`set_default`): a thread-local subscriber can miss an event whose callsite another test's
/// thread registers concurrently.
fn global_logs() -> Logs {
    static LOGS: std::sync::OnceLock<Logs> = std::sync::OnceLock::new();
    LOGS.get_or_init(|| {
        let logs = Logs::default();
        let writer = logs.clone();
        tracing_subscriber::fmt()
            .with_writer(move || writer.clone())
            .with_ansi(false)
            .with_max_level(tracing::Level::WARN)
            .init();
        logs
    })
    .clone()
}

/// A route that fails at evaluation on a value it holds (as a `${TOKEN}` interpolated into it
/// at config load would): neither the WARN log nor the parked change's `last_error` quotes it.
#[tokio::test]
async fn eval_error_never_logs_or_parks_a_value() {
    const SECRET: &str = "tok-SECRET-123";
    let logs = global_logs();

    let log = Arc::new(MemoryLog::new(1));
    let parking = Arc::new(MemoryParking::new());
    let registry = registry().await;
    append(log.as_ref(), vec![row(0, 1, Some(5)), row(1, 2, Some(6))]).await;
    let sink = RecordingSink::ok();
    let capture = MetricsCapture::new();
    let transform = compile(TransformConfig {
        route: [("topic".to_string(), format!("'Bearer {SECRET}' + after.n"))].into(),
        ..TransformConfig::default()
    });
    let running = spawn(worker(
        &log,
        &parking,
        &registry,
        &sink,
        config(transform),
        &capture,
    ));
    wait_committed(log.as_ref(), 2).await;
    running.stop().await;

    let text = logs.text();
    assert!(text.contains("transform failed"), "{text}");
    assert!(!text.contains(SECRET), "{text}");
    assert!(
        text.contains("error=topic: cel: unsupported operator add (string, int)"),
        "{text}"
    );
    assert!(sink.delivered().is_empty());
    let parked = all_parked(&parking).await;
    assert_eq!(parked.len(), 2);
    for entry in &parked {
        assert_eq!(entry.status, ParkedStatus::Dead);
        assert_eq!(entry.error_info, ErrorInfo::transform());
        let error = entry.last_error.as_deref().unwrap();
        assert_eq!(
            error,
            "route: topic: cel: unsupported operator add (string, int)"
        );
    }
    let snapshot = capture.collect().await;
    assert_eq!(transform_errors(&snapshot, "route", "dead"), Some(2.0));
}

/// Parks `changes` dead with an identity worker whose sink rejects key 7, then makes the parked
/// entries due now. Returns their ids.
async fn park_key_7(
    log: &Arc<MemoryLog>,
    parking: &Arc<MemoryParking>,
    registry: &Arc<MemorySchemaRegistry>,
    changes: Vec<Change>,
) -> usize {
    let end = changes.len() as u64;
    append(log.as_ref(), changes).await;
    let sink = RecordingSink::new(|c, _| (key_of(c) == 7).then(|| SinkError::fatal("rejected")));
    let running = spawn(worker(
        log,
        parking,
        registry,
        &sink,
        config(Arc::new(Transform::identity())),
        &MetricsCapture::new(),
    ));
    wait_committed(log.as_ref(), end).await;
    running.stop().await;
    let ids: Vec<_> = all_parked(parking).await.iter().map(|e| e.id).collect();
    assert!(!ids.is_empty());
    parking
        .retry_now(PIPELINE, Some(&ids), now_micros())
        .await
        .unwrap();
    ids.len()
}

#[tokio::test]
async fn redelivery_reapplies_new_filter_and_removes() {
    let log = Arc::new(MemoryLog::new(1));
    let parking = Arc::new(MemoryParking::new());
    let registry = registry().await;
    let parked = park_key_7(&log, &parking, &registry, vec![row(0, 7, Some(1))]).await;
    assert_eq!(parked, 1);

    let sink = RecordingSink::ok();
    let capture = MetricsCapture::new();
    let running = spawn(worker(
        &log,
        &parking,
        &registry,
        &sink,
        config(compile(filter("op == 'delete'"))),
        &capture,
    ));
    wait_until("removed", async || all_parked(&parking).await.is_empty()).await;
    running.stop().await;

    assert_eq!(sink.calls(), 0, "never delivered");
    assert!(tombstones(&parking).await.is_empty());
    let snapshot = capture.collect().await;
    assert_eq!(filtered(&snapshot, "filter"), Some(1.0));
}

#[tokio::test]
async fn redelivery_eval_failure_marks_dead() {
    let log = Arc::new(MemoryLog::new(1));
    let parking = Arc::new(MemoryParking::new());
    let registry = registry().await;
    let parked = park_key_7(
        &log,
        &parking,
        &registry,
        vec![row(0, 7, None), row(1, 7, Some(5))],
    )
    .await;
    assert_eq!(parked, 2);

    let sink = RecordingSink::ok();
    let capture = MetricsCapture::new();
    let running = spawn(worker(
        &log,
        &parking,
        &registry,
        &sink,
        config(compile(filter("after.n > 0"))),
        &capture,
    ));
    wait_until("marked dead", async || {
        all_parked(&parking)
            .await
            .first()
            .is_some_and(|e| e.status == ParkedStatus::Dead)
    })
    .await;
    // Give it time to (wrongly) deliver the entry behind the dead one.
    tokio::time::sleep(Duration::from_millis(100)).await;
    running.stop().await;

    assert_eq!(sink.calls(), 0, "the key is blocked at its dead head");
    let parked = all_parked(&parking).await;
    assert_eq!(parked.len(), 2);
    assert_eq!(parked[0].attempts, 1);
    let error = parked[0].last_error.as_deref().unwrap();
    assert!(error.starts_with("filter: "), "{error}");
    assert_eq!(parked[0].error_info, ErrorInfo::transform());
    assert_eq!(
        parked[0].change,
        row(0, 7, None),
        "still the change as read"
    );
    assert_eq!(parked[1].status, ParkedStatus::Retrying, "untouched");
    let snapshot = capture.collect().await;
    assert_eq!(transform_errors(&snapshot, "filter", "dead"), Some(1.0));
}

#[tokio::test]
async fn redelivery_eval_failure_skip_tombstones_and_drains_key() {
    let log = Arc::new(MemoryLog::new(1));
    let parking = Arc::new(MemoryParking::new());
    let registry = registry().await;
    park_key_7(
        &log,
        &parking,
        &registry,
        vec![row(0, 7, None), row(1, 7, Some(5))],
    )
    .await;

    let sink = RecordingSink::ok();
    let capture = MetricsCapture::new();
    let transform = compile(TransformConfig {
        on_transform_error: OnTransformError::Skip,
        ..filter("after.n > 0")
    });
    let running = spawn(worker(
        &log,
        &parking,
        &registry,
        &sink,
        config(transform),
        &capture,
    ));
    wait_until("drained", async || all_parked(&parking).await.is_empty()).await;
    running.stop().await;

    assert_eq!(sink.delivered_keys(), vec![(7, 1)]);
    let stones = tombstones(&parking).await;
    assert_eq!(stones.len(), 1);
    assert_eq!(stones[0].reason, "transform_skipped");
    assert_eq!(stones[0].log_offset, Offset(0));
    let snapshot = capture.collect().await;
    assert_eq!(transform_errors(&snapshot, "filter", "skip"), Some(1.0));
    assert_eq!(
        snapshot.counter("walle.tombstones", &[P, ("reason", "transform_skipped")]),
        Some(1.0)
    );
}

/// One parked run [A, B, C] of key 7 redelivered under `after.n > 0`: A is sent and the sink
/// rejects it, B would be filtered, C would fail the filter. A's failure stops the run: B and C
/// stay exactly as parked, and no transform error is counted for C.
#[tokio::test]
async fn retry_run_stops_at_failed_send_leaving_later_verdicts_untouched() {
    let log = Arc::new(MemoryLog::new(1));
    let parking = Arc::new(MemoryParking::new());
    let registry = registry().await;
    park_key_7(
        &log,
        &parking,
        &registry,
        vec![row(0, 7, Some(1)), row(1, 7, Some(0)), row(2, 7, None)],
    )
    .await;

    let sink = RecordingSink::new(|c, _| (lsn_of(c) == 0).then(|| SinkError::fatal("rejected")));
    let capture = MetricsCapture::new();
    let running = spawn(worker(
        &log,
        &parking,
        &registry,
        &sink,
        config(compile(filter("after.n > 0"))),
        &capture,
    ));
    wait_until("A dead", async || {
        all_parked(&parking)
            .await
            .first()
            .is_some_and(|e| e.status == ParkedStatus::Dead)
    })
    .await;
    running.stop().await;

    assert_eq!(sink.calls(), 1, "only A was sent");
    assert!(sink.delivered().is_empty());
    let parked: Vec<(u64, ParkedStatus, u32, Option<String>)> = all_parked(&parking)
        .await
        .into_iter()
        .map(|e| (e.log_offset.0, e.status, e.attempts, e.last_error))
        .collect();
    assert_eq!(
        parked,
        vec![
            (0, ParkedStatus::Dead, 1, Some("rejected".into())),
            (1, ParkedStatus::Retrying, 0, None),
            (2, ParkedStatus::Retrying, 0, None),
        ]
    );
    assert!(tombstones(&parking).await.is_empty());
    let snapshot = capture.collect().await;
    assert_eq!(transform_errors(&snapshot, "filter", "dead"), None);
    assert_eq!(filtered(&snapshot, "filter"), None);
}

/// One parked run [Send, Skip, Send] of key 7 under `on_transform_error: skip`: the middle entry
/// is removed with a tombstone and the other two go to the sink in one call, in log order.
#[tokio::test]
async fn retry_run_skip_in_the_middle_delivers_the_rest_in_order() {
    let log = Arc::new(MemoryLog::new(1));
    let parking = Arc::new(MemoryParking::new());
    let registry = registry().await;
    park_key_7(
        &log,
        &parking,
        &registry,
        vec![row(0, 7, Some(1)), row(1, 7, None), row(2, 7, Some(2))],
    )
    .await;

    let sink = RecordingSink::ok();
    let capture = MetricsCapture::new();
    let transform = compile(TransformConfig {
        on_transform_error: OnTransformError::Skip,
        ..filter("after.n > 0")
    });
    let running = spawn(worker(
        &log,
        &parking,
        &registry,
        &sink,
        config(transform),
        &capture,
    ));
    wait_until("drained", async || all_parked(&parking).await.is_empty()).await;
    running.stop().await;

    assert_eq!(sink.delivered_keys(), vec![(7, 0), (7, 2)]);
    assert_eq!(sink.calls(), 1, "one redelivery batch");
    let stones = tombstones(&parking).await;
    assert_eq!(stones.len(), 1);
    assert_eq!(stones[0].reason, "transform_skipped");
    assert_eq!(stones[0].log_offset, Offset(1));
    let snapshot = capture.collect().await;
    assert_eq!(transform_errors(&snapshot, "filter", "skip"), Some(1.0));
}

#[tokio::test]
async fn per_key_order_with_filter_and_failures() {
    let log = Arc::new(MemoryLog::new(1));
    let parking = Arc::new(MemoryParking::new());
    let registry = registry().await;
    let changes: Vec<Change> = (0..200u64)
        .map(|i| row(i, (i * 7 % 5) as i64, Some(i as i64)))
        .collect();
    let expected: BTreeMap<i64, Vec<i64>> = changes.iter().fold(BTreeMap::new(), |mut m, c| {
        let n = n_of(c).unwrap();
        if n % 2 == 0 {
            m.entry(key_of(c)).or_insert_with(Vec::new).push(n);
        }
        m
    });
    append(log.as_ref(), changes).await;
    // Every sixth value fails its first attempt.
    let sink = RecordingSink::new(|c, attempt| {
        (attempt == 0 && n_of(c).unwrap() % 6 == 0).then(|| SinkError::retryable("down"))
    });
    let capture = MetricsCapture::new();
    let mut cfg = config(compile(filter("after.n % 2 == 0")));
    cfg.max_batch = 16;
    let running = spawn(worker(&log, &parking, &registry, &sink, cfg, &capture));
    wait_committed(log.as_ref(), 200).await;
    wait_until("drained", async || all_parked(&parking).await.is_empty()).await;
    running.stop().await;

    let mut delivered: BTreeMap<i64, Vec<i64>> = BTreeMap::new();
    for c in sink.delivered() {
        delivered
            .entry(key_of(&c))
            .or_default()
            .push(n_of(&c).unwrap());
    }
    assert_eq!(delivered, expected);
    let snapshot = capture.collect().await;
    assert_eq!(filtered(&snapshot, "filter"), Some(100.0));
}

#[tokio::test]
async fn route_reaches_sink() {
    let log = Arc::new(MemoryLog::new(1));
    let parking = Arc::new(MemoryParking::new());
    let registry = registry().await;
    append(log.as_ref(), vec![row(0, 1, Some(1))]).await;
    let transform = compile(TransformConfig {
        route: [(
            "topic".to_owned(),
            "'cdc.' + schema + '.' + table".to_owned(),
        )]
        .into(),
        ..TransformConfig::default()
    });
    let sink = RecordingSink::ok();
    let running = spawn(worker(
        &log,
        &parking,
        &registry,
        &sink,
        config(transform),
        &MetricsCapture::new(),
    ));
    wait_committed(log.as_ref(), 1).await;
    running.stop().await;

    let delivered = sink.delivered();
    assert_eq!(delivered.len(), 1);
    let route = delivered[0].route.as_ref().expect("routed");
    assert_eq!(route.text("topic"), Some("cdc.public.t"));
}

#[tokio::test]
async fn at_most_once_eval_error_tombstones_transform_failed() {
    let log = Arc::new(MemoryLog::new(1));
    let parking = Arc::new(MemoryParking::new());
    let registry = registry().await;
    append(log.as_ref(), eval_error_log()).await;
    let sink = RecordingSink::ok();
    let capture = MetricsCapture::new();
    let cfg = WorkerConfig {
        delivery: DeliveryGuarantee::AtMostOnce,
        ..config(compile(filter("after.n > 1")))
    };
    let running = spawn(worker(&log, &parking, &registry, &sink, cfg, &capture));
    wait_committed(log.as_ref(), 5).await;
    wait_until("tombstoned", async || {
        !tombstones(&parking).await.is_empty()
    })
    .await;
    running.stop().await;

    assert_eq!(sink.delivered_keys(), vec![(1, 3), (2, 4)]);
    assert!(all_parked(&parking).await.is_empty());
    let stones = tombstones(&parking).await;
    assert_eq!(stones.len(), 1);
    assert_eq!(stones[0].reason, "transform_failed");
    assert_eq!(stones[0].log_offset, Offset(1));
    let snapshot = capture.collect().await;
    assert_eq!(transform_errors(&snapshot, "filter", "dead"), Some(1.0));
    assert_eq!(filtered(&snapshot, "filter"), Some(2.0));
    assert_eq!(
        snapshot.counter("walle.tombstones", &[P, ("reason", "transform_failed")]),
        Some(1.0)
    );
}

#[tokio::test]
async fn identity_transform_records_no_transform_phase() {
    let log = Arc::new(MemoryLog::new(1));
    let parking = Arc::new(MemoryParking::new());
    let registry = registry().await;
    append(log.as_ref(), (0..3).map(|i| row(i, 1, Some(1))).collect()).await;
    let sink = RecordingSink::ok();
    let capture = MetricsCapture::new();
    let running = spawn(worker(
        &log,
        &parking,
        &registry,
        &sink,
        config(Arc::new(Transform::identity())),
        &capture,
    ));
    wait_committed(log.as_ref(), 3).await;
    running.stop().await;

    assert_eq!(sink.delivered().len(), 3);
    assert!(sink.delivered().iter().all(|c| c.route.is_none()));
    let snapshot = capture.collect().await;
    assert!(phase_samples(&snapshot, "deliver").is_some());
    assert_eq!(phase_samples(&snapshot, "transform"), None);
}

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

/// A (3 items, key 1), B (1 item, key 2), C (2 items, key 1).
fn fanout_log() -> Vec<Change> {
    vec![
        order(0, 1, &[10, 11, 12]),
        order(1, 2, &[20]),
        order(2, 1, &[30, 31]),
    ]
}

/// One `public.orders` rule exploding `after.items` into `item`, on top of `rule`.
fn explode_items(rule: ColumnRule) -> Arc<Transform> {
    compile(TransformConfig {
        columns: vec![ColumnRule {
            tables: vec!["public.orders".into()],
            explode: Some(ExplodeSpec {
                expr: "after.items".into(),
                r#as: "item".into(),
            }),
            ..rule
        }],
        ..TransformConfig::default()
    })
}

/// The `item` column an exploded output carries (the last of `after`).
fn item_of(c: &Change) -> i64 {
    match c.after.as_ref().unwrap().0.last() {
        Some(Value::Int(item)) => *item,
        other => panic!("unexpected item {other:?}"),
    }
}

/// `config` whose parked changes wait for `retry_now`.
fn retry_by_hand(transform: Arc<Transform>) -> WorkerConfig {
    let mut cfg = config(transform);
    cfg.failure.retry.initial = Duration::from_secs(3600);
    cfg.failure.retry.max = Duration::from_secs(3600);
    cfg
}

#[tokio::test]
async fn fanout_delivers_outputs_in_slot() {
    let log = Arc::new(MemoryLog::new(1));
    let parking = Arc::new(MemoryParking::new());
    let registry = orders_registry().await;
    append(log.as_ref(), fanout_log()).await;
    let sink = RecordingSink::ok();
    let capture = MetricsCapture::new();
    let running = spawn(worker(
        &log,
        &parking,
        &registry,
        &sink,
        config(explode_items(ColumnRule::default())),
        &capture,
    ));
    wait_committed(log.as_ref(), 3).await;
    running.stop().await;

    // (key, lsn, output_index, item, fencing offset), in the order the sink saw them.
    let sent: Vec<(i64, u64, u32, i64, u64)> = sink
        .sent()
        .iter()
        .map(|(c, offset)| (key_of(c), lsn_of(c), c.output_index, item_of(c), *offset))
        .collect();
    assert_eq!(
        sent,
        vec![
            (1, 0, 0, 10, 0),
            (1, 0, 1, 11, 0),
            (1, 0, 2, 12, 0),
            (2, 1, 0, 20, 1),
            (1, 2, 0, 30, 2),
            (1, 2, 1, 31, 2),
        ]
    );
    assert_eq!(sink.delivered().len(), 6);
    assert_eq!(sink.calls(), 1);
    assert!(all_parked(&parking).await.is_empty());
}

/// Runs the fan-out log under `transform` with A1 failing (retryable) on its first attempt, checks
/// what is parked, redelivers, and returns the sink once nothing is parked.
async fn park_and_redeliver_a(transform: Arc<Transform>) -> Arc<RecordingSink> {
    let log = Arc::new(MemoryLog::new(1));
    let parking = Arc::new(MemoryParking::new());
    let registry = orders_registry().await;
    append(log.as_ref(), fanout_log()).await;
    let sink = RecordingSink::new(|c, n| {
        (lsn_of(c) == 0 && c.output_index == 1 && n == 0).then(|| SinkError::retryable("A1 failed"))
    });
    let capture = MetricsCapture::new();
    let running = spawn(worker(
        &log,
        &parking,
        &registry,
        &sink,
        retry_by_hand(transform),
        &capture,
    ));
    wait_committed(log.as_ref(), 3).await;

    // A is parked once, as read, at its offset; C (same key) is held behind it; B is delivered.
    let parked = all_parked(&parking).await;
    let summary: Vec<(Bytes, u64, ParkedStatus, u32)> = parked
        .iter()
        .map(|e| (e.group_key.clone(), e.log_offset.0, e.status, e.attempts))
        .collect();
    assert_eq!(
        summary,
        vec![
            (order(0, 1, &[]).group_key(), 0, ParkedStatus::Retrying, 1),
            (order(0, 1, &[]).group_key(), 2, ParkedStatus::Retrying, 0),
        ]
    );
    assert_eq!(
        parked[0].change,
        order(0, 1, &[10, 11, 12]),
        "parked as read"
    );
    assert_eq!(parked[0].last_error.as_deref(), Some("A1 failed"));
    assert_eq!(sink.lsns_of(2), vec![1]);
    assert!(sink.lsns_of(1).iter().all(|lsn| *lsn == 0), "C is held");

    let ids: Vec<_> = parked.iter().map(|e| e.id).collect();
    parking
        .retry_now(PIPELINE, Some(&ids), now_micros())
        .await
        .unwrap();
    wait_until("redelivered", async || {
        all_parked(&parking).await.is_empty()
    })
    .await;
    running.stop().await;
    sink
}

#[tokio::test]
async fn fanout_partial_failure_parks_input_once() {
    let sink = park_and_redeliver_a(explode_items(ColumnRule::default())).await;

    // A's first attempt and its redelivery: all three outputs each time, same keys and offset.
    let a: Vec<(u32, [u8; 16], u64)> = sink
        .sent()
        .iter()
        .filter(|(c, _)| lsn_of(c) == 0)
        .map(|(c, offset)| (c.output_index, c.idempotency_key(), *offset))
        .collect();
    assert_eq!(a.len(), 6, "{a:?}");
    assert_eq!(a[..3], a[3..]);
    assert_eq!(
        a[..3].iter().map(|(i, _, o)| (*i, *o)).collect::<Vec<_>>(),
        vec![(0, 0), (1, 0), (2, 0)]
    );
    // Key 1 in order: A0 (first attempt), then A0 A1 A2 and C0 C1 at redelivery.
    let key_1: Vec<(u64, u32)> = sink
        .delivered()
        .iter()
        .filter(|c| key_of(c) == 1)
        .map(|c| (lsn_of(c), c.output_index))
        .collect();
    assert_eq!(key_1, vec![(0, 0), (0, 0), (0, 1), (0, 2), (2, 0), (2, 1)]);
}

#[tokio::test]
async fn fanout_redelivery_is_byte_identical() {
    let mut compute = BTreeMap::new();
    compute.insert("total".to_owned(), "size(after.items)".to_owned());
    let sink = park_and_redeliver_a(explode_items(ColumnRule {
        hash: Some(HashSpec {
            columns: vec!["secret".into()],
            key: Secret::new("a-key-of-at-least-16-bytes"),
        }),
        compute,
        ..ColumnRule::default()
    }))
    .await;

    let a: Vec<Vec<u8>> = sink
        .sent()
        .iter()
        .filter(|(c, _)| lsn_of(c) == 0)
        .map(|(c, offset)| serde_json::to_vec(&ChangeV1::with_offset(c, Some(*offset))).unwrap())
        .collect();
    assert_eq!(a.len(), 6);
    assert_eq!(a[..3], a[3..], "redelivered byte for byte");
    let first: serde_json::Value = serde_json::from_slice(&a[0]).unwrap();
    assert_ne!(first["after"]["secret"]["v"], "s3cret", "{first}");
    assert_eq!(first["after"]["total"]["v"], 3, "{first}");
}

/// A fanned-out parked A whose A1 fails again on redelivery is parked again with one more
/// attempt charged; C, held behind it on the same key, stays untouched.
#[tokio::test]
async fn fanout_redelivery_failure_reparks_input() {
    let log = Arc::new(MemoryLog::new(1));
    let parking = Arc::new(MemoryParking::new());
    let registry = orders_registry().await;
    append(log.as_ref(), fanout_log()).await;
    let sink = RecordingSink::new(|c, _| {
        (lsn_of(c) == 0 && c.output_index == 1).then(|| SinkError::retryable("A1 failed"))
    });
    let capture = MetricsCapture::new();
    // The redelivery is due 250ms after the first failure; the next one 500ms after that, long
    // enough to look at the store in between.
    let mut cfg = config(explode_items(ColumnRule::default()));
    cfg.failure.retry.initial = Duration::from_millis(250);
    cfg.failure.retry.max = Duration::from_secs(3600);
    let running = spawn(worker(&log, &parking, &registry, &sink, cfg, &capture));
    wait_committed(log.as_ref(), 3).await;
    let before = all_parked(&parking).await;
    assert_eq!(
        before
            .iter()
            .map(|e| (e.log_offset.0, e.attempts))
            .collect::<Vec<_>>(),
        vec![(0, 1), (2, 0)]
    );

    wait_until("A redelivered and parked again", async || {
        all_parked(&parking).await[0].attempts >= 2
    })
    .await;
    running.stop().await;

    let after = all_parked(&parking).await;
    assert_eq!(after.len(), 2);
    let a = &after[0];
    assert_eq!(
        (a.log_offset.0, a.status, a.attempts),
        (0, ParkedStatus::Retrying, 2)
    );
    assert_eq!(a.last_error.as_deref(), Some("A1 failed"));
    assert_eq!(a.change, order(0, 1, &[10, 11, 12]), "parked as read");
    assert_eq!(after[1], before[1], "C untouched");
    // Key 1 as sent, twice: A's three outputs then C's (C's fail behind A1, so C is neither
    // delivered nor charged).
    let sent: Vec<(u64, u32)> = sink
        .sent()
        .iter()
        .filter(|(c, _)| key_of(c) == 1)
        .map(|(c, _)| (lsn_of(c), c.output_index))
        .collect();
    let once = [(0, 0), (0, 1), (0, 2), (2, 0), (2, 1)];
    assert_eq!(sent, [once, once].concat());
    assert_eq!(
        sink.delivered_keys(),
        vec![(1, 0), (2, 1), (1, 0)],
        "A0 at each attempt (one idempotency key), and B"
    );
}

#[tokio::test]
async fn fanout_at_most_once_failure_tombstones_input() {
    let log = Arc::new(MemoryLog::new(1));
    let parking = Arc::new(MemoryParking::new());
    let registry = orders_registry().await;
    append(log.as_ref(), fanout_log()).await;
    // A2 fails; C0 and C1 (same key, later in the batch) fail behind it.
    let sink = RecordingSink::new(|c, _| {
        (lsn_of(c) == 0 && c.output_index == 2).then(|| SinkError::retryable("A2 failed"))
    });
    let capture = MetricsCapture::new();
    let cfg = WorkerConfig {
        delivery: DeliveryGuarantee::AtMostOnce,
        ..config(explode_items(ColumnRule::default()))
    };
    let running = spawn(worker(&log, &parking, &registry, &sink, cfg, &capture));
    wait_committed(log.as_ref(), 3).await;
    wait_until("tombstoned", async || {
        !tombstones(&parking).await.is_empty()
    })
    .await;
    running.stop().await;

    let mut stones: Vec<(u64, String)> = tombstones(&parking)
        .await
        .into_iter()
        .map(|s| (s.log_offset.0, s.reason))
        .collect();
    stones.sort();
    assert_eq!(
        stones,
        vec![
            (0, "at_most_once_failed".to_owned()),
            (2, "at_most_once_failed".to_owned()),
        ],
        "one tombstone per input"
    );
    assert!(all_parked(&parking).await.is_empty());
    let snapshot = capture.collect().await;
    assert_eq!(
        snapshot.counter("walle.tombstones", &[P, ("reason", "at_most_once_failed")]),
        Some(2.0)
    );
}

#[tokio::test]
async fn explode_empty_counts_filtered() {
    let log = Arc::new(MemoryLog::new(1));
    let parking = Arc::new(MemoryParking::new());
    let registry = orders_registry().await;
    append(log.as_ref(), vec![order(0, 1, &[]), order(1, 2, &[20])]).await;
    let sink = RecordingSink::ok();
    let capture = MetricsCapture::new();
    let running = spawn(worker(
        &log,
        &parking,
        &registry,
        &sink,
        config(explode_items(ColumnRule::default())),
        &capture,
    ));
    wait_committed(log.as_ref(), 2).await;
    running.stop().await;

    assert_eq!(sink.delivered_keys(), vec![(2, 1)]);
    assert!(all_parked(&parking).await.is_empty());
    let snapshot = capture.collect().await;
    assert_eq!(filtered(&snapshot, "explode_empty"), Some(1.0));
}

/// `walle.transform.duration` samples and `walle.transform.outputs` of the rule `function`.
fn rule_metrics(snapshot: &Snapshot, function: &str) -> (Option<u64>, Option<f64>) {
    let attributes = [P, ("function", function)];
    (
        snapshot.histogram_count("walle.transform.duration", &attributes),
        snapshot.counter("walle.transform.outputs", &attributes),
    )
}

/// Runs the fan-out log (3 inputs, 6 outputs) and three `public.t` rows under `transform`, and
/// returns the metrics once all is committed.
async fn run_for_rule_metrics(transform: Arc<Transform>) -> Snapshot {
    let log = Arc::new(MemoryLog::new(1));
    let parking = Arc::new(MemoryParking::new());
    let registry = orders_registry().await;
    let mut changes = fanout_log();
    changes.extend((3..6).map(|i| row(i, 9, Some(1))));
    append(log.as_ref(), changes).await;
    let sink = RecordingSink::ok();
    let capture = MetricsCapture::new();
    let running = spawn(worker(
        &log,
        &parking,
        &registry,
        &sink,
        config(transform),
        &capture,
    ));
    wait_committed(log.as_ref(), 6).await;
    running.stop().await;
    capture.collect().await
}

/// Per-rule metrics on the log path: one sample per batch and the outputs the rule produced,
/// labelled by the rule's name. A pipeline without column rules, or whose rule matches no
/// change, records none.
#[tokio::test]
async fn rule_metrics_only_for_rules_that_ran() {
    let named = ColumnRule {
        name: Some("items".into()),
        ..ColumnRule::default()
    };
    let snapshot = run_for_rule_metrics(explode_items(named)).await;
    assert_eq!(rule_metrics(&snapshot, "items"), (Some(1), Some(6.0)));
    assert_eq!(rule_metrics(&snapshot, "columns[0]"), (None, None));

    let snapshot = run_for_rule_metrics(compile(filter("true"))).await;
    assert!(phase_samples(&snapshot, "transform").is_some());
    assert_eq!(rule_metrics(&snapshot, "columns[0]"), (None, None));

    let unmatched = compile(TransformConfig {
        columns: vec![ColumnRule {
            tables: vec!["public.none".into()],
            exclude: vec!["secret".into()],
            ..ColumnRule::default()
        }],
        ..TransformConfig::default()
    });
    let snapshot = run_for_rule_metrics(unmatched).await;
    assert!(phase_samples(&snapshot, "transform").is_some());
    assert_eq!(rule_metrics(&snapshot, "columns[0]"), (None, None));
}
