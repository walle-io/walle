//! A process-pool pipeline end to end (plan 16e Task 8, W13): a real `PoolStep` behind a real
//! worker over an in-memory log and sink. A segfaulting row is dead-parked on its third kill and
//! the rest deliver, a batch kill is bisected to its row, a hung call is killed without halting
//! the pipeline, a crashing pipeline leaves another alone, the pool delivers what the in-process
//! step does, and a kill under `exactly_once` commits only the decided prefix (R34). `just
//! ci-python` runs them.
#![cfg(all(feature = "check", feature = "runtime"))]

mod support;

use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use tokio_util::sync::CancellationToken;
use walle_core::log::{ConsumerGroup, ConsumerLease, LogStore, Offset, WriterLease};
use walle_core::parking::{ErrorKind, Parked, ParkedFilter, ParkedStatus, ParkingStore};
use walle_core::schema::{Column, NewSchema, SchemaRegistry as _, TableSchema};
use walle_core::sink::{DeliveryGuarantee, TransactionalSink};
use walle_core::{
    Change, Op, Origin, Position, PythonStep, RouteField, RouteKind, Row, SourceId, Specials, Value,
};
use walle_python::check::Checker;
use walle_python::checks::Checks;
use walle_python::pool::step::{PoolOptions, PoolStep};
use walle_python::pool::supervisor::ChildSpec;
use walle_python::step::{FunctionSpec, Pipeline, PyStep, Runtime, SourceTable};
use walle_telemetry::testing::MetricsCapture;
use walle_telemetry::{PoolMetrics, PythonMetrics};
use walle_testkit::{MemoryLog, MemoryParking, MemorySchemaRegistry, MemoryTxnSink, RecordingSink};
use walle_transform::{OnTransformError, Transform, TransformConfig};
use walle_worker::{FailurePolicy, PythonStatus, RetryPolicy, Worker, WorkerConfig, WorkerError};

// ---------------------------------------------------------------------------------------------
// Fixtures
// ---------------------------------------------------------------------------------------------

const PARTITIONS: u32 = 3;
const CHANGES: i64 = 300;

static ROUTE_FIELDS: [RouteField; 2] = [
    RouteField {
        name: "topic",
        kind: RouteKind::Text,
    },
    RouteField {
        name: "key",
        kind: RouteKind::Text,
    },
];

fn sdk() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../python/walle-sdk")
}

fn site_packages() -> Vec<PathBuf> {
    if let Some(paths) = std::env::var_os("WALLE_PYTHON_SITE_PACKAGES") {
        return std::env::split_paths(&paths).collect();
    }
    let lib = support::venv().join("lib");
    let venv = std::fs::read_dir(&lib)
        .unwrap_or_else(|e| panic!("{}: {e}; run `uv sync --python 3.15` there", lib.display()))
        .filter_map(|e| Some(e.ok()?.path().join("site-packages")))
        .find(|p| p.is_dir())
        .expect("a site-packages in the SDK's .venv");
    vec![sdk().join("src"), venv]
}

fn checker() -> Arc<Checker> {
    static CHECKER: OnceLock<Arc<Checker>> = OnceLock::new();
    Arc::clone(
        CHECKER.get_or_init(|| Arc::new(Checker::new(&site_packages()).expect("checker setup"))),
    )
}

fn col(name: &str, type_name: &str, nullable: bool, key: Option<u16>) -> Column {
    Column {
        name: name.into(),
        type_name: type_name.into(),
        nullable,
        key_ordinal: key,
        source: serde_json::Value::Null,
    }
}

/// `public.orders` v1: `id int8` (key), `note text`.
fn orders_schema() -> Arc<TableSchema> {
    static ORDERS: OnceLock<Arc<TableSchema>> = OnceLock::new();
    Arc::clone(ORDERS.get_or_init(|| {
        Arc::new(TableSchema {
            source_id: SourceId::from("pg"),
            namespace: "public".into(),
            table: "orders".into(),
            version: 1,
            columns: vec![
                col("id", "int8", false, Some(1)),
                col("note", "text", true, None),
            ],
            first_position: Position::postgres(0, 0),
            last_position: Position::postgres(0, 0),
        })
    }))
}

fn tables() -> Vec<SourceTable> {
    vec![SourceTable {
        namespace: "public".into(),
        table: "orders".into(),
        full_identity: false,
        schema: Some(orders_schema()),
        unprojected: None,
    }]
}

fn functions_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/pool_functions")
}

fn function_at(path: &Path, timeout: Duration) -> FunctionSpec {
    FunctionSpec {
        path: path.to_owned(),
        function: "f".into(),
        timeout,
        undeclared: None,
        specials: Specials::Reject,
    }
}

/// `tests/pool_functions/<module>.py`'s `f`.
fn function(module: &str, timeout: Duration) -> FunctionSpec {
    function_at(&functions_dir().join(format!("{module}.py")), timeout)
}

fn pipeline<'a>(id: &'a str, functions: &'a [FunctionSpec]) -> Pipeline<'a> {
    Pipeline {
        id,
        index: 0,
        source: "pg",
        functions,
    }
}

/// A real pool of `functions` for pipeline `id`.
fn pool(id: &str, functions: &[FunctionSpec], size: usize) -> Arc<PoolStep> {
    pool_with(id, functions, size, None)
}

/// [`pool`] recording its metrics when `metrics` is given.
fn pool_with(
    id: &str,
    functions: &[FunctionSpec],
    size: usize,
    metrics: Option<PoolMetrics>,
) -> Arc<PoolStep> {
    let checks = Checks::load(&checker(), pipeline(id, functions), &tables()).expect("checks");
    let spec = ChildSpec {
        program: PathBuf::from(env!("CARGO_BIN_EXE_walle-python-worker")),
        args: Vec::new(),
        venv: support::venv(),
        load: checks.load_spec(),
        pipeline: id.into(),
    };
    Arc::new(PoolStep::new(
        checks,
        spec,
        PoolOptions {
            size,
            max_memory: None,
            lazy_idle: None,
            metrics,
        },
    ))
}

/// Change `id` of `public.orders`, at log position (lsn) `id`.
fn order(id: i64, op: Op, note: Option<&str>) -> Change {
    let row = Row(vec![
        Value::Int(id),
        note.map_or(Value::Null, |n| Value::Text(n.into())),
    ]);
    Change {
        replay: None,
        source_id: SourceId::from("pg"),
        namespace: "public".into(),
        table: "orders".into(),
        op,
        key: Row(vec![Value::Int(id)]),
        before: None,
        after: (op != Op::Delete).then_some(row),
        changed_cols: None,
        schema_version: 1,
        position: Position::postgres(id as u64, 0),
        txn: None,
        origin: Origin::Stream,
        message: None,
        schema: None,
        trace: None,
        route: None,
        output_index: 0,
        enriched: None,
    }
}

fn insert(id: i64) -> Change {
    order(id, Op::Insert, Some(&format!("note-{id}")))
}

fn id_of(c: &Change) -> i64 {
    match c.key.0[0] {
        Value::Int(k) => k,
        ref other => panic!("unexpected key {other:?}"),
    }
}

fn ids(changes: &[Change]) -> Vec<i64> {
    changes.iter().map(id_of).collect()
}

type Handle = tokio::task::JoinHandle<Result<(), WorkerError>>;

/// A pipeline over an in-memory log: `changes` spread over `partitions` by id.
struct Fixture {
    id: &'static str,
    log: Arc<MemoryLog>,
    parking: Arc<MemoryParking>,
    registry: Arc<MemorySchemaRegistry>,
    partitions: u32,
}

impl Fixture {
    async fn new(id: &'static str, partitions: u32, changes: Vec<Change>) -> Self {
        let log = Arc::new(MemoryLog::new(partitions));
        let lease = WriterLease {
            writer: "test".into(),
            epoch: 1,
        };
        for partition in 0..partitions {
            let share: Vec<Change> = changes
                .iter()
                .filter(|c| id_of(c) as u32 % partitions == partition)
                .cloned()
                .collect();
            log.append(&lease, partition, share).await.unwrap();
        }
        let registry = Arc::new(MemorySchemaRegistry::new());
        let schema = orders_schema();
        let version = registry
            .register(NewSchema {
                source_id: SourceId::from("pg"),
                namespace: "public".into(),
                table: "orders".into(),
                columns: schema.columns.clone(),
                first_position: Position::postgres(0, 0),
            })
            .await
            .unwrap()
            .version;
        assert_eq!(version, 1);
        Self {
            id,
            log,
            parking: Arc::new(MemoryParking::new()),
            registry,
            partitions,
        }
    }

    fn config(&self, python: Arc<dyn PythonStep>, max_batch: usize) -> WorkerConfig {
        let transform = TransformConfig {
            on_transform_error: OnTransformError::Dead,
            ..TransformConfig::default()
        };
        WorkerConfig {
            failure: FailurePolicy {
                retry: RetryPolicy {
                    initial: Duration::from_millis(10),
                    max: Duration::from_millis(100),
                    max_attempts: None,
                    jitter: 0.0,
                },
                ..FailurePolicy::default()
            },
            python: Some(python),
            route_fields: &ROUTE_FIELDS,
            max_batch,
            transform: Arc::new(Transform::compile(&transform, &ROUTE_FIELDS).unwrap()),
            ..WorkerConfig::new(
                self.id,
                ConsumerGroup("g".into()),
                ConsumerLease {
                    member: "w".into(),
                    epoch: 1,
                },
                (0..self.partitions).collect(),
            )
        }
    }

    fn start(&self, worker: Worker) -> Running {
        let status = worker.python_status();
        let shutdown = CancellationToken::new();
        let token = shutdown.clone();
        Running {
            shutdown,
            handle: tokio::spawn(async move { worker.run(token).await }),
            status,
        }
    }

    fn spawn(&self, sink: &Arc<RecordingSink>, config: WorkerConfig) -> Running {
        self.start(Worker::new(
            self.log.clone(),
            self.parking.clone(),
            self.registry.clone(),
            sink.clone(),
            config,
        ))
    }

    fn spawn_eos(&self, sink: &Arc<MemoryTxnSink>, config: WorkerConfig) -> Running {
        self.start(Worker::exactly_once(
            self.log.clone(),
            self.parking.clone(),
            self.registry.clone(),
            Arc::clone(sink) as Arc<dyn TransactionalSink>,
            WorkerConfig {
                delivery: DeliveryGuarantee::ExactlyOnce,
                sink_kind: "memory_txn".into(),
                ..config
            },
        ))
    }

    async fn committed(&self, partition: u32) -> Option<Offset> {
        self.log
            .committed(&ConsumerGroup("g".into()), partition)
            .await
            .unwrap()
    }

    /// Whether every partition is committed to its end and no change waits to be retried: a
    /// killed change is parked `Retrying` and the commit passes it, so only an empty retry queue
    /// means every change was delivered or parked dead.
    async fn all_committed(&self) -> bool {
        for partition in 0..self.partitions {
            let end = self.log.end(partition).await.unwrap();
            if self.committed(partition).await != Some(end) {
                return false;
            }
        }
        self.parked()
            .await
            .iter()
            .all(|p| p.status != ParkedStatus::Retrying)
    }

    async fn parked(&self) -> Vec<Parked> {
        self.parking
            .list(
                self.id,
                ParkedFilter {
                    status: None,
                    partition: None,
                    after: None,
                    limit: 10_000,
                },
            )
            .await
            .unwrap()
    }
}

struct Running {
    shutdown: CancellationToken,
    handle: Handle,
    status: PythonStatus,
}

impl Running {
    async fn stop(self) {
        self.shutdown.cancel();
        tokio::time::timeout(Duration::from_secs(10), self.handle)
            .await
            .expect("run returns after shutdown")
            .unwrap()
            .unwrap();
    }
}

/// Polls `cond` until it holds, panicking naming `what` past `limit`.
async fn wait_until(what: &str, limit: Duration, mut cond: impl AsyncFnMut() -> bool) {
    let deadline = Instant::now() + limit;
    while !cond().await {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

const LIMIT: Duration = Duration::from_secs(120);

fn delivered(sink: &RecordingSink) -> Vec<Change> {
    sink.deliveries()
        .into_iter()
        .flat_map(|d| d.changes)
        .collect()
}

fn sorted(mut ids: Vec<i64>) -> Vec<i64> {
    ids.sort_unstable();
    ids
}

fn parked_ids(parked: &[Parked]) -> Vec<i64> {
    sorted(parked.iter().map(|p| id_of(&p.change)).collect())
}

fn all_but(poison: &[i64]) -> Vec<i64> {
    (0..CHANGES).filter(|i| !poison.contains(i)).collect()
}

// ---------------------------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------------------------

/// One row segfaults its worker: killed three times, it is parked dead (`python: function f
/// killed its worker 3 times (last: crash)`), and the other 299 are delivered.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn segfault_row_poisoned_rest_delivered() {
    let functions = [function("segv7", Duration::from_secs(30))];
    let step = pool("pp-segv", &functions, 2);
    let fx = Fixture::new("pp-segv", PARTITIONS, (0..CHANGES).map(insert).collect()).await;
    let sink = Arc::new(RecordingSink::new());
    let running = fx.spawn(&sink, fx.config(step, 50));
    wait_until("every partition committed", LIMIT, async || {
        fx.all_committed().await
    })
    .await;
    let parked = fx.parked().await;
    running.stop().await;

    assert_eq!(sorted(ids(&delivered(&sink))), all_but(&[7]));
    assert_eq!(parked.len(), 1, "{parked:?}");
    assert_eq!(parked_ids(&parked), vec![7]);
    assert_eq!(parked[0].status, ParkedStatus::Dead);
    assert_eq!(parked[0].error_info.kind, ErrorKind::Transform);
    assert_eq!(
        parked[0].last_error.as_deref(),
        Some("python: function f killed its worker 3 times (last: crash)")
    );
}

/// The same with a batch function: a batch holding the row kills its worker, the worker bisects
/// to the row, and exactly that one is poisoned.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn batch_segfault_isolated_by_bisection() {
    let functions = [function("batch_segv7", Duration::from_secs(30))];
    let step = pool("pp-batch-segv", &functions, 2);
    let fx = Fixture::new(
        "pp-batch-segv",
        PARTITIONS,
        (0..CHANGES).map(insert).collect(),
    )
    .await;
    let sink = Arc::new(RecordingSink::new());
    let running = fx.spawn(&sink, fx.config(step, 50));
    wait_until("every partition committed", LIMIT, async || {
        fx.all_committed().await
    })
    .await;
    let parked = fx.parked().await;
    running.stop().await;

    assert_eq!(sorted(ids(&delivered(&sink))), all_but(&[7]));
    assert_eq!(parked_ids(&parked), vec![7], "{parked:?}");
    assert_eq!(parked[0].status, ParkedStatus::Dead);
    assert_eq!(
        parked[0].last_error.as_deref(),
        Some("python: function f killed its worker 3 times (last: crash)")
    );
}

/// A call that hangs past its 200 ms timeout is killed (once per hanging row here), the change
/// is retried in a fresh worker, every change is delivered, and no call is ever counted stuck.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn hang_is_killed_pipeline_never_halts() {
    let dir = tempfile::tempdir().unwrap();
    let marks = dir.path().join("marks");
    std::fs::create_dir(&marks).unwrap();
    // Every 50th change sleeps 10 s the first time it is called (a marker file remembers that
    // across the killed worker), so each hang is killed once and its retry passes.
    let source = format!(
        r#"import os
import time

import walle
from walle import Out
from walle_types.pg import OrdersChange

MARKS = {marks:?}


@walle.transform
def f(change: OrdersChange) -> list[Out]:
    key = change.key["id"]
    if key % 50 == 0:
        try:
            os.close(os.open(os.path.join(MARKS, str(key)), os.O_CREAT | os.O_EXCL))
        except FileExistsError:
            pass
        else:
            time.sleep(10)
    return [Out.of(change)]
"#,
        marks = marks.display().to_string()
    );
    let path = dir.path().join("hang_once.py");
    std::fs::write(&path, source).unwrap();

    let functions = [function_at(&path, Duration::from_millis(200))];
    let capture = MetricsCapture::new();
    let step = pool_with(
        "pp-hang",
        &functions,
        2,
        Some(PoolMetrics::new(&capture.meter())),
    );
    let fx = Fixture::new("pp-hang", PARTITIONS, (0..CHANGES).map(insert).collect()).await;
    let sink = Arc::new(RecordingSink::new());
    let started = Instant::now();
    let running = fx.spawn(&sink, fx.config(step, 50));
    wait_until("every partition committed", LIMIT, async || {
        assert_eq!(running.status.stuck_calls(), 0, "never stuck");
        fx.all_committed().await
    })
    .await;
    let elapsed = started.elapsed();
    let stuck = running.status.stuck_calls();
    let parked = fx.parked().await;
    running.stop().await;

    // The six hangs were killed, not waited out: the sleeps are 10 s, so one served in full
    // would alone exceed this bound.
    assert!(elapsed < Duration::from_secs(9), "{elapsed:?}");
    let kills = capture
        .collect()
        .await
        .counter(
            "walle.python.pool.kills",
            &[
                ("pipeline", "pp-hang"),
                ("function", "f"),
                ("reason", "timeout"),
            ],
        )
        .unwrap_or(0.0);
    assert!(kills >= 6.0, "timeout kills: {kills}");
    assert_eq!(stuck, 0);
    assert!(parked.is_empty(), "nothing is poisoned: {parked:?}");
    assert_eq!(sorted(ids(&delivered(&sink))), all_but(&[]));
    assert_eq!(
        std::fs::read_dir(&marks).unwrap().count(),
        6,
        "the six hanging changes (0, 50, ..., 250) each hung once"
    );
}

/// Two pool pipelines side by side: every call of one segfaults its worker, and the other still
/// delivers all of its changes meanwhile.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn other_pipeline_unaffected() {
    let crashing = [function("segfault", Duration::from_secs(30))];
    let healthy = [function("hello", Duration::from_secs(30))];
    let crash_step = pool("pp-crash", &crashing, 2);
    let good_step = pool("pp-good", &healthy, 2);
    let bad = Fixture::new("pp-crash", PARTITIONS, (0..30).map(insert).collect()).await;
    let good = Fixture::new("pp-good", PARTITIONS, (0..CHANGES).map(insert).collect()).await;
    let (bad_sink, good_sink) = (
        Arc::new(RecordingSink::new()),
        Arc::new(RecordingSink::new()),
    );
    let bad_run = bad.spawn(&bad_sink, bad.config(crash_step, 10));
    let good_run = good.spawn(&good_sink, good.config(good_step, 50));
    wait_until("the healthy pipeline committed", LIMIT, async || {
        good.all_committed().await
    })
    .await;
    let good_parked = good.parked().await;
    let good_stuck = good_run.status.stuck_calls();
    good_run.stop().await;

    assert_eq!(sorted(ids(&delivered(&good_sink))), all_but(&[]));
    assert!(good_parked.is_empty(), "{good_parked:?}");
    assert_eq!(good_stuck, 0);

    // The crashing pipeline parks each of its changes dead on the third kill, and delivers none.
    wait_until("the crashing pipeline committed", LIMIT, async || {
        bad.all_committed().await
    })
    .await;
    let bad_parked = bad.parked().await;
    bad_run.stop().await;
    assert!(delivered(&bad_sink).is_empty());
    assert_eq!(parked_ids(&bad_parked), (0..30).collect::<Vec<_>>());
    assert!(bad_parked.iter().all(|p| p.status == ParkedStatus::Dead));
}

/// `orders.py` (a derived schema, routes, keys and fan-outs) through the in-process step and
/// through a pool delivers equal changes to the sink: same outputs, order, schemas and routes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn in_process_and_pool_deliver_the_same() {
    let ops = [Op::Insert, Op::Update, Op::Delete, Op::Read];
    let changes = || -> Vec<Change> {
        (0..CHANGES)
            .map(|i| {
                let note = format!("note-{i}");
                order(i, ops[i as usize % 4], (i % 3 != 0).then_some(&note))
            })
            .collect()
    };
    let functions = [function("orders", Duration::from_secs(30))];

    let capture = MetricsCapture::new();
    let runtime = Runtime::new(
        *support::python(),
        checker(),
        PythonMetrics::new(&capture.meter()),
    );
    let in_process: Arc<dyn PythonStep> = Arc::new(
        PyStep::load(&runtime, pipeline("pp-same-in", &functions), &tables()).expect("PyStep"),
    );
    let pooled: Arc<dyn PythonStep> = pool("pp-same-pool", &functions, 2);

    let mut payloads = Vec::new();
    for (id, step) in [("pp-same-in", in_process), ("pp-same-pool", pooled)] {
        let fx = Fixture::new(id, PARTITIONS, changes()).await;
        let sink = Arc::new(RecordingSink::new());
        let running = fx.spawn(&sink, fx.config(step, 50));
        wait_until("every partition committed", LIMIT, async || {
            fx.all_committed().await
        })
        .await;
        let parked = fx.parked().await;
        running.stop().await;
        assert!(parked.is_empty(), "{id}: {parked:?}");
        // One partition's order is the delivery order; across partitions it is not fixed.
        let mut out = delivered(&sink);
        out.sort_by_key(|c| (id_of(c), c.output_index));
        payloads.push(out);
    }
    assert!(
        payloads[0].iter().any(|c| c.route.is_some()) && payloads[0].len() > CHANGES as usize,
        "the fixture exercises routes and fan-outs"
    );
    assert_eq!(payloads[0].len(), payloads[1].len());
    for (a, b) in payloads[0].iter().zip(&payloads[1]) {
        assert_eq!(a, b);
        assert_eq!(format!("{a:?}"), format!("{b:?}"), "byte for byte");
    }
}

/// Under `exactly_once` a kill mid-batch (R34): the write holds the decided prefix only and
/// commits exactly up to the killed change, never past it. The killed change retries, is parked
/// dead on its third kill, and the rest follow; each good change is visible once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn exactly_once_cut_on_kill() {
    let functions = [function("segv7", Duration::from_secs(30))];
    let step = pool("pp-eos", &functions, 1);
    let fx = Fixture::new("pp-eos", 1, (0..100).map(insert).collect()).await;
    let sink = Arc::new(MemoryTxnSink::new());
    let running = fx.spawn_eos(&sink, fx.config(step, 100));
    // The commit passes a killed change parked `Retrying`; wait until it is dead too.
    wait_until("committed to the end", LIMIT, async || {
        sink.committed(0).map(|c| c.next) == Some(Offset(100)) && fx.all_committed().await
    })
    .await;
    let parked = fx.parked().await;
    running.stop().await;

    let writes = sink.deliveries();
    let first = &writes.first().expect("a write").1;
    assert_eq!(writes[0].0.next, Offset(7), "cut at the killed change");
    assert_eq!(ids(&first.changes), (0..7).collect::<Vec<_>>());
    let mut next = 0;
    for (commit, delivery) in &writes {
        assert!(commit.next.0 >= next, "the commit never moves back");
        next = commit.next.0;
        assert!(
            !ids(&delivery.changes).contains(&7),
            "the killed change is never written"
        );
    }
    assert_eq!(sorted(ids(&sink.visible(0))), all_but_below(100, 7));
    assert_eq!(parked_ids(&parked), vec![7]);
    assert_eq!(parked[0].status, ParkedStatus::Dead);
}

fn all_but_below(n: i64, poison: i64) -> Vec<i64> {
    (0..n).filter(|i| *i != poison).collect()
}
