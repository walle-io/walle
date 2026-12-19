//! The Python step in the worker (T5 step 5), with a fake `PythonStep` (no Python): after the
//! built-ins and before the route; fan-out as one unit; failures under `on_transform_error`;
//! `undeclared` ops; a stuck call (R2) as a retryable failure under each guarantee, never
//! delivered late, holding the pipeline while it is stuck; other partitions unaffected by a slow
//! call; and no cost without functions. The lsn of a change equals its offset.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use tokio_util::sync::CancellationToken;
use walle_core::health::Readiness;
use walle_core::log::{ConsumerGroup, ConsumerLease, LogStore, Offset, WriterLease};
use walle_core::parking::{ErrorKind, Parked, ParkedFilter, ParkedStatus, ParkingStore, Tombstone};
use walle_core::schema::{Column, NewSchema, SchemaRegistry as _};
use walle_core::sink::{
    DeliveryGuarantee, SinkCommit, SinkError, SinkSession, TransactionalSink, TxnOutcome,
};
use walle_core::{
    Change, Kill, Op, Position, PythonError, Route, RouteField, RouteKind, RouteValue, Row,
    SourceId, Undeclared, Value,
};
use walle_telemetry::WorkerMetrics;
use walle_telemetry::testing::{MetricsCapture, Snapshot};
use walle_testkit::{
    FakePython, MemoryLog, MemoryParking, MemorySchemaRegistry, MemoryTxnSink, RecordingSink,
    python_out,
};
use walle_transform::{ColumnRule, OnTransformError, Transform, TransformConfig};
use walle_worker::{
    FailurePolicy, PythonStatus, RetryPolicy, Worker, WorkerConfig, WorkerError,
    python_jobs_on_this_thread,
};

const PIPELINE: &str = "p";
const P: (&str, &str) = ("pipeline", PIPELINE);
const TIMEOUT: Duration = Duration::from_millis(50);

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

fn lsn_of(c: &Change) -> u64 {
    c.position.as_postgres().expect("postgres position").0
}

fn id_of(c: &Change) -> i64 {
    match c.key.0[0] {
        Value::Int(k) => k,
        ref other => panic!("unexpected key {other:?}"),
    }
}

/// A `public.orders` insert: `after` is `(id, name)`.
fn order(lsn: u64, id: i64) -> Change {
    Change {
        table: "orders".into(),
        after: Some(Row(vec![Value::Int(id), Value::Text(format!("n{id}"))])),
        ..walle_testkit::change("s", lsn, id)
    }
}

/// The value of column `name` in `c`'s `after`, by its schema.
fn column(c: &Change, name: &str) -> Option<Value> {
    let schema = c.schema.as_ref().expect("a resolved change");
    let i = schema.columns.iter().position(|col| col.name == name)?;
    c.after.as_ref()?.0.get(i).cloned()
}

/// `c` with a new text column `name` holding `value`, appended to its schema and `after`.
fn with_column(mut c: Change, name: &str, value: &str) -> Change {
    let mut schema = (**c.schema.as_ref().expect("a resolved change")).clone();
    schema.columns.push(Column {
        name: name.into(),
        type_name: "text".into(),
        nullable: true,
        key_ordinal: None,
        source: serde_json::Value::Null,
    });
    c.schema = Some(Arc::new(schema));
    c.after
        .as_mut()
        .expect("an after image")
        .0
        .push(Value::Text(value.into()));
    c
}

fn topic(c: &Change) -> Option<String> {
    match c.route.as_ref()?.0.get("topic") {
        Some(RouteValue::Text(t)) => Some(t.clone()),
        _ => None,
    }
}

/// Registers `public.orders (id key, name)` as version 1, the version testkit changes carry.
async fn registry() -> Arc<MemorySchemaRegistry> {
    let registry = Arc::new(MemorySchemaRegistry::new());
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
            columns: vec![column("id", "int8", Some(1)), column("name", "text", None)],
            first_position: Position::postgres(0, 0),
        })
        .await
        .unwrap()
        .version;
    assert_eq!(version, 1);
    registry
}

/// Appends `changes` to `partition`; each change's lsn must equal its offset.
async fn append(log: &dyn LogStore, partition: u32, changes: Vec<Change>) {
    let lease = WriterLease {
        writer: "test".into(),
        epoch: 1,
    };
    let start = log.end(partition).await.unwrap().0;
    for (i, c) in changes.iter().enumerate() {
        assert_eq!(lsn_of(c), start + i as u64, "lsn == offset");
    }
    log.append(&lease, partition, changes).await.unwrap();
}

fn compile(config: TransformConfig) -> Arc<Transform> {
    Arc::new(Transform::compile(&config, &ROUTE_FIELDS).unwrap())
}

fn config(python: Option<Arc<FakePython>>, partitions: Vec<u32>) -> WorkerConfig {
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
        python: python.map(|p| p as _),
        route_fields: &ROUTE_FIELDS,
        ..WorkerConfig::new(
            PIPELINE,
            ConsumerGroup("g".into()),
            ConsumerLease {
                member: "w".into(),
                epoch: 1,
            },
            partitions,
        )
    }
}

type Handle = tokio::task::JoinHandle<Result<(), WorkerError>>;

struct Running {
    shutdown: CancellationToken,
    handle: Handle,
    status: PythonStatus,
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

struct Fixture {
    log: Arc<MemoryLog>,
    parking: Arc<MemoryParking>,
    registry: Arc<MemorySchemaRegistry>,
}

impl Fixture {
    async fn new(partitions: u32, changes: Vec<(u32, Vec<Change>)>) -> Self {
        let log = Arc::new(MemoryLog::new(partitions));
        for (partition, changes) in changes {
            append(log.as_ref(), partition, changes).await;
        }
        Self {
            log,
            parking: Arc::new(MemoryParking::new()),
            registry: registry().await,
        }
    }

    fn start(&self, worker: Worker, capture: &MetricsCapture) -> Running {
        let worker = worker.with_metrics(WorkerMetrics::new(&capture.meter()));
        let status = worker.python_status();
        let shutdown = CancellationToken::new();
        let token = shutdown.clone();
        Running {
            shutdown,
            handle: tokio::spawn(async move { worker.run(token).await }),
            status,
        }
    }

    fn spawn(
        &self,
        sink: &Arc<RecordingSink>,
        config: WorkerConfig,
        capture: &MetricsCapture,
    ) -> Running {
        let worker = Worker::new(
            self.log.clone(),
            self.parking.clone(),
            self.registry.clone(),
            sink.clone(),
            config,
        );
        self.start(worker, capture)
    }

    fn spawn_eos(
        &self,
        sink: &Arc<MemoryTxnSink>,
        config: WorkerConfig,
        capture: &MetricsCapture,
    ) -> Running {
        self.spawn_eos_with(
            Arc::clone(sink) as Arc<dyn TransactionalSink>,
            config,
            capture,
        )
    }

    /// [`Self::spawn_eos`] with every write recorded as it starts ([`CommitPoint`]).
    fn spawn_eos_probed(
        &self,
        sink: &Arc<MemoryTxnSink>,
        config: WorkerConfig,
        capture: &MetricsCapture,
    ) -> (Running, Arc<Mutex<Vec<CommitPoint>>>) {
        let points = Arc::new(Mutex::new(Vec::new()));
        let probe = Arc::new(DeadProbe {
            inner: Arc::clone(sink),
            parking: Arc::clone(&self.parking),
            points: Arc::clone(&points),
        });
        (self.spawn_eos_with(probe, config, capture), points)
    }

    fn spawn_eos_with(
        &self,
        sink: Arc<dyn TransactionalSink>,
        config: WorkerConfig,
        capture: &MetricsCapture,
    ) -> Running {
        let worker = Worker::exactly_once(
            self.log.clone(),
            self.parking.clone(),
            self.registry.clone(),
            sink,
            WorkerConfig {
                delivery: DeliveryGuarantee::ExactlyOnce,
                sink_kind: "memory_txn".into(),
                ..config
            },
        );
        self.start(worker, capture)
    }

    async fn committed(&self, partition: u32) -> Option<Offset> {
        self.log
            .committed(&ConsumerGroup("g".into()), partition)
            .await
            .unwrap()
    }

    async fn wait_committed(&self, partition: u32, end: u64) {
        wait_until("committed", async || {
            self.committed(partition).await == Some(Offset(end))
        })
        .await;
    }

    async fn parked(&self) -> Vec<Parked> {
        self.parking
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

    async fn tombstones(&self) -> Vec<Tombstone> {
        self.parking.tombstones(PIPELINE, 100).await.unwrap()
    }
}

async fn wait_until(what: &str, mut cond: impl AsyncFnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while !cond().await {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// Every change the sink acknowledged, in delivery order.
fn delivered(sink: &RecordingSink) -> Vec<Change> {
    sink.deliveries()
        .into_iter()
        .flat_map(|d| d.changes)
        .collect()
}

fn ids(changes: &[Change]) -> Vec<i64> {
    changes.iter().map(id_of).collect()
}

fn error(message: &str) -> PythonError {
    PythonError::failed(message)
}

fn transform_errors(snapshot: &Snapshot, stage: &str, action: &str) -> Option<f64> {
    snapshot.counter(
        "walle.transform.errors",
        &[P, ("stage", stage), ("action", action)],
    )
}

/// A gate a fake call blocks on until the test opens it.
#[derive(Default)]
struct Gate {
    open: Mutex<bool>,
    changed: Condvar,
}

impl Gate {
    fn wait(&self) {
        let mut open = self.open.lock().unwrap();
        while !*open {
            open = self.changed.wait(open).unwrap();
        }
    }

    fn open(&self) {
        *self.open.lock().unwrap() = true;
        self.changed.notify_all();
    }
}

/// The built-ins run first (the function sees the computed column), and the `out` route runs
/// after the function (it reads the column the function added); an explicit route field of the
/// function wins over the route expression, and its `key` is the `key` route field.
#[tokio::test]
async fn python_runs_after_builtins_before_out_route() {
    let f = Fixture::new(1, vec![(0, vec![order(0, 10), order(1, 11)])]).await;
    let seen = Arc::new(Mutex::new(Vec::new()));
    let python = {
        let seen = Arc::clone(&seen);
        FakePython::new().function("tag", Duration::from_secs(5), move |c| {
            seen.lock().unwrap().push(column(c, "doubled"));
            let tag = format!("t{}", id_of(c));
            let mut out = python_out(with_column(c.clone(), "py_tag", &tag));
            if id_of(c) == 11 {
                out.route = Some(Route(
                    [("topic".to_owned(), RouteValue::Text("explicit".into()))].into(),
                ));
                out.key = Some("k11".into());
            }
            Ok(vec![out])
        })
    };
    let mut cfg = config(Some(Arc::new(python)), vec![0]);
    cfg.transform = compile(TransformConfig {
        columns: vec![ColumnRule {
            tables: vec!["public.orders".into()],
            compute: [("doubled".to_owned(), "after.id * 2".to_owned())].into(),
            ..ColumnRule::default()
        }],
        route: [("topic".to_owned(), "out.after.py_tag".to_owned())].into(),
        ..TransformConfig::default()
    });
    let sink = Arc::new(RecordingSink::new());
    let capture = MetricsCapture::new();
    let running = f.spawn(&sink, cfg, &capture);
    f.wait_committed(0, 2).await;
    running.stop().await;

    assert_eq!(
        *seen.lock().unwrap(),
        vec![Some(Value::Int(20)), Some(Value::Int(22))],
        "the function sees the computed column"
    );
    let got = delivered(&sink);
    assert_eq!(ids(&got), vec![10, 11]);
    assert_eq!(topic(&got[0]).as_deref(), Some("t10"), "out reads py_tag");
    assert_eq!(
        topic(&got[1]).as_deref(),
        Some("explicit"),
        "Out's route wins"
    );
    assert_eq!(got[1].route.as_ref().unwrap().text("key"), Some("k11"));
    assert_eq!(got[0].route.as_ref().unwrap().text("key"), None);
    assert_eq!(column(&got[0], "py_tag"), Some(Value::Text("t10".into())));
    let snapshot = capture.collect().await;
    let function = [P, ("function", "py:tag")];
    assert_eq!(
        snapshot.counter("walle.transform.outputs", &function),
        Some(2.0)
    );
    assert!(
        snapshot
            .histogram_count("walle.transform.duration", &function)
            .is_some_and(|n| n >= 1)
    );
}

/// Functions chain in list order (R3): the second gets every output of the first.
#[tokio::test]
async fn functions_chain_in_order() {
    let f = Fixture::new(1, vec![(0, vec![order(0, 10)])]).await;
    let python = FakePython::new()
        .function("twice", Duration::from_secs(5), |c| {
            Ok(vec![python_out(c.clone()), python_out(c.clone())])
        })
        .function("tag", Duration::from_secs(5), |c| {
            let tag = format!("{}", c.output_index);
            Ok(vec![python_out(with_column(c.clone(), "py_tag", &tag))])
        });
    let python = Arc::new(python);
    let sink = Arc::new(RecordingSink::new());
    let running = f.spawn(
        &sink,
        config(Some(Arc::clone(&python)), vec![0]),
        &MetricsCapture::new(),
    );
    f.wait_committed(0, 1).await;
    running.stop().await;

    let names: Vec<String> = python.calls().into_iter().map(|(n, _)| n).collect();
    assert_eq!(names, vec!["twice", "tag", "tag"]);
    let got = delivered(&sink);
    assert_eq!(
        got.iter().map(|c| c.output_index).collect::<Vec<_>>(),
        vec![0, 1],
        "one unit, numbered from 0"
    );
    assert!(
        got.iter()
            .all(|c| column(c, "py_tag").is_some() && lsn_of(c) == 0)
    );
}

/// A fan-out is one unit (T6): one failed output parks the input once, as read, and redelivery
/// sends every output again.
#[tokio::test]
async fn python_fan_out_is_one_unit() {
    let f = Fixture::new(1, vec![(0, vec![order(0, 10), order(1, 11)])]).await;
    let python = FakePython::new().function("split", Duration::from_secs(5), |c| {
        Ok(vec![python_out(c.clone()), python_out(c.clone())])
    });
    // Output 1 of the first change fails at its first attempt (its outputs share a position, so
    // output 0 was the position's attempt 0).
    let sink = Arc::new(RecordingSink::new().failing(|c, attempts| {
        (lsn_of(c) == 0 && c.output_index == 1 && attempts == 1)
            .then(|| SinkError::retryable("output 1 failed"))
    }));
    let mut cfg = config(Some(Arc::new(python)), vec![0]);
    cfg.failure.retry.initial = Duration::from_secs(3600);
    cfg.failure.retry.max = Duration::from_secs(3600);
    let running = f.spawn(&sink, cfg, &MetricsCapture::new());
    f.wait_committed(0, 2).await;
    let parked = f.parked().await;
    running.stop().await;

    assert_eq!(parked.len(), 1, "the input is parked once");
    assert_eq!(parked[0].log_offset, Offset(0));
    assert_eq!(parked[0].attempts, 1);
    assert_eq!(parked[0].status, ParkedStatus::Retrying);
    assert_eq!(parked[0].change.after, order(0, 10).after, "parked as read");
    assert_eq!(parked[0].change.output_index, 0);
    let sent: Vec<(u64, u32)> = sink
        .deliveries()
        .iter()
        .flat_map(|d| d.changes.iter().map(|c| (lsn_of(c), c.output_index)))
        .collect();
    assert!(sent.contains(&(1, 0)) && sent.contains(&(1, 1)), "{sent:?}");
}

/// An exception fails the change at stage `python` under `on_transform_error`; returning nothing
/// filters it (reason `python`).
#[tokio::test]
async fn python_error_follows_on_transform_error() {
    let python = || {
        Arc::new(
            FakePython::new().function("check", Duration::from_secs(5), |c| match id_of(c) {
                11 => Err(error("check: ValueError: bad order")),
                12 => Ok(Vec::new()),
                _ => Ok(vec![python_out(c.clone())]),
            }),
        )
    };
    let changes = || vec![order(0, 10), order(1, 11), order(2, 12), order(3, 13)];

    // dead
    let f = Fixture::new(1, vec![(0, changes())]).await;
    let sink = Arc::new(RecordingSink::new());
    let capture = MetricsCapture::new();
    let running = f.spawn(&sink, config(Some(python()), vec![0]), &capture);
    f.wait_committed(0, 4).await;
    running.stop().await;
    assert_eq!(ids(&delivered(&sink)), vec![10, 13]);
    let parked = f.parked().await;
    assert_eq!(parked.len(), 1);
    assert_eq!(parked[0].log_offset, Offset(1));
    assert_eq!(parked[0].status, ParkedStatus::Dead);
    assert_eq!(parked[0].error_info.kind, ErrorKind::Transform);
    assert_eq!(
        parked[0].last_error.as_deref(),
        Some("python: check: ValueError: bad order")
    );
    let snapshot = capture.collect().await;
    assert_eq!(transform_errors(&snapshot, "python", "dead"), Some(1.0));
    assert_eq!(
        snapshot.counter("walle.filtered", &[P, ("reason", "python")]),
        Some(1.0)
    );

    // skip
    let f = Fixture::new(1, vec![(0, changes())]).await;
    let sink = Arc::new(RecordingSink::new());
    let capture = MetricsCapture::new();
    let mut cfg = config(Some(python()), vec![0]);
    cfg.transform = compile(TransformConfig {
        on_transform_error: OnTransformError::Skip,
        ..TransformConfig::default()
    });
    let running = f.spawn(&sink, cfg, &capture);
    f.wait_committed(0, 4).await;
    running.stop().await;
    assert_eq!(ids(&delivered(&sink)), vec![10, 13]);
    assert!(f.parked().await.is_empty());
    let stones = f.tombstones().await;
    assert_eq!(stones.len(), 1);
    assert_eq!(stones[0].log_offset, Offset(1));
    assert_eq!(stones[0].reason, "transform_skipped");
    let snapshot = capture.collect().await;
    assert_eq!(transform_errors(&snapshot, "python", "skip"), Some(1.0));
}

/// R6: ops a function does not declare pass untouched or are dropped (reason `python`), per its
/// `undeclared` setting; other tables always pass.
#[tokio::test]
async fn undeclared_ops_pass_or_drop() {
    let update = |lsn: u64, id: i64| Change {
        op: Op::Update,
        ..order(lsn, id)
    };
    let other = |lsn: u64, id: i64| Change {
        table: "users".into(),
        ..walle_testkit::change("s", lsn, id)
    };
    for (undeclared, expected) in [
        (Undeclared::Pass, vec![(10, true), (11, false), (12, false)]),
        (Undeclared::Drop, vec![(10, true), (12, false)]),
    ] {
        let f = Fixture::new(
            1,
            vec![(0, vec![order(0, 10), update(1, 11), other(2, 12)])],
        )
        .await;
        let python = FakePython::new()
            .function("tag", Duration::from_secs(5), |c| {
                Ok(vec![python_out(with_column(c.clone(), "py_tag", "x"))])
            })
            .tables(&["public.orders"])
            .ops(&[Op::Insert], Some(undeclared));
        let python = Arc::new(python);
        let sink = Arc::new(RecordingSink::new());
        let capture = MetricsCapture::new();
        let running = f.spawn(&sink, config(Some(Arc::clone(&python)), vec![0]), &capture);
        f.wait_committed(0, 3).await;
        running.stop().await;

        let got: Vec<(i64, bool)> = delivered(&sink)
            .iter()
            .map(|c| (id_of(c), c.after.as_ref().unwrap().0.len() == 3))
            .collect();
        assert_eq!(got, expected, "{undeclared:?}");
        assert_eq!(python.calls().len(), 1, "only the insert is called");
        let snapshot = capture.collect().await;
        let dropped = snapshot.counter("walle.filtered", &[P, ("reason", "python")]);
        assert_eq!(
            dropped,
            (undeclared == Undeclared::Drop).then_some(1.0),
            "{undeclared:?}"
        );
    }
}

/// A call that blocks on partition 0 leaves partition 1's deliveries unaffected (multi-thread
/// runtime): the call runs on a blocking thread, not on the partition's task. Partition 1
/// commits while partition 0's call is still held on its gate.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn python_does_not_block_other_partitions() {
    let f = Fixture::new(2, vec![(0, vec![order(0, 10)]), (1, vec![order(0, 11)])]).await;
    let gate = Arc::new(Gate::default());
    let in_call = Arc::new(AtomicBool::new(false));
    let python = {
        let (gate, in_call) = (Arc::clone(&gate), Arc::clone(&in_call));
        FakePython::new().function("slow", Duration::from_secs(30), move |c| {
            if id_of(c) == 10 {
                in_call.store(true, Ordering::SeqCst);
                gate.wait();
            }
            Ok(vec![python_out(c.clone())])
        })
    };
    let sink = Arc::new(RecordingSink::new());
    let running = f.spawn(
        &sink,
        config(Some(Arc::new(python)), vec![0, 1]),
        &MetricsCapture::new(),
    );
    wait_until("partition 0 is in its call", async || {
        in_call.load(Ordering::SeqCst)
    })
    .await;
    f.wait_committed(1, 1).await;
    assert_ne!(
        f.committed(0).await,
        Some(Offset(1)),
        "partition 0 is still in its call"
    );
    assert_eq!(ids(&delivered(&sink)), vec![11]);
    gate.open();
    f.wait_committed(0, 1).await;
    running.stop().await;
    assert_eq!(ids(&delivered(&sink)), vec![11, 10]);
}

/// A route or key an earlier function of the chain set survives a later one that sets nothing;
/// a later one that sets a field overrides only that field.
#[tokio::test]
async fn chained_functions_keep_routes() {
    for second_topic in [None, Some("t2")] {
        let f = Fixture::new(1, vec![(0, vec![order(0, 10)])]).await;
        let python = FakePython::new()
            .function("first", Duration::from_secs(5), |c| {
                let mut out = python_out(c.clone());
                out.route = Some(Route(
                    [("topic".to_owned(), RouteValue::Text("t1".into()))].into(),
                ));
                out.key = Some("k1".into());
                Ok(vec![out])
            })
            .function("second", Duration::from_secs(5), move |c| {
                let mut out = python_out(c.clone());
                out.route = second_topic
                    .map(|t| Route([("topic".to_owned(), RouteValue::Text(t.into()))].into()));
                Ok(vec![out])
            });
        let sink = Arc::new(RecordingSink::new());
        let running = f.spawn(
            &sink,
            config(Some(Arc::new(python)), vec![0]),
            &MetricsCapture::new(),
        );
        f.wait_committed(0, 1).await;
        running.stop().await;
        let got = delivered(&sink);
        assert_eq!(got.len(), 1);
        let route = got[0].route.as_ref().expect("a route");
        assert_eq!(route.text("topic"), Some(second_topic.unwrap_or("t1")));
        assert_eq!(route.text("key"), Some("k1"), "{second_topic:?}");
    }
}

/// With no column rule, a route expression reading `after` sees the change as read, not the
/// row a function rewrote; `out` sees the function's.
#[tokio::test]
async fn route_reads_the_change_as_read() {
    let f = Fixture::new(1, vec![(0, vec![order(0, 10)])]).await;
    let python = FakePython::new().function("rename", Duration::from_secs(5), |c| {
        let mut c = c.clone();
        c.after.as_mut().unwrap().0[1] = Value::Text("py".into());
        Ok(vec![python_out(c)])
    });
    let mut cfg = config(Some(Arc::new(python)), vec![0]);
    cfg.transform = compile(TransformConfig {
        route: [(
            "topic".to_owned(),
            "after.name + \"/\" + out.after.name".to_owned(),
        )]
        .into(),
        ..TransformConfig::default()
    });
    let sink = Arc::new(RecordingSink::new());
    let running = f.spawn(&sink, cfg, &MetricsCapture::new());
    f.wait_committed(0, 1).await;
    running.stop().await;
    let got = delivered(&sink);
    assert_eq!(topic(&got[0]).as_deref(), Some("n10/py"));
    assert_eq!(column(&got[0], "name"), Some(Value::Text("py".into())));
}

/// A failure of a later function on one output of a fan-out fails the whole unit: none of its
/// outputs is delivered, and the change is parked dead once.
#[tokio::test]
async fn chained_failure_fails_the_whole_unit() {
    let f = Fixture::new(1, vec![(0, vec![order(0, 10), order(1, 11)])]).await;
    let python = FakePython::new()
        .function("split", Duration::from_secs(5), |c| {
            Ok(vec![
                python_out(with_column(c.clone(), "py_tag", "a")),
                python_out(with_column(c.clone(), "py_tag", "b")),
            ])
        })
        .function("check", Duration::from_secs(5), |c| {
            if id_of(c) == 10 && column(c, "py_tag") == Some(Value::Text("b".into())) {
                Err(error("check: ValueError: b"))
            } else {
                Ok(vec![python_out(c.clone())])
            }
        });
    let sink = Arc::new(RecordingSink::new());
    let running = f.spawn(
        &sink,
        config(Some(Arc::new(python)), vec![0]),
        &MetricsCapture::new(),
    );
    f.wait_committed(0, 2).await;
    running.stop().await;
    assert_eq!(ids(&delivered(&sink)), vec![11, 11]);
    let parked = f.parked().await;
    assert_eq!(parked.len(), 1);
    assert_eq!(parked[0].log_offset, Offset(0));
    assert_eq!(parked[0].status, ParkedStatus::Dead);
    assert_eq!(
        parked[0].last_error.as_deref(),
        Some("python: check: ValueError: b")
    );
}

/// A call that panics is a retryable failure of its change (no stuck call); a stuck call that
/// panics when it finally returns still leaves the stuck count.
#[tokio::test]
async fn panicking_call_is_retryable() {
    let f = Fixture::new(1, vec![(0, vec![order(0, 10), order(1, 11)])]).await;
    let calls = Arc::new(AtomicUsize::new(0));
    let python = {
        let calls = Arc::clone(&calls);
        Arc::new(
            FakePython::new().function("boom", Duration::from_secs(5), move |c| {
                if id_of(c) == 10 && calls.fetch_add(1, Ordering::SeqCst) == 0 {
                    panic!("fake call panicked");
                }
                Ok(vec![python_out(with_column(c.clone(), "py_tag", "fresh"))])
            }),
        )
    };
    let sink = Arc::new(RecordingSink::new());
    let mut cfg = config(Some(python), vec![0]);
    cfg.failure.retry.initial = Duration::from_secs(3600);
    cfg.failure.retry.max = Duration::from_secs(3600);
    let running = f.spawn(&sink, cfg, &MetricsCapture::new());
    wait_until("parked", async || !f.parked().await.is_empty()).await;
    let parked = f.parked().await;
    assert_eq!(parked[0].log_offset, Offset(0));
    assert_eq!(parked[0].status, ParkedStatus::Retrying);
    assert_eq!(
        parked[0].last_error.as_deref(),
        Some("the python step stopped unexpectedly")
    );
    assert_eq!(running.status.stuck_calls(), 0);
    f.wait_committed(0, 2).await;
    running.stop().await;
    assert_eq!(tags(&delivered(&sink)), fresh(&[11]));

    // A stuck call that panics when released.
    let f = Fixture::new(1, vec![(0, vec![order(0, 10)])]).await;
    let gate = Arc::new(Gate::default());
    let python = {
        let gate = Arc::clone(&gate);
        let calls = Arc::new(AtomicUsize::new(0));
        Arc::new(FakePython::new().function("slow", TIMEOUT, move |c| {
            if calls.fetch_add(1, Ordering::SeqCst) == 0 {
                gate.wait();
                panic!("fake stuck call panicked");
            }
            Ok(vec![python_out(c.clone())])
        }))
    };
    let capture = MetricsCapture::new();
    let running = f.spawn(&sink, config(Some(python), vec![0]), &capture);
    wait_until("stuck", async || running.status.stuck_calls() == 1).await;
    gate.open();
    assert_resumed(&running, &capture).await;
    wait_until("redelivered", async || f.parked().await.is_empty()).await;
    running.stop().await;
}

/// A fake whose call of order 10 is stuck until `release`: by blocking on a gate, or (`busy`)
/// by a busy loop. The stuck call returns an output tagged `late`; every other call one tagged
/// `fresh`.
struct Stuck {
    gate: Arc<Gate>,
    released: Arc<AtomicBool>,
    stuck_calls: Arc<AtomicUsize>,
}

impl Stuck {
    fn new() -> Self {
        Self {
            gate: Arc::default(),
            released: Arc::default(),
            stuck_calls: Arc::default(),
        }
    }

    fn python(&self, busy: bool) -> Arc<FakePython> {
        let gate = Arc::clone(&self.gate);
        let released = Arc::clone(&self.released);
        let stuck_calls = Arc::clone(&self.stuck_calls);
        Arc::new(FakePython::new().function("slow", TIMEOUT, move |c| {
            let tag = if id_of(c) == 10 && stuck_calls.fetch_add(1, Ordering::SeqCst) == 0 {
                if busy {
                    while !released.load(Ordering::SeqCst) {
                        std::hint::spin_loop();
                    }
                } else {
                    gate.wait();
                }
                "late"
            } else {
                "fresh"
            };
            Ok(vec![python_out(with_column(c.clone(), "py_tag", tag))])
        }))
    }

    fn release(&self) {
        self.released.store(true, Ordering::SeqCst);
        self.gate.open();
    }
}

fn tags(changes: &[Change]) -> Vec<(i64, Value)> {
    changes
        .iter()
        .map(|c| (id_of(c), column(c, "py_tag").expect("a py_tag column")))
        .collect()
}

fn fresh(ids: &[i64]) -> Vec<(i64, Value)> {
    ids.iter()
        .map(|id| (*id, Value::Text("fresh".into())))
        .collect()
}

const TIMED_OUT: &str = "python function slow timed out after 50ms";
const STUCK_REASON: &str = "python function slow is stuck (call abandoned after 50ms)";

/// The stuck call is visible while it lasts: the gauge, the timeout counter and the degraded
/// reason; the pipeline makes no further call.
async fn assert_stuck(running: &Running, capture: &MetricsCapture, python: &FakePython) {
    wait_until("the call is abandoned", async || {
        running.status.stuck_calls() == 1
    })
    .await;
    assert_eq!(
        running.status.degraded_reason().as_deref(),
        Some(STUCK_REASON)
    );
    // Halted: no further call while it is stuck.
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(python.calls().len(), 1, "no call while stuck");
    let snapshot = capture.collect().await;
    assert_eq!(snapshot.gauge("walle.python.stuck_calls", &[P]), Some(1.0));
    assert_eq!(
        snapshot.counter("walle.python.timeouts", &[P, ("function", "slow")]),
        Some(1.0)
    );
}

/// After the stuck call returns, the gauge and the degraded reason clear.
async fn assert_resumed(running: &Running, capture: &MetricsCapture) {
    wait_until("the stuck call returned", async || {
        running.status.stuck_calls() == 0
    })
    .await;
    assert_eq!(running.status.degraded_reason(), None);
    let snapshot = capture.collect().await;
    assert_eq!(snapshot.gauge("walle.python.stuck_calls", &[P]), Some(0.0));
}

/// `at_least_once` (R2): the change in a stuck call is parked Retrying behind its key, the rest
/// of the batch waits, nothing more is called while the call is stuck, the late result is never
/// delivered, and the pipeline resumes by itself once the call returns.
#[tokio::test]
async fn stuck_call_is_retryable_and_halts_until_it_returns() {
    for busy in [false, true] {
        let f = Fixture::new(1, vec![(0, vec![order(0, 10), order(1, 11)])]).await;
        let stuck = Stuck::new();
        let python = stuck.python(busy);
        let sink = Arc::new(RecordingSink::new());
        let capture = MetricsCapture::new();
        let running = f.spawn(&sink, config(Some(Arc::clone(&python)), vec![0]), &capture);
        assert_stuck(&running, &capture, &python).await;

        let parked = f.parked().await;
        assert_eq!(parked.len(), 1, "busy: {busy}");
        assert_eq!(parked[0].log_offset, Offset(0));
        assert_eq!(parked[0].status, ParkedStatus::Retrying);
        assert_eq!(parked[0].attempts, 1);
        assert_eq!(parked[0].last_error.as_deref(), Some(TIMED_OUT));
        assert_eq!(f.committed(0).await, Some(Offset(1)), "the rest waits");
        assert!(delivered(&sink).is_empty());

        stuck.release();
        assert_resumed(&running, &capture).await;
        f.wait_committed(0, 2).await;
        wait_until("the parked change is redelivered", async || {
            f.parked().await.is_empty()
        })
        .await;
        running.stop().await;
        let mut got = tags(&delivered(&sink));
        got.sort_by_key(|(id, _)| *id);
        assert_eq!(
            got,
            fresh(&[10, 11]),
            "never the late result (busy: {busy})"
        );
    }
}

/// Both degraded reasons reach readiness (the worker's component, as heartbeats carry it to the
/// API's pipeline status): the stuck call's (R2) and the step's own, a function failing its type
/// check (P6). Neither makes the worker not ready, and each clears on its own.
#[tokio::test]
async fn degraded_reasons_reach_readiness() {
    const TYPES: &str = "function slow: type check failed: 3:9: error[invalid-typed-dict-key] x";
    let f = Fixture::new(1, vec![(0, vec![order(0, 10), order(1, 11)])]).await;
    let stuck = Stuck::new();
    let python = stuck.python(false);
    python.set_degraded(&[TYPES]);
    let readiness = Readiness::new();
    readiness.set_started();
    let worker = Worker::new(
        f.log.clone(),
        f.parking.clone(),
        f.registry.clone(),
        Arc::new(RecordingSink::new()),
        config(Some(Arc::clone(&python)), vec![0]),
    )
    .with_readiness(readiness.register(format!("worker:{PIPELINE}")));
    let capture = MetricsCapture::new();
    let running = f.start(worker, &capture);
    assert_stuck(&running, &capture, &python).await;
    let report = readiness.report();
    assert!(report.ready, "degraded, still ready");
    assert_eq!(report.components[0].degraded, [STUCK_REASON, TYPES]);
    assert_eq!(running.status.degraded_reasons(), [STUCK_REASON, TYPES]);

    stuck.release();
    assert_resumed(&running, &capture).await;
    assert_eq!(readiness.report().components[0].degraded, [TYPES]);
    python.set_degraded(&[]);
    assert!(readiness.report().components[0].degraded.is_empty());
    running.stop().await;
}

/// `at_most_once` (R2): the change in a stuck call is tombstoned `transform_failed`.
#[tokio::test]
async fn stuck_call_at_most_once_tombstones() {
    // An update the op selection leaves out, past the cut: counted once, not per read.
    let update = Change {
        op: Op::Update,
        ..order(2, 12)
    };
    let f = Fixture::new(1, vec![(0, vec![order(0, 10), order(1, 11), update])]).await;
    let stuck = Stuck::new();
    let python = stuck.python(false);
    let sink = Arc::new(RecordingSink::new());
    let capture = MetricsCapture::new();
    let mut cfg = config(Some(Arc::clone(&python)), vec![0]);
    cfg.delivery = DeliveryGuarantee::AtMostOnce;
    cfg.transform = compile(TransformConfig {
        ops: Some(vec![Op::Insert]),
        ..TransformConfig::default()
    });
    let running = f.spawn(&sink, cfg, &capture);
    assert_stuck(&running, &capture, &python).await;
    let stones = f.tombstones().await;
    assert_eq!(stones.len(), 1);
    assert_eq!(stones[0].log_offset, Offset(0));
    assert_eq!(stones[0].reason, "transform_failed");
    assert_eq!(f.committed(0).await, Some(Offset(1)), "the rest waits");

    stuck.release();
    assert_resumed(&running, &capture).await;
    f.wait_committed(0, 3).await;
    running.stop().await;
    assert_eq!(tags(&delivered(&sink)), fresh(&[11]));
    let snapshot = capture.collect().await;
    assert_eq!(
        snapshot.counter("walle.filtered", &[P, ("reason", "op")]),
        Some(1.0)
    );
}

/// `exactly_once` (R2): a stuck call retries the whole write (nothing written, *K* stays); once
/// it returns, the batch is written once, never with the late result.
#[tokio::test]
async fn stuck_call_exactly_once_retries_the_write() {
    let f = Fixture::new(1, vec![(0, vec![order(0, 10), order(1, 11)])]).await;
    let stuck = Stuck::new();
    let python = stuck.python(false);
    let sink = Arc::new(MemoryTxnSink::new());
    let capture = MetricsCapture::new();
    let running = f.spawn_eos(&sink, config(Some(Arc::clone(&python)), vec![0]), &capture);
    assert_stuck(&running, &capture, &python).await;
    assert!(sink.visible(0).is_empty(), "nothing written");
    assert!(f.parked().await.is_empty(), "nothing parked");
    assert_eq!(
        sink.committed(0).map(|c| c.next).unwrap_or(Offset(0)),
        Offset(0)
    );

    stuck.release();
    assert_resumed(&running, &capture).await;
    wait_until("written", async || {
        sink.committed(0).map(|c| c.next) == Some(Offset(2))
    })
    .await;
    running.stop().await;
    assert_eq!(tags(&sink.visible(0)), fresh(&[10, 11]));
    assert!(f.parked().await.is_empty());
}

/// `exactly_once`: a Python exception parks the change dead per `on_transform_error`, as any
/// transform error does; the rest is written.
#[tokio::test]
async fn python_error_exactly_once_parks_dead() {
    let f = Fixture::new(1, vec![(0, vec![order(0, 10), order(1, 11)])]).await;
    let python = FakePython::new().function("check", Duration::from_secs(5), |c| {
        if id_of(c) == 10 {
            Err(error("check: KeyError: 'x'"))
        } else {
            Ok(vec![python_out(c.clone())])
        }
    });
    let sink = Arc::new(MemoryTxnSink::new());
    let capture = MetricsCapture::new();
    let running = f.spawn_eos(&sink, config(Some(Arc::new(python)), vec![0]), &capture);
    wait_until("written", async || {
        sink.committed(0).map(|c| c.next) == Some(Offset(2))
    })
    .await;
    running.stop().await;
    assert_eq!(ids(&sink.visible(0)), vec![11]);
    let parked = f.parked().await;
    assert_eq!(parked.len(), 1);
    assert_eq!(parked[0].log_offset, Offset(0));
    assert_eq!(parked[0].status, ParkedStatus::Dead);
    assert_eq!(
        parked[0].last_error.as_deref(),
        Some("python: check: KeyError: 'x'")
    );
    let snapshot = capture.collect().await;
    assert_eq!(transform_errors(&snapshot, "python", "dead"), Some(1.0));
}

/// No functions, no cost: a pipeline with built-ins and no Python step starts no blocking job
/// (and the same pipeline with a function does).
#[tokio::test]
async fn no_functions_no_cost() {
    let transform = || {
        compile(TransformConfig {
            columns: vec![ColumnRule {
                tables: vec!["public.orders".into()],
                compute: [("doubled".to_owned(), "after.id * 2".to_owned())].into(),
                ..ColumnRule::default()
            }],
            ..TransformConfig::default()
        })
    };
    let before = python_jobs_on_this_thread();
    let f = Fixture::new(1, vec![(0, vec![order(0, 10), order(1, 11)])]).await;
    let sink = Arc::new(RecordingSink::new());
    let mut cfg = config(None, vec![0]);
    cfg.transform = transform();
    let running = f.spawn(&sink, cfg, &MetricsCapture::new());
    f.wait_committed(0, 2).await;
    running.stop().await;
    assert_eq!(ids(&delivered(&sink)), vec![10, 11]);
    assert_eq!(python_jobs_on_this_thread(), before, "no blocking job");

    let f = Fixture::new(1, vec![(0, vec![order(0, 10), order(1, 11)])]).await;
    let python = FakePython::new().function("same", Duration::from_secs(5), |c| {
        Ok(vec![python_out(c.clone())])
    });
    let mut cfg = config(Some(Arc::new(python)), vec![0]);
    cfg.transform = transform();
    let running = f.spawn(&sink, cfg, &MetricsCapture::new());
    f.wait_committed(0, 2).await;
    running.stop().await;
    assert!(python_jobs_on_this_thread() > before, "one job per batch");
}

/// The retry path calls the functions too: a parked change is redelivered through them.
#[tokio::test]
async fn retry_path_runs_python() {
    let f = Fixture::new(1, vec![(0, vec![order(0, 10)])]).await;
    let python = Arc::new(
        FakePython::new().function("tag", Duration::from_secs(5), |c| {
            Ok(vec![python_out(with_column(c.clone(), "py_tag", "fresh"))])
        }),
    );
    let sink = Arc::new(
        RecordingSink::new()
            .failing(|_, attempts| (attempts == 0).then(|| SinkError::retryable("once"))),
    );
    let running = f.spawn(
        &sink,
        config(Some(Arc::clone(&python)), vec![0]),
        &MetricsCapture::new(),
    );
    f.wait_committed(0, 1).await;
    wait_until("redelivered", async || f.parked().await.is_empty()).await;
    running.stop().await;
    assert_eq!(python.calls().len(), 2, "once per attempt");
    assert_eq!(tags(&delivered(&sink)), fresh(&[10, 10]), "both attempts");
}

/// A batch function's identity outputs: each change, tagged `fresh`.
fn batch_identity(changes: &[Change]) -> walle_testkit::BatchResult {
    Ok(changes
        .iter()
        .map(|c| Ok(vec![python_out(with_column(c.clone(), "py_tag", "fresh"))]))
        .collect())
}

/// `n` orders with ids and lsns `0..n`.
fn orders(n: u64) -> Vec<Change> {
    (0..n).map(|i| order(i, i as i64)).collect()
}

/// R27: a batch call that raises is bisected. One poison row of a 500-row batch is found in at
/// most 2·⌈log2(500)⌉ + 1 calls and fails alone (stage `python`, dead); the other 499 deliver.
#[tokio::test]
async fn batch_exception_bisects_to_the_poison_row() {
    let f = Fixture::new(1, vec![(0, orders(500))]).await;
    let python = Arc::new(FakePython::new().batch_function(
        "batch",
        Duration::from_secs(5),
        |changes| match changes.iter().any(|c| id_of(c) == 250) {
            true => Err(error("batch: ValueError: poison")),
            false => batch_identity(changes),
        },
    ));
    let sink = Arc::new(RecordingSink::new());
    let mut cfg = config(Some(Arc::clone(&python)), vec![0]);
    cfg.max_batch = 500;
    let running = f.spawn(&sink, cfg, &MetricsCapture::new());
    f.wait_committed(0, 500).await;
    running.stop().await;
    let calls = python.batch_calls();
    assert_eq!(calls[0].1.len(), 500, "one call for the whole batch first");
    assert!(calls.len() <= 2 * 9 + 1, "{} calls", calls.len());
    assert!(python.calls().is_empty(), "never called per change");
    let mut got = ids(&delivered(&sink));
    got.sort_unstable();
    assert_eq!(got, (0..500).filter(|i| *i != 250).collect::<Vec<_>>());
    let parked = f.parked().await;
    assert_eq!(parked.len(), 1);
    assert_eq!(parked[0].log_offset, Offset(250));
    assert_eq!(parked[0].status, ParkedStatus::Dead);
    assert_eq!(parked[0].error_info.kind, ErrorKind::Transform);
    assert_eq!(
        parked[0].last_error.as_deref(),
        Some("python: batch: ValueError: poison")
    );
}

/// R27: past the bisection budget (64 calls), the changes not yet isolated fail retryably
/// (parked Retrying, never dead); the ones it did isolate deliver.
#[tokio::test]
async fn batch_bisect_budget_exhausted_is_retryable() {
    let f = Fixture::new(1, vec![(0, orders(200))]).await;
    // Every call of more than one change raises: only singletons resolve.
    let python = Arc::new(FakePython::new().batch_function(
        "batch",
        Duration::from_secs(5),
        |changes| match changes.len() {
            1 => batch_identity(changes),
            _ => Err(error("batch: RuntimeError: always")),
        },
    ));
    let sink = Arc::new(RecordingSink::new());
    let mut cfg = config(Some(Arc::clone(&python)), vec![0]);
    cfg.max_batch = 200;
    cfg.failure.retry.initial = Duration::from_secs(3600);
    cfg.failure.retry.max = Duration::from_secs(3600);
    let running = f.spawn(&sink, cfg, &MetricsCapture::new());
    wait_until("parked", async || !f.parked().await.is_empty()).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    running.stop().await;
    let calls = python.batch_calls();
    assert_eq!(calls.len(), 1 + 64, "the first call and the budget");
    let parked = f.parked().await;
    assert!(!parked.is_empty());
    assert!(
        parked.iter().all(|p| p.status == ParkedStatus::Retrying),
        "never dead: {parked:?}"
    );
    assert_eq!(
        parked[0].last_error.as_deref(),
        Some(
            "batch: the batch call kept raising, and 64 calls did not isolate the failing changes"
        )
    );
    assert!(f.tombstones().await.is_empty());
}

/// R2 for a batch function: the whole batch call is the unit of the timeout. A stuck call
/// halts the pipeline while it is stuck, and its late result is never used. With one change in
/// the call, that change is a retryable failure (parked Retrying); with more, no change is
/// charged (R34): the batch halves and is read again, so nothing is parked.
#[tokio::test]
async fn stuck_batch_call_is_retryable() {
    for n in [1, 2] {
        let changes: Vec<Change> = (0..n).map(|i| order(i, 10 + i as i64)).collect();
        let f = Fixture::new(1, vec![(0, changes)]).await;
        let gate = Arc::new(Gate::default());
        let python = {
            let gate = Arc::clone(&gate);
            let calls = Arc::new(AtomicUsize::new(0));
            Arc::new(
                FakePython::new().batch_function("slow", TIMEOUT, move |changes| {
                    if calls.fetch_add(1, Ordering::SeqCst) == 0 {
                        gate.wait();
                        return Ok(changes
                            .iter()
                            .map(|c| Ok(vec![python_out(with_column(c.clone(), "py_tag", "late"))]))
                            .collect());
                    }
                    batch_identity(changes)
                }),
            )
        };
        let sink = Arc::new(RecordingSink::new());
        let capture = MetricsCapture::new();
        let running = f.spawn(&sink, config(Some(Arc::clone(&python)), vec![0]), &capture);
        wait_until("the call is abandoned", async || {
            running.status.stuck_calls() == 1
        })
        .await;
        assert_eq!(
            running.status.degraded_reason().as_deref(),
            Some(STUCK_REASON)
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(python.batch_calls().len(), 1, "no call while stuck");
        let parked = f.parked().await;
        if n == 1 {
            assert_eq!(parked.len(), 1);
            assert_eq!(parked[0].log_offset, Offset(0));
            assert_eq!(parked[0].status, ParkedStatus::Retrying);
            assert_eq!(parked[0].last_error.as_deref(), Some(TIMED_OUT));
        } else {
            assert!(parked.is_empty(), "no change charged: {parked:?}");
            assert_eq!(
                f.committed(0).await.unwrap_or(Offset(0)),
                Offset(0),
                "the batch is read again"
            );
        }
        assert!(delivered(&sink).is_empty());
        gate.open();
        assert_resumed(&running, &capture).await;
        f.wait_committed(0, n).await;
        wait_until("redelivered", async || f.parked().await.is_empty()).await;
        running.stop().await;
        let mut got = tags(&delivered(&sink));
        got.sort_by_key(|(id, _)| *id);
        let want: Vec<i64> = (0..n).map(|i| 10 + i as i64).collect();
        assert_eq!(got, fresh(&want), "never the late result");
        if n == 2 {
            let sizes: Vec<usize> = python.batch_calls().iter().map(|(_, c)| c.len()).collect();
            assert_eq!(&sizes[..2], &[2, 1], "halved after the timeout: {sizes:?}");
        }
    }
}

/// A batch function's per-change results: one change's own failure (R14) fails only it, `[]`
/// filters, a fan-out is one unit; a per-change function chained after it gets its outputs (R3).
#[tokio::test]
async fn batch_results_per_change_and_chaining() {
    let f = Fixture::new(
        1,
        vec![(
            0,
            vec![order(0, 10), order(1, 11), order(2, 12), order(3, 13)],
        )],
    )
    .await;
    let python = Arc::new(
        FakePython::new()
            .batch_function("batch", Duration::from_secs(5), |changes| {
                Ok(changes
                    .iter()
                    .map(|c| match id_of(c) {
                        11 => Err(error("batch: column qty is not nullable, got null")),
                        12 => Ok(Vec::new()),
                        13 => Ok(vec![python_out(c.clone()), python_out(c.clone())]),
                        _ => Ok(vec![python_out(c.clone())]),
                    })
                    .collect())
            })
            .function("tag", Duration::from_secs(5), |c| {
                Ok(vec![python_out(with_column(c.clone(), "py_tag", "fresh"))])
            }),
    );
    let sink = Arc::new(RecordingSink::new());
    let running = f.spawn(
        &sink,
        config(Some(Arc::clone(&python)), vec![0]),
        &MetricsCapture::new(),
    );
    f.wait_committed(0, 4).await;
    running.stop().await;
    assert_eq!(python.batch_calls().len(), 1);
    assert_eq!(tags(&delivered(&sink)), fresh(&[10, 13, 13]));
    let parked = f.parked().await;
    assert_eq!(parked.len(), 1);
    assert_eq!(parked[0].log_offset, Offset(1));
    assert_eq!(
        parked[0].last_error.as_deref(),
        Some("python: batch: column qty is not nullable, got null")
    );
}

/// A batch call returning the wrong number of results is row data gone wrong: bisected like a
/// raise (R27), so calls that do return one result per change deliver.
#[tokio::test]
async fn batch_result_count_mismatch_is_bisected() {
    let f = Fixture::new(1, vec![(0, orders(4))]).await;
    let python =
        Arc::new(
            FakePython::new().batch_function("batch", Duration::from_secs(5), |changes| {
                let mut results = batch_identity(changes)?;
                if changes.len() > 1 {
                    results.pop();
                }
                Ok(results)
            }),
        );
    let sink = Arc::new(RecordingSink::new());
    let running = f.spawn(
        &sink,
        config(Some(Arc::clone(&python)), vec![0]),
        &MetricsCapture::new(),
    );
    f.wait_committed(0, 4).await;
    running.stop().await;
    assert_eq!(python.batch_calls().len(), 7, "1 + 2 halves + 4 singletons");
    assert_eq!(tags(&delivered(&sink)), fresh(&[0, 1, 2, 3]));
    assert!(f.parked().await.is_empty());
}

/// An input that a batch function's `undeclared` setting fails (R6) sends none of its changes to
/// the call.
#[tokio::test]
async fn undeclared_failure_sends_nothing_to_the_batch() {
    let f = Fixture::new(1, vec![(0, vec![order(0, 10)])]).await;
    let python = Arc::new(
        FakePython::new()
            // A fan-out: the insert, and an update of it.
            .function("fan", Duration::from_secs(5), |c| {
                Ok(vec![
                    python_out(c.clone()),
                    python_out(Change {
                        op: Op::Update,
                        ..c.clone()
                    }),
                ])
            })
            .batch_function("batch", Duration::from_secs(5), batch_identity)
            .ops(&[Op::Insert], None),
    );
    let sink = Arc::new(RecordingSink::new());
    let running = f.spawn(
        &sink,
        config(Some(Arc::clone(&python)), vec![0]),
        &MetricsCapture::new(),
    );
    f.wait_committed(0, 1).await;
    running.stop().await;
    assert!(
        python.batch_calls().is_empty(),
        "the insert was not sent either"
    );
    let parked = f.parked().await;
    assert_eq!(parked.len(), 1);
    assert_eq!(
        parked[0].last_error.as_deref(),
        Some("python: batch: does not handle Update changes of public.orders")
    );
}

/// A batch function framing its changes as the real step does: positionally, with the first
/// change's schema (a change of another width fails alone, as the frame's width check fails it),
/// and returning each row as framed.
fn framed_identity(changes: &[Change]) -> walle_testkit::BatchResult {
    let schema = changes[0].schema.clone().expect("a resolved change");
    let width = schema.columns.len();
    Ok(changes
        .iter()
        .map(|c| {
            let n = c.after.as_ref().map_or(0, |row| row.0.len());
            if n != width {
                return Err(error(&format!(
                    "frame: the after image has {n} values for {width} columns"
                )));
            }
            Ok(vec![python_out(Change {
                schema: Some(Arc::clone(&schema)),
                ..c.clone()
            })])
        })
        .collect())
}

/// `c` with column `from` renamed `to` in its schema (same version, same width).
fn renamed(mut c: Change, from: &str, to: &str) -> Change {
    let mut schema = (**c.schema.as_ref().expect("a resolved change")).clone();
    let column = schema
        .columns
        .iter_mut()
        .find(|col| col.name == from)
        .expect("the column");
    column.name = to.into();
    c.schema = Some(Arc::new(schema));
    c
}

/// The change as a sink payload (ChangeV1 JSON): every value under its column's name.
fn payload(c: &Change) -> Vec<u8> {
    serde_json::to_vec(&walle_core::payload::ChangeV1::new(c)).unwrap()
}

/// C1: a per-change function emits three shapes of one table under one schema version (a
/// renamed column, the table's own, an added column); the batch function after it gets one call
/// per shape, so every value is delivered under its own column, byte for byte, and no change
/// fails on the frame's width.
#[tokio::test]
async fn batch_groups_keep_shapes_apart() {
    let shaped = |c: &Change| match id_of(c) % 3 {
        0 => renamed(c.clone(), "name", "label"),
        1 => c.clone(),
        _ => with_column(c.clone(), "extra", "x"),
    };
    let f = Fixture::new(1, vec![(0, orders(9))]).await;
    let python = Arc::new(
        FakePython::new()
            .function("shape", Duration::from_secs(5), move |c| {
                Ok(vec![python_out(shaped(c))])
            })
            .batch_function("frame", Duration::from_secs(5), framed_identity),
    );
    let sink = Arc::new(RecordingSink::new());
    let mut cfg = config(Some(Arc::clone(&python)), vec![0]);
    cfg.max_batch = 9;
    let running = f.spawn(&sink, cfg, &MetricsCapture::new());
    f.wait_committed(0, 9).await;
    running.stop().await;
    assert!(f.parked().await.is_empty(), "{:?}", f.parked().await);
    let got = delivered(&sink);
    assert_eq!(ids(&got), (0..9).collect::<Vec<_>>());
    for c in &got {
        let id = id_of(c);
        let name = Value::Text(format!("n{id}"));
        match id % 3 {
            0 => {
                assert_eq!(column(c, "label"), Some(name), "{c:?}");
                assert_eq!(column(c, "name"), None, "{c:?}");
            }
            1 => assert_eq!(column(c, "name"), Some(name), "{c:?}"),
            _ => {
                assert_eq!(column(c, "name"), Some(name), "{c:?}");
                assert_eq!(column(c, "extra"), Some(Value::Text("x".into())), "{c:?}");
            }
        }
    }
    // Byte-exact: what the per-change function returned is what the sink got.
    let python_calls = python.calls();
    for (c, (_, input)) in got.iter().zip(&python_calls) {
        let mut expected = shaped(input);
        expected.route = c.route.clone();
        assert_eq!(payload(c), payload(&expected));
    }
    assert_eq!(python.batch_calls().len(), 3, "one call per shape");
}

/// C1: an `undeclared: pass` function adds a column to inserts only; updates pass it untouched,
/// with the table's own schema, under the same version. The batch function after it frames
/// each shape on its own: nothing fails or is parked, and every value keeps its column.
#[tokio::test]
async fn undeclared_pass_shapes_reach_the_batch_intact() {
    let changes: Vec<Change> = (0..4)
        .map(|i| match i % 2 {
            0 => order(i, i as i64),
            _ => Change {
                op: Op::Update,
                ..order(i, i as i64)
            },
        })
        .collect();
    let f = Fixture::new(1, vec![(0, changes)]).await;
    let python = Arc::new(
        FakePython::new()
            .function("add", Duration::from_secs(5), |c| {
                Ok(vec![python_out(with_column(c.clone(), "extra", "x"))])
            })
            .ops(&[Op::Insert], Some(Undeclared::Pass))
            .batch_function("frame", Duration::from_secs(5), framed_identity),
    );
    let sink = Arc::new(RecordingSink::new());
    let running = f.spawn(
        &sink,
        config(Some(Arc::clone(&python)), vec![0]),
        &MetricsCapture::new(),
    );
    f.wait_committed(0, 4).await;
    running.stop().await;
    assert!(f.parked().await.is_empty(), "{:?}", f.parked().await);
    let got = delivered(&sink);
    assert_eq!(ids(&got), vec![0, 1, 2, 3]);
    for c in &got {
        let id = id_of(c);
        assert_eq!(column(c, "name"), Some(Value::Text(format!("n{id}"))));
        let extra = (c.op == Op::Insert).then(|| Value::Text("x".into()));
        assert_eq!(column(c, "extra"), extra, "{c:?}");
    }
}

/// R34 under `exactly_once`: the run's `good` rows are each delivered exactly once, the `poison`
/// ones are parked dead, and at no write did the committed offset pass a change that was neither
/// written by then nor parked dead (no write commits past an unresolved change). Returns the
/// number of writes.
async fn assert_eos_progress(
    f: &Fixture,
    sink: &MemoryTxnSink,
    points: &Mutex<Vec<CommitPoint>>,
    n: u64,
    poison: &[i64],
) -> usize {
    let good: Vec<i64> = (0..n as i64).filter(|i| !poison.contains(i)).collect();
    let mut visible = ids(&sink.visible(0));
    visible.sort_unstable();
    assert_eq!(visible, good, "each good row exactly once");
    let parked = f.parked().await;
    let mut dead: Vec<i64> = parked
        .iter()
        .map(|p| {
            assert_eq!(p.status, ParkedStatus::Dead, "{p:?}");
            p.log_offset.0 as i64
        })
        .collect();
    dead.sort_unstable();
    assert_eq!(dead, poison);
    let points = points.lock().unwrap().clone();
    let mut written = std::collections::HashSet::new();
    let mut last = 0;
    for point in &points {
        assert!(point.next >= last, "the committed offset never moves back");
        last = point.next;
        written.extend(point.offsets.iter().copied());
        // Every offset the commit passes is written (by now) or already parked dead: a poison
        // row is never passed before it is parked.
        for offset in 0..point.next {
            assert!(
                written.contains(&offset) || point.dead.contains(&offset),
                "committed {} past offset {offset}, neither written by then nor parked dead",
                point.next
            );
        }
    }
    points.len()
}

/// One write under `exactly_once`, as it started: the offset it commits, the offsets it writes,
/// and the offsets parked dead at that moment.
#[derive(Clone)]
struct CommitPoint {
    next: u64,
    offsets: Vec<u64>,
    dead: std::collections::HashSet<u64>,
}

/// Wraps a `MemoryTxnSink`, recording a [`CommitPoint`] for every write.
struct DeadProbe {
    inner: Arc<MemoryTxnSink>,
    parking: Arc<MemoryParking>,
    points: Arc<Mutex<Vec<CommitPoint>>>,
}

#[async_trait::async_trait]
impl TransactionalSink for DeadProbe {
    fn kind(&self) -> &'static str {
        self.inner.kind()
    }

    async fn open(
        &self,
        partition: u32,
    ) -> Result<(Box<dyn SinkSession>, Option<SinkCommit>), SinkError> {
        let (inner, committed) = self.inner.open(partition).await?;
        let session = DeadProbeSession {
            inner,
            parking: Arc::clone(&self.parking),
            points: Arc::clone(&self.points),
        };
        Ok((Box::new(session), committed))
    }
}

struct DeadProbeSession {
    inner: Box<dyn SinkSession>,
    parking: Arc<MemoryParking>,
    points: Arc<Mutex<Vec<CommitPoint>>>,
}

#[async_trait::async_trait]
impl SinkSession for DeadProbeSession {
    async fn write(&mut self, batch: &[Change], commit: SinkCommit) -> TxnOutcome {
        let dead = self
            .parking
            .list(
                PIPELINE,
                ParkedFilter {
                    status: Some(ParkedStatus::Dead),
                    partition: None,
                    after: None,
                    limit: 10_000,
                },
            )
            .await
            .unwrap()
            .into_iter()
            .map(|p| p.log_offset.0)
            .collect();
        self.points.lock().unwrap().push(CommitPoint {
            next: commit.next.0,
            offsets: batch.iter().map(lsn_of).collect(),
            dead,
        });
        self.inner.write(batch, commit).await
    }
}

/// R34 (a, b) under `exactly_once`: poison rows spread over a 500-row batch cost more bisection
/// calls than one budget, so each write resolves a prefix (depth first, left half first) and
/// cuts at the first change left; the next write resumes there. Every poison row ends parked
/// dead in a bounded number of writes, and every good row is written exactly once.
#[tokio::test]
async fn eos_poison_rows_progress_through_cuts() {
    const POISON: [i64; 5] = [3, 130, 250, 377, 499];
    let f = Fixture::new(1, vec![(0, orders(500))]).await;
    let python = Arc::new(FakePython::new().batch_function(
        "batch",
        Duration::from_secs(5),
        |changes| match changes.iter().any(|c| POISON.contains(&id_of(c))) {
            true => Err(error("batch: ValueError: poison")),
            false => batch_identity(changes),
        },
    ));
    let sink = Arc::new(MemoryTxnSink::new());
    let mut cfg = config(Some(Arc::clone(&python)), vec![0]);
    cfg.max_batch = 500;
    let (running, points) = f.spawn_eos_probed(&sink, cfg, &MetricsCapture::new());
    wait_until("written", async || {
        sink.committed(0).map(|c| c.next) == Some(Offset(500))
    })
    .await;
    running.stop().await;
    let writes = assert_eos_progress(&f, &sink, &points, 500, &POISON).await;
    assert!(writes <= 10, "{writes} writes");
    let calls = python.batch_calls().len();
    assert!(calls <= 5 * (2 * 9 + 1) + 10, "{calls} calls");
}

/// R34 (a, b) under `exactly_once`: a batch call that raises for any two changes never isolates
/// more than a prefix within its budget; each write takes that prefix, and the batch completes
/// in a bounded number of writes, each row exactly once, nothing parked.
#[tokio::test]
async fn eos_bisect_budget_exhaustion_progresses() {
    let f = Fixture::new(1, vec![(0, orders(200))]).await;
    let python = Arc::new(FakePython::new().batch_function(
        "batch",
        Duration::from_secs(5),
        |changes| match changes.len() {
            1 => batch_identity(changes),
            _ => Err(error("batch: RuntimeError: always")),
        },
    ));
    let sink = Arc::new(MemoryTxnSink::new());
    let mut cfg = config(Some(Arc::clone(&python)), vec![0]);
    cfg.max_batch = 200;
    let (running, points) = f.spawn_eos_probed(&sink, cfg, &MetricsCapture::new());
    wait_until("written", async || {
        sink.committed(0).map(|c| c.next) == Some(Offset(200))
    })
    .await;
    running.stop().await;
    let writes = assert_eos_progress(&f, &sink, &points, 200, &[]).await;
    assert!(writes <= 20, "{writes} writes");
    // The first call of each write resolves the write's first change: depth first, left first.
    let calls = python.batch_calls();
    assert_eq!(calls[0].1.len(), 200);
    assert_eq!(
        ids(&calls[1].1),
        (0..100).collect::<Vec<_>>(),
        "left half first"
    );
}

/// A batch function too slow for more than `fast` changes: past it, each call sleeps past
/// [`TIMEOUT`] (and returns, so the stuck call clears); otherwise the identity, tagged `fresh`.
fn slow_above(fast: usize) -> Arc<FakePython> {
    Arc::new(
        FakePython::new().batch_function("slow", TIMEOUT, move |changes| {
            if changes.len() > fast {
                std::thread::sleep(TIMEOUT * 2);
            }
            batch_identity(changes)
        }),
    )
}

/// R34 (c) under `exactly_once`: a batch that times out at full size, but not at small sizes,
/// completes: each whole-batch timeout halves the Python batch, nothing is written past an
/// unresolved change, and every row is written exactly once.
#[tokio::test]
async fn eos_whole_batch_timeout_shrinks_and_completes() {
    let f = Fixture::new(1, vec![(0, orders(16))]).await;
    let python = slow_above(4);
    let sink = Arc::new(MemoryTxnSink::new());
    let capture = MetricsCapture::new();
    let mut cfg = config(Some(Arc::clone(&python)), vec![0]);
    cfg.max_batch = 16;
    let (running, points) = f.spawn_eos_probed(&sink, cfg, &capture);
    wait_until("written", async || {
        sink.committed(0).map(|c| c.next) == Some(Offset(16))
    })
    .await;
    running.stop().await;
    assert_eos_progress(&f, &sink, &points, 16, &[]).await;
    assert_eq!(tags(&sink.visible(0)), fresh(&(0..16).collect::<Vec<_>>()));
    let sizes: Vec<usize> = python.batch_calls().iter().map(|(_, c)| c.len()).collect();
    assert_eq!(
        &sizes[..3],
        &[16, 8, 4],
        "halved after each timeout: {sizes:?}"
    );
    let snapshot = capture.collect().await;
    assert!(
        snapshot
            .counter("walle.python.timeouts", &[P, ("function", "slow")])
            .is_some_and(|n| n >= 2.0)
    );
}

/// R34 (c) under `at_least_once`: a whole-batch timeout charges no row. With one attempt
/// allowed, a charged row would be parked dead; instead the batch halves until its calls are
/// fast enough, and every row is delivered, none parked.
#[tokio::test]
async fn batch_timeout_charges_no_innocent_row() {
    let f = Fixture::new(1, vec![(0, orders(4))]).await;
    let python = slow_above(1);
    let sink = Arc::new(RecordingSink::new());
    let mut cfg = config(Some(Arc::clone(&python)), vec![0]);
    cfg.max_batch = 4;
    cfg.failure.retry.max_attempts = Some(1);
    let running = f.spawn(&sink, cfg, &MetricsCapture::new());
    f.wait_committed(0, 4).await;
    running.stop().await;
    assert!(f.parked().await.is_empty(), "{:?}", f.parked().await);
    let mut got = tags(&delivered(&sink));
    got.sort_by_key(|(id, _)| *id);
    assert_eq!(got, fresh(&[0, 1, 2, 3]));
}

/// M2: a Python function's time and outputs are recorded for the changes a write takes, once:
/// under `exactly_once` the R10 cut leaves the rest to the next write, which records them.
#[tokio::test]
async fn python_outputs_counted_once_past_the_cut() {
    let f = Fixture::new(1, vec![(0, orders(6))]).await;
    let python = Arc::new(
        FakePython::new().function("fan", Duration::from_secs(5), |c| {
            Ok(vec![python_out(c.clone()), python_out(c.clone())])
        }),
    );
    let sink = Arc::new(MemoryTxnSink::new());
    let capture = MetricsCapture::new();
    let mut cfg = config(Some(Arc::clone(&python)), vec![0]);
    // Two outputs per change, at most 4 per transaction: each write takes two changes.
    cfg.max_batch = 4;
    let running = f.spawn_eos(&sink, cfg, &capture);
    wait_until("written", async || {
        sink.committed(0).map(|c| c.next) == Some(Offset(6))
    })
    .await;
    running.stop().await;
    assert_eq!(sink.visible(0).len(), 12);
    let snapshot = capture.collect().await;
    assert_eq!(
        snapshot.counter("walle.transform.outputs", &[P, ("function", "py:fan")]),
        Some(12.0)
    );
}

/// M2 on the retry path: under `exactly_once` parked redelivery has its own R10 cut. Due
/// entries past it stay parked for the next tick, which counts their Python cost; each
/// redelivered entry's outputs are counted once.
#[tokio::test]
async fn python_outputs_counted_once_on_the_retry_path() {
    let (f, sink) = parked_for_eos(orders(3)).await;
    let python = Arc::new(
        FakePython::new().function("fan", Duration::from_secs(5), |c| {
            Ok(vec![python_out(c.clone()), python_out(c.clone())])
        }),
    );
    let capture = MetricsCapture::new();
    let mut cfg = config(Some(Arc::clone(&python)), vec![0]);
    // Two outputs per entry, at most 4 per transaction: two redeliveries, [0, 1] then [2].
    cfg.max_batch = 4;
    let running = f.spawn_eos(&sink, cfg, &capture);
    wait_until("redelivered", async || f.parked().await.is_empty()).await;
    running.stop().await;
    assert_eq!(sink.visible(0).len(), 6);
    let snapshot = capture.collect().await;
    assert_eq!(
        snapshot.counter("walle.transform.outputs", &[P, ("function", "py:fan")]),
        Some(6.0)
    );
}

/// `changes` (lsn == offset, from 0) in the log, committed past, and parked Retrying and due, as
/// a failed earlier write under `exactly_once` leaves them; the sink has committed past them.
async fn parked_for_eos(changes: Vec<Change>) -> (Fixture, Arc<MemoryTxnSink>) {
    let n = changes.len() as u64;
    let f = Fixture::new(1, vec![(0, changes.clone())]).await;
    let lease = ConsumerLease {
        member: "w".into(),
        epoch: 1,
    };
    f.log
        .commit(&ConsumerGroup("g".into()), &lease, 0, Offset(n))
        .await
        .unwrap();
    for c in changes {
        let entry = walle_core::parking::NewParked {
            partition: 0,
            log_offset: Offset(lsn_of(&c)),
            group_key: c.group_key(),
            change: c,
            status: ParkedStatus::Retrying,
            attempts: 1,
            next_attempt_at: None,
            last_error: Some("failed before the test".into()),
            error_info: Default::default(),
        };
        f.parking
            .park(PIPELINE, vec![entry], 0, None)
            .await
            .unwrap();
    }
    let sink = Arc::new(MemoryTxnSink::new());
    sink.set_committed(
        0,
        Some(SinkCommit {
            next: Offset(n),
            seq: 0,
            epoch: 1,
            log: None,
        }),
    );
    (f, sink)
}

/// R34 on the `exactly_once` retry path: a Python retry (here an abandoned call with nothing
/// before it) counts in `walle.retries` as retryable, as a failed lookup does; once the call
/// returns, the entries are redelivered and the retry ends ok.
#[tokio::test]
async fn eos_retry_path_python_retry_counts_in_retries() {
    let (f, sink) = parked_for_eos(vec![order(0, 10), order(1, 11)]).await;
    let stuck = Stuck::new();
    let python = stuck.python(false);
    let capture = MetricsCapture::new();
    let running = f.spawn_eos(&sink, config(Some(Arc::clone(&python)), vec![0]), &capture);
    wait_until("the call is abandoned", async || {
        running.status.stuck_calls() == 1
    })
    .await;
    stuck.release();
    wait_until("redelivered", async || f.parked().await.is_empty()).await;
    running.stop().await;
    assert_eq!(tags(&sink.visible(0)), fresh(&[10, 11]));
    let snapshot = capture.collect().await;
    let retries = |outcome| snapshot.counter("walle.retries", &[P, ("outcome", outcome)]);
    assert_eq!(retries("retryable"), Some(1.0));
    assert!(retries("ok").is_some_and(|n| n >= 1.0));
}

/// W4: a per-change call killed under the function (its worker process crashed) retries that
/// input only: it is parked Retrying, never dead, and the other changes of the batch deliver.
#[tokio::test]
async fn killed_change_retries_only_that_input() {
    let f = Fixture::new(1, vec![(0, vec![order(0, 10), order(1, 11), order(2, 12)])]).await;
    let python =
        Arc::new(
            FakePython::new().function("tag", Duration::from_secs(5), |c| match id_of(c) {
                11 => Err(PythonError::killed(Kill::Crash, "tag: the worker crashed")),
                _ => Ok(vec![python_out(with_column(c.clone(), "py_tag", "fresh"))]),
            }),
        );
    let sink = Arc::new(RecordingSink::new());
    let mut cfg = config(Some(Arc::clone(&python)), vec![0]);
    cfg.failure.retry.initial = Duration::from_secs(3600);
    cfg.failure.retry.max = Duration::from_secs(3600);
    let running = f.spawn(&sink, cfg, &MetricsCapture::new());
    f.wait_committed(0, 3).await;
    wait_until("parked", async || !f.parked().await.is_empty()).await;
    running.stop().await;
    let mut got = ids(&delivered(&sink));
    got.sort_unstable();
    assert_eq!(got, vec![10, 12], "the other inputs deliver");
    let parked = f.parked().await;
    assert_eq!(parked.len(), 1);
    assert_eq!(parked[0].log_offset, Offset(1));
    assert_eq!(parked[0].status, ParkedStatus::Retrying);
    assert_eq!(
        parked[0].last_error.as_deref(),
        Some("tag: the worker crashed")
    );
}

/// A per-change call the step killed past its timeout (plan 16e) retries that input only, and
/// counts in `walle.python.timeouts` as an abandoned call does.
#[tokio::test]
async fn killed_change_timeout_counts() {
    let f = Fixture::new(1, vec![(0, vec![order(0, 10), order(1, 11)])]).await;
    let python = Arc::new(
        FakePython::new()
            .function("slow", TIMEOUT, |c| match id_of(c) {
                11 => Err(PythonError::killed(Kill::Timeout, "slow: killed past 50ms")),
                _ => Ok(vec![python_out(with_column(c.clone(), "py_tag", "fresh"))]),
            })
            .kills_on_timeout(true),
    );
    let sink = Arc::new(RecordingSink::new());
    let mut cfg = config(Some(Arc::clone(&python)), vec![0]);
    cfg.failure.retry.initial = Duration::from_secs(3600);
    cfg.failure.retry.max = Duration::from_secs(3600);
    let capture = MetricsCapture::new();
    let running = f.spawn(&sink, cfg, &capture);
    f.wait_committed(0, 2).await;
    wait_until("parked", async || !f.parked().await.is_empty()).await;
    assert_eq!(running.status.stuck_calls(), 0);
    running.stop().await;
    assert_eq!(tags(&delivered(&sink)), fresh(&[10]));
    let parked = f.parked().await;
    assert_eq!(parked.len(), 1);
    assert_eq!(parked[0].status, ParkedStatus::Retrying);
    let snapshot = capture.collect().await;
    assert_eq!(
        snapshot.counter("walle.python.timeouts", &[P, ("function", "slow")]),
        Some(1.0)
    );
}

/// W4 with R27: a batch call killed by a crash is bisected like a raise. Change #3 kills the
/// worker whenever it is in the call; alone, it is a retryable failure (parked Retrying, never
/// dead), and the other changes deliver.
#[tokio::test]
async fn killed_batch_crash_is_bisected() {
    let f = Fixture::new(1, vec![(0, orders(8))]).await;
    let python = Arc::new(FakePython::new().batch_function(
        "batch",
        Duration::from_secs(5),
        |changes| match changes.iter().any(|c| id_of(c) == 3) {
            true => Err(PythonError::killed(
                Kill::Crash,
                "batch: the worker crashed",
            )),
            false => batch_identity(changes),
        },
    ));
    let sink = Arc::new(RecordingSink::new());
    let mut cfg = config(Some(Arc::clone(&python)), vec![0]);
    cfg.max_batch = 8;
    cfg.failure.retry.initial = Duration::from_secs(3600);
    cfg.failure.retry.max = Duration::from_secs(3600);
    let running = f.spawn(&sink, cfg, &MetricsCapture::new());
    f.wait_committed(0, 8).await;
    wait_until("parked", async || !f.parked().await.is_empty()).await;
    running.stop().await;
    assert_eq!(python.batch_calls()[0].1.len(), 8, "one call first");
    let mut got = ids(&delivered(&sink));
    got.sort_unstable();
    assert_eq!(got, vec![0, 1, 2, 4, 5, 6, 7]);
    let parked = f.parked().await;
    assert_eq!(parked.len(), 1);
    assert_eq!(parked[0].log_offset, Offset(3));
    assert_eq!(parked[0].status, ParkedStatus::Retrying, "never dead");
    assert_eq!(
        parked[0].last_error.as_deref(),
        Some("batch: the worker crashed")
    );
    assert!(f.tombstones().await.is_empty());
}

/// W4 with R34: a batch call of more than one change killed past its timeout charges no change:
/// the Python batch halves, as for an abandoned call, but nothing is stuck. The timeout is still
/// counted.
#[tokio::test]
async fn killed_batch_timeout_halves() {
    let f = Fixture::new(1, vec![(0, orders(4))]).await;
    let python = Arc::new(
        FakePython::new()
            .batch_function("slow", TIMEOUT, |changes| match changes.len() {
                1 => batch_identity(changes),
                _ => Err(PythonError::killed(Kill::Timeout, "slow: killed past 50ms")),
            })
            .kills_on_timeout(true),
    );
    let sink = Arc::new(RecordingSink::new());
    let mut cfg = config(Some(Arc::clone(&python)), vec![0]);
    cfg.max_batch = 4;
    cfg.failure.retry.max_attempts = Some(1);
    let capture = MetricsCapture::new();
    let running = f.spawn(&sink, cfg, &capture);
    f.wait_committed(0, 4).await;
    assert_eq!(running.status.stuck_calls(), 0);
    running.stop().await;
    assert!(f.parked().await.is_empty(), "{:?}", f.parked().await);
    let mut got = tags(&delivered(&sink));
    got.sort_by_key(|(id, _)| *id);
    assert_eq!(got, fresh(&[0, 1, 2, 3]));
    let sizes: Vec<usize> = python.batch_calls().iter().map(|(_, c)| c.len()).collect();
    assert_eq!(&sizes[..3], &[4, 2, 1], "halved after each kill: {sizes:?}");
    let snapshot = capture.collect().await;
    assert_eq!(snapshot.gauge("walle.python.stuck_calls", &[P]), None);
    assert!(
        snapshot
            .counter("walle.python.timeouts", &[P, ("function", "slow")])
            .is_some_and(|n| n >= 2.0)
    );
}

/// R10 under `exactly_once`: a change that hangs whenever it is in a call is narrowed down by
/// halving, then retried alone with the batch kept at one change, so its kills are the step's
/// counted ones and it is poisoned on the third (the pool's poison, played by the function),
/// without the batch growing back to `max_batch` between those kills.
#[tokio::test]
async fn killed_hang_is_poisoned_alone() {
    let f = Fixture::new(1, vec![(0, orders(8))]).await;
    let sink = Arc::new(MemoryTxnSink::new());
    let alone = Arc::new(AtomicUsize::new(0));
    let kills = Arc::clone(&alone);
    let python = Arc::new(
        FakePython::new()
            .batch_function("batch", TIMEOUT, move |changes| {
                if !changes.iter().any(|c| id_of(c) == 3) {
                    return batch_identity(changes);
                }
                // As a pool does: a call of row 3 alone is a counted kill, poisoned on the third.
                if changes.len() == 1 && kills.fetch_add(1, Ordering::SeqCst) == 2 {
                    return Err(PythonError::failed(
                        "function batch killed its worker 3 times (last: timeout)",
                    ));
                }
                Err(PythonError::killed(
                    Kill::Timeout,
                    "batch: killed past 50ms",
                ))
            })
            .kills_on_timeout(true),
    );
    let mut cfg = config(Some(Arc::clone(&python)), vec![0]);
    cfg.max_batch = 8;
    let capture = MetricsCapture::new();
    let running = f.spawn_eos(&sink, cfg, &capture);
    wait_until("written", async || {
        sink.committed(0).map(|c| c.next) == Some(Offset(8))
    })
    .await;
    running.stop().await;
    let sizes: Vec<(usize, bool)> = python
        .batch_calls()
        .iter()
        .map(|(_, c)| (c.len(), c.iter().any(|c| id_of(c) == 3)))
        .collect();
    let first = sizes
        .iter()
        .position(|&call| call == (1, true))
        .expect("row 3 is called alone");
    assert_eq!(
        sizes[first..first + 3],
        [(1, true); 3],
        "alone three times in a row, the batch not grown back: {sizes:?}"
    );
    assert!(
        !sizes[first + 3..].iter().any(|&(_, three)| three),
        "never called again once poisoned: {sizes:?}"
    );
    assert_eq!(alone.load(Ordering::SeqCst), 3);
    let mut got = ids(&sink.visible(0));
    got.sort_unstable();
    assert_eq!(got, vec![0, 1, 2, 4, 5, 6, 7]);
    let parked = f.parked().await;
    assert_eq!(parked.len(), 1, "{parked:?}");
    assert_eq!(parked[0].log_offset, Offset(3));
    assert_eq!(parked[0].status, ParkedStatus::Dead);
    assert!(
        parked[0]
            .last_error
            .as_deref()
            .is_some_and(|e| e.contains("killed its worker 3 times (last: timeout)")),
        "{parked:?}"
    );
    let snapshot = capture.collect().await;
    assert!(
        snapshot
            .counter("walle.python.timeouts", &[P, ("function", "batch")])
            .is_some_and(|n| n >= 2.0)
    );
}

/// A step that kills its own calls on timeout: the worker waits for each call however long it
/// takes, abandons nothing and counts nothing as stuck.
#[tokio::test]
async fn kills_on_timeout_disables_stuck() {
    let f = Fixture::new(1, vec![(0, vec![order(0, 10)])]).await;
    let python = Arc::new(
        FakePython::new()
            .function("slow", TIMEOUT, |c| {
                std::thread::sleep(TIMEOUT * 3);
                Ok(vec![python_out(with_column(c.clone(), "py_tag", "fresh"))])
            })
            .kills_on_timeout(true),
    );
    let sink = Arc::new(RecordingSink::new());
    let capture = MetricsCapture::new();
    let running = f.spawn(&sink, config(Some(Arc::clone(&python)), vec![0]), &capture);
    f.wait_committed(0, 1).await;
    assert_eq!(running.status.stuck_calls(), 0);
    running.stop().await;
    assert!(f.parked().await.is_empty(), "nothing abandoned");
    assert_eq!(tags(&delivered(&sink)), fresh(&[10]));
    assert_eq!(python.calls().len(), 1, "called once");
    let snapshot = capture.collect().await;
    assert_eq!(snapshot.gauge("walle.python.stuck_calls", &[P]), None);
    assert_eq!(
        snapshot.counter("walle.python.timeouts", &[P, ("function", "slow")]),
        None
    );
}

/// R7: the worker tells its step it holds no partition as soon as it starts stopping, so a call
/// waiting for a worker process (a pool with none live) is released and the stop completes.
#[tokio::test]
async fn shutdown_releases_a_call_waiting_for_the_step() {
    let f = Fixture::new(1, vec![(0, vec![order(0, 10)])]).await;
    let released = Arc::new((Mutex::new(false), Condvar::new()));
    let (on_hold, waits) = (Arc::clone(&released), Arc::clone(&released));
    let python = Arc::new(
        FakePython::new()
            .function("pooled", TIMEOUT, move |_| {
                // Waits for a worker process that never comes, until `hold(0)` releases it.
                let (lock, cvar) = &*waits;
                let guard = cvar
                    .wait_timeout_while(lock.lock().unwrap(), Duration::from_secs(30), |r| !*r)
                    .unwrap()
                    .0;
                assert!(*guard, "released by hold(0), not by the safety timeout");
                Err(PythonError::killed(Kill::Crash, "python pool stopped"))
            })
            .kills_on_timeout(true)
            .on_hold(move |partitions| {
                if partitions == 0 {
                    *on_hold.0.lock().unwrap() = true;
                    on_hold.1.notify_all();
                }
            }),
    );
    let sink = Arc::new(RecordingSink::new());
    let running = f.spawn(
        &sink,
        config(Some(Arc::clone(&python)), vec![0]),
        &MetricsCapture::new(),
    );
    wait_until("the call waits", async || !python.calls().is_empty()).await;
    tokio::time::timeout(Duration::from_secs(5), running.stop())
        .await
        .expect("the stop completes while the call waits");
    assert!(delivered(&sink).is_empty());
    assert_eq!(python.holds().last(), Some(&0));
}

/// The worker tells its step how many partitions it runs: all of them at start, none on stop.
#[tokio::test]
async fn hold_follows_partitions() {
    let f = Fixture::new(3, vec![]).await;
    let python = Arc::new(
        FakePython::new().function("tag", Duration::from_secs(5), |c| {
            Ok(vec![python_out(c.clone())])
        }),
    );
    let sink = Arc::new(RecordingSink::new());
    let running = f.spawn(
        &sink,
        config(Some(Arc::clone(&python)), vec![0, 1, 2]),
        &MetricsCapture::new(),
    );
    wait_until("held", async || !python.holds().is_empty()).await;
    assert_eq!(python.holds()[0], 3);
    running.stop().await;
    assert_eq!(python.holds().last(), Some(&0));
}
