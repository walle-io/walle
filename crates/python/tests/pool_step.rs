//! A pipeline's process pool as walle-core's `PythonStep` (plan 16e Task 6): it gives the same
//! outputs as the in-process step, poisons a change on its third counted kill, counts a memory
//! kill only in a fresh child, does not charge the wait for a free child to the timeout, follows
//! `hold`, reports degraded while no child is live, and stops a dry run's idle child. `just
//! ci-python` runs them.
#![cfg(all(feature = "check", feature = "runtime"))]

mod support;

use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::{Arc, Barrier, Mutex, OnceLock};
use std::time::{Duration, Instant};

use bytes::Bytes;
use walle_core::schema::{Column, TableSchema};
use walle_core::{
    Change, Kill, Op, Origin, Position, PythonError, PythonOutput, PythonStep, RouteField,
    RouteKind, Row, SourceId, Specials, Value,
};
use walle_python::check::Checker;
use walle_python::checks::Checks;
use walle_python::pool::step::{PoolOptions, PoolStep};
use walle_python::pool::supervisor::{ChildProc, ChildSpec};
use walle_python::pool::wire::{FromChild, ToChild, WireChange};
use walle_python::step::{FunctionSpec, Pipeline, PyStep, Runtime, SourceTable};
use walle_telemetry::testing::{MetricsCapture, Snapshot};
use walle_telemetry::{PoolMetrics, PythonMetrics};

// ---------------------------------------------------------------------------------------------
// Fixtures (as in `pool_supervisor.rs`)
// ---------------------------------------------------------------------------------------------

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
        source: serde_json::json!({}),
    }
}

/// `public.orders` v1: `id int8` (key), `note text`.
fn orders() -> Arc<TableSchema> {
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
            first_position: Position::from_bytes(Bytes::from_static(b"\x01")),
            last_position: Position::from_bytes(Bytes::from_static(b"\x01")),
        })
    }))
}

fn tables() -> Vec<SourceTable> {
    vec![SourceTable {
        namespace: "public".into(),
        table: "orders".into(),
        full_identity: false,
        schema: Some(orders()),
        unprojected: None,
    }]
}

fn functions_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/pool_functions")
}

/// `tests/pool_functions/<module>.py`'s `f`.
fn function(module: &str, timeout: Duration) -> FunctionSpec {
    function_at(&functions_dir().join(format!("{module}.py")), timeout)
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

fn pipeline<'a>(id: &'a str, functions: &'a [FunctionSpec]) -> Pipeline<'a> {
    Pipeline {
        id,
        index: 0,
        source: "pg",
        functions,
    }
}

fn checks(id: &str, functions: &[FunctionSpec]) -> Checks {
    Checks::load(&checker(), pipeline(id, functions), &tables()).expect("checks load")
}

fn child_spec(id: &str, checks: &Checks) -> ChildSpec {
    ChildSpec {
        program: PathBuf::from(env!("CARGO_BIN_EXE_walle-python-worker")),
        args: Vec::new(),
        venv: support::venv(),
        load: checks.load_spec(),
        pipeline: id.into(),
    }
}

fn options(size: usize) -> PoolOptions {
    PoolOptions {
        size,
        max_memory: None,
        lazy_idle: None,
        metrics: None,
    }
}

/// A pool of `functions` for pipeline `id`, holding no child yet.
fn pool(id: &str, functions: &[FunctionSpec], options: PoolOptions) -> PoolStep {
    let checks = checks(id, functions);
    let spec = child_spec(id, &checks);
    PoolStep::new(checks, spec, options)
}

/// A change of `public.orders` with key `id`, at log position `id`: an insert or a read with
/// `(id, note)`, an update with it as `after`, a delete with no row (the default replica
/// identity).
fn order(id: i64, op: Op, note: Option<&str>) -> Change {
    let schema = orders();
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
        schema_version: schema.version,
        position: Position::from_bytes(Bytes::copy_from_slice(&id.to_be_bytes())),
        txn: None,
        origin: Origin::Stream,
        message: None,
        schema: Some(schema),
        trace: None,
        route: None,
        output_index: 0,
        enriched: None,
    }
}

fn insert(id: i64) -> Change {
    order(id, Op::Insert, Some("x"))
}

/// Whether process `pid` exists (`ps -p`).
fn exists(pid: u32) -> bool {
    Command::new("ps")
        .args(["-p", &pid.to_string()])
        .output()
        .expect("ps")
        .status
        .success()
}

/// Waits up to `limit` for `done`; panics naming `what` past it.
fn wait_until(what: &str, limit: Duration, mut done: impl FnMut() -> bool) {
    let start = Instant::now();
    while !done() {
        assert!(start.elapsed() < limit, "timed out waiting for {what}");
        std::thread::sleep(Duration::from_millis(20));
    }
}

fn collect(capture: &MetricsCapture) -> Snapshot {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(capture.collect())
}

/// The resident memory of a `hello` child that answered one call: a fresh child's baseline.
fn baseline_rss() -> u64 {
    let functions = [function("hello", Duration::from_secs(5))];
    let checks = checks("p-baseline", &functions);
    let mut child = ChildProc::spawn(&child_spec("p-baseline", &checks)).expect("child loads");
    child.send(&ToChild::Schema(orders())).unwrap();
    let answer = child.request(
        &ToChild::Call {
            function: 0,
            change: WireChange::of(&insert(1)),
        },
        Some(Duration::from_secs(10)),
    );
    assert!(
        matches!(answer, Ok(FromChild::Outputs(Ok(_)))),
        "{answer:?}"
    );
    let rss = child.rss().expect("rss");
    child.stop();
    rss
}

// ---------------------------------------------------------------------------------------------
// Logs: one global subscriber writing every thread's events to one buffer.
// ---------------------------------------------------------------------------------------------

static LOGS: Mutex<Vec<u8>> = Mutex::new(Vec::new());

struct Logs;

impl Write for Logs {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        LOGS.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

fn capture_logs() {
    static INSTALL: OnceLock<()> = OnceLock::new();
    INSTALL.get_or_init(|| {
        let subscriber = tracing_subscriber::fmt()
            .with_writer(|| Logs)
            .with_ansi(false)
            .with_max_level(tracing::Level::INFO)
            .finish();
        tracing::subscriber::set_global_default(subscriber).expect("the only global subscriber");
    });
}

/// The logged lines naming `pipeline`.
fn logged(pipeline: &str) -> Vec<String> {
    let field = format!("pipeline={pipeline}");
    String::from_utf8_lossy(&LOGS.lock().unwrap())
        .lines()
        .filter(|l| l.contains(&field))
        .map(str::to_owned)
        .collect()
}

// ---------------------------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------------------------

/// Whether each output's schema is its input's own `Arc` (not a derived schema).
fn same_arcs(input: &Change, outputs: &[PythonOutput]) -> Vec<bool> {
    outputs
        .iter()
        .map(|o| match (&o.change.schema, &input.schema) {
            (Some(a), Some(b)) => Arc::ptr_eq(a, b),
            _ => false,
        })
        .collect()
}

/// The distinct schema `Arc`s (by identity) among a batch call's outputs.
fn distinct_arcs(results: &[Result<Vec<PythonOutput>, PythonError>]) -> usize {
    let mut seen: Vec<*const TableSchema> = Vec::new();
    for outputs in results.iter().flatten() {
        for o in outputs {
            let p = Arc::as_ptr(o.change.schema.as_ref().expect("a schema"));
            if !seen.contains(&p) {
                seen.push(p);
            }
        }
    }
    seen.len()
}

#[test]
fn pool_equals_in_process() {
    let route_fields = [
        RouteField {
            name: "topic",
            kind: RouteKind::Text,
        },
        RouteField {
            name: "headers",
            kind: RouteKind::Map,
        },
    ];
    let ops = [Op::Insert, Op::Update, Op::Delete, Op::Read];
    let changes: Vec<Change> = (0..200)
        .map(|i| {
            let note = format!("note-{i}");
            let mut c = order(i, ops[i as usize % 4], (i % 3 != 0).then_some(&note));
            c.output_index = (i % 2) as u32;
            c
        })
        .collect();
    let capture = MetricsCapture::new();
    let runtime = Runtime::new(
        *support::python(),
        checker(),
        PythonMetrics::new(&capture.meter()),
    );

    // Per change, `orders.py`: a derived schema, a route and a key on some outputs.
    let functions = [function("orders", Duration::from_secs(10))];
    let in_process =
        PyStep::load(&runtime, pipeline("p-eq", &functions), &tables()).expect("PyStep loads");
    let expected: Vec<_> = changes
        .iter()
        .map(|c| in_process.call(0, c, &route_fields))
        .collect();
    assert!(
        expected
            .iter()
            .flatten()
            .any(|o| o.len() == 2 && o[0].route.is_some() && o[0].key.is_some()),
        "the fixture exercises routes, keys and fan-outs"
    );
    let per_change = pool("p-eq", &functions, options(2));
    per_change.hold(2);
    // Two partitions at once, each its share of the changes.
    let got: Vec<_> = std::thread::scope(|s| {
        let halves: Vec<_> = (0..2)
            .map(|half| {
                let (pool, changes, route_fields) = (&per_change, &changes, &route_fields);
                s.spawn(move || {
                    changes
                        .iter()
                        .enumerate()
                        .filter(|(i, _)| i % 2 == half)
                        .map(|(i, c)| (i, pool.call(0, c, route_fields)))
                        .collect::<Vec<_>>()
                })
            })
            .collect();
        let mut all: Vec<_> = halves.into_iter().flat_map(|h| h.join().unwrap()).collect();
        all.sort_by_key(|(i, _)| *i);
        all.into_iter().map(|(_, r)| r).collect()
    });
    assert_eq!(got.len(), expected.len());
    for (i, (got, expected)) in got.iter().zip(&expected).enumerate() {
        assert_eq!(got, expected, "change {i}");
        if let (Ok(got), Ok(expected)) = (got, expected) {
            assert_eq!(
                same_arcs(&changes[i], got),
                same_arcs(&changes[i], expected),
                "change {i}: an output's schema is its input's Arc exactly when in process"
            );
        }
    }

    // Batch, `batch_orders.py`: a derived schema, fan-outs and filtered rows.
    let functions = [function("batch_orders", Duration::from_secs(10))];
    let in_process =
        PyStep::load(&runtime, pipeline("p-eq-batch", &functions), &tables()).expect("loads");
    let batch = pool("p-eq-batch", &functions, options(2));
    batch.hold(2);
    for (n, chunk) in changes.chunks(20).enumerate() {
        let expected = in_process.call_batch(0, chunk, &[]).expect("in process");
        let got = batch.call_batch(0, chunk, &[]).expect("in the pool");
        assert_eq!(got, expected, "batch {n}");
        assert_eq!(
            distinct_arcs(&got),
            distinct_arcs(&expected),
            "batch {n}: outputs share schema Arcs as in process"
        );
        for (c, (got, expected)) in got.iter().zip(&expected).enumerate() {
            if let (Ok(got), Ok(expected)) = (got, expected) {
                assert_eq!(
                    same_arcs(&chunk[0], got),
                    same_arcs(&chunk[0], expected),
                    "batch {n} change {c}"
                );
            }
        }
    }
    assert!(
        changes
            .chunks(20)
            .flat_map(|chunk| in_process.call_batch(0, chunk, &[]).unwrap())
            .any(|r| r.is_ok_and(|o| o.len() == 2)),
        "the fixture exercises fan-outs"
    );
}

#[test]
fn third_kill_poisons() {
    let functions = [function("segv7", Duration::from_secs(30))];
    let pool = pool("p-poison", &functions, options(1));
    pool.hold(1);
    let seven = insert(7);
    for attempt in 1..=2 {
        let error = pool.call(0, &seven, &[]).expect_err("change 7 kills");
        assert_eq!(
            error.kill,
            Some(Kill::Crash),
            "attempt {attempt}: {error:?}"
        );
    }
    let error = pool.call(0, &seven, &[]).expect_err("change 7 kills");
    assert_eq!(
        error,
        PythonError::failed("function f killed its worker 3 times (last: crash)")
    );
    // Other changes deliver; the count of change 7 starts over.
    assert!(pool.call(0, &insert(8), &[]).is_ok());
    let error = pool.call(0, &seven, &[]).expect_err("change 7 kills");
    assert_eq!(error.kill, Some(Kill::Crash), "{error:?}");
}

#[test]
fn memory_kill_in_used_child_does_not_count() {
    let baseline = baseline_rss();
    let capture = MetricsCapture::new();
    let functions = [function("leak", Duration::from_secs(30))];
    let leaky = pool(
        "p-leak",
        &functions,
        PoolOptions {
            max_memory: Some(baseline + 50 * (4 << 20)),
            metrics: Some(PoolMetrics::new(&capture.meter())),
            ..options(1)
        },
    );
    leaky.hold(1);
    for id in 0..150 {
        let change = insert(id);
        let mut attempts = 0;
        while let Err(error) = leaky.call(0, &change, &[]) {
            assert!(
                error.kill.is_some(),
                "change {id} is never poisoned: {error:?}"
            );
            attempts += 1;
            assert!(attempts < 5, "change {id} keeps being killed: {error:?}");
        }
    }
    let snapshot = collect(&capture);
    let kills = snapshot.counter(
        "walle.python.pool.kills",
        &[("pipeline", "p-leak"), ("reason", "memory")],
    );
    assert!(kills.is_some_and(|n| n >= 1.0), "{kills:?}");
    assert!(
        snapshot
            .counter("walle.python.pool.restarts", &[("pipeline", "p-leak")])
            .is_some_and(|n| n >= 1.0)
    );

    // Exactly: a change killed for memory first in a used child, then in fresh ones, is
    // poisoned on its third fresh kill, its fourth kill in all.
    let hog = pool(
        "p-hog-used",
        &[function("hog", Duration::from_secs(30))],
        PoolOptions {
            max_memory: Some(200 << 20),
            ..options(1)
        },
    );
    hog.hold(1);
    hog.call(0, &insert(0), &[])
        .expect("change 0 takes no memory");
    let change = insert(1);
    for attempt in 1..=3 {
        let error = hog.call(0, &change, &[]).expect_err("killed for memory");
        assert_eq!(
            error.kill,
            Some(Kill::Memory),
            "attempt {attempt}: {error:?}"
        );
    }
    let error = hog.call(0, &change, &[]).expect_err("killed for memory");
    assert_eq!(
        error,
        PythonError::failed("function f killed its worker 3 times (last: memory)")
    );
}

#[test]
fn memory_kill_in_fresh_child_counts() {
    let max_memory = 200 << 20;
    let baseline = baseline_rss();
    assert!(
        baseline < max_memory,
        "a fresh child fits: {baseline} bytes"
    );
    let functions = [function("hog", Duration::from_secs(30))];
    let pool = pool(
        "p-hog",
        &functions,
        PoolOptions {
            max_memory: Some(max_memory),
            ..options(1)
        },
    );
    pool.hold(1);
    let change = insert(1);
    for attempt in 1..=2 {
        let error = pool.call(0, &change, &[]).expect_err("killed for memory");
        assert_eq!(
            error.kill,
            Some(Kill::Memory),
            "attempt {attempt}: {error:?}"
        );
    }
    let error = pool.call(0, &change, &[]).expect_err("killed for memory");
    assert_eq!(
        error,
        PythonError::failed("function f killed its worker 3 times (last: memory)")
    );
}

#[test]
fn queue_wait_not_charged() {
    let functions = [function("nap", Duration::from_millis(300))];
    let pool = pool("p-queue", &functions, options(1));
    pool.hold(1);
    pool.call(0, &insert(0), &[]).expect("warm-up");
    let barrier = Barrier::new(2);
    let results: Vec<_> = std::thread::scope(|s| {
        let calls: Vec<_> = (1..=2)
            .map(|id| {
                let (pool, barrier) = (&pool, &barrier);
                s.spawn(move || {
                    barrier.wait();
                    pool.call(0, &insert(id), &[])
                })
            })
            .collect();
        calls.into_iter().map(|c| c.join().unwrap()).collect()
    });
    for result in results {
        assert!(result.is_ok(), "{result:?}");
    }
}

#[test]
fn hold_zero_stops_children() {
    let functions = [function("hello", Duration::from_secs(5))];
    let pool = pool("p-hold", &functions, options(2));
    assert!(pool.live_pids().is_empty(), "no child before hold");
    pool.hold(2);
    wait_until("2 live children", Duration::from_secs(30), || {
        pool.live_pids().len() == 2
    });
    let pids = pool.live_pids();
    pool.hold(0);
    wait_until("no child", Duration::from_secs(6), || {
        pool.live_pids().is_empty() && pids.iter().all(|p| !exists(*p))
    });
}

#[test]
fn degraded_while_no_child() {
    capture_logs();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("flaky.py");
    let good = std::fs::read_to_string(functions_dir().join("hello.py")).unwrap();
    std::fs::write(&path, &good).unwrap();
    let functions = [function_at(&path, Duration::from_secs(5))];
    let checks = checks("p-degraded", &functions);
    let spec = child_spec("p-degraded", &checks);
    // Edited on disk after the check: every child refuses to load it (R9), so code that
    // passed no check never runs.
    std::fs::write(
        &path,
        format!("raise RuntimeError('boom at import')\n{good}"),
    )
    .unwrap();
    let pool = PoolStep::new(checks, spec, options(1));
    assert!(pool.degraded_reasons().is_empty(), "nothing held yet");
    pool.hold(1);
    let refused = format!(
        "{} changed since walle checked it; restart walle to load the new version",
        path.display()
    );
    wait_until("degraded", Duration::from_secs(20), || {
        pool.degraded_reasons().iter().any(|r| r.contains(&refused))
    });
    assert!(
        !logged("p-degraded")
            .iter()
            .any(|l| l.contains("boom at import")),
        "the edited file was never imported"
    );
    let reasons = pool.degraded_reasons();
    assert_eq!(reasons.len(), 1, "{reasons:?}");
    assert!(
        reasons[0].starts_with("python pool: no live worker ("),
        "{reasons:?}"
    );
    assert!(!reasons[0].contains('\n'), "one line: {reasons:?}");
    // Restarts back off: 1 s, then 2 s.
    wait_until("the second backoff", Duration::from_secs(20), || {
        logged("p-degraded")
            .iter()
            .any(|l| l.contains("retrying in 2s"))
    });
    assert!(
        logged("p-degraded")
            .iter()
            .any(|l| l.contains("retrying in 1s")),
        "{:#?}",
        logged("p-degraded")
    );
    // Back to the checked source: it recovers by itself.
    std::fs::write(&path, &good).unwrap();
    wait_until("recovered", Duration::from_secs(30), || {
        pool.degraded_reasons().is_empty() && pool.live_pids().len() == 1
    });
    assert!(pool.call(0, &insert(1), &[]).is_ok());
}

#[test]
fn lazy_idle_stops() {
    let functions = [function("hello", Duration::from_secs(5))];
    let pool = pool(
        "p-lazy",
        &functions,
        PoolOptions {
            lazy_idle: Some(Duration::from_millis(300)),
            ..options(1)
        },
    );
    assert!(
        pool.live_pids().is_empty(),
        "no child before the first call"
    );
    pool.call(0, &insert(1), &[])
        .expect("the first call starts the child");
    let pids = pool.live_pids();
    assert_eq!(pids.len(), 1, "{pids:?}");
    std::thread::sleep(Duration::from_secs(1));
    assert!(pool.live_pids().is_empty(), "stopped after 300 ms idle");
    assert!(!exists(pids[0]), "the child {} is gone", pids[0]);
}

#[test]
fn hold_zero_releases_waiters() {
    let capture = MetricsCapture::new();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("broken.py");
    let good = std::fs::read_to_string(functions_dir().join("hello.py")).unwrap();
    std::fs::write(&path, &good).unwrap();
    let functions = [function_at(&path, Duration::from_secs(5))];
    let checks = checks("p-release", &functions);
    let spec = child_spec("p-release", &checks);
    // Every start fails: no child ever comes.
    std::fs::write(&path, format!("raise RuntimeError('never loads')\n{good}")).unwrap();
    let pool = PoolStep::new(
        checks,
        spec,
        PoolOptions {
            metrics: Some(PoolMetrics::new(&capture.meter())),
            ..options(1)
        },
    );
    pool.hold(1);
    let pool = Arc::new(pool);
    let (tx, rx) = std::sync::mpsc::channel();
    let caller = Arc::clone(&pool);
    // Not scoped: were the call never released, the test fails instead of hanging.
    std::thread::spawn(move || {
        let _ = tx.send(caller.call(0, &insert(1), &[]));
    });
    assert!(
        rx.recv_timeout(Duration::from_millis(500)).is_err(),
        "a held pool keeps its callers waiting"
    );
    pool.hold(0);
    let result = rx
        .recv_timeout(Duration::from_secs(1))
        .expect("hold(0) releases the call within 1 s");
    assert_eq!(
        result,
        Err(PythonError::killed(Kill::Crash, "python pool stopped"))
    );
    // Not a kill: never counted, and no child was killed.
    assert_eq!(
        collect(&capture).counter("walle.python.pool.kills", &[("pipeline", "p-release")]),
        None
    );
}

#[test]
fn lazy_pool_never_poisons() {
    let functions = [function("segv7", Duration::from_secs(30))];
    let pool = pool(
        "p-lazy-poison",
        &functions,
        PoolOptions {
            lazy_idle: Some(Duration::from_secs(60)),
            ..options(1)
        },
    );
    let seven = insert(7);
    for attempt in 1..=4 {
        let error = pool.call(0, &seven, &[]).expect_err("change 7 kills");
        assert_eq!(
            error.kill,
            Some(Kill::Crash),
            "attempt {attempt}: {error:?}"
        );
    }
}

/// `public.orders` v2: v1 plus `boom text`.
fn orders_v2() -> Arc<TableSchema> {
    let mut v2 = TableSchema::clone(&orders());
    v2.version = 2;
    v2.columns.push(col("boom", "text", true, None));
    Arc::new(v2)
}

#[test]
fn recheck_dry_run_runs_in_one_child() {
    let capture = MetricsCapture::new();
    let functions = [function("dry_run_crash", Duration::from_secs(10))];
    let pool = pool(
        "p-recheck",
        &functions,
        PoolOptions {
            metrics: Some(PoolMetrics::new(&capture.meter())),
            ..options(2)
        },
    );
    pool.hold(2);
    wait_until("2 live children", Duration::from_secs(30), || {
        pool.live_pids().len() == 2
    });
    let v2 = orders_v2();
    let mut change = insert(1);
    change.schema_version = 2;
    change.after = Some(Row(vec![
        Value::Int(1),
        Value::Text("x".into()),
        Value::Null,
    ]));
    change.schema = Some(Arc::clone(&v2));
    // A newer version: the re-check runs on the check thread; its dry run crashes one child.
    assert_eq!(pool.declares(0, &change), walle_core::Declared::Yes);
    wait_until("the dry run's verdict", Duration::from_secs(30), || {
        pool.degraded_reasons()
            .iter()
            .any(|r| r.contains("dry run"))
    });
    let kills = |snapshot: &Snapshot| {
        snapshot.counter(
            "walle.python.pool.kills",
            &[("pipeline", "p-recheck"), ("reason", "crash")],
        )
    };
    assert_eq!(kills(&collect(&capture)), Some(1.0), "the dry run ran once");
    // Two calls at once take both children, the old one catching up on the re-check first:
    // its stubs only, no second dry run.
    let barrier = Barrier::new(2);
    std::thread::scope(|s| {
        let calls: Vec<_> = (0..2)
            .map(|_| {
                let (pool, change, barrier) = (&pool, &change, &barrier);
                s.spawn(move || {
                    barrier.wait();
                    pool.call_batch(0, std::slice::from_ref(change), &[])
                })
            })
            .collect();
        for call in calls {
            let result = call.join().unwrap();
            assert!(result.is_ok(), "{result:?}");
        }
    });
    assert_eq!(
        kills(&collect(&capture)),
        Some(1.0),
        "no child crashed again"
    );
}
