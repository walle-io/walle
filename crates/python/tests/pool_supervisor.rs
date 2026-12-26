//! A process pool's supervisor (plan 16e Task 5): a child past its deadline is killed, a child
//! that segfaults is a crash named by its signal, its resident memory is read, its stdout is
//! logged, and restarts back off. `just ci-python` runs them.
#![cfg(all(feature = "check", feature = "runtime"))]

mod support;

use std::io::Write;
use std::path::PathBuf;
use std::process::Command;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use bytes::Bytes;
use walle_core::schema::{Column, TableSchema};
use walle_core::{Change, Kill, Op, Origin, Position, Row, SourceId, Specials, Value};
use walle_python::check::Checker;
use walle_python::checks::{Checks, LoadSpec};
use walle_python::pool::supervisor::{Backoff, ChildProc, ChildSpec};
use walle_python::pool::wire::{FromChild, ToChild, WireChange};
use walle_python::step::{FunctionSpec, Pipeline, SourceTable};

// ---------------------------------------------------------------------------------------------
// Fixtures (as in `pool_wire.rs`)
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
}

/// The load spec of `tests/pool_functions/<module>.py`'s `f`, for pipeline `pipeline`.
fn load_spec(module: &str, pipeline: &str) -> LoadSpec {
    let functions = [FunctionSpec {
        path: PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("tests/pool_functions")
            .join(format!("{module}.py")),
        function: "f".into(),
        timeout: Duration::from_secs(1),
        undeclared: None,
        specials: Specials::Reject,
    }];
    let tables = vec![SourceTable {
        namespace: "public".into(),
        table: "orders".into(),
        full_identity: false,
        schema: Some(orders()),
        unprojected: None,
    }];
    let pipeline = Pipeline {
        id: pipeline,
        index: 0,
        source: "pg",
        functions: &functions,
    };
    Checks::load(&checker(), pipeline, &tables)
        .expect("checks load")
        .load_spec()
}

fn child_spec(module: &str, pipeline: &str) -> ChildSpec {
    ChildSpec {
        program: PathBuf::from(env!("CARGO_BIN_EXE_walle-python-worker")),
        args: Vec::new(),
        venv: support::venv(),
        load: load_spec(module, pipeline),
        pipeline: pipeline.into(),
    }
}

/// A child of `module` for `pipeline`, loaded and sent the orders schema.
fn loaded(module: &str, pipeline: &str) -> ChildProc {
    let mut child = ChildProc::spawn(&child_spec(module, pipeline)).expect("the child loads");
    child
        .send(&ToChild::Schema(orders()))
        .expect("the schema is sent");
    child
}

/// An insert of `public.orders` `(1, note)`.
fn insert(note: &str) -> Change {
    let schema = orders();
    Change {
        replay: None,
        source_id: SourceId::from("pg"),
        namespace: "public".into(),
        table: "orders".into(),
        op: Op::Insert,
        key: Row(vec![Value::Int(1)]),
        before: None,
        after: Some(Row(vec![Value::Int(1), Value::Text(note.into())])),
        changed_cols: None,
        schema_version: schema.version,
        position: Position::from_bytes(Bytes::from_static(b"\x07")),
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

fn call() -> ToChild {
    ToChild::Call {
        function: 0,
        change: WireChange::of(&insert("x")),
    }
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

// ---------------------------------------------------------------------------------------------
// Logs: one global subscriber writing every thread's events to one buffer (the child's stdout
// and stderr are logged on threads of their own); each test looks for its own pipeline's lines.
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

/// The logged lines naming `pipeline`, once one of them contains `needle` (waiting up to 5 s).
fn logged(pipeline: &str, needle: &str) -> Vec<String> {
    let field = format!("pipeline={pipeline}");
    let start = Instant::now();
    loop {
        let lines: Vec<String> = String::from_utf8_lossy(&LOGS.lock().unwrap())
            .lines()
            .filter(|l| l.contains(&field))
            .map(str::to_owned)
            .collect();
        if lines.iter().any(|l| l.contains(needle)) || start.elapsed() > Duration::from_secs(5) {
            return lines;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
}

// ---------------------------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------------------------

#[test]
fn timeout_kills_child() {
    let mut child = loaded("sleep", "p-timeout");
    let pid = child.pid();
    let start = Instant::now();
    let answer = child.request(&call(), Some(Duration::from_millis(200)));
    assert_eq!(answer, Err(Kill::Timeout));
    assert!(
        start.elapsed() < Duration::from_secs(1),
        "{:?}",
        start.elapsed()
    );
    assert!(!exists(pid), "the child {pid} is gone");
}

#[test]
fn segfault_is_crash() {
    capture_logs();
    let mut child = loaded("segfault", "p-segfault");
    let answer = child.request(&call(), Some(Duration::from_secs(30)));
    assert_eq!(answer, Err(Kill::Crash));
    let lines = logged("p-segfault", "SIGSEGV");
    assert!(
        lines
            .iter()
            .any(|l| l.contains("WARN") && l.contains("SIGSEGV")),
        "{lines:#?}"
    );
}

#[test]
fn rss_is_read() {
    let child = loaded("hello", "p-rss");
    let rss = child.rss().expect("the child's resident memory");
    assert!(rss > 10 << 20, "{rss} bytes");
    assert_eq!(child.calls_served(), 0, "fresh");
    child.stop();
}

#[test]
fn stdout_is_logged() {
    capture_logs();
    let mut child = loaded("hello", "p-stdout");
    let answer = child.request(&call(), Some(Duration::from_secs(30)));
    assert!(
        matches!(answer, Ok(FromChild::Outputs(Ok(_)))),
        "{answer:?}"
    );
    assert_eq!(child.calls_served(), 1);
    let pid = child.pid();
    let lines = logged("p-stdout", "hello-from-child");
    assert!(
        lines.iter().any(|l| l.contains("INFO")
            && l.contains("hello-from-child")
            && l.contains(&format!("child={pid}"))),
        "{lines:#?}"
    );
    let start = Instant::now();
    child.stop();
    assert!(start.elapsed() < Duration::from_secs(5), "exits on EOF");
    assert!(!exists(pid), "the child {pid} is gone");
}

/// R11: a line with no end is logged cut at 64 KiB, ending `… (truncated)`, and a `\r`
/// progress bar is logged one step per line.
#[test]
fn long_lines_are_capped() {
    capture_logs();
    let mut child = loaded("noisy", "p-noisy");
    let answer = child.request(&call(), Some(Duration::from_secs(30)));
    assert!(
        matches!(answer, Ok(FromChild::Outputs(Ok(_)))),
        "{answer:?}"
    );
    let lines = logged("p-noisy", "noisy-done");
    let long: Vec<&String> = lines.iter().filter(|l| l.contains("xxxx")).collect();
    assert_eq!(long.len(), 1, "one line for the 1 MiB write");
    let xs = long[0].matches('x').count();
    assert!(
        (64 * 1024..64 * 1024 + 64).contains(&xs),
        "cut at 64 KiB: {xs} bytes"
    );
    // The message, then the fields.
    assert!(
        long[0].contains("x… (truncated) pipeline=p-noisy"),
        "{}",
        &long[0][long[0].len() - 60..]
    );
    for pct in [0, 50, 100] {
        let step = format!("progress {pct}% pipeline=p-noisy");
        assert!(
            lines.iter().any(|l| l.contains(&step)),
            "{step}: {lines:#?}"
        );
    }
    child.stop();
}

/// R9: a child loads the file walle checked, and refuses it once edited on disk after the
/// check, naming the file.
#[test]
fn edited_file_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("edited.py");
    let good = std::fs::read_to_string(
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/pool_functions/hello.py"),
    )
    .unwrap();
    std::fs::write(&path, &good).unwrap();
    let functions = [FunctionSpec {
        path: path.clone(),
        function: "f".into(),
        timeout: Duration::from_secs(1),
        undeclared: None,
        specials: Specials::Reject,
    }];
    let tables = vec![SourceTable {
        namespace: "public".into(),
        table: "orders".into(),
        full_identity: false,
        schema: Some(orders()),
        unprojected: None,
    }];
    let pipeline = Pipeline {
        id: "p-edited",
        index: 0,
        source: "pg",
        functions: &functions,
    };
    let checks = Checks::load(&checker(), pipeline, &tables).expect("checks load");
    let spec = ChildSpec {
        load: checks.load_spec(),
        ..child_spec("hello", "p-edited")
    };
    // Unchanged: it loads.
    ChildProc::spawn(&spec)
        .expect("the unchanged file loads")
        .stop();
    std::fs::write(&path, format!("{good}\n# edited\n")).unwrap();
    let err = ChildProc::spawn(&spec).expect_err("the edited file is refused");
    assert!(
        err.contains(&format!(
            "{} changed since walle checked it; restart walle to load the new version",
            path.display()
        )),
        "{err}"
    );
}

#[test]
fn hanging_import_times_out() {
    assert_eq!(
        walle_python::pool::supervisor::LOAD_TIMEOUT,
        Duration::from_secs(60)
    );
    let start = Instant::now();
    let err = ChildProc::spawn_with_load_timeout(
        &child_spec("hang", "p-hang"),
        Duration::from_millis(500),
    )
    .expect_err("the import hangs past the load timeout");
    let elapsed = start.elapsed();
    assert_eq!(err, "python worker did not load within 500ms");
    assert!(elapsed < Duration::from_secs(3), "{elapsed:?}");
}

#[test]
fn backoff_sequence() {
    let start = Instant::now();
    let mut backoff = Backoff::new();
    // Children that die at once, at a fake clock's times.
    let delays: Vec<u64> = (0..7)
        .map(|_| backoff.delay(start, start).as_secs())
        .collect();
    assert_eq!(delays, [1, 2, 4, 8, 16, 30, 30]);
    // One short of 60 s alive: no reset.
    assert_eq!(
        backoff.delay(start, start + Duration::from_secs(59)),
        Duration::from_secs(30)
    );
    // 60 s alive: back to 1 s, then doubling again.
    assert_eq!(
        backoff.delay(start, start + Duration::from_secs(60)),
        Duration::from_secs(1)
    );
    assert_eq!(backoff.delay(start, start), Duration::from_secs(2));
}
