//! A process pool's wire and child (plan 16e Task 4): the framing round-trips walle's types, the
//! child (`walle-python-worker`) answers calls as the in-process step does, exits when its
//! parent's end closes (PL1), and refuses a handshake of another protocol. `just ci-python` runs
//! them.
#![cfg(all(feature = "check", feature = "runtime"))]

mod support;

use std::io::Read;
use std::os::fd::OwnedFd;
use std::os::unix::net::UnixStream;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use bytes::Bytes;
use proptest::prelude::*;
use walle_core::replay::{ReplayId, ReplayMark};
use walle_core::schema::{Column, TableSchema};
use walle_core::{
    CallKind, Change, Op, Origin, Position, PythonStep, RouteField, RouteKind, Row, SourceId,
    Specials, Undeclared, Value,
};
use walle_python::check::Checker;
use walle_python::checks::{Checks, FunctionLoad, LoadSpec, Regenerated};
use walle_python::pool::wire::{
    self, FromChild, PROTOCOL, ToChild, VERSION, WireChange, WireRouteField,
};
use walle_python::step::{FunctionSpec, Pipeline, PyStep, Runtime, SourceTable};
use walle_python::stubs::TableStub;
use walle_telemetry::PythonMetrics;
use walle_telemetry::testing::MetricsCapture;

use support::values::{cell, column_type, same_change};

// ---------------------------------------------------------------------------------------------
// Fixtures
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

/// `tests/pool_functions/<module>.py`, function `f`.
fn spec(module: &str, undeclared: Option<Undeclared>) -> FunctionSpec {
    FunctionSpec {
        path: PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("tests/pool_functions")
            .join(format!("{module}.py")),
        function: "f".into(),
        timeout: Duration::from_secs(1),
        undeclared,
        specials: Specials::Reject,
    }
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

fn tables() -> Vec<SourceTable> {
    vec![SourceTable {
        namespace: "public".into(),
        table: "orders".into(),
        full_identity: false,
        schema: Some(orders()),
        unprojected: None,
    }]
}

fn pipeline(functions: &[FunctionSpec]) -> Pipeline<'_> {
    Pipeline {
        id: "p",
        index: 0,
        source: "pg",
        functions,
    }
}

/// The child's load spec for `functions`: the parent's ty checks, no interpreter (W5).
fn load_spec(functions: &[FunctionSpec]) -> LoadSpec {
    Checks::load(&checker(), pipeline(functions), &tables())
        .expect("checks load")
        .load_spec()
}

/// An insert of `public.orders`: `(1, note)`, output index 3.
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
        output_index: 3,
        enriched: None,
    }
}

/// The parent's side of a running `walle-python-worker`.
struct Worker {
    /// `None` once [`Worker::close`]d.
    socket: Option<UnixStream>,
    process: Child,
}

impl Worker {
    fn spawn() -> Worker {
        let (socket, theirs) = UnixStream::pair().expect("socketpair");
        let process = Command::new(env!("CARGO_BIN_EXE_walle-python-worker"))
            .stdin(Stdio::from(OwnedFd::from(theirs)))
            .stdout(Stdio::piped())
            .spawn()
            .expect("spawn walle-python-worker");
        socket
            .set_read_timeout(Some(Duration::from_secs(120)))
            .unwrap();
        Worker {
            socket: Some(socket),
            process,
        }
    }

    fn socket(&mut self) -> &mut UnixStream {
        self.socket.as_mut().expect("open")
    }

    /// Drops the parent's end of the socket.
    fn close(&mut self) {
        self.socket = None;
    }

    fn send(&mut self, message: &ToChild) {
        wire::write_frame(self.socket(), message).expect("send");
    }

    fn recv(&mut self) -> FromChild {
        wire::read_frame(self.socket())
            .expect("receive")
            .expect("a frame, not end of stream")
    }

    fn ask(&mut self, message: &ToChild) -> FromChild {
        self.send(message);
        self.recv()
    }

    fn hello(&mut self) {
        let answer = self.ask(&ToChild::Hello {
            version: VERSION.into(),
            protocol: PROTOCOL,
        });
        assert_eq!(
            answer,
            FromChild::Hello {
                version: VERSION.into(),
                protocol: PROTOCOL
            }
        );
    }

    fn load(&mut self, spec: LoadSpec) {
        let answer = self.ask(&ToChild::Load {
            venv: support::venv(),
            spec,
        });
        assert_eq!(answer, FromChild::Loaded(Ok(())));
    }

    /// Waits up to `limit` for the process to exit.
    fn exited_within(&mut self, limit: Duration) -> Option<std::process::ExitStatus> {
        let start = Instant::now();
        while start.elapsed() < limit {
            if let Some(status) = self.process.try_wait().unwrap() {
                return Some(status);
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        None
    }
}

impl Drop for Worker {
    fn drop(&mut self) {
        let _ = self.process.kill();
        let _ = self.process.wait();
    }
}

// ---------------------------------------------------------------------------------------------
// The wire
// ---------------------------------------------------------------------------------------------

/// A table of 1 to 4 columns of any type, and a row of it.
fn schema_and_row() -> impl Strategy<Value = (Arc<TableSchema>, Vec<Value>)> {
    proptest::collection::vec((column_type(), any::<bool>()), 1..5).prop_flat_map(|columns| {
        let cells: Vec<_> = columns.iter().map(|(t, n)| cell(t, *n)).collect();
        (Just(columns), cells).prop_map(|(columns, cells)| {
            let schema = Arc::new(TableSchema {
                source_id: SourceId::from("pg"),
                namespace: "public".into(),
                table: "t".into(),
                version: 7,
                columns: columns
                    .iter()
                    .enumerate()
                    .map(|(i, (t, n))| col(&format!("c{i}"), t, *n, (i == 0).then_some(1)))
                    .collect(),
                first_position: Position::from_bytes(Bytes::from_static(b"\x01")),
                last_position: Position::from_bytes(Bytes::from_static(b"\x02")),
            });
            (schema, cells)
        })
    })
}

/// Values the wire must keep exactly whatever the strategies draw: JSON (with a JSON null),
/// bytes, non-finite floats and numerics, ±infinity dates and timestamps.
fn specials() -> Vec<Value> {
    vec![
        Value::Json(serde_json::json!({"a": [1, null, "null", 2.5], "b": null})),
        Value::Bytes(Bytes::from_static(b"\x00\xff\x10")),
        Value::Float(f64::NAN),
        Value::Float(f64::INFINITY),
        Value::Float(f64::NEG_INFINITY),
        Value::Decimal("Infinity".into()),
        Value::Decimal("NaN".into()),
        Value::Timestamp(i64::MAX),
        Value::TimestampTz(i64::MIN),
        Value::Date(i32::MAX),
        Value::Date(i32::MIN),
    ]
}

fn roundtrip<T: serde::Serialize + serde::de::DeserializeOwned>(message: &T) -> T {
    let mut frame = Vec::new();
    wire::write_frame(&mut frame, message).expect("encode");
    let mut reader = &frame[..];
    let decoded = wire::read_frame(&mut reader)
        .expect("decode")
        .expect("one frame");
    assert!(reader.is_empty(), "the frame is read whole");
    decoded
}

proptest! {
    #[test]
    fn wire_roundtrip(
        (schema, cells) in schema_and_row(),
        output_index in any::<u32>(),
        update in any::<bool>(),
        trace in proptest::option::of("[0-9a-f]{8}"),
    ) {
        let row = Row([cells, specials()].concat());
        let change = Change {
            replay: None,
            source_id: SourceId::from("pg"),
            namespace: "public".into(),
            table: "t".into(),
            op: if update { Op::Update } else { Op::Insert },
            key: Row(vec![row.0[0].clone()]),
            before: update.then(|| row.clone()),
            after: Some(row),
            changed_cols: update.then(|| vec![0, 1]),
            schema_version: schema.version,
            position: Position::from_bytes(Bytes::from_static(b"\x07\x08")),
            txn: None,
            origin: Origin::Stream,
            message: None,
            schema: Some(Arc::clone(&schema)),
            trace,
            route: None,
            output_index,
            enriched: None,
        };
        let sent = WireChange::of(&change);
        prop_assert_eq!(&sent.schema, &("public".to_owned(), "t".to_owned(), 7));
        prop_assert_eq!(sent.output_index, output_index);
        let ToChild::Call { function, change: got } =
            roundtrip(&ToChild::Call { function: 2, change: sent.clone() })
        else {
            panic!("not a Call");
        };
        prop_assert_eq!(function, 2);
        prop_assert_eq!(got.output_index, sent.output_index);
        prop_assert_eq!(&got.schema, &sent.schema);
        // The child's change: the decoded one, its schema resolved and its output index set.
        let rebuilt = Change {
            schema: Some(Arc::clone(&schema)),
            output_index: got.output_index,
            ..got.change
        };
        prop_assert!(same_change(&rebuilt, &change), "{:?} != {:?}", rebuilt, change);

        // The schema, a load spec and a re-check's regenerated stubs (Task 3's serde types).
        prop_assert_eq!(roundtrip(&ToChild::Schema(Arc::clone(&schema))), ToChild::Schema(Arc::clone(&schema)));
        let stub = TableStub {
            namespace: "public".into(),
            table: "t".into(),
            columns: schema.columns.clone(),
            full_identity: update,
        };
        let spec = LoadSpec {
            pipeline: "p".into(),
            index: 4,
            types_module: "walle_types.pg".into(),
            stubs_source: "class T: ...\n".into(),
            stubs: vec![stub.clone()],
            functions: vec![FunctionLoad {
                path: "/fns/t.py".into(),
                source: "import walle\n".into(),
                function: "f".into(),
                kind: CallKind::Batch { specials: Specials::Allow },
                tables: vec![("public".into(), "t".into())],
                dry_run: vec![Arc::clone(&schema)],
            }],
        };
        let load = ToChild::Load { venv: "/venv".into(), spec };
        prop_assert_eq!(roundtrip(&load), load);
        let regenerated = Regenerated {
            types_module: "walle_types.pg".into(),
            stubs_source: "class T: ...\n".into(),
            tables: vec![stub],
            schemas: vec![Arc::clone(&schema)],
            dry_runs: vec![0, 3],
        };
        let recheck = ToChild::Recheck(regenerated);
        prop_assert_eq!(roundtrip(&recheck), recheck);
    }
}

#[test]
fn oversized_frame_is_refused() {
    let frame = (u32::try_from(wire::MAX_FRAME).unwrap() + 1).to_be_bytes();
    let err = wire::read_frame::<ToChild>(&mut &frame[..]).unwrap_err();
    assert!(matches!(err, wire::FrameError::TooLarge(_)), "{err}");
}

// ---------------------------------------------------------------------------------------------
// The child
// ---------------------------------------------------------------------------------------------

#[test]
fn child_serves_calls() {
    let functions = [spec("orders", None)];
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
    let change = insert("hello");

    // In process, for comparison.
    let capture = MetricsCapture::new();
    let runtime = Runtime::new(
        *support::python(),
        checker(),
        PythonMetrics::new(&capture.meter()),
    );
    let step = PyStep::load(&runtime, pipeline(&functions), &tables()).expect("PyStep loads");
    let expected = step
        .call(0, &change, &route_fields)
        .expect("in-process call");
    assert_eq!(expected.len(), 2, "{expected:?}");
    assert_ne!(
        expected[0].change.schema, expected[1].change.schema,
        "the first output's schema is derived"
    );

    let mut worker = Worker::spawn();
    worker.hello();
    worker.load(load_spec(&functions));
    worker.send(&ToChild::Schema(orders()));
    worker.send(&ToChild::RouteFields(
        route_fields.iter().map(WireRouteField::from).collect(),
    ));
    let FromChild::Outputs(outputs) = worker.ask(&ToChild::Call {
        function: 0,
        change: WireChange::of(&change),
    }) else {
        panic!("not Outputs");
    };
    let got: Vec<_> = outputs
        .expect("the call succeeds")
        .into_iter()
        .map(|o| o.into_output(&change))
        .collect();
    assert_eq!(got, expected);

    // A schema never sent is a conversion error of that call, not of the child.
    let mut unknown = insert("x");
    unknown.schema_version = 9;
    unknown.schema = None;
    let FromChild::Outputs(Err(e)) = worker.ask(&ToChild::Call {
        function: 0,
        change: WireChange::of(&unknown),
    }) else {
        panic!("not a failed call");
    };
    assert_eq!(
        e.message,
        "f: no schema public.orders version 9 was sent to the python worker"
    );

    // The child exits 0 at end of stream; the function's `print` reached its stdout.
    worker.close();
    let status = worker.exited_within(Duration::from_secs(5)).expect("exits");
    assert!(status.success(), "{status:?}");
    let mut stdout = String::new();
    worker
        .process
        .stdout
        .take()
        .unwrap()
        .read_to_string(&mut stdout)
        .unwrap();
    assert!(stdout.contains("upper hello"), "{stdout:?}");
}

#[test]
fn child_outputs_keep_the_replay_mark() {
    let functions = [spec("orders", None)];
    let mut change = insert("hello");
    change.replay = Some(Arc::new(ReplayMark {
        id: ReplayId("rp-7".into()),
        epoch: 3,
    }));

    let mut worker = Worker::spawn();
    worker.hello();
    worker.load(load_spec(&functions));
    worker.send(&ToChild::Schema(orders()));
    let route_fields = [("topic", RouteKind::Text), ("headers", RouteKind::Map)]
        .map(|(name, kind)| RouteField { name, kind });
    worker.send(&ToChild::RouteFields(
        route_fields.iter().map(WireRouteField::from).collect(),
    ));
    let FromChild::Outputs(outputs) = worker.ask(&ToChild::Call {
        function: 0,
        change: WireChange::of(&change),
    }) else {
        panic!("not Outputs");
    };
    let outputs = outputs.expect("the call succeeds");
    assert!(!outputs.is_empty());
    for out in outputs {
        let got = out.into_output(&change).change;
        assert_eq!(got.replay, change.replay);
        let mut marked = change.clone();
        marked.output_index = got.output_index;
        assert_eq!(got.idempotency_key(), marked.idempotency_key());
        assert_ne!(got.idempotency_key(), got.live_idempotency_key());
    }
    worker.close();
}

#[test]
fn child_exits_on_eof() {
    let functions = [spec("spin", Some(Undeclared::Pass))];
    let mut worker = Worker::spawn();
    worker.hello();
    worker.load(load_spec(&functions));
    worker.send(&ToChild::Schema(orders()));
    worker.send(&ToChild::Call {
        function: 0,
        change: WireChange::of(&insert("spin")),
    });
    // Inside `while True: pass` by now.
    std::thread::sleep(Duration::from_millis(300));
    assert!(
        worker.process.try_wait().unwrap().is_none(),
        "still spinning"
    );
    worker.close();
    let status = worker
        .exited_within(Duration::from_secs(2))
        .expect("the child is gone within 2 s of its parent's end closing");
    assert!(status.success(), "{status:?}");
}

/// A bad frame while a call never returns: the child still exits when its parent's end closes
/// (PL1); its socket reader does not stop at the bad frame.
#[test]
fn child_exits_on_eof_after_a_bad_frame() {
    use std::io::Write;
    let functions = [spec("spin", Some(Undeclared::Pass))];
    let mut worker = Worker::spawn();
    worker.hello();
    worker.load(load_spec(&functions));
    worker.send(&ToChild::Schema(orders()));
    worker.send(&ToChild::Call {
        function: 0,
        change: WireChange::of(&insert("spin")),
    });
    std::thread::sleep(Duration::from_millis(300));
    // A frame whose body is not a message, then more bytes after it.
    worker
        .socket()
        .write_all(&[0, 0, 0, 3, 0xc1, 0xc1, 0xc1, 1, 2, 3])
        .unwrap();
    std::thread::sleep(Duration::from_millis(200));
    assert!(
        worker.process.try_wait().unwrap().is_none(),
        "still spinning"
    );
    worker.close();
    let status = worker
        .exited_within(Duration::from_secs(2))
        .expect("the child is gone within 2 s of its parent's end closing");
    assert!(status.success(), "{status:?}");
}

#[test]
fn handshake_mismatch_is_refused() {
    let mut worker = Worker::spawn();
    let answer = worker.ask(&ToChild::Hello {
        version: VERSION.into(),
        protocol: 999,
    });
    let FromChild::Error(message) = answer else {
        panic!("not an error: {answer:?}");
    };
    assert!(message.contains("protocol 999"), "{message}");
    let status = worker.exited_within(Duration::from_secs(5)).expect("exits");
    assert_eq!(status.code(), Some(2));
}
