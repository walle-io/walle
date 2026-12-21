//! `PyStep` (plan 16c Task 8): the load-time checks (P5, R6), the unchecked state, and the
//! re-checks on a schema change (P6), which never stop a function. `just ci-python` runs them.
//!
//! The interpreter starts with the SDK's uv environment (`cd python/walle-sdk && uv sync --python
//! 3.15`), and ty searches the SDK's sources plus that environment; `WALLE_PYTHON_VENV` and
//! `WALLE_PYTHON_SITE_PACKAGES` override them.
#![cfg(all(feature = "check", feature = "runtime"))]

use std::path::PathBuf;
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use bytes::Bytes;
use walle_core::schema::{Column, TableSchema};
use walle_core::{
    CallKind, Change, Declared, Op, Origin, Position, PythonStep, Row, SourceId, Specials,
    Undeclared, Value,
};
use walle_python::check::Checker;
use walle_python::runtime::Python;
use walle_python::step::{FunctionSpec, LoadError, Pipeline, PyStep, Runtime, SourceTable};
use walle_telemetry::PythonMetrics;
use walle_telemetry::testing::MetricsCapture;

const GAUGE: &str = "walle.transform.typecheck.failed";

fn sdk() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../python/walle-sdk")
}

fn venv() -> PathBuf {
    std::env::var_os("WALLE_PYTHON_VENV").map_or_else(|| sdk().join(".venv"), PathBuf::from)
}

fn site_packages() -> Vec<PathBuf> {
    if let Some(paths) = std::env::var_os("WALLE_PYTHON_SITE_PACKAGES") {
        return std::env::split_paths(&paths).collect();
    }
    let lib = venv().join("lib");
    let venv = std::fs::read_dir(&lib)
        .unwrap_or_else(|e| panic!("{}: {e}; run `uv sync --python 3.15` there", lib.display()))
        .filter_map(|e| Some(e.ok()?.path().join("site-packages")))
        .find(|p| p.is_dir())
        .expect("a site-packages in the SDK's .venv");
    vec![sdk().join("src"), venv]
}

fn python() -> Python {
    static PYTHON: OnceLock<Python> = OnceLock::new();
    *PYTHON.get_or_init(|| Python::start(&venv()).expect("interpreter start"))
}

fn checker() -> Arc<Checker> {
    static CHECKER: OnceLock<Arc<Checker>> = OnceLock::new();
    Arc::clone(
        CHECKER.get_or_init(|| Arc::new(Checker::new(&site_packages()).expect("checker setup"))),
    )
}

fn runtime(capture: &MetricsCapture) -> Runtime {
    Runtime::new(python(), checker(), PythonMetrics::new(&capture.meter()))
}

/// A directory for the test functions, alive for the whole test run.
fn dir() -> &'static tempfile::TempDir {
    static DIR: OnceLock<tempfile::TempDir> = OnceLock::new();
    DIR.get_or_init(|| tempfile::tempdir().expect("tempdir"))
}

/// `source` as `<module>.py` (module names are unique per test), function `f`.
fn spec(module: &str, source: &str) -> FunctionSpec {
    let path = dir().path().join(format!("{module}.py"));
    std::fs::write(&path, source).unwrap();
    FunctionSpec {
        path,
        function: "f".into(),
        timeout: Duration::from_secs(1),
        undeclared: None,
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

/// `public.orders` at `version`: `id int8` (key), then `note` of `note_type`, or no `note`.
fn orders(version: u32, note_type: Option<&str>) -> Arc<TableSchema> {
    schema("orders", version, note_type)
}

/// `public.<table>` at `version`, as [`orders`].
fn schema(table: &str, version: u32, note_type: Option<&str>) -> Arc<TableSchema> {
    let mut columns = vec![col("id", "int8", false, Some(1))];
    if let Some(t) = note_type {
        columns.push(col("note", t, true, None));
    }
    Arc::new(TableSchema {
        source_id: SourceId::from("pg"),
        namespace: "public".into(),
        table: table.into(),
        version,
        columns,
        first_position: Position::from_bytes(Bytes::from_static(b"\x01")),
        last_position: Position::from_bytes(Bytes::from_static(b"\x01")),
    })
}

fn table(namespace: &str, table: &str, schema: Option<Arc<TableSchema>>) -> SourceTable {
    SourceTable {
        namespace: namespace.into(),
        table: table.into(),
        full_identity: false,
        schema,
        unprojected: None,
    }
}

/// The pipeline's tables: `public.orders` (at `schema`) and `public.items` (no schema).
fn tables(schema: Option<Arc<TableSchema>>) -> Vec<SourceTable> {
    vec![
        table("public", "orders", schema),
        table("public", "items", None),
    ]
}

fn load(
    capture: &MetricsCapture,
    specs: &[FunctionSpec],
    tables: &[SourceTable],
) -> Result<PyStep, LoadError> {
    load_with(&runtime(capture), specs, tables)
}

fn load_with(
    runtime: &Runtime,
    specs: &[FunctionSpec],
    tables: &[SourceTable],
) -> Result<PyStep, LoadError> {
    PyStep::load(
        runtime,
        Pipeline {
            id: "p",
            index: 2,
            source: "pg",
            functions: specs,
        },
        &tables.to_vec(),
    )
}

/// An insert of `public.orders` at `schema`: `(id, note)`.
fn insert(schema: &Arc<TableSchema>, note: Option<Value>) -> Change {
    change(Op::Insert, schema, note)
}

fn change(op: Op, schema: &Arc<TableSchema>, note: Option<Value>) -> Change {
    let row = Row([vec![Value::Int(1)], note.into_iter().collect()].concat());
    Change {
        replay: None,
        source_id: SourceId::from("pg"),
        namespace: schema.namespace.clone(),
        table: schema.table.clone(),
        op,
        key: Row(vec![Value::Int(1)]),
        before: None,
        after: (op != Op::Delete).then_some(row),
        changed_cols: None,
        schema_version: schema.version,
        position: Position::from_bytes(Bytes::from_static(b"\x07")),
        txn: None,
        origin: Origin::Stream,
        message: None,
        schema: Some(Arc::clone(schema)),
        trace: None,
        route: None,
        output_index: 0,
        enriched: None,
    }
}

/// Upper-cases `note`; ty rejects it once `note` is no longer text.
const UPPER: &str = r#"import walle
from walle import Delete, Insert, Out, Read, Update
from walle_types.pg import OrdersChange


@walle.transform
def f(change: OrdersChange) -> list[Out]:
    match change:
        case Insert() | Read():
            note = change.after["note"]
            if note is not None:
                return [Out.of(change, after={"id": change.after["id"], "note": note.upper()})]
            return [Out.of(change)]
        case Update() | Delete():
            return [Out.of(change)]
"#;

const UPPER_FAILED: &str = "function f: type check failed: ";

async fn gauge(capture: &MetricsCapture) -> Option<f64> {
    capture
        .collect()
        .await
        .gauge(GAUGE, &[("pipeline", "p"), ("function", "f")])
}

fn note(outputs: &[walle_core::PythonOutput]) -> Value {
    outputs[0].change.after.as_ref().unwrap().0[1].clone()
}

#[tokio::test]
async fn load_fails_on_ty_error() {
    let capture = MetricsCapture::new();
    let source = UPPER.replace(r#"change.after["note"]"#, r#"change.after["nte"]"#);
    let err = load(
        &capture,
        &[spec("load_fails_on_ty_error", &source)],
        &tables(Some(orders(1, Some("text")))),
    )
    .err()
    .expect("a ty error fails the load");
    let message = err.to_string();
    assert!(
        message.starts_with("pipelines[2].functions[0] (f): type check failed: 10:"),
        "{message}"
    );
    assert!(
        message.contains("error[invalid-typed-dict-key]"),
        "{message}"
    );
    assert!(message.contains("nte"), "{message}");
}

#[tokio::test]
async fn load_names_the_failing_function() {
    let capture = MetricsCapture::new();
    let good = spec("load_names_good", UPPER);
    let mut missing = spec("load_names_missing", UPPER);
    missing.function = "g".into();
    let err = load(
        &capture,
        &[good, missing],
        &tables(Some(orders(1, Some("text")))),
    )
    .err()
    .expect("no function g");
    assert_eq!(
        err.to_string(),
        "pipelines[2].functions[1] (g): no function `g` at the top level of the module"
    );
}

/// R6: a per-change function must declare every row op of its tables or set `undeclared`; with
/// it set, the undeclared ops are `Declared::Undeclared`.
#[tokio::test]
async fn load_fails_closed_on_undeclared_ops() {
    let capture = MetricsCapture::new();
    let source = r#"import walle
from walle import Insert, Out
from walle_types.pg import Orders, OrdersKey


@walle.transform
def f(change: Insert[Orders, OrdersKey]) -> list[Out]:
    return [Out.of(change)]
"#;
    let schema = orders(1, Some("text"));
    let mut f = spec("load_fails_closed_on_undeclared_ops", source);
    let err = load(&capture, &[f.clone()], &tables(Some(schema.clone())))
        .err()
        .expect("undeclared ops fail the load");
    assert_eq!(
        err.to_string(),
        "pipelines[2].functions[0] (f): does not handle update, delete, read of public.orders; \
         declare them or set undeclared: pass | drop"
    );

    f.undeclared = Some(Undeclared::Drop);
    let step = load(&capture, &[f], &tables(Some(schema.clone()))).unwrap();
    assert_eq!(step.functions()[0].undeclared, Some(Undeclared::Drop));
    assert_eq!(step.functions()[0].kind, CallKind::Change);
    assert_eq!(step.declares(0, &insert(&schema, None)), Declared::Yes);
    assert_eq!(
        step.declares(0, &change(Op::Delete, &schema, None)),
        Declared::Undeclared
    );
    let mut items = insert(&schema, None);
    items.table = "items".into();
    assert_eq!(step.declares(0, &items), Declared::NotItsTable);
    assert_eq!(
        step.declares(0, &change(Op::Truncate, &schema, None)),
        Declared::NotItsTable
    );
    assert!(step.degraded_reasons().is_empty());
    assert_eq!(gauge(&capture).await, Some(0.0));
}

/// P5: a table without a schema loads its function unchecked and degraded; the first schema
/// checks it and clears both.
#[tokio::test]
async fn load_unchecked_without_schema_then_checks() {
    let capture = MetricsCapture::new();
    let step = load(
        &capture,
        &[spec("load_unchecked_without_schema_then_checks", UPPER)],
        &tables(None),
    )
    .expect("an unchecked function loads");
    assert_eq!(
        step.degraded_reasons(),
        ["function f: not type checked: no schema yet for public.orders"]
    );
    assert_eq!(gauge(&capture).await, Some(1.0));

    let v1 = orders(1, Some("text"));
    step.on_schema(&v1);
    assert!(step.degraded_reasons().is_empty());
    assert_eq!(gauge(&capture).await, Some(0.0));
    let out = step
        .call(0, &insert(&v1, Some(Value::Text("ok".into()))), &[])
        .unwrap();
    assert_eq!(note(&out), Value::Text("OK".into()));
}

/// P6 (Review Focus 3): a schema change that breaks the function sets the gauge and the reason
/// and keeps it running (its runtime errors follow on_transform_error); a later schema that
/// fixes it clears both.
#[tokio::test]
async fn schema_change_breaks_function_keeps_running() {
    let capture = MetricsCapture::new();
    let v1 = orders(1, Some("text"));
    let step = load(
        &capture,
        &[spec("schema_change_breaks_function_keeps_running", UPPER)],
        &tables(Some(v1.clone())),
    )
    .unwrap();
    assert!(step.degraded_reasons().is_empty());
    assert_eq!(gauge(&capture).await, Some(0.0));

    let v2 = orders(2, Some("int4"));
    step.on_schema(&v2);
    let reasons = step.degraded_reasons();
    assert_eq!(reasons.len(), 1, "{reasons:?}");
    assert!(reasons[0].starts_with(UPPER_FAILED), "{reasons:?}");
    assert!(reasons[0].contains("upper"), "{reasons:?}");
    assert_eq!(gauge(&capture).await, Some(1.0));
    // Still called: a v1 change goes through, a v2 one fails at runtime (stage python).
    let out = step
        .call(0, &insert(&v1, Some(Value::Text("a".into()))), &[])
        .unwrap();
    assert_eq!(note(&out), Value::Text("A".into()));
    let err = step
        .call(0, &insert(&v2, Some(Value::Int(5))), &[])
        .unwrap_err();
    assert!(err.message.starts_with("f: AttributeError"), "{err:?}");
    // The same version again is not checked again.
    step.on_schema(&v2);
    assert!(step.degraded_reasons()[0].starts_with(UPPER_FAILED));

    step.on_schema(&orders(3, Some("text")));
    assert!(step.degraded_reasons().is_empty());
    assert_eq!(gauge(&capture).await, Some(0.0));
}

/// A change of a newer schema version, seen by `declares`, re-checks on the step's own thread.
/// An older version (a lagging or redelivered change) never moves the verdict back; a newer one
/// that passes clears it.
#[tokio::test]
async fn declares_rechecks_new_versions_in_the_background() {
    let capture = MetricsCapture::new();
    let v1 = orders(1, Some("text"));
    let step = load(
        &capture,
        &[spec(
            "declares_rechecks_new_versions_in_the_background",
            UPPER,
        )],
        &tables(Some(v1.clone())),
    )
    .unwrap();
    let wait = |what: &str, done: &dyn Fn(&[String]) -> bool| {
        let started = Instant::now();
        while !done(&step.degraded_reasons()) {
            assert!(
                started.elapsed() < Duration::from_secs(60),
                "no re-check: {what}"
            );
            std::thread::sleep(Duration::from_millis(10));
        }
    };
    let v2 = orders(2, Some("int4"));
    assert_eq!(step.declares(0, &insert(&v2, None)), Declared::Yes);
    wait("v2 fails", &|r| !r.is_empty());
    assert!(step.degraded_reasons()[0].starts_with(UPPER_FAILED));

    // A lagging v1 change: ignored, the v2 verdict stays.
    assert_eq!(step.declares(0, &insert(&v1, None)), Declared::Yes);
    step.on_schema(&v1);
    std::thread::sleep(Duration::from_millis(200));
    assert!(step.degraded_reasons()[0].starts_with(UPPER_FAILED));
    assert_eq!(gauge(&capture).await, Some(1.0));

    let v3 = orders(3, Some("text"));
    assert_eq!(step.declares(0, &insert(&v3, None)), Declared::Yes);
    wait("v3 passes", &|r| r.is_empty());
    assert_eq!(gauge(&capture).await, Some(0.0));
}

/// P5 then P6: a function loaded unchecked whose first schema fails the check is degraded with
/// the type check reason and logs the ERROR.
#[tokio::test]
async fn unchecked_then_failing_schema_is_degraded_and_logged() {
    let capture = MetricsCapture::new();
    let step = load(
        &capture,
        &[spec("unchecked_then_failing", UPPER)],
        &tables(None),
    )
    .unwrap();
    let logs = walle_testkit::logs::Capture::start();
    step.on_schema(&orders(1, Some("int4")));
    let reasons = step.degraded_reasons();
    assert!(reasons[0].starts_with(UPPER_FAILED), "{reasons:?}");
    assert_eq!(gauge(&capture).await, Some(1.0));
    let text = logs.text();
    assert!(
        text.contains("ERROR") && text.contains("fails its type check"),
        "{text}"
    );
}

/// A function of two tables, both without a schema: unchecked until both have one.
#[tokio::test]
async fn multi_table_unchecked_until_every_table_has_a_schema() {
    let capture = MetricsCapture::new();
    let source = r#"import walle
from walle import Out
from walle_types.pg import ItemsChange, OrdersChange


@walle.transform
def f(change: OrdersChange | ItemsChange) -> list[Out]:
    return [Out.of(change)]
"#;
    let step = load(
        &capture,
        &[spec("multi_table_unchecked", source)],
        &[
            table("public", "orders", None),
            table("public", "items", None),
        ],
    )
    .unwrap();
    assert_eq!(
        step.degraded_reasons(),
        ["function f: not type checked: no schema yet for public.items, public.orders"]
    );
    let logs = walle_testkit::logs::Capture::start();
    step.on_schema(&orders(1, Some("text")));
    assert_eq!(
        step.degraded_reasons(),
        ["function f: not type checked: no schema yet for public.items"]
    );
    assert_eq!(gauge(&capture).await, Some(1.0));
    step.on_schema(&schema("items", 4, None));
    assert!(step.degraded_reasons().is_empty());
    assert_eq!(gauge(&capture).await, Some(0.0));
    let text = logs.text();
    assert!(text.contains("passes its type check"), "{text}");
    assert!(!text.contains("passes its type check again"), "{text}");
}

/// R31: tables named like the module's own names (`update`, `read`, `json`, `none`) generate,
/// check and load; a function uses the SDK's `Update` beside the table class `Update`.
#[tokio::test]
async fn tables_named_like_sdk_names_load() {
    let capture = MetricsCapture::new();
    let source = r#"import walle
import walle_types.pg as t
from walle import Delete, Insert, Out, Read, Update


@walle.transform
def f(
    change: Insert[t.Update, t.UpdateKey]
    | Read[t.Update, t.UpdateKey]
    | Update[t.UpdateUpdate, t.UpdateKey, t.UpdateKey]
    | Delete[t.UpdateKey, t.UpdateKey]
    | t.ReadChange
    | t.JsonChange
    | t.None_Change,
) -> list[Out]:
    if isinstance(change, Insert) and change.table == "update":
        note: str | None = change.after["note"]
        return [Out.of(change, after={**change.after, "note": (note or "").upper()})]
    return [Out.of(change)]
"#;
    let named = ["update", "read", "json", "none"];
    let step = load(
        &capture,
        &[spec("tables_named_like_sdk_names", source)],
        &named
            .iter()
            .map(|n| table("public", n, Some(schema(n, 1, Some("text")))))
            .collect::<Vec<_>>(),
    )
    .expect("tables named like SDK names load");
    assert!(step.degraded_reasons().is_empty());
    for n in named {
        assert_eq!(
            step.declares(0, &insert(&schema(n, 1, Some("text")), None)),
            Declared::Yes,
            "{n}"
        );
    }
    let update = schema("update", 1, Some("text"));
    let out = step
        .call(0, &insert(&update, Some(Value::Text("u".into()))), &[])
        .unwrap();
    assert_eq!(note(&out), Value::Text("U".into()));
}

/// R30: a function annotating with another source's types fails its load; one file cannot
/// serve pipelines of two sources; two tables of one source taking one Python name fail the
/// pipeline's load.
#[tokio::test]
async fn types_are_per_source() {
    let capture = MetricsCapture::new();
    let v1 = orders(1, Some("text"));
    let other = UPPER.replace("walle_types.pg", "walle_types.crm");
    let err = load(
        &capture,
        &[spec("types_other_source", &other)],
        &tables(Some(v1.clone())),
    )
    .err()
    .expect("another source's types");
    assert_eq!(
        err.to_string(),
        "pipelines[2].functions[0] (f): imports `walle_types.crm`, another source's types; a \
         function uses only its pipeline's source's types, `walle_types.pg`"
    );

    let shared = spec("types_shared_file", UPPER);
    load(
        &capture,
        std::slice::from_ref(&shared),
        &tables(Some(v1.clone())),
    )
    .unwrap();
    let crm = Runtime::new(python(), checker(), PythonMetrics::new(&capture.meter()));
    let crm_source = std::fs::read_to_string(&shared.path)
        .unwrap()
        .replace("walle_types.pg", "walle_types.crm");
    let mut crm_spec = shared.clone();
    crm_spec.path = dir().path().join("types_shared_file_crm_copy.py");
    std::fs::write(&crm_spec.path, &crm_source).unwrap();
    let crm_load = |spec: &FunctionSpec| {
        PyStep::load(
            &crm,
            Pipeline {
                id: "q",
                index: 3,
                source: "crm",
                functions: std::slice::from_ref(spec),
            },
            &tables(Some(v1.clone())),
        )
    };
    // A copy for the other source loads, with its own types.
    crm_load(&crm_spec).expect("a copy for the other source");
    // The very file of the first pipeline cannot serve the second source.
    let same = shared.clone();
    std::fs::write(&same.path, &crm_source).unwrap();
    let err = crm_load(&same).err().expect("one file, one source");
    assert!(
        err.to_string().starts_with(&format!(
            "pipelines[3].functions[0] (f): {} already serves a pipeline of another source \
             (with `walle_types.pg`)",
            same.path.display()
        )),
        "{err}"
    );

    let err = load(
        &capture,
        &[spec("types_collision", UPPER)],
        &[
            table("public", "orders", Some(v1)),
            table("a_b", "c", None),
            table("a", "b_c", None),
        ],
    )
    .err()
    .expect("a name collision");
    assert_eq!(
        err.to_string(),
        "pipelines[2].functions: tables a.b_c and a_b.c both take the Python type name ABC in \
         walle_types; rename one of them or leave one out of the pipeline's tables"
    );
}

/// The stale ERROR (with the diagnostics) is logged when the check fails, then at most once
/// per interval while the function runs stale (here 300 ms for the test; a minute in walle),
/// and no more once a check passes.
#[tokio::test]
async fn error_log_once_a_minute() {
    let capture = MetricsCapture::new();
    let mut runtime = runtime(&capture);
    runtime.error_interval = Duration::from_millis(300);
    let v1 = orders(1, Some("text"));
    let step = load_with(
        &runtime,
        &[spec("error_log_once_a_minute", UPPER)],
        &tables(Some(v1.clone())),
    )
    .unwrap();
    let v2 = orders(2, Some("int4"));
    let logs = walle_testkit::logs::Capture::start();
    let errors = || {
        logs.text()
            .lines()
            .filter(|l| l.contains("ERROR") && l.contains("fails its type check"))
            .count()
    };
    step.on_schema(&v2);
    assert_eq!(errors(), 1, "{}", logs.text());
    assert!(
        logs.text().contains("error[missing-attribute]"),
        "{}",
        logs.text()
    );
    for _ in 0..5 {
        step.declares(0, &insert(&v2, None));
    }
    assert_eq!(errors(), 1, "{}", logs.text());
    std::thread::sleep(Duration::from_millis(350));
    step.declares(0, &insert(&v2, None));
    step.declares(0, &insert(&v2, None));
    assert_eq!(errors(), 2, "{}", logs.text());

    step.on_schema(&orders(3, Some("text")));
    assert!(logs.text().contains("passes its type check again"));
    std::thread::sleep(Duration::from_millis(350));
    step.declares(0, &insert(&orders(3, Some("text")), None));
    assert_eq!(errors(), 2, "{}", logs.text());
}

const BATCH: &str = r#"import polars as pl
import walle
from walle_types.pg import Orders


@walle.batch_transform
def f(batch: walle.Batch[Orders]) -> pl.LazyFrame:
    return batch.frame.with_columns(pl.col("note").str.to_uppercase())
"#;

/// A batch function: its `specials` reach `call_batch`, a broken output layout fails the load's
/// dry run, and a schema change that breaks the dry run (ty cannot see Polars columns) degrades
/// it.
#[tokio::test]
async fn batch_function_dry_runs_at_load_and_on_schema_change() {
    let capture = MetricsCapture::new();
    let v1 = orders(1, Some("text"));
    let mut f = spec("batch_dry_runs", BATCH);
    f.specials = Specials::Allow;
    let step = load(&capture, &[f], &tables(Some(v1.clone()))).unwrap();
    assert_eq!(
        step.functions()[0].kind,
        CallKind::Batch {
            specials: Specials::Allow
        }
    );
    assert_eq!(
        step.declares(0, &change(Op::Delete, &v1, None)),
        Declared::Yes
    );
    let results = step
        .call_batch(0, &[insert(&v1, Some(Value::Text("b".into())))], &[])
        .unwrap();
    assert_eq!(note(results[0].as_ref().unwrap()), Value::Text("B".into()));

    step.on_schema(&orders(2, None));
    let reasons = step.degraded_reasons();
    assert_eq!(reasons.len(), 1, "{reasons:?}");
    assert!(
        reasons[0].starts_with("function f: type check failed: dry run on public.orders: "),
        "{reasons:?}"
    );
    assert_eq!(gauge(&capture).await, Some(1.0));

    let dropped = BATCH.replace(
        r#"with_columns(pl.col("note").str.to_uppercase())"#,
        r#"drop("_walle_row")"#,
    );
    let err = load(
        &capture,
        &[spec("batch_drops_row", &dropped)],
        &tables(Some(v1)),
    )
    .err()
    .expect("the dry run fails the load");
    assert!(
        err.to_string()
            .starts_with("pipelines[2].functions[0] (f): dry run on public.orders: "),
        "{err}"
    );
}

/// `public.orders` at `version` as the source has it: `id int8` (key), `note text`, `secret
/// text`, `qty int4`, and, from version 2, `extra text`.
fn source_orders(version: u32) -> Arc<TableSchema> {
    let mut columns = vec![
        col("id", "int8", false, Some(1)),
        col("note", "text", true, None),
        col("secret", "text", true, None),
        col("qty", "int4", true, None),
    ];
    if version >= 2 {
        columns.push(col("extra", "text", true, None));
    }
    Arc::new(TableSchema {
        columns,
        ..TableSchema::clone(&orders(version, None))
    })
}

/// The pipeline's `columns` rule on `public.orders`: `note` renamed `memo`, `secret` excluded,
/// `qty` cast to text.
fn projection() -> Arc<walle_transform::Transform> {
    let config = walle_transform::TransformConfig {
        columns: vec![walle_transform::ColumnRule {
            tables: vec!["public.orders".into()],
            exclude: vec!["secret".into()],
            rename: [("note".to_owned(), "memo".to_owned())].into(),
            cast: [("qty".to_owned(), walle_transform::CastType::Text)].into(),
            ..Default::default()
        }],
        ..Default::default()
    };
    Arc::new(walle_transform::Transform::compile(&config, &[]).unwrap())
}

/// The pipeline's tables through [`projection`]: `public.orders` at `schema`, `public.items`.
fn projected(schema: Arc<TableSchema>) -> Vec<SourceTable> {
    walle_python::step::project_tables(tables(Some(schema)), &projection())
}

/// An insert of the source's `public.orders` at `schema`, through [`projection`] as the worker
/// runs the built-ins before the Python step.
fn projected_insert(schema: &Arc<TableSchema>) -> Change {
    let mut row = vec![
        Value::Int(1),
        Value::Text("hello".into()),
        Value::Text("s3".into()),
        Value::Int(7),
    ];
    if schema.columns.len() > 4 {
        row.push(Value::Text("e".into()));
    }
    let source = Change {
        after: Some(Row(row)),
        ..insert(schema, None)
    };
    match projection().runner().apply(source) {
        walle_transform::Verdict::Deliver(walle_transform::Outputs::One(c)) => c,
        other => panic!("{other:?}"),
    }
}

/// Typed against the projected columns: `memo` (the renamed `note`) and `qty` as text.
const PROJECTED: &str = r#"import walle
from walle import Delete, Insert, Out, Read, Update
from walle_types.pg import OrdersChange


@walle.transform
def f(change: OrdersChange) -> list[Out]:
    match change:
        case Insert() | Read():
            memo = change.after["memo"]
            qty = change.after["qty"]
            if memo is not None and qty is not None:
                return [Out.of(change, after={"id": change.after["id"], "memo": memo.upper() + qty})]
            return [Out.of(change)]
        case Update() | Delete():
            return [Out.of(change)]
"#;

/// I2 (T5): the generated types describe the change as step 5 receives it, after the pipeline's
/// `columns` rules. A function typed against the projected names loads and runs on a projected
/// change; one typed against the source's names fails the load; a schema bump (seen on a
/// projected change, as the worker sees it) neither flips the verdict nor degrades the step.
#[tokio::test]
async fn types_follow_the_columns_rules() {
    let capture = MetricsCapture::new();
    let v1 = source_orders(1);
    let step = load(
        &capture,
        &[spec("types_follow_columns", PROJECTED)],
        &projected(v1.clone()),
    )
    .expect("typed against the projected columns");
    assert!(
        step.degraded_reasons().is_empty(),
        "{:?}",
        step.degraded_reasons()
    );
    let change = projected_insert(&v1);
    assert_eq!(step.declares(0, &change), Declared::Yes);
    let out = step.call(0, &change, &[]).unwrap();
    assert_eq!(
        out[0].change.after.as_ref().unwrap().0,
        [Value::Int(1), Value::Text("HELLO7".into())]
    );
    // Without the projection the same function would not load: the types would be the source's.
    assert!(
        load(
            &capture,
            &[spec("types_follow_columns_unprojected", PROJECTED)],
            &tables(Some(v1.clone())),
        )
        .is_err()
    );

    // Typed against the source's names: `note` is not a column the function receives.
    let source_named = PROJECTED
        .replace(r#"change.after["memo"]"#, r#"change.after["note"]"#)
        .replace("memo.upper() + qty", "memo.upper()");
    let err = load(
        &capture,
        &[spec("types_follow_columns_source_names", &source_named)],
        &projected(v1.clone()),
    )
    .err()
    .expect("the source's names fail the load");
    assert!(
        err.to_string()
            .starts_with("pipelines[2].functions[0] (f): type check failed: "),
        "{err}"
    );

    // A schema bump, as the worker sees it: the projected change of version 2.
    let v2 = source_orders(2);
    let bumped = projected_insert(&v2);
    assert_eq!(bumped.schema.as_ref().unwrap().version, 2);
    step.on_schema(bumped.schema.as_ref().unwrap());
    assert!(
        step.degraded_reasons().is_empty(),
        "{:?}",
        step.degraded_reasons()
    );
    assert_eq!(gauge(&capture).await, Some(0.0));
    let out = step.call(0, &bumped, &[]).unwrap();
    assert_eq!(
        out[0].change.after.as_ref().unwrap().0,
        [Value::Int(1), Value::Text("HELLO7".into())]
    );
}

/// I2: a batch function's dry run uses the projected schema: a function reading the renamed
/// column loads, one reading the source's name fails its dry run.
#[tokio::test]
async fn batch_dry_run_uses_the_projected_schema() {
    let capture = MetricsCapture::new();
    let v1 = source_orders(1);
    let memo = BATCH.replace(r#"pl.col("note")"#, r#"pl.col("memo")"#);
    let step = load(
        &capture,
        &[spec("batch_dry_run_projected", &memo)],
        &projected(v1.clone()),
    )
    .expect("the dry run sees memo");
    let results = step.call_batch(0, &[projected_insert(&v1)], &[]).unwrap();
    assert_eq!(
        results[0].as_ref().unwrap()[0]
            .change
            .after
            .as_ref()
            .unwrap()
            .0[1],
        Value::Text("HELLO".into())
    );
    let err = load(
        &capture,
        &[spec("batch_dry_run_source_name", BATCH)],
        &projected(v1),
    )
    .err()
    .expect("note is not a column of the projected schema");
    assert!(
        err.to_string()
            .starts_with("pipelines[2].functions[0] (f): dry run on public.orders: "),
        "{err}"
    );
}

/// C1 (defence in depth): a batch call whose changes are of one table and version but differ
/// in their columns fails as a whole instead of framing them under one schema.
#[tokio::test]
async fn call_batch_refuses_mixed_shapes() {
    let capture = MetricsCapture::new();
    let v1 = orders(1, Some("text"));
    let step = load(
        &capture,
        &[spec("batch_mixed_shapes", BATCH)],
        &tables(Some(v1.clone())),
    )
    .unwrap();
    let renamed = Arc::new(TableSchema {
        columns: vec![
            col("id", "int8", false, Some(1)),
            col("label", "text", true, None),
        ],
        ..TableSchema::clone(&v1)
    });
    let changes = [
        insert(&v1, Some(Value::Text("a".into()))),
        insert(&renamed, Some(Value::Text("b".into()))),
    ];
    let err = step.call_batch(0, &changes, &[]).expect_err("refused");
    assert_eq!(
        err.message,
        "f: a batch call got changes of public.orders with different schemas (same version, \
         different columns: [note text] in the first change's only, [label text] in another's \
         only); refusing to frame them together"
    );
    // One shape at a time is fine.
    assert!(step.call_batch(0, &changes[..1], &[]).is_ok());
}

/// R35: a `columns` rule that cannot be applied to a table's latest schema (a mask naming a
/// column it does not have yet) does not stop the load. The table has no schema, the function
/// loads unchecked and degraded with a reason naming the pipeline, the function, the table and
/// the error (gauge 1); a function of another table is checked as usual. A later version the
/// rule applies to clears it through the normal re-check.
#[tokio::test]
async fn inapplicable_columns_rule_degrades_until_a_version_projects() {
    let capture = MetricsCapture::new();
    let mask = Arc::new(
        walle_transform::Transform::compile(
            &walle_transform::TransformConfig {
                columns: vec![walle_transform::ColumnRule {
                    tables: vec!["public.orders".into()],
                    mask: [("extra".to_owned(), walle_transform::MaskSpec::default())].into(),
                    ..Default::default()
                }],
                ..Default::default()
            },
            &[],
        )
        .unwrap(),
    );
    let tables = walle_python::step::project_tables(
        vec![
            table("public", "orders", Some(source_orders(1))),
            table("public", "items", Some(schema("items", 1, Some("text")))),
        ],
        &mask,
    );
    assert_eq!(tables[0].schema, None);
    assert_eq!(
        tables[0].unprojected.as_deref(),
        Some("mask names column extra, which public.orders does not have")
    );
    // Another table's function, `g` (so the gauge of `f` is its own).
    let items = UPPER
        .replace("OrdersChange", "ItemsChange")
        .replace("def f(", "def g(");
    let mut g = spec("inapplicable_rule_items", &items);
    g.function = "g".into();
    let step = load(
        &capture,
        &[spec("inapplicable_rule_orders", UPPER), g],
        &tables,
    )
    .expect("an inapplicable rule never stops the load");
    assert_eq!(
        step.degraded_reasons(),
        [
            "pipeline p, function f: not type checked: the columns rules cannot be applied to \
          public.orders: mask names column extra, which public.orders does not have"
        ]
    );
    assert_eq!(gauge(&capture).await, Some(1.0));
    // The items function runs, checked.
    let items_schema = schema("items", 1, Some("text"));
    let out = step
        .call(
            1,
            &insert(&items_schema, Some(Value::Text("ok".into()))),
            &[],
        )
        .unwrap();
    assert_eq!(note(&out), Value::Text("OK".into()));

    // Version 2 has `extra`: the rule applies, and the change reaches the step projected.
    let v2 = mask.project_schema(&source_orders(2)).unwrap();
    step.on_schema(&v2);
    assert!(
        step.degraded_reasons().is_empty(),
        "{:?}",
        step.degraded_reasons()
    );
}
