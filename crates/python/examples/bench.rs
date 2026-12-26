//! Plan 16c Task 1: local measurement of the in-process Python costs. Never run in CI; the
//! numbers go only in the decisions file, labelled with the machine. Run in release:
//!
//! ```sh
//! PYO3_PYTHON=$(uv python find 3.15) \
//! WALLE_BENCH_VENV=<venv with polars==2.2.*> \
//!   cargo run -p walle-python --features bench --release --example bench
//! ```
//!
//! The payload is a 12-column `public.orders` insert (int8, text, numeric, timestamptz, jsonb),
//! in batches of 1, 100 and 500. Each case runs `ITERATIONS` times after `WARMUP` and prints the
//! median and p99 per batch. The Python side is a stand-in for the SDK (frozen slotted
//! dataclasses); the conversions follow P13 and P15 as written in the decisions file.

use std::ffi::CString;
use std::hint::black_box;
use std::process::Command;
use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow_array::builder::{
    Decimal128Builder, Int64Builder, ListBuilder, StringBuilder, TimestampMicrosecondBuilder,
};
use arrow_array::cast::AsArray;
use arrow_array::types::{
    Decimal128Type, DecimalType, Int64Type, TimestampMicrosecondType, UInt32Type,
};
use arrow_array::{Array, ArrayRef, RecordBatch, UInt32Array};
use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use bytes::Bytes;
use chrono::{DateTime, FixedOffset, Utc};
use pyo3::prelude::*;
use pyo3::types::{PyBool, PyCapsule, PyDict, PyFloat, PyInt, PyList, PyString};
use pyo3_arrow::PyTable;
use walle_core::{Change, Op, Origin, Position, Row, SourceId, Value};

const ITERATIONS: usize = 300;
const WARMUP: usize = 20;
const SIZES: [usize; 3] = [1, 100, 500];
const IMPORT_RUNS: usize = 200;
const TASKS: usize = 8;

const COLUMNS: [(&str, &str); 12] = [
    ("id", "int8"),
    ("customer_id", "int8"),
    ("status", "text"),
    ("email", "text"),
    ("currency", "text"),
    ("total", "numeric"),
    ("discount", "numeric"),
    ("created_at", "timestamptz"),
    ("updated_at", "timestamptz"),
    ("shipping", "jsonb"),
    ("items", "jsonb"),
    ("note", "text"),
];

/// The user module: a stand-in for the SDK's change and `Out` classes, plus one function per API.
const USER_MODULE: &str = r#"
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from typing import Any
import polars as pl

@dataclass(frozen=True, slots=True)
class Insert:
    table: str
    namespace: str
    key: dict[str, Any]
    commit_ts: datetime | None
    output_index: int
    after: dict[str, Any]

@dataclass(frozen=True, slots=True)
class Out:
    change: Insert
    after: dict[str, Any] | None = None
    route: dict[str, Any] | None = None
    key: dict[str, Any] | None = None

def per_change(change: Insert) -> list[Out]:
    after = dict(change.after)
    after["total_cents"] = int(after["total"] * 100)
    return [Out(change, after=after)]

def per_batch(frame: pl.LazyFrame) -> pl.LazyFrame:
    return frame.with_columns((pl.col("total") * 100).alias("total_cents"))
"#;

fn main() -> PyResult<()> {
    if std::env::args().nth(1).as_deref() == Some("--import-once") {
        return import_once();
    }
    let started = Instant::now();
    let venv = std::env::var("WALLE_BENCH_VENV").expect("WALLE_BENCH_VENV: a venv with polars");
    Python::initialize();
    let module = Python::attach(|py| -> PyResult<Py<PyModule>> {
        add_site(py, &venv)?;
        Ok(load_user_module(py, "orders_fn")?.unbind())
    })?;
    let module = Arc::new(module);
    let version = Python::attach(|py| -> PyResult<String> {
        let sys = py.import("sys")?;
        let pl = py.import("polars")?;
        Ok(format!(
            "{} / polars {}",
            sys.getattr("version")?
                .extract::<String>()?
                .split(' ')
                .next()
                .unwrap_or("?"),
            pl.getattr("__version__")?.extract::<String>()?
        ))
    })?;
    println!("python {version}\n");
    println!("| case | batch | median | p99 | median per change |");
    println!("|---|---|---|---|---|");

    for &n in &SIZES {
        let changes = changes(n);
        report("row to Arrow", n, measure(|| to_batch(&changes)));
        let batch = to_batch(&changes);
        report("Arrow to row", n, measure(|| from_batch(&batch)));
        // Both APIs add `total_cents` to the 12 columns, one output per input, in order.
        Python::attach(|py| -> PyResult<()> {
            let rows = per_change_batch(py, &module, &changes)?;
            assert!(rows.len() == n && rows.iter().all(|r| r.0.len() == 13));
            assert_eq!(
                rows[n - 1].0[12],
                Value::Int(decimal_i128(match &rows[n - 1].0[5] {
                    Value::Decimal(s) => s,
                    _ => unreachable!(),
                }) as i64)
            );
            let rows = batch_call(py, &module, &changes)?;
            assert!(
                rows.len() == n
                    && rows
                        .iter()
                        .enumerate()
                        .all(|(i, (l, r))| *l as usize == i && r.0.len() == 13)
            );
            Ok(())
        })?;
        report(
            "per-change call (dicts both ways)",
            n,
            measure(|| Python::attach(|py| per_change_batch(py, &module, &changes).unwrap())),
        );
        report(
            "batch call (LazyFrame, one expression)",
            n,
            measure(|| Python::attach(|py| batch_call(py, &module, &changes).unwrap())),
        );
    }

    // Contention: 8 tokio tasks calling at once, each through spawn_blocking (one call = one
    // batch of 100). Each sample is one call's wall time, waiting for the lock included.
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(TASKS)
        .enable_all()
        .build()
        .unwrap();
    let changes = Arc::new(changes(100));
    for (name, batch_api) in [("per-change call", false), ("batch call", true)] {
        for tasks in [1, TASKS] {
            let samples = runtime.block_on(contended(&module, &changes, tasks, batch_api));
            report(&format!("{name}, {tasks} tasks at once"), 100, samples);
        }
    }

    // Import: a fresh process per sample, so every import is the first in its interpreter.
    let exe = std::env::current_exe().unwrap();
    let (mut polars, mut user) = (Vec::new(), Vec::new());
    for _ in 0..IMPORT_RUNS {
        let out = Command::new(&exe).arg("--import-once").output().unwrap();
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
        let text = String::from_utf8(out.stdout).unwrap();
        let mut it = text.split_whitespace().map(|s| s.parse::<u64>().unwrap());
        polars.push(Duration::from_nanos(it.next().unwrap()));
        user.push(Duration::from_nanos(it.next().unwrap()));
    }
    report("import polars (fresh interpreter)", 1, polars);
    report("import the user module (after polars)", 1, user);
    eprintln!("total {:?}", started.elapsed());
    Ok(())
}

/// Child mode: initialise, then time `import polars` and the user module's import, in ns.
fn import_once() -> PyResult<()> {
    let venv = std::env::var("WALLE_BENCH_VENV").unwrap();
    Python::initialize();
    Python::attach(|py| {
        add_site(py, &venv)?;
        let t = Instant::now();
        py.import("polars")?;
        let polars = t.elapsed();
        let t = Instant::now();
        load_user_module(py, "orders_fn")?;
        let user = t.elapsed();
        println!("{} {}", polars.as_nanos(), user.as_nanos());
        Ok(())
    })
}

fn add_site(py: Python<'_>, venv: &str) -> PyResult<()> {
    let site = format!("{venv}/lib/python3.15/site-packages");
    py.import("site")?.call_method1("addsitedir", (site,))?;
    Ok(())
}

fn load_user_module<'py>(py: Python<'py>, name: &str) -> PyResult<Bound<'py, PyModule>> {
    let code = CString::new(USER_MODULE).unwrap();
    let file = CString::new(format!("{name}.py")).unwrap();
    let name = CString::new(name).unwrap();
    PyModule::from_code(py, &code, &file, &name)
}

// ---- the payload ----

fn changes(n: usize) -> Vec<Change> {
    (0..n).map(|i| change(i as i64)).collect()
}

fn change(i: i64) -> Change {
    let shipping = serde_json::json!({
        "name": "Jane Doe", "line1": "12 Rua Augusta", "city": "Lisbon", "postcode": "1100-053",
        "country": "PT", "express": i % 2 == 0
    });
    let items = serde_json::json!([
        {"sku": "BOOK-0042", "qty": 1, "price": "18.90"},
        {"sku": "MUG-0007", "qty": 2, "price": "9.50"},
        {"sku": "PEN-0100", "qty": 3, "price": "1.25"}
    ]);
    let created = 1_765_000_000_000_000 + i * 1_000_000;
    let after = Row(vec![
        Value::Int(1_000_000 + i),
        Value::Int(77_000 + i % 50),
        Value::Text("paid".into()),
        Value::Text(format!("customer{i}@example.com")),
        Value::Text("EUR".into()),
        Value::Decimal(format!("{}.{:02}", 41 + i % 100, i % 100)),
        Value::Decimal("2.50".into()),
        Value::TimestampTz(created),
        Value::TimestampTz(created + 90_000_000),
        Value::Json(shipping),
        Value::Json(items),
        if i % 3 == 0 {
            Value::Null
        } else {
            Value::Text("leave at the door".into())
        },
    ]);
    Change {
        replay: None,
        output_index: 0,
        enriched: None,
        source_id: SourceId::from("main"),
        namespace: "public".into(),
        table: "orders".into(),
        op: Op::Insert,
        key: Row(vec![Value::Int(1_000_000 + i)]),
        before: None,
        after: Some(after),
        changed_cols: None,
        schema_version: 1,
        position: Position::from_bytes(Bytes::from(i.to_be_bytes().to_vec())),
        txn: None,
        origin: Origin::Stream,
        message: None,
        schema: None,
        trace: None,
        route: None,
    }
}

// ---- P13: Value <-> Python ----

fn to_py<'py>(
    py: Python<'py>,
    decimal: &Bound<'py, PyAny>,
    v: &Value,
) -> PyResult<Bound<'py, PyAny>> {
    Ok(match v {
        Value::Null => py.None().into_bound(py),
        Value::Bool(b) => PyBool::new(py, *b).to_owned().into_any(),
        Value::Int(i) => i.into_pyobject(py)?.into_any(),
        Value::Float(f) => f.into_pyobject(py)?.into_any(),
        Value::Decimal(s) => decimal.call1((s.as_str(),))?,
        Value::Text(s) => PyString::new(py, s).into_any(),
        Value::TimestampTz(us) => DateTime::<Utc>::from_timestamp_micros(*us)
            .unwrap()
            .into_pyobject(py)?
            .into_any(),
        Value::Json(j) => json_to_py(py, j)?,
        other => unimplemented!("not in the payload: {other:?}"),
    })
}

fn json_to_py<'py>(py: Python<'py>, j: &serde_json::Value) -> PyResult<Bound<'py, PyAny>> {
    Ok(match j {
        serde_json::Value::Null => py.None().into_bound(py),
        serde_json::Value::Bool(b) => PyBool::new(py, *b).to_owned().into_any(),
        serde_json::Value::Number(n) => match n.as_i64() {
            Some(i) => i.into_pyobject(py)?.into_any(),
            None => n.as_f64().unwrap().into_pyobject(py)?.into_any(),
        },
        serde_json::Value::String(s) => PyString::new(py, s).into_any(),
        serde_json::Value::Array(a) => PyList::new(
            py,
            a.iter()
                .map(|x| json_to_py(py, x))
                .collect::<PyResult<Vec<_>>>()?,
        )?
        .into_any(),
        serde_json::Value::Object(o) => {
            let d = PyDict::new(py);
            for (k, v) in o {
                d.set_item(k, json_to_py(py, v)?)?;
            }
            d.into_any()
        }
    })
}

/// Back from Python. The column's declared type picks the conversion; a value of another type
/// is the "cannot deliver" error of P13.
fn from_py(type_name: &str, o: &Bound<'_, PyAny>) -> PyResult<Value> {
    if o.is_none() {
        return Ok(Value::Null);
    }
    Ok(match type_name {
        "int8" => Value::Int(o.extract()?),
        "text" => Value::Text(o.extract()?),
        "numeric" => Value::Decimal(o.str()?.extract()?),
        "timestamptz" => {
            Value::TimestampTz(o.extract::<DateTime<FixedOffset>>()?.timestamp_micros())
        }
        "jsonb" => Value::Json(py_to_json(o)?),
        other => unimplemented!("{other}"),
    })
}

fn py_to_json(o: &Bound<'_, PyAny>) -> PyResult<serde_json::Value> {
    Ok(if o.is_none() {
        serde_json::Value::Null
    } else if let Ok(b) = o.cast::<PyBool>() {
        serde_json::Value::Bool(b.is_true())
    } else if o.cast::<PyInt>().is_ok() {
        serde_json::Value::from(o.extract::<i64>()?)
    } else if o.cast::<PyFloat>().is_ok() {
        serde_json::Value::from(o.extract::<f64>()?)
    } else if let Ok(s) = o.cast::<PyString>() {
        serde_json::Value::String(s.to_str()?.to_owned())
    } else if let Ok(l) = o.cast::<PyList>() {
        serde_json::Value::Array(l.iter().map(|x| py_to_json(&x)).collect::<PyResult<_>>()?)
    } else {
        let d = o.cast::<PyDict>()?;
        let mut m = serde_json::Map::new();
        for (k, v) in d.iter() {
            m.insert(k.extract()?, py_to_json(&v)?);
        }
        serde_json::Value::Object(m)
    })
}

/// One call per change under one lock acquisition, as the per-change API would run a batch.
fn per_change_batch(
    py: Python<'_>,
    module: &Py<PyModule>,
    changes: &[Change],
) -> PyResult<Vec<Row>> {
    let m = module.bind(py);
    let insert = m.getattr("Insert")?;
    let func = m.getattr("per_change")?;
    let decimal = py.import("decimal")?.getattr("Decimal")?;
    let mut rows = Vec::with_capacity(changes.len());
    for c in changes {
        let after = PyDict::new(py);
        for ((name, _), v) in COLUMNS.iter().zip(&c.after.as_ref().unwrap().0) {
            after.set_item(*name, to_py(py, &decimal, v)?)?;
        }
        let key = PyDict::new(py);
        key.set_item("id", to_py(py, &decimal, &c.key.0[0])?)?;
        let change = insert.call1((
            &c.table,
            &c.namespace,
            key,
            py.None(),
            c.output_index,
            after,
        ))?;
        let outs = func.call1((change,))?;
        for out in outs.cast::<PyList>()?.iter() {
            let after = out.getattr("after")?;
            let after = after.cast::<PyDict>()?;
            let mut row = Vec::with_capacity(after.len());
            for (k, v) in after.iter() {
                let name: &str = &k.extract::<String>()?;
                let ty = COLUMNS
                    .iter()
                    .find(|(n, _)| *n == name)
                    .map_or("int8", |(_, t)| *t);
                row.push(from_py(ty, &v)?);
            }
            rows.push(Row(row));
        }
    }
    Ok(rows)
}

// ---- P15: rows <-> Arrow ----

const DECIMAL_SCALE: i8 = 2;

fn schema() -> SchemaRef {
    let utc = Some("UTC".into());
    let mut fields: Vec<Field> = COLUMNS
        .iter()
        .map(|(name, ty)| {
            let dt = match *ty {
                "int8" => DataType::Int64,
                "text" | "jsonb" => DataType::Utf8,
                "numeric" => DataType::Decimal128(38, DECIMAL_SCALE),
                "timestamptz" => DataType::Timestamp(TimeUnit::Microsecond, utc.clone()),
                other => unimplemented!("{other}"),
            };
            Field::new(*name, dt, true)
        })
        .collect();
    fields.push(Field::new("_walle_row", DataType::UInt32, false));
    fields.push(Field::new("_walle_op", DataType::Utf8, false));
    fields.push(Field::new(
        "_walle_unchanged",
        DataType::List(Arc::new(Field::new_list_field(DataType::Utf8, true))),
        true,
    ));
    Arc::new(Schema::new(fields))
}

/// "41.07" at scale 2 -> 4107. Enough for the payload; Task 7 owns the real parser.
fn decimal_i128(s: &str) -> i128 {
    let (int, frac) = s.split_once('.').unwrap_or((s, ""));
    let mut frac = frac.to_owned();
    while frac.len() < DECIMAL_SCALE as usize {
        frac.push('0');
    }
    format!("{int}{frac}").parse().unwrap()
}

fn to_batch(changes: &[Change]) -> RecordBatch {
    let n = changes.len();
    let mut columns: Vec<ArrayRef> = Vec::with_capacity(COLUMNS.len() + 3);
    for (i, (_, ty)) in COLUMNS.iter().enumerate() {
        let values = changes.iter().map(|c| &c.after.as_ref().unwrap().0[i]);
        let array: ArrayRef = match *ty {
            "int8" => {
                let mut b = Int64Builder::with_capacity(n);
                values.for_each(|v| match v {
                    Value::Int(x) => b.append_value(*x),
                    _ => b.append_null(),
                });
                Arc::new(b.finish())
            }
            "text" | "jsonb" => {
                let mut b = StringBuilder::with_capacity(n, n * 32);
                values.for_each(|v| match v {
                    Value::Text(s) => b.append_value(s),
                    Value::Json(j) => b.append_value(serde_json::to_string(j).unwrap()),
                    _ => b.append_null(),
                });
                Arc::new(b.finish())
            }
            "numeric" => {
                let mut b = Decimal128Builder::with_capacity(n);
                values.for_each(|v| match v {
                    Value::Decimal(s) => b.append_value(decimal_i128(s)),
                    _ => b.append_null(),
                });
                Arc::new(
                    b.finish()
                        .with_precision_and_scale(38, DECIMAL_SCALE)
                        .unwrap(),
                )
            }
            "timestamptz" => {
                let mut b = TimestampMicrosecondBuilder::with_capacity(n);
                values.for_each(|v| match v {
                    Value::TimestampTz(x) => b.append_value(*x),
                    _ => b.append_null(),
                });
                Arc::new(b.finish().with_timezone("UTC"))
            }
            other => unimplemented!("{other}"),
        };
        columns.push(array);
    }
    columns.push(Arc::new(UInt32Array::from_iter_values(0..n as u32)));
    let mut op = StringBuilder::with_capacity(n, n * 6);
    let mut unchanged = ListBuilder::new(StringBuilder::new());
    for _ in changes {
        op.append_value("insert");
        unchanged.append(true);
    }
    columns.push(Arc::new(op.finish()));
    columns.push(Arc::new(unchanged.finish()));
    RecordBatch::try_new(schema(), columns).unwrap()
}

/// Output frame back to `(_walle_row, Row)`; extra columns are read by their Arrow type.
fn from_batch(batch: &RecordBatch) -> Vec<(u32, Row)> {
    let lineage = batch
        .column_by_name("_walle_row")
        .unwrap()
        .as_primitive::<UInt32Type>()
        .clone();
    let data: Vec<(usize, &ArrayRef)> = batch
        .schema()
        .fields()
        .iter()
        .enumerate()
        .filter(|(_, f)| !f.name().starts_with("_walle_"))
        .map(|(i, _)| (i, batch.column(i)))
        .collect();
    let mut out = Vec::with_capacity(batch.num_rows());
    for r in 0..batch.num_rows() {
        let mut row = Vec::with_capacity(data.len());
        for (_, col) in &data {
            if col.is_null(r) {
                row.push(Value::Null);
                continue;
            }
            row.push(match col.data_type() {
                DataType::Int64 => Value::Int(col.as_primitive::<Int64Type>().value(r)),
                DataType::Utf8 => Value::Text(col.as_string::<i32>().value(r).to_owned()),
                DataType::Utf8View => Value::Text(col.as_string_view().value(r).to_owned()),
                DataType::LargeUtf8 => Value::Text(col.as_string::<i64>().value(r).to_owned()),
                DataType::Decimal128(_, s) => {
                    let raw = col.as_primitive::<Decimal128Type>().value(r);
                    Value::Decimal(Decimal128Type::format_decimal(raw, 38, *s))
                }
                DataType::Timestamp(TimeUnit::Microsecond, _) => {
                    Value::TimestampTz(col.as_primitive::<TimestampMicrosecondType>().value(r))
                }
                other => unimplemented!("{other}"),
            });
        }
        out.push((lineage.value(r), Row(row)));
    }
    out
}

/// Rows to Arrow, Arrow to Polars through the PyCapsule stream, the user's LazyFrame function,
/// `collect`, and back through the PyCapsule stream to rows.
fn batch_call(
    py: Python<'_>,
    module: &Py<PyModule>,
    changes: &[Change],
) -> PyResult<Vec<(u32, Row)>> {
    let batch = to_batch(changes);
    let schema = batch.schema();
    let table = Bound::new(py, PyTable::try_new(vec![batch], schema)?)?;
    let pl = py.import("polars")?;
    let frame = pl
        .getattr("DataFrame")?
        .call1((table,))?
        .call_method0("lazy")?;
    let out = module.bind(py).getattr("per_batch")?.call1((frame,))?;
    let df = out.call_method0("collect")?;
    let capsule = df.call_method0("__arrow_c_stream__")?;
    let table = PyTable::from_arrow_pycapsule(capsule.cast::<PyCapsule>()?)?;
    let (batches, _) = table.into_inner();
    Ok(batches.iter().flat_map(from_batch).collect())
}

async fn contended(
    module: &Arc<Py<PyModule>>,
    changes: &Arc<Vec<Change>>,
    tasks: usize,
    batch_api: bool,
) -> Vec<Duration> {
    let per_task = ITERATIONS.div_ceil(tasks).max(WARMUP);
    let handles: Vec<_> = (0..tasks)
        .map(|_| {
            let (module, changes) = (module.clone(), changes.clone());
            tokio::spawn(async move {
                let mut samples = Vec::with_capacity(per_task);
                for i in 0..per_task + WARMUP {
                    let (module, changes) = (module.clone(), changes.clone());
                    let t = Instant::now();
                    tokio::task::spawn_blocking(move || {
                        Python::attach(|py| {
                            if batch_api {
                                drop(batch_call(py, &module, &changes).unwrap());
                            } else {
                                drop(per_change_batch(py, &module, &changes).unwrap());
                            }
                        })
                    })
                    .await
                    .unwrap();
                    if i >= WARMUP {
                        samples.push(t.elapsed());
                    }
                }
                samples
            })
        })
        .collect();
    let mut all = Vec::new();
    for h in handles {
        all.extend(h.await.unwrap());
    }
    all
}

// ---- stats ----

fn measure<T>(mut f: impl FnMut() -> T) -> Vec<Duration> {
    for _ in 0..WARMUP {
        black_box(f());
    }
    (0..ITERATIONS)
        .map(|_| {
            let t = Instant::now();
            black_box(f());
            t.elapsed()
        })
        .collect()
}

fn report(case: &str, n: usize, mut s: Vec<Duration>) {
    s.sort();
    let median = s[s.len() / 2];
    let p99 = s[(s.len() * 99).div_ceil(100) - 1];
    println!(
        "| {case} | {n} | {} | {} | {} |",
        fmt(median),
        fmt(p99),
        fmt(median / n as u32)
    );
}

fn fmt(d: Duration) -> String {
    let us = d.as_secs_f64() * 1e6;
    if us >= 1000.0 {
        format!("{:.2} ms", us / 1000.0)
    } else {
        format!("{us:.1} µs")
    }
}
