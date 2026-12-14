//! The value mapping between walle's rows and Python (P13), and the runtime checks on a
//! per-change function's outputs (R14).
//!
//! ty catches honest mistakes at load, but `typing.Any`, `typing.cast` and friends escape it, so
//! these checks are the safety boundary: an output that walle cannot deliver as the table's types
//! say fails the change (stage `python`) before anything is delivered.
//!
//! Every function here runs attached to the interpreter, and every error is a message without the
//! offending value (as the built-ins' messages: a value can be personal data).

use std::sync::Arc;

use bytes::Bytes;
use chrono::{DateTime, Datelike, NaiveDate, Timelike};
use pyo3::prelude::*;
use pyo3::sync::PyOnceLock;
use pyo3::types::{
    PyBool, PyBytes, PyDate, PyDateAccess, PyDateTime, PyDelta, PyDeltaAccess, PyDict, PyFloat,
    PyInt, PyList, PyString, PyTime, PyTimeAccess, PyType, PyTzInfo,
};
use walle_core::schema::{Column, TableSchema};
use walle_core::{Change, Op, Row, Value};

use crate::stubs::{ValueKind, column_kind, toastable};

const DAY_MICROS: i64 = 86_400_000_000;
/// `NaiveDate::num_days_from_ce` of 1970-01-01.
const EPOCH_DAYS_FROM_CE: i32 = 719_163;
/// Deeper JSON or list values are refused: a list that holds itself would recurse forever.
const MAX_DEPTH: usize = 64;

static DECIMAL: PyOnceLock<Py<PyType>> = PyOnceLock::new();
static UUID: PyOnceLock<Py<PyType>> = PyOnceLock::new();
static FORMAT: PyOnceLock<Py<PyAny>> = PyOnceLock::new();
static UNCHANGED: PyOnceLock<Py<PyAny>> = PyOnceLock::new();
static JSON_NULL: PyOnceLock<Py<PyAny>> = PyOnceLock::new();
static END_OF_DAY: PyOnceLock<Py<PyType>> = PyOnceLock::new();
static INFINITY: PyOnceLock<Py<PyAny>> = PyOnceLock::new();
static NEG_INFINITY: PyOnceLock<Py<PyAny>> = PyOnceLock::new();

/// `walle.UNCHANGED`.
pub(crate) fn unchanged(py: Python<'_>) -> PyResult<&Bound<'_, PyAny>> {
    UNCHANGED.import(py, "walle", "UNCHANGED")
}

/// `walle.JSON_NULL` (R16).
pub(crate) fn json_null(py: Python<'_>) -> PyResult<&Bound<'_, PyAny>> {
    JSON_NULL.import(py, "walle", "JSON_NULL")
}

fn py_err(e: PyErr) -> String {
    e.to_string()
}

// ---------------------------------------------------------------------------------------------
// walle -> Python
// ---------------------------------------------------------------------------------------------

/// `value` as its Python value (P13); time 24:00:00 is `walle.EndOfDay` (R22). Errors: a value
/// Python cannot represent (a date or timestamp outside years 1 to 9999, a time outside a day).
pub(crate) fn to_py<'py>(py: Python<'py>, value: &Value) -> Result<Bound<'py, PyAny>, String> {
    Ok(match value {
        Value::Null => py.None().into_bound(py),
        Value::Bool(b) => PyBool::new(py, *b).to_owned().into_any(),
        Value::Int(i) => PyInt::new(py, *i).into_any(),
        Value::Float(f) => PyFloat::new(py, *f).into_any(),
        Value::Decimal(d) => DECIMAL
            .import(py, "decimal", "Decimal")
            .and_then(|c| c.call1((d.as_str(),)))
            .map_err(py_err)?,
        Value::Text(t) => PyString::new(py, t).into_any(),
        Value::Bytes(b) => PyBytes::new(py, b).into_any(),
        // A top-level (or array element) JSON null is `JSON_NULL`, never `None`, which is SQL
        // NULL (R16); nulls nested inside JSON stay `None`.
        Value::Json(serde_json::Value::Null) => json_null(py).map_err(py_err)?.clone(),
        Value::Json(j) => json_to_py(py, j)?,
        // ±infinity are `walle.INFINITY` / `walle.NEG_INFINITY` (R23); `datetime.max` and friends
        // are ordinary values.
        Value::Timestamp(i64::MAX) | Value::TimestampTz(i64::MAX) | Value::Date(i32::MAX) => {
            infinity(py, true)?.clone()
        }
        Value::Timestamp(i64::MIN) | Value::TimestampTz(i64::MIN) | Value::Date(i32::MIN) => {
            infinity(py, false)?.clone()
        }
        Value::Timestamp(t) => datetime(py, *t, false)?.into_any(),
        Value::TimestampTz(t) => datetime(py, *t, true)?.into_any(),
        Value::Date(d) => date(py, *d)?.into_any(),
        // 24:00:00 is `walle.END_OF_DAY`, a timetz's with its offset (R22): `time` cannot hold it.
        Value::Time(DAY_MICROS) => end_of_day(py)?.call0().map_err(py_err)?,
        Value::Time(t) => time(py, *t, None)?.into_any(),
        Value::TimeTz {
            micros: DAY_MICROS,
            offset_secs,
        } => {
            let offset = PyDelta::new(py, 0, *offset_secs, 0, true).map_err(py_err)?;
            end_of_day(py)?.call1((offset,)).map_err(py_err)?
        }
        Value::TimeTz {
            micros,
            offset_secs,
        } => {
            let offset = PyDelta::new(py, 0, *offset_secs, 0, true).map_err(py_err)?;
            let tz = PyTzInfo::fixed_offset(py, offset).map_err(py_err)?;
            time(py, *micros, Some(&tz))?.into_any()
        }
        Value::Uuid(u) => {
            let kwargs = PyDict::new(py);
            kwargs
                .set_item("bytes", PyBytes::new(py, u))
                .map_err(py_err)?;
            UUID.import(py, "uuid", "UUID")
                .and_then(|c| c.call((), Some(&kwargs)))
                .map_err(py_err)?
        }
        Value::Array(items) => {
            let items = items
                .iter()
                .map(|v| to_py(py, v))
                .collect::<Result<Vec<_>, _>>()?;
            PyList::new(py, items).map_err(py_err)?.into_any()
        }
    })
}

fn json_to_py<'py>(py: Python<'py>, json: &serde_json::Value) -> Result<Bound<'py, PyAny>, String> {
    use serde_json::Value as J;
    Ok(match json {
        J::Null => py.None().into_bound(py),
        J::Bool(b) => PyBool::new(py, *b).to_owned().into_any(),
        J::Number(n) => match (n.as_i64(), n.as_u64()) {
            (Some(i), _) => PyInt::new(py, i).into_any(),
            (None, Some(u)) => PyInt::new(py, u).into_any(),
            _ => PyFloat::new(py, n.as_f64().unwrap_or(f64::NAN)).into_any(),
        },
        J::String(s) => PyString::new(py, s).into_any(),
        J::Array(items) => {
            let items = items
                .iter()
                .map(|v| json_to_py(py, v))
                .collect::<Result<Vec<_>, _>>()?;
            PyList::new(py, items).map_err(py_err)?.into_any()
        }
        J::Object(map) => {
            let dict = PyDict::new(py);
            for (k, v) in map {
                dict.set_item(k, json_to_py(py, v)?).map_err(py_err)?;
            }
            dict.into_any()
        }
    })
}

/// A finite timestamp (microseconds since the epoch) as a `datetime`, aware in UTC when `utc`.
pub(crate) fn datetime(
    py: Python<'_>,
    micros: i64,
    utc: bool,
) -> Result<Bound<'_, PyDateTime>, String> {
    let tz = match utc {
        true => Some(PyTzInfo::utc(py).map_err(py_err)?.to_owned()),
        false => None,
    };
    let tz = tz.as_ref();
    let t = DateTime::from_timestamp_micros(micros)
        .filter(|t| (1..=9999).contains(&t.year()))
        .ok_or("timestamp out of range for Python")?;
    PyDateTime::new(
        py,
        t.year(),
        t.month() as u8,
        t.day() as u8,
        t.hour() as u8,
        t.minute() as u8,
        t.second() as u8,
        t.timestamp_subsec_micros(),
        tz,
    )
    .map_err(py_err)
}

fn date(py: Python<'_>, days: i32) -> Result<Bound<'_, PyDate>, String> {
    let d = days
        .checked_add(EPOCH_DAYS_FROM_CE)
        .and_then(NaiveDate::from_num_days_from_ce_opt)
        .filter(|d| (1..=9999).contains(&d.year()))
        .ok_or("date out of range for Python")?;
    PyDate::new(py, d.year(), d.month() as u8, d.day() as u8).map_err(py_err)
}

/// `walle.INFINITY` (`positive`) or `walle.NEG_INFINITY`.
fn infinity(py: Python<'_>, positive: bool) -> Result<&Bound<'_, PyAny>, String> {
    match positive {
        true => INFINITY.import(py, "walle", "INFINITY"),
        false => NEG_INFINITY.import(py, "walle", "NEG_INFINITY"),
    }
    .map_err(py_err)
}

/// `walle.EndOfDay`.
fn end_of_day(py: Python<'_>) -> Result<&Bound<'_, PyType>, String> {
    END_OF_DAY.import(py, "walle", "EndOfDay").map_err(py_err)
}

/// A time of day (microseconds since midnight, below 24:00:00, which the caller maps to
/// `EndOfDay`).
fn time<'py>(
    py: Python<'py>,
    micros: i64,
    tz: Option<&Bound<'py, PyTzInfo>>,
) -> Result<Bound<'py, PyTime>, String> {
    if !(0..DAY_MICROS).contains(&micros) {
        return Err("time out of range for Python".to_owned());
    }
    let secs = micros / 1_000_000;
    PyTime::new(
        py,
        (secs / 3600) as u8,
        (secs / 60 % 60) as u8,
        (secs % 60) as u8,
        (micros % 1_000_000) as u32,
        tz,
    )
    .map_err(py_err)
}

/// The key columns of `schema`, in key order.
pub(crate) fn key_columns(schema: &TableSchema) -> Vec<&Column> {
    let mut keyed: Vec<&Column> = schema
        .columns
        .iter()
        .filter(|c| c.key_ordinal.is_some())
        .collect();
    keyed.sort_by_key(|c| c.key_ordinal);
    keyed
}

/// Schema indexes of the key columns, in key order.
fn key_indexes(schema: &TableSchema) -> Vec<usize> {
    let mut keyed: Vec<(u16, usize)> = schema
        .columns
        .iter()
        .enumerate()
        .filter_map(|(i, c)| c.key_ordinal.map(|o| (o, i)))
        .collect();
    keyed.sort_unstable();
    keyed.into_iter().map(|(_, i)| i).collect()
}

/// `row` as a dict over `names`; a column whose `unchanged` flag is set is `walle.UNCHANGED`.
fn row_dict<'py>(
    py: Python<'py>,
    names: &[&str],
    row: &Row,
    unchanged: Option<&[bool]>,
    what: &str,
) -> Result<Bound<'py, PyDict>, String> {
    if row.0.len() != names.len() {
        return Err(format!(
            "the {what} has {} values for {} columns",
            row.0.len(),
            names.len()
        ));
    }
    let marker = self::unchanged(py).map_err(py_err)?;
    let dict = PyDict::new(py);
    for (i, (name, value)) in names.iter().zip(&row.0).enumerate() {
        let value = match unchanged.is_some_and(|u| u[i]) {
            true => marker.clone(),
            false => to_py(py, value).map_err(|e| format!("column {name}: {e}"))?,
        };
        dict.set_item(*name, value).map_err(py_err)?;
    }
    Ok(dict)
}

/// `change` as the SDK's change object of `class` (`Insert`, `Read`, `Update` or `Delete`,
/// P12): `key` a dict of the key columns; `after` the row, with an update's unchanged TOAST
/// columns (those `changed_cols` leaves out) as `walle.UNCHANGED` (R9); `before` the old row
/// when the change has one (the source sent it), else `None` (R19: never a key built from the
/// new key). As the stubs type it, `before` is the full row under `full_identity` (REPLICA
/// IDENTITY FULL) and the old row's key columns otherwise.
pub(crate) fn change_to_py<'py>(
    py: Python<'py>,
    class: &Bound<'py, PyType>,
    change: &Change,
    schema: &TableSchema,
    full_identity: bool,
) -> Result<Bound<'py, PyAny>, String> {
    let names: Vec<&str> = schema.columns.iter().map(|c| c.name.as_str()).collect();
    let key_names: Vec<&str> = key_columns(schema)
        .iter()
        .map(|c| c.name.as_str())
        .collect();
    let kwargs = PyDict::new(py);
    let set = |k: &str, v: Bound<'py, PyAny>| kwargs.set_item(k, v).map_err(py_err);
    set("table", PyString::new(py, &change.table).into_any())?;
    set("namespace", PyString::new(py, &change.namespace).into_any())?;
    set(
        "key",
        row_dict(py, &key_names, &change.key, None, "key")?.into_any(),
    )?;
    let commit_ts = match &change.txn {
        Some(txn) => datetime(py, txn.commit_ts, true)
            .map_err(|e| format!("commit_ts: {e}"))?
            .into_any(),
        None => py.None().into_bound(py),
    };
    set("commit_ts", commit_ts)?;
    set(
        "output_index",
        PyInt::new(py, change.output_index).into_any(),
    )?;
    if change.op != Op::Delete {
        let after = change
            .after
            .as_ref()
            .ok_or("the change has no after image")?;
        let unchanged = match (change.op, &change.changed_cols) {
            (Op::Update, Some(changed)) => {
                let mut flags = vec![true; names.len()];
                for &c in changed {
                    if let Some(flag) = flags.get_mut(usize::from(c)) {
                        *flag = false;
                    }
                }
                Some(flags)
            }
            _ => None,
        };
        set(
            "after",
            row_dict(py, &names, after, unchanged.as_deref(), "after image")?.into_any(),
        )?;
    }
    if matches!(change.op, Op::Update | Op::Delete) {
        let before = match &change.before {
            // A schema with no key (the worker's positional fallback) has no key-only form; its
            // stubs are `object`-typed, so the full old row.
            Some(before) if full_identity || key_indexes(schema).is_empty() => {
                row_dict(py, &names, before, None, "before image")?.into_any()
            }
            // The stubs type `before` key-only without REPLICA IDENTITY FULL: the key columns of
            // the old row.
            Some(before) => {
                if before.0.len() != names.len() {
                    return Err(format!(
                        "the before image has {} values for {} columns",
                        before.0.len(),
                        names.len()
                    ));
                }
                let key = Row(key_indexes(schema)
                    .into_iter()
                    .map(|i| before.0[i].clone())
                    .collect());
                row_dict(py, &key_names, &key, None, "key")?.into_any()
            }
            None => py.None().into_bound(py),
        };
        set("before", before)?;
    }
    class.call((), Some(&kwargs)).map_err(py_err)
}

// ---------------------------------------------------------------------------------------------
// Python -> walle
// ---------------------------------------------------------------------------------------------

/// Bounds of an integer column, by its Postgres type.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Ints {
    min: i64,
    max: i64,
    name: &'static str,
}

/// Checks an int output value against an integer column's range (`int2`, `int4`, `oid`).
pub(crate) fn int_fits(type_name: &str, value: i64, column: &str) -> Result<(), String> {
    match Ints::of(type_name) {
        Some(range) if !(range.min..=range.max).contains(&value) => Err(format!(
            "column {column}: int out of the {} range",
            range.name
        )),
        _ => Ok(()),
    }
}

impl Ints {
    fn of(type_name: &str) -> Option<Self> {
        let (min, max) = match type_name {
            "int2" => (i64::from(i16::MIN), i64::from(i16::MAX)),
            "int4" => (i64::from(i32::MIN), i64::from(i32::MAX)),
            "int8" => (i64::MIN, i64::MAX),
            "oid" => (0, i64::from(u32::MAX)),
            _ => return None,
        };
        Some(Self {
            min,
            max,
            name: match type_name {
                "int2" => "int2",
                "int4" => "int4",
                "int8" => "int8",
                _ => "oid",
            },
        })
    }
}

/// One value kind a column takes, with an integer column's bounds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Want {
    kind: ValueKind,
    ints: Option<Ints>,
}

impl Want {
    fn kind(kind: ValueKind) -> Self {
        Want { kind, ints: None }
    }
}

/// What a column's values must be, from its type name.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Expect {
    /// A column new in the output: any supported value, a list a flat array of one type.
    New,
    /// A column of the input with no type to check (computed, or positional): any supported
    /// value; a dict or list is JSON, unless the input's value in that column is an array.
    Any,
    Scalar(Want),
    /// A list (nested lists are more dimensions) of elements of the kind, or `None`.
    Array(Want),
}

impl Expect {
    /// By [`column_kind`], which the stubs type columns by too (R17, R20): a computed column
    /// takes any supported value.
    pub(crate) fn of(type_name: &str) -> Self {
        let want = |t: &str| {
            column_kind(t).map(|kind| Want {
                kind,
                ints: Ints::of(t),
            })
        };
        match type_name.strip_prefix('_') {
            // An untyped array column: lists are arrays, by the input's hint.
            Some(element) => want(element).map_or(Self::Any, Self::Array),
            None => want(type_name).map_or(Self::Any, Self::Scalar),
        }
    }
}

/// The Python type a column of `kind` takes, as the error messages name it.
fn expected(kind: ValueKind) -> &'static str {
    match kind {
        ValueKind::Json => "JSON",
        ValueKind::Date => "date",
        ValueKind::Timestamp => "naive datetime",
        ValueKind::TimestampTz => "aware datetime",
        ValueKind::Time => "naive time",
        ValueKind::TimeTz => "aware time",
        other => other.python(),
    }
}

/// The supported Python types of an output value (P13).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PyKind {
    None,
    /// `walle.JSON_NULL` (R16).
    JsonNull,
    Bool,
    Int,
    Float,
    Decimal,
    Str,
    Bytes,
    Dict,
    List,
    DateTime {
        aware: bool,
    },
    Date,
    Time {
        aware: bool,
    },
    /// `walle.INFINITY` / `walle.NEG_INFINITY` (R23).
    Infinity {
        positive: bool,
    },
    /// `walle.EndOfDay`: 24:00:00, aware when it has an offset (R22).
    EndOfDay {
        aware: bool,
    },
    Uuid,
}

/// The kind of `v`, or `None` for a type walle cannot deliver.
fn classify(v: &Bound<'_, PyAny>) -> Result<Option<PyKind>, String> {
    let py = v.py();
    Ok(Some(if v.is_none() {
        PyKind::None
    } else if v.is(json_null(py).map_err(py_err)?) {
        PyKind::JsonNull
    } else if v.is(infinity(py, true)?) {
        PyKind::Infinity { positive: true }
    } else if v.is(infinity(py, false)?) {
        PyKind::Infinity { positive: false }
    } else if v.is_instance_of::<PyBool>() {
        PyKind::Bool
    } else if v.is_instance_of::<PyInt>() {
        PyKind::Int
    } else if v.is_instance_of::<PyFloat>() {
        PyKind::Float
    } else if v.is_instance_of::<PyString>() {
        PyKind::Str
    } else if v.is_instance_of::<PyBytes>() {
        PyKind::Bytes
    } else if v.is_instance_of::<PyDateTime>() {
        PyKind::DateTime {
            aware: !v.call_method0("utcoffset").map_err(py_err)?.is_none(),
        }
    } else if v.is_instance_of::<PyDate>() {
        PyKind::Date
    } else if v.is_instance(end_of_day(py)?).map_err(py_err)? {
        PyKind::EndOfDay {
            aware: !v.getattr("utcoffset").map_err(py_err)?.is_none(),
        }
    } else if v.is_instance_of::<PyTime>() {
        PyKind::Time {
            aware: !v.call_method0("utcoffset").map_err(py_err)?.is_none(),
        }
    } else if v.is_instance_of::<PyDict>() {
        PyKind::Dict
    } else if v.is_instance_of::<PyList>() {
        PyKind::List
    } else if v
        .is_instance(DECIMAL.import(py, "decimal", "Decimal").map_err(py_err)?)
        .map_err(py_err)?
    {
        PyKind::Decimal
    } else if v
        .is_instance(UUID.import(py, "uuid", "UUID").map_err(py_err)?)
        .map_err(py_err)?
    {
        PyKind::Uuid
    } else {
        return Ok(None);
    }))
}

/// `type(v).__name__`, or for a datetime or time whether it is naive or aware.
fn describe(v: &Bound<'_, PyAny>, kind: Option<PyKind>) -> String {
    match kind {
        Some(PyKind::DateTime { aware }) => naive_or_aware(aware, "datetime"),
        Some(PyKind::Time { aware }) => naive_or_aware(aware, "time"),
        _ => type_name(v),
    }
}

fn naive_or_aware(aware: bool, what: &str) -> String {
    format!("{} {what}", if aware { "aware" } else { "naive" })
}

/// `type(v).__name__`.
pub(crate) fn type_name(v: &Bound<'_, PyAny>) -> String {
    v.get_type()
        .name()
        .map_or_else(|_| "object".to_owned(), |n| n.to_string())
}

fn unsupported(v: &Bound<'_, PyAny>, column: &str) -> String {
    format!("cannot deliver {} in column {column}", type_name(v))
}

fn mismatch(column: &str, want: &str, v: &Bound<'_, PyAny>, kind: Option<PyKind>) -> String {
    format!("column {column} expects {want}, got {}", describe(v, kind))
}

/// An output value `v` (not `None`, not `UNCHANGED`: the caller handles those) of a column that
/// takes `expect`, as a `Value`.
/// `hint` is the input's value in the column, for an untyped one ([`Expect::Any`]).
pub(crate) fn from_py(
    v: &Bound<'_, PyAny>,
    expect: Expect,
    column: &str,
    hint: Option<&Value>,
) -> Result<Value, String> {
    let kind = classify(v)?.ok_or_else(|| unsupported(v, column))?;
    match expect {
        Expect::New => infer(v, kind, column),
        Expect::Any => untyped(v, kind, column, hint, 0),
        Expect::Scalar(want) => scalar(v, kind, want, column, 0),
        Expect::Array(element) => array(v, kind, element, column, 0),
    }
}

/// The kind a value of a column with no walle type takes from its own Python type.
fn inferred(kind: PyKind) -> Option<ValueKind> {
    Some(match kind {
        // An infinity is a date's or a timestamp's: only a column's type (or hint) tells which.
        PyKind::None | PyKind::List | PyKind::Infinity { .. } => return None,
        PyKind::JsonNull | PyKind::Dict => ValueKind::Json,
        PyKind::Bool => ValueKind::Bool,
        PyKind::Int => ValueKind::Int,
        PyKind::Float => ValueKind::Float,
        PyKind::Decimal => ValueKind::Decimal,
        PyKind::Str => ValueKind::Text,
        PyKind::Bytes => ValueKind::Bytes,
        PyKind::DateTime { aware: false } => ValueKind::Timestamp,
        PyKind::DateTime { aware: true } => ValueKind::TimestampTz,
        PyKind::Date => ValueKind::Date,
        PyKind::Time { aware: false } => ValueKind::Time,
        PyKind::Time { aware: true } | PyKind::EndOfDay { aware: true } => ValueKind::TimeTz,
        PyKind::EndOfDay { aware: false } => ValueKind::Time,
        PyKind::Uuid => ValueKind::Uuid,
    })
}

/// A value of an input column with no type to check (computed, or of a positional schema), by
/// its Python type. A dict or list is JSON (a computed column's CEL lists and maps are), unless
/// the input held an array there (a positional schema's Postgres array): then a list is an
/// array again, nested lists its dimensions.
fn untyped(
    v: &Bound<'_, PyAny>,
    kind: PyKind,
    column: &str,
    hint: Option<&Value>,
    depth: usize,
) -> Result<Value, String> {
    if depth >= MAX_DEPTH {
        return Err(too_deep(column));
    }
    // The Python kinds a JSON value comes back as (P13); a datetime, Decimal, bytes, UUID, date
    // or time is never JSON, whatever the input held.
    let jsonable = matches!(
        kind,
        PyKind::Bool
            | PyKind::Int
            | PyKind::Float
            | PyKind::Str
            | PyKind::List
            | PyKind::Dict
            | PyKind::JsonNull
    );
    match (kind, hint) {
        (PyKind::None, _) => Ok(Value::Null),
        (_, Some(Value::Json(_))) if jsonable => {
            scalar(v, kind, Want::kind(ValueKind::Json), column, depth)
        }
        (PyKind::Dict | PyKind::JsonNull, _) => {
            scalar(v, kind, Want::kind(ValueKind::Json), column, depth)
        }
        (PyKind::List, Some(Value::Array(inputs))) => {
            // Each element is hinted by the input's element at its position, else by the
            // input's first non-null element, so a `jsonb[]` element stays JSON and a JSON list
            // element gains no dimension.
            let fallback = inputs.iter().find(|v| !matches!(v, Value::Null));
            let list = v.cast::<PyList>().map_err(|e| e.to_string())?;
            let mut values = Vec::with_capacity(list.len());
            for (i, item) in list.iter().enumerate() {
                let item_kind = classify(&item)?.ok_or_else(|| unsupported(&item, column))?;
                let item_hint = inputs
                    .get(i)
                    .filter(|v| !matches!(v, Value::Null))
                    .or(fallback);
                values.push(untyped(&item, item_kind, column, item_hint, depth + 1)?);
            }
            Ok(Value::Array(values))
        }
        (PyKind::List, _) => scalar(v, kind, Want::kind(ValueKind::Json), column, depth),
        // An infinity is the input's kind of infinity: a date or a timestamp.
        (PyKind::Infinity { .. }, Some(Value::Timestamp(_))) => {
            scalar(v, kind, Want::kind(ValueKind::Timestamp), column, depth)
        }
        (PyKind::Infinity { .. }, Some(Value::TimestampTz(_))) => {
            scalar(v, kind, Want::kind(ValueKind::TimestampTz), column, depth)
        }
        (PyKind::Infinity { .. }, Some(Value::Date(_))) => {
            scalar(v, kind, Want::kind(ValueKind::Date), column, depth)
        }
        (PyKind::Infinity { .. }, _) => Err(no_infinity_kind(column)),
        _ => {
            let want = inferred(kind).expect("a scalar kind");
            scalar(v, kind, Want::kind(want), column, depth)
        }
    }
}

/// `v` as the value of its own Python type: a column new in the output. A
/// list there is a flat array of one type (nulls allowed): with no column type, walle cannot
/// tell a JSON array from a Postgres array, or check a nested one's shape.
fn infer(v: &Bound<'_, PyAny>, kind: PyKind, column: &str) -> Result<Value, String> {
    if kind == PyKind::None {
        return Ok(Value::Null);
    }
    if let Some(want) = inferred(kind) {
        return scalar(v, kind, Want::kind(want), column, 0);
    }
    if matches!(kind, PyKind::Infinity { .. }) {
        return Err(no_infinity_kind(column));
    }
    let list = v.cast::<PyList>().map_err(|e| e.to_string())?;
    let mut values = Vec::with_capacity(list.len());
    let mut first: Option<(ValueKind, String)> = None;
    for item in list.iter() {
        let item_kind = classify(&item)?.ok_or_else(|| unsupported(&item, column))?;
        if item_kind == PyKind::None {
            values.push(Value::Null);
            continue;
        }
        if matches!(item_kind, PyKind::Infinity { .. }) {
            return Err(no_infinity_kind(column));
        }
        let Some(want) = inferred(item_kind) else {
            return Err(format!(
                "column {column}: a list in a new column must be flat (nest lists in a typed array column)"
            ));
        };
        match &first {
            None => first = Some((want, describe(&item, Some(item_kind)))),
            Some((k, name)) if *k != want => {
                return Err(format!(
                    "column {column}: a list in a new column must hold one type, got {name} and {}",
                    describe(&item, Some(item_kind))
                ));
            }
            Some(_) => {}
        }
        values.push(scalar(&item, item_kind, Want::kind(want), column, 1)?);
    }
    Ok(Value::Array(values))
}

fn array(
    v: &Bound<'_, PyAny>,
    kind: PyKind,
    element: Want,
    column: &str,
    depth: usize,
) -> Result<Value, String> {
    if kind != PyKind::List {
        return Err(mismatch(column, "list", v, Some(kind)));
    }
    if depth >= MAX_DEPTH {
        return Err(too_deep(column));
    }
    let list = v.cast::<PyList>().map_err(|e| e.to_string())?;
    let mut values = Vec::with_capacity(list.len());
    for item in list.iter() {
        let item_kind = classify(&item)?.ok_or_else(|| unsupported(&item, column))?;
        values.push(match (item_kind, element.kind) {
            // SQL NULL; a JSON null element is `JSON_NULL` (R16).
            (PyKind::None, _) => Value::Null,
            // A list in a JSON array is a JSON value; elsewhere it is a nested array dimension.
            (_, ValueKind::Json) => scalar(&item, item_kind, element, column, depth + 1)?,
            (PyKind::List, _) => array(&item, item_kind, element, column, depth + 1)?,
            _ => scalar(&item, item_kind, element, column, depth + 1).map_err(|e| {
                match e.contains(" expects ") {
                    true => format!(
                        "column {column} expects {} elements, got {}",
                        expected(element.kind),
                        describe(&item, Some(item_kind))
                    ),
                    false => e,
                }
            })?,
        });
    }
    Ok(Value::Array(values))
}

/// An infinity where no column type or input value says whether it is a date or a timestamp.
fn no_infinity_kind(column: &str) -> String {
    format!("column {column}: an infinity needs a date or timestamp column")
}

fn too_deep(column: &str) -> String {
    format!("column {column}: a value nested more than {MAX_DEPTH} levels deep")
}

fn scalar(
    v: &Bound<'_, PyAny>,
    kind: PyKind,
    want: Want,
    column: &str,
    depth: usize,
) -> Result<Value, String> {
    Ok(match (want.kind, kind) {
        (ValueKind::Bool, PyKind::Bool) => Value::Bool(v.extract().map_err(py_err)?),
        (ValueKind::Int, PyKind::Int) => {
            let range = want.ints.map_or("64-bit", |i| i.name);
            let out = || format!("column {column}: int out of the {range} range");
            let i: i64 = v.extract().map_err(|_| out())?;
            if want.ints.is_some_and(|r| !(r.min..=r.max).contains(&i)) {
                return Err(out());
            }
            Value::Int(i)
        }
        // An int is a float to a type checker (the numeric tower), so a float column takes one.
        (ValueKind::Float, PyKind::Float | PyKind::Int) => Value::Float(
            v.extract()
                .map_err(|_| format!("column {column}: int too large for a float"))?,
        ),
        (ValueKind::Decimal, PyKind::Decimal) => Value::Decimal(decimal_text(v, column)?),
        (ValueKind::Text, PyKind::Str) => Value::Text(v.extract().map_err(py_err)?),
        (ValueKind::Bytes, PyKind::Bytes) => {
            let b = v.cast::<PyBytes>().map_err(|e| e.to_string())?;
            Value::Bytes(Bytes::copy_from_slice(b.as_bytes()))
        }
        // A top-level JSON null (R16).
        (ValueKind::Json, PyKind::JsonNull) => Value::Json(serde_json::Value::Null),
        (ValueKind::Json, _) => Value::Json(to_json(v, kind, column, depth)?),
        (ValueKind::Timestamp, PyKind::DateTime { aware: false }) => {
            Value::Timestamp(datetime_micros(v, false, column)?)
        }
        (ValueKind::TimestampTz, PyKind::DateTime { aware: true }) => {
            Value::TimestampTz(datetime_micros(v, true, column)?)
        }
        (ValueKind::Date, PyKind::Date) => Value::Date(date_days(v, column)?),
        (ValueKind::Timestamp, PyKind::Infinity { positive }) => {
            Value::Timestamp(if positive { i64::MAX } else { i64::MIN })
        }
        (ValueKind::TimestampTz, PyKind::Infinity { positive }) => {
            Value::TimestampTz(if positive { i64::MAX } else { i64::MIN })
        }
        (ValueKind::Date, PyKind::Infinity { positive }) => {
            Value::Date(if positive { i32::MAX } else { i32::MIN })
        }
        (ValueKind::Time, PyKind::Time { aware: false }) => Value::Time(time_micros(v)?),
        (ValueKind::Time, PyKind::EndOfDay { aware: false }) => Value::Time(DAY_MICROS),
        (ValueKind::TimeTz, PyKind::EndOfDay { aware: true }) => Value::TimeTz {
            micros: DAY_MICROS,
            offset_secs: whole_seconds(
                delta_micros(&v.getattr("utcoffset").map_err(py_err)?)?,
                column,
            )?,
        },
        (ValueKind::TimeTz, PyKind::Time { aware: true }) => Value::TimeTz {
            micros: time_micros(v)?,
            offset_secs: offset_secs(v, column)?,
        },
        (ValueKind::Uuid, PyKind::Uuid) => {
            let bytes: Vec<u8> = v
                .getattr("bytes")
                .and_then(|b| b.extract())
                .map_err(py_err)?;
            Value::Uuid(
                bytes
                    .try_into()
                    .map_err(|_| format!("column {column}: a UUID is 16 bytes"))?,
            )
        }
        _ => return Err(mismatch(column, expected(want.kind), v, Some(kind))),
    })
}

/// Postgres numeric's limits: digits before and after the decimal point.
const NUMERIC_MAX_INTEGER_DIGITS: i64 = 131_072;
const NUMERIC_MAX_SCALE: i64 = 16_383;

/// A `Decimal` as walle's decimal text: plain notation (`1.50`, never `1.5E+1`), and `NaN`,
/// `Infinity`, `-Infinity` for the non-finite ones. A value outside Postgres numeric's range
/// fails before it is formatted (a huge exponent would format to millions of digits).
fn decimal_text(v: &Bound<'_, PyAny>, column: &str) -> Result<String, String> {
    let py = v.py();
    let call = |m: &str| -> Result<bool, String> {
        v.call_method0(m).and_then(|r| r.extract()).map_err(py_err)
    };
    if call("is_nan")? {
        return Ok("NaN".to_owned());
    }
    if call("is_infinite")? {
        return Ok(if call("is_signed")? {
            "-Infinity"
        } else {
            "Infinity"
        }
        .to_owned());
    }
    let (digits, exponent): (usize, i64) = v
        .call_method0("as_tuple")
        .and_then(|t| {
            Ok((
                t.getattr("digits")?.len()?,
                t.getattr("exponent")?.extract()?,
            ))
        })
        .map_err(py_err)?;
    let digits = i64::try_from(digits).unwrap_or(i64::MAX);
    if digits.saturating_add(exponent) > NUMERIC_MAX_INTEGER_DIGITS
        || exponent.saturating_neg() > NUMERIC_MAX_SCALE
    {
        return Err(format!("column {column}: Decimal out of the numeric range"));
    }
    FORMAT
        .import(py, "builtins", "format")
        .and_then(|f| f.call1((v, "f")))
        .and_then(|s| s.extract())
        .map_err(py_err)
}

fn to_json(
    v: &Bound<'_, PyAny>,
    kind: PyKind,
    column: &str,
    depth: usize,
) -> Result<serde_json::Value, String> {
    use serde_json::Value as J;
    if depth >= MAX_DEPTH {
        return Err(too_deep(column));
    }
    Ok(match kind {
        PyKind::None | PyKind::JsonNull => J::Null,
        PyKind::Bool => J::Bool(v.extract().map_err(py_err)?),
        PyKind::Int => match (v.extract::<i64>(), v.extract::<u64>()) {
            (Ok(i), _) => J::from(i),
            (_, Ok(u)) => J::from(u),
            _ => return Err(format!("column {column}: int out of the JSON range")),
        },
        PyKind::Float => {
            let f: f64 = v.extract().map_err(py_err)?;
            J::from(
                serde_json::Number::from_f64(f)
                    .ok_or_else(|| format!("column {column}: JSON cannot hold NaN or infinity"))?,
            )
        }
        PyKind::Str => J::String(v.extract().map_err(py_err)?),
        PyKind::List => {
            let list = v.cast::<PyList>().map_err(|e| e.to_string())?;
            let mut items = Vec::with_capacity(list.len());
            for item in list.iter() {
                let k = classify(&item)?.ok_or_else(|| unsupported(&item, column))?;
                items.push(to_json(&item, k, column, depth + 1)?);
            }
            J::Array(items)
        }
        PyKind::Dict => {
            let dict = v.cast::<PyDict>().map_err(|e| e.to_string())?;
            let mut map = serde_json::Map::with_capacity(dict.len());
            for (k, item) in dict.iter() {
                let key: String = match k.is_instance_of::<PyString>() {
                    true => k.extract().map_err(py_err)?,
                    false => {
                        return Err(format!(
                            "column {column}: JSON object keys must be str, got {}",
                            type_name(&k)
                        ));
                    }
                };
                let ik = classify(&item)?.ok_or_else(|| unsupported(&item, column))?;
                map.insert(key, to_json(&item, ik, column, depth + 1)?);
            }
            J::Object(map)
        }
        _ => return Err(mismatch(column, "JSON", v, Some(kind))),
    })
}

/// Microseconds since the epoch of a datetime's fields read as UTC.
fn fields_micros(v: &Bound<'_, PyDateTime>, column: &str) -> Result<i64, String> {
    NaiveDate::from_ymd_opt(v.get_year(), v.get_month().into(), v.get_day().into())
        .and_then(|d| {
            d.and_hms_micro_opt(
                v.get_hour().into(),
                v.get_minute().into(),
                v.get_second().into(),
                v.get_microsecond(),
            )
        })
        .map(|t| t.and_utc().timestamp_micros())
        .ok_or_else(|| format!("column {column}: invalid datetime"))
}

/// A datetime as microseconds since the epoch (an aware one converted to UTC);
/// `datetime.max` and `datetime.min` are ordinary values (R23).
fn datetime_micros(v: &Bound<'_, PyAny>, aware: bool, column: &str) -> Result<i64, String> {
    let dt = v.cast::<PyDateTime>().map_err(|e| e.to_string())?;
    let micros = fields_micros(dt, column)?;
    let offset = match aware {
        true => delta_micros(&v.call_method0("utcoffset").map_err(py_err)?)?,
        false => 0,
    };
    Ok(micros - offset)
}

fn delta_micros(delta: &Bound<'_, PyAny>) -> Result<i64, String> {
    let d = delta.cast::<PyDelta>().map_err(|e| e.to_string())?;
    Ok(i64::from(d.get_days()) * DAY_MICROS
        + i64::from(d.get_seconds()) * 1_000_000
        + i64::from(d.get_microseconds()))
}

fn date_days(v: &Bound<'_, PyAny>, column: &str) -> Result<i32, String> {
    let d = v.cast::<PyDate>().map_err(|e| e.to_string())?;
    NaiveDate::from_ymd_opt(d.get_year(), d.get_month().into(), d.get_day().into())
        .map(|d| d.num_days_from_ce() - EPOCH_DAYS_FROM_CE)
        .ok_or_else(|| format!("column {column}: invalid date"))
}

fn time_micros(v: &Bound<'_, PyAny>) -> Result<i64, String> {
    let t = v.cast::<PyTime>().map_err(|e| e.to_string())?;
    Ok((i64::from(t.get_hour()) * 3600
        + i64::from(t.get_minute()) * 60
        + i64::from(t.get_second()))
        * 1_000_000
        + i64::from(t.get_microsecond()))
}

fn offset_secs(v: &Bound<'_, PyAny>, column: &str) -> Result<i32, String> {
    whole_seconds(
        delta_micros(&v.call_method0("utcoffset").map_err(py_err)?)?,
        column,
    )
}

/// Postgres' timetz offset bound, ±15:59:59.
const MAX_OFFSET_SECS: i64 = 15 * 3600 + 59 * 60 + 59;

/// A time zone offset in microseconds as whole seconds, within Postgres' ±15:59:59.
fn whole_seconds(micros: i64, column: &str) -> Result<i32, String> {
    if micros % 1_000_000 != 0 {
        return Err(format!(
            "column {column}: a time zone offset must be whole seconds"
        ));
    }
    let secs = micros / 1_000_000;
    if secs.abs() > MAX_OFFSET_SECS {
        return Err(format!(
            "column {column}: a time zone offset must be within ±15:59:59"
        ));
    }
    i32::try_from(secs).map_err(|_| format!("column {column}: time zone offset out of range"))
}

// ---------------------------------------------------------------------------------------------
// Output rows
// ---------------------------------------------------------------------------------------------

/// One column of an output row.
#[derive(Debug)]
struct OutColumn {
    expect: Expect,
    nullable: bool,
    /// May hold `UNCHANGED` in an update (R9): a TOAST-able column of the input's table.
    toastable: bool,
}

/// How an output `after` with one ordered column set becomes a row: the derived schema and the
/// per-column checks. Built once per (input schema, column names) and cached by the caller.
#[derive(Debug)]
pub(crate) struct Plan {
    pub(crate) schema: Arc<TableSchema>,
    columns: Vec<OutColumn>,
    /// Output positions of the key columns, in key order.
    key: Vec<usize>,
    /// Per output column, its index in the input schema.
    sources: Vec<Option<usize>>,
    /// `sources` without its trailing new columns, so an appended column is not added to
    /// `before` (as T7's computed columns).
    before: Vec<Option<usize>>,
}

impl Plan {
    /// The plan for an output whose `after` has the columns `names`, in order, for a change of
    /// `input`. Columns of the input schema keep their schema entry (type, nullability, key); a
    /// new column is typed `computed`, nullable, and takes any supported value. Errors: a key
    /// column is missing.
    pub(crate) fn build(input: &Arc<TableSchema>, names: &[String]) -> Result<Plan, String> {
        let index_of = |name: &str| input.columns.iter().position(|c| c.name == name);
        let sources: Vec<Option<usize>> = names.iter().map(|n| index_of(n)).collect();
        let mut key = Vec::new();
        for column in key_columns(input) {
            match names.iter().position(|n| *n == column.name) {
                Some(i) => key.push(i),
                None => return Err(format!("missing key column {}", column.name)),
            }
        }
        let same = names.len() == input.columns.len()
            && names.iter().zip(&input.columns).all(|(n, c)| *n == c.name);
        let schema = match same {
            true => Arc::clone(input),
            false => Arc::new(TableSchema {
                columns: names
                    .iter()
                    .zip(&sources)
                    .map(|(name, source)| match source {
                        Some(i) => input.columns[*i].clone(),
                        None => Column {
                            name: name.clone(),
                            type_name: "computed".to_owned(),
                            nullable: true,
                            key_ordinal: None,
                            source: serde_json::json!({}),
                        },
                    })
                    .collect(),
                ..TableSchema::clone(input)
            }),
        };
        let columns = sources
            .iter()
            .map(|source| match source {
                Some(i) => {
                    let c = &input.columns[*i];
                    OutColumn {
                        expect: Expect::of(&c.type_name),
                        nullable: c.nullable,
                        toastable: toastable(&c.type_name),
                    }
                }
                None => OutColumn {
                    expect: Expect::New,
                    nullable: true,
                    toastable: false,
                },
            })
            .collect();
        let mut before = sources.clone();
        while before.last().is_some_and(Option::is_none) {
            before.pop();
        }
        Ok(Plan {
            schema,
            columns,
            key,
            sources,
            before,
        })
    }

    /// The output row of `values` (in `names` order), its key and its `changed_cols`: `Some`
    /// (the columns that are not `UNCHANGED`) when any column is `UNCHANGED`, as the source
    /// marks an update with unchanged TOAST columns; `None` otherwise.
    /// `input` is the input's `after`, whose values hint an untyped column's shape.
    pub(crate) fn row(
        &self,
        names: &[String],
        values: &[Bound<'_, PyAny>],
        update: bool,
        input: Option<&Row>,
    ) -> Result<(Row, Row, Option<Vec<u16>>), String> {
        let py = match values.first() {
            Some(v) => v.py(),
            None => return Ok((Row(Vec::new()), Row(Vec::new()), None)),
        };
        let marker = unchanged(py).map_err(py_err)?;
        let mut row = Vec::with_capacity(values.len());
        let mut changed = Vec::with_capacity(values.len());
        let mut any_unchanged = false;
        for (i, ((name, value), column)) in names.iter().zip(values).zip(&self.columns).enumerate()
        {
            if value.is(marker) {
                if self.key.contains(&i) {
                    return Err(format!("key column {name} cannot be UNCHANGED"));
                }
                if !(update && column.toastable) {
                    return Err(format!(
                        "column {name}: UNCHANGED is allowed only in an update, on a TOAST-able column"
                    ));
                }
                any_unchanged = true;
                row.push(Value::Null);
                continue;
            }
            changed.push(u16::try_from(i).map_err(|_| "too many columns".to_owned())?);
            // `None` is SQL NULL, in a json column too (a JSON null is `JSON_NULL`, R16).
            row.push(if value.is_none() {
                match column.nullable {
                    true => Value::Null,
                    false => return Err(format!("column {name} is not nullable, got None")),
                }
            } else {
                let hint = self.sources[i].and_then(|s| input.and_then(|r| r.0.get(s)));
                from_py(value, column.expect, name, hint)?
            });
        }
        let key = Row(self.key.iter().map(|&i| row[i].clone()).collect());
        Ok((Row(row), key, any_unchanged.then_some(changed)))
    }

    /// Output positions of the key columns, in key order.
    pub(crate) fn key(&self) -> &[usize] {
        &self.key
    }

    /// Whether output column `i` may be null.
    pub(crate) fn nullable(&self, i: usize) -> bool {
        self.columns[i].nullable
    }

    /// Whether output column `i` may be unchanged in an update (R9).
    pub(crate) fn toastable(&self, i: usize) -> bool {
        self.columns[i].toastable
    }

    /// The input's `before` (a row of the input schema) as a row of this plan's schema: a column
    /// that is new in the output is null (or left out when it trails).
    pub(crate) fn before(&self, before: &Row) -> Row {
        Row(self
            .before
            .iter()
            .map(|source| {
                source
                    .and_then(|i| before.0.get(i).cloned())
                    .unwrap_or(Value::Null)
            })
            .collect())
    }
}
