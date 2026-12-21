//! The embedded interpreter and the per-change API (plan 16c Task 5). `just ci-python` runs them.
//!
//! The interpreter starts with the SDK's uv environment (`cd python/walle-sdk && uv sync --python
//! 3.15`), whose editable install puts `python/walle-sdk/src` on `sys.path`; `WALLE_PYTHON_VENV`
//! overrides the venv.
#![cfg(feature = "runtime")]

use std::path::PathBuf;
use std::sync::{Arc, OnceLock};

use bytes::Bytes;
use walle_core::schema::{Column, TableSchema};
use walle_core::{
    Change, Op, Origin, Position, Route, RouteField, RouteKind, RouteValue, Row, SourceId, Txn,
    Value,
};
use walle_python::runtime::{
    FunctionKind, LoadError, Loaded, PyCallError, PyCallErrorKind, PyOut, Python,
};
use walle_python::stubs::TableStub;
use walle_transform::{Stage, TransformError};

fn venv() -> PathBuf {
    std::env::var_os("WALLE_PYTHON_VENV").map_or_else(
        || PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../python/walle-sdk/.venv"),
        PathBuf::from,
    )
}

fn python() -> &'static Python {
    static PYTHON: OnceLock<Python> = OnceLock::new();
    PYTHON.get_or_init(|| Python::start(&venv()).expect("interpreter start"))
}

/// A directory for the test functions, alive for the whole test run.
fn dir() -> &'static tempfile::TempDir {
    static DIR: OnceLock<tempfile::TempDir> = OnceLock::new();
    DIR.get_or_init(|| tempfile::tempdir().expect("tempdir"))
}

/// Writes `source` to `<module>.py` (module names are unique per test) and loads `function`.
fn load(module: &str, source: &str, function: &str) -> Result<Loaded, LoadError> {
    let path = dir().path().join(format!("{module}.py"));
    std::fs::write(&path, source).unwrap();
    python().load(&path, function)
}

/// A per-change function `fn` whose body (indented 4) runs with `change` bound.
fn function(module: &str, body: &str) -> Loaded {
    let source = format!(
        "import walle\nfrom datetime import date, datetime, time, timedelta, timezone\n\
         from decimal import Decimal\nfrom typing import Any, cast\nfrom uuid import UUID\n\n\
         @walle.transform\ndef fn(change: Any) -> list[walle.Out]:\n{body}\n"
    );
    load(module, &source, "fn").unwrap()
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

fn schema(columns: Vec<Column>) -> Arc<TableSchema> {
    Arc::new(TableSchema {
        source_id: SourceId::from("pg"),
        namespace: "public".into(),
        table: "users".into(),
        version: 1,
        columns,
        first_position: Position::from_bytes(Bytes::from_static(b"\x01")),
        last_position: Position::from_bytes(Bytes::from_static(b"\x01")),
    })
}

/// id int8 (key), name text, qty int4, bio text (nullable).
fn users() -> Arc<TableSchema> {
    schema(vec![
        col("id", "int8", false, Some(1)),
        col("name", "text", false, None),
        col("qty", "int4", false, None),
        col("bio", "text", true, None),
    ])
}

fn change(op: Op, schema: &Arc<TableSchema>, row: Vec<Value>) -> Change {
    let key = schema
        .columns
        .iter()
        .zip(&row)
        .filter(|(c, _)| c.key_ordinal.is_some())
        .map(|(_, v)| v.clone())
        .collect();
    Change {
        replay: None,
        source_id: SourceId::from("pg"),
        namespace: "public".into(),
        table: "users".into(),
        op,
        key: Row(key),
        before: None,
        after: (op != Op::Delete).then(|| Row(row)),
        changed_cols: None,
        schema_version: 1,
        position: Position::from_bytes(Bytes::from_static(b"\x07")),
        txn: Some(Txn {
            id: 9,
            commit_ts: 1_700_000_000_000_000,
            seq: 0,
            last: true,
        }),
        origin: Origin::Stream,
        message: None,
        schema: Some(Arc::clone(schema)),
        trace: None,
        route: None,
        output_index: 0,
        enriched: None,
    }
}

fn user_row() -> Vec<Value> {
    vec![
        Value::Int(1),
        Value::Text("ada".into()),
        Value::Int(3),
        Value::Text("long text".into()),
    ]
}

/// The route fields of the sink the tests deliver to.
const FIELDS: &[RouteField] = &[
    RouteField {
        name: "topic",
        kind: RouteKind::Text,
    },
    RouteField {
        name: "headers",
        kind: RouteKind::Map,
    },
    RouteField {
        name: "n",
        kind: RouteKind::Text,
    },
];

fn call(f: &Loaded, change: &Change, schema: &Arc<TableSchema>) -> Result<Vec<PyOut>, PyCallError> {
    f.call_change(change, schema, FIELDS)
}

/// The call failed at stage `python` with exactly `message`, delivering nothing.
fn fails(result: Result<Vec<PyOut>, PyCallError>, message: &str) {
    let error = result.expect_err("the change fails");
    assert_eq!(error.kind, PyCallErrorKind::Conversion);
    assert_eq!(error.message, message);
    let error = TransformError::from(error);
    assert_eq!(error.stage, Stage::Python);
}

#[test]
fn identity_round_trips_every_type() {
    let s = schema(vec![
        col("id", "int8", false, Some(1)),
        col("b", "bool", false, None),
        col("i", "int4", false, None),
        col("f", "float8", false, None),
        col("f_inf", "float8", false, None),
        col("d", "numeric", false, None),
        col("d_nan", "numeric", false, None),
        col("t", "text", false, None),
        col("by", "bytea", false, None),
        col("j", "jsonb", false, None),
        col("ts", "timestamp", false, None),
        col("ts_inf", "timestamp", false, None),
        col("ts_ninf", "timestamp", false, None),
        col("tz", "timestamptz", false, None),
        col("tz_inf", "timestamptz", false, None),
        col("dt", "date", false, None),
        col("dt_inf", "date", false, None),
        col("dt_ninf", "date", false, None),
        col("tm", "time", false, None),
        col("ttz", "timetz", false, None),
        col("u", "uuid", false, None),
        col("arr", "_int4", false, None),
        col("arr2", "_int4", false, None),
        col("jarr", "_jsonb", false, None),
        col("nul", "text", true, None),
        col("other", "interval", false, None),
        col("jnull", "jsonb", true, None),
        col("jsql", "jsonb", true, None),
        col("mood", "mood", false, None),
    ]);
    let row = vec![
        Value::Int(42),
        Value::Bool(true),
        Value::Int(-7),
        Value::Float(1.25),
        Value::Float(f64::INFINITY),
        Value::Decimal("1.50".into()),
        Value::Decimal("NaN".into()),
        Value::Text("héllo".into()),
        Value::Bytes(Bytes::from_static(b"\x00\xff")),
        Value::Json(serde_json::json!({"a": [1, {"b": null}], "c": "x", "f": 1.5})),
        Value::Timestamp(1_700_000_000_123_456),
        Value::Timestamp(i64::MAX),
        Value::Timestamp(i64::MIN),
        Value::TimestampTz(-86_400_000_001),
        Value::TimestampTz(i64::MAX),
        Value::Date(19_000),
        Value::Date(i32::MAX),
        Value::Date(i32::MIN),
        Value::Time(45_296_000_001),
        Value::TimeTz {
            micros: 3_600_000_000,
            offset_secs: 19_800,
        },
        Value::Uuid(*b"0123456789abcdef"),
        Value::Array(vec![Value::Int(1), Value::Null, Value::Int(3)]),
        Value::Array(vec![
            Value::Array(vec![Value::Int(1), Value::Int(2)]),
            Value::Array(vec![Value::Int(3), Value::Int(4)]),
        ]),
        Value::Array(vec![
            Value::Json(serde_json::json!([1, 2])),
            Value::Json(serde_json::json!({"k": true})),
            Value::Json(serde_json::Value::Null),
            Value::Null,
        ]),
        Value::Null,
        Value::Text("1 day".into()),
        Value::Json(serde_json::Value::Null),
        Value::Null,
        Value::Text("happy".into()),
    ];
    // The function checks the Python side of P13 too: a wrong type there raises.
    let f = function(
        "identity_every_type",
        r#"    a = change.after
    assert type(a["b"]) is bool and type(a["i"]) is int and type(a["f"]) is float
    assert type(a["d"]) is Decimal and str(a["d"]) == "1.50" and a["d_nan"].is_nan()
    assert a["t"] == "héllo" and a["by"] == b"\x00\xff"
    assert a["j"] == {"a": [1, {"b": None}], "c": "x", "f": 1.5}
    assert a["ts"].tzinfo is None and a["ts"] == datetime(2023, 11, 14, 22, 13, 20, 123456)
    assert a["ts_inf"] is walle.INFINITY and a["ts_ninf"] is walle.NEG_INFINITY
    assert a["tz"] == datetime(1969, 12, 30, 23, 59, 59, 999999, tzinfo=timezone.utc)
    assert a["tz_inf"] is walle.INFINITY
    assert a["dt"] == date(2022, 1, 8) and a["dt_inf"] is walle.INFINITY and a["dt_ninf"] is walle.NEG_INFINITY
    assert a["tm"] == time(12, 34, 56, 1) and a["tm"].tzinfo is None
    assert a["ttz"] == time(1, 0, tzinfo=timezone(timedelta(hours=5, minutes=30)))
    assert a["u"] == UUID(bytes=b"0123456789abcdef")
    assert a["arr"] == [1, None, 3] and a["arr2"] == [[1, 2], [3, 4]]
    assert a["jarr"] == [[1, 2], {"k": True}, walle.JSON_NULL, None]
    assert a["jnull"] is walle.JSON_NULL and a["jsql"] is None and a["mood"] == "happy"
    assert a["nul"] is None and a["other"] == "1 day"
    assert change.key == {"id": 42} and change.output_index == 0
    assert change.commit_ts == datetime(2023, 11, 14, 22, 13, 20, tzinfo=timezone.utc)
    assert type(change) is walle.Insert
    return [walle.Out.of(change)]"#,
    );
    let input = change(Op::Insert, &s, row);
    let out = call(&f, &input, &s).unwrap();
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].change, input);
    assert!(Arc::ptr_eq(out[0].change.schema.as_ref().unwrap(), &s));
    assert_eq!((&out[0].route, &out[0].key), (&None, &None));
}

#[test]
fn out_after_replaces_columns() {
    let s = users();
    let f = function(
        "after_replaces",
        r#"    return [walle.Out.of(change, after={"name": change.after["name"].upper(), "id": change.after["id"], "extra": [1, 2]})]"#,
    );
    let out = call(&f, &change(Op::Insert, &s, user_row()), &s).unwrap();
    let c = &out[0].change;
    let derived = c.schema.as_ref().unwrap();
    let names: Vec<_> = derived.columns.iter().map(|c| c.name.as_str()).collect();
    assert_eq!(names, ["name", "id", "extra"]);
    assert_eq!(derived.columns[1].key_ordinal, Some(1));
    assert_eq!(derived.columns[2].type_name, "computed");
    assert!(derived.columns[2].nullable);
    assert_eq!(
        c.after,
        Some(Row(vec![
            Value::Text("ADA".into()),
            Value::Int(1),
            Value::Array(vec![Value::Int(1), Value::Int(2)]),
        ]))
    );
    assert_eq!(c.key, Row(vec![Value::Int(1)]));
    // The derived schema is cached by the ordered column set.
    let again = call(&f, &change(Op::Insert, &s, user_row()), &s).unwrap();
    assert!(Arc::ptr_eq(
        again[0].change.schema.as_ref().unwrap(),
        derived
    ));
}

#[test]
fn route_and_key_from_out() {
    let s = users();
    let f = function(
        "route_and_key",
        r#"    return [walle.Out.of(change, route={"topic": "t1", "headers": {"h": "v"}}, key="k1")]"#,
    );
    let out = call(&f, &change(Op::Insert, &s, user_row()), &s).unwrap();
    let route = Route(
        [
            ("topic".to_owned(), RouteValue::Text("t1".into())),
            (
                "headers".to_owned(),
                RouteValue::Map([("h".to_owned(), "v".to_owned())].into()),
            ),
        ]
        .into(),
    );
    assert_eq!(out[0].route, Some(route));
    assert_eq!(out[0].key.as_deref(), Some("k1"));
}

#[test]
fn empty_list_filters() {
    let s = users();
    let f = function("empty_list", "    return []");
    assert_eq!(
        call(&f, &change(Op::Insert, &s, user_row()), &s).unwrap(),
        []
    );
}

#[test]
fn fan_out_two_outputs() {
    let s = users();
    let f = function(
        "fan_out",
        r#"    return [walle.Out.of(change, after={**change.after, "qty": n}) for n in (10, 20)]"#,
    );
    let out = call(&f, &change(Op::Insert, &s, user_row()), &s).unwrap();
    let qty: Vec<_> = out
        .iter()
        .map(|o| o.change.after.as_ref().unwrap().0[2].clone())
        .collect();
    assert_eq!(qty, [Value::Int(10), Value::Int(20)]);
    assert!(
        out.iter()
            .all(|o| Arc::ptr_eq(o.change.schema.as_ref().unwrap(), &s))
    );
}

#[test]
fn exception_is_python_stage() {
    let s = users();
    let f = function("raises", r#"    raise ValueError("bad")"#);
    let error = call(&f, &change(Op::Insert, &s, user_row()), &s).unwrap_err();
    assert_eq!(error.kind, PyCallErrorKind::Exception);
    assert_eq!(error.message, "fn: ValueError: bad");
    let traceback = error.traceback.clone().unwrap();
    assert!(
        traceback.starts_with("Traceback (most recent call last):"),
        "{traceback}"
    );
    assert!(traceback.contains("raises.py") && traceback.contains("ValueError: bad"));
    let error = TransformError::from(error);
    assert_eq!(error.stage, Stage::Python);
    assert_eq!(error.to_string(), "python: fn: ValueError: bad");
}

#[test]
fn unsupported_output_type_fails() {
    let s = users();
    let f = function(
        "unsupported",
        r#"    return [walle.Out.of(change, after={**change.after, "tags": {1, 2}})]"#,
    );
    fails(
        call(&f, &change(Op::Insert, &s, user_row()), &s),
        "fn: output 0: cannot deliver set in column tags",
    );
    // In a typed column too, and inside a list.
    let f = function(
        "unsupported_typed",
        r#"    return [walle.Out.of(change, after={**change.after, "qty": [frozenset()]})]"#,
    );
    fails(
        call(&f, &change(Op::Insert, &s, user_row()), &s),
        "fn: output 0: column qty expects int, got list",
    );
    let f = function(
        "unsupported_nested",
        r#"    return [walle.Out.of(change, after={**change.after, "extra": [1, (2,)]})]"#,
    );
    fails(
        call(&f, &change(Op::Insert, &s, user_row()), &s),
        "fn: output 0: cannot deliver tuple in column extra",
    );
}

/// An update that leaves `bio` (a TOAST-able column) unchanged: `changed_cols` leaves it out.
fn toast_update(s: &Arc<TableSchema>) -> Change {
    let mut row = user_row();
    row[3] = Value::Null;
    let mut c = change(Op::Update, s, row);
    c.changed_cols = Some(vec![0, 1, 2]);
    c
}

#[test]
fn toast_unchanged_is_present() {
    // R9: present, as `walle.UNCHANGED`, never absent and never None; and back to unchanged.
    let s = users();
    let f = function(
        "toast_identity",
        r#"    assert "bio" in change.after and change.after["bio"] is walle.UNCHANGED
    assert change.after["qty"] is not walle.UNCHANGED
    assert type(change) is walle.Update and change.before is None
    return [walle.Out.of(change)]"#,
    );
    let input = toast_update(&s);
    let out = call(&f, &input, &s).unwrap();
    assert_eq!(out[0].change, input);

    // Setting a value replaces the unchanged column: a full image.
    let f = function(
        "toast_set",
        r#"    return [walle.Out.of(change, after={**change.after, "bio": "new"})]"#,
    );
    let out = call(&f, &input, &s).unwrap();
    assert_eq!(out[0].change.changed_cols, None);
    assert_eq!(
        out[0].change.after.as_ref().unwrap().0[3],
        Value::Text("new".into())
    );

    // An update with every column sent: an output may still mark a TOAST-able column unchanged.
    let f = function(
        "toast_mark",
        r#"    return [walle.Out.of(change, after={**change.after, "bio": walle.UNCHANGED})]"#,
    );
    let full = change(Op::Update, &s, user_row());
    let out = call(&f, &full, &s).unwrap();
    assert_eq!(out[0].change.changed_cols, Some(vec![0, 1, 2]));
    assert_eq!(out[0].change.after.as_ref().unwrap().0[3], Value::Null);
}

/// Postgres time 24:00:00 reaches Python as `walle.END_OF_DAY` (a timetz's with its offset) and
/// maps back exactly (R22); only misuse, time arithmetic on it, fails, as a Python exception.
#[test]
fn end_of_day_round_trips() {
    let s = schema(vec![
        col("id", "int8", false, Some(1)),
        col("t", "time", false, None),
        col("tz", "timetz", false, None),
        col("ts", "_time", false, None),
        col("note", "text", false, None),
    ]);
    let day = 86_400_000_000;
    let row = vec![
        Value::Int(1),
        Value::Time(day),
        Value::TimeTz {
            micros: day,
            offset_secs: -3600,
        },
        Value::Array(vec![Value::Time(day), Value::Time(0), Value::Null]),
        Value::Text("n".into()),
    ];
    let f = function(
        "end_of_day",
        r#"    a = change.after
    assert a["t"] == walle.END_OF_DAY and a["ts"][0] == walle.END_OF_DAY
    assert a["tz"] == walle.EndOfDay(timedelta(hours=-1))
    return [walle.Out.of(change, after=dict(a))]"#,
    );
    let input = change(Op::Insert, &s, row.clone());
    assert_eq!(call(&f, &input, &s).unwrap()[0].change, input);

    let f = function(
        "end_of_day_hour",
        r#"    return [walle.Out.of(change, after={**change.after, "h": change.after["t"].hour})]"#,
    );
    let error = call(&f, &input, &s).unwrap_err();
    assert_eq!(error.kind, PyCallErrorKind::Exception);
    assert_eq!(
        error.message,
        "fn: AttributeError: 'EndOfDay' object has no attribute 'hour'"
    );
    assert_eq!(TransformError::from(error).stage, Stage::Python);

    // EndOfDay only in time columns, with an offset only in a timetz one.
    for (module, after, message) in [
        (
            "end_of_day_naive_in_timetz",
            r#""tz": walle.END_OF_DAY"#,
            "column tz expects aware time, got EndOfDay",
        ),
        (
            "end_of_day_in_text",
            r#""note": walle.END_OF_DAY"#,
            "column note expects str, got EndOfDay",
        ),
        (
            "end_of_day_in_int",
            r#""id": walle.END_OF_DAY"#,
            "column id expects int, got EndOfDay",
        ),
        // Offsets past Postgres' ±15:59:59, which the SDK refuses to build, are refused here too.
        (
            "end_of_day_offset_range",
            r#""tz": wide_end_of_day()"#,
            "column tz: a time zone offset must be within ±15:59:59",
        ),
        (
            "time_offset_range",
            r#""tz": time(1, tzinfo=timezone(timedelta(hours=20)))"#,
            "column tz: a time zone offset must be within ±15:59:59",
        ),
        (
            "end_of_day_aware_in_time",
            r#""t": walle.EndOfDay(timedelta(0))"#,
            "column t expects naive time, got EndOfDay",
        ),
    ] {
        let body = format!(
            "    def wide_end_of_day() -> Any:\n        \
             e = object.__new__(walle.EndOfDay)\n        \
             object.__setattr__(e, 'utcoffset', timedelta(hours=16))\n        \
             return e\n    \
             return [walle.Out.of(change, after={{**change.after, {after}}})]"
        );
        let f = function(module, &body);
        fails(
            call(&f, &change(Op::Insert, &s, row.clone()), &s),
            &format!("fn: output 0: {message}"),
        );
    }
}

#[test]
fn delete_passes_its_before() {
    let s = users();
    let f = function(
        "delete_before",
        r#"    assert type(change) is walle.Delete and change.before == {"id": 1, "name": "ada", "qty": 3, "bio": "long text"}
    return [walle.Out.of(change, route={"topic": "deletes"})]"#,
    );
    f.set_tables(&[stub(&s, true)]);
    let mut input = change(Op::Delete, &s, user_row());
    input.before = Some(Row(user_row()));
    let out = call(&f, &input, &s).unwrap();
    assert_eq!(out[0].change, input);
    // Without a before image (no REPLICA IDENTITY FULL), before is None (R19).
    let f = function(
        "delete_key",
        r#"    assert change.before is None and change.key == {"id": 1}
    return [walle.Out.of(change)]"#,
    );
    let input = change(Op::Delete, &s, user_row());
    assert_eq!(call(&f, &input, &s).unwrap()[0].change, input);
}

#[test]
fn before_follows_the_output_columns() {
    let s = users();
    let f = function(
        "before_projection",
        r#"    return [walle.Out.of(change, after={"extra": 1, "qty": change.after["qty"], "id": change.after["id"], "tail": 2})]"#,
    );
    let mut input = change(Op::Update, &s, user_row());
    input.before = Some(Row(user_row()));
    let out = call(&f, &input, &s).unwrap();
    assert_eq!(
        out[0].change.before,
        Some(Row(vec![Value::Null, Value::Int(3), Value::Int(1)]))
    );
}

// R14: runtime output validation, against functions that escape ty through Any and cast.

#[test]
fn str_in_int_column_fails() {
    let s = users();
    let f = function(
        "str_in_int",
        r#"    after = cast(dict[str, Any], dict(change.after))
    after["qty"] = "3"
    return [walle.Out.of(change, after=after)]"#,
    );
    fails(
        call(&f, &change(Op::Insert, &s, user_row()), &s),
        "fn: output 0: column qty expects int, got str",
    );
}

#[test]
fn none_in_not_null_column_fails() {
    let s = users();
    let f = function(
        "none_not_null",
        r#"    return [walle.Out.of(change, after={**change.after, "name": cast(Any, None)})]"#,
    );
    fails(
        call(&f, &change(Op::Insert, &s, user_row()), &s),
        "fn: output 0: column name is not nullable, got None",
    );
}

#[test]
fn missing_key_column_fails() {
    let s = users();
    let f = function(
        "missing_key",
        r#"    return [walle.Out.of(change, after={"name": change.after["name"]})]"#,
    );
    fails(
        call(&f, &change(Op::Read, &s, user_row()), &s),
        "fn: output 0: missing key column id",
    );
}

#[test]
fn bool_in_int_column_fails() {
    let s = users();
    let f = function(
        "bool_in_int",
        r#"    return [walle.Out.of(change, after={**change.after, "qty": cast(Any, True)})]"#,
    );
    fails(
        call(&f, &change(Op::Insert, &s, user_row()), &s),
        "fn: output 0: column qty expects int, got bool",
    );
}

#[test]
fn unchanged_on_insert_fails() {
    let s = users();
    let f = function(
        "unchanged_insert",
        r#"    return [walle.Out.of(change, after={**change.after, "bio": cast(Any, walle.UNCHANGED)})]"#,
    );
    fails(
        call(&f, &change(Op::Insert, &s, user_row()), &s),
        "fn: output 0: column bio: UNCHANGED is allowed only in an update, on a TOAST-able column",
    );
    // An update's fixed-length column cannot be unchanged either, nor can a key column.
    let f = function(
        "unchanged_fixed",
        r#"    return [walle.Out.of(change, after={**change.after, "qty": cast(Any, walle.UNCHANGED)})]"#,
    );
    fails(
        call(&f, &toast_update(&s), &s),
        "fn: output 0: column qty: UNCHANGED is allowed only in an update, on a TOAST-able column",
    );
}

#[test]
fn non_str_route_value_fails() {
    let s = users();
    let f = function(
        "route_int",
        r#"    # Out.of copies the route and would raise on it; Out itself does not check.
    return [walle.Out(change=change, after=dict(change.after), route=cast(Any, {"topic": 5}))]"#,
    );
    fails(
        call(&f, &change(Op::Insert, &s, user_row()), &s),
        "fn: output 0: route field topic must be str, got int",
    );
    let f = function(
        "key_bytes",
        r#"    return [walle.Out.of(change, key=cast(Any, 5))]"#,
    );
    fails(
        call(&f, &change(Op::Insert, &s, user_row()), &s),
        "fn: output 0: key must be str, got int",
    );
}

#[test]
fn op_change_fails() {
    let s = users();
    let f = function(
        "op_change",
        r#"    ins = walle.Insert(table=change.table, namespace=change.namespace, key=change.key, commit_ts=None, output_index=0, after=change.after)
    return [walle.Out(change=ins, after=dict(change.after))]"#,
    );
    fails(
        call(&f, &toast_update(&s), &s),
        "fn: output 0: the output's change is an Insert, the input an Update; an output cannot change the op",
    );
}

#[test]
fn one_bad_output_fails_the_whole_change() {
    let s = users();
    let f = function(
        "second_bad",
        r#"    return [walle.Out.of(change), walle.Out.of(change, after={**change.after, "qty": cast(Any, 1.5)})]"#,
    );
    fails(
        call(&f, &change(Op::Insert, &s, user_row()), &s),
        "fn: output 1: column qty expects int, got float",
    );
}

#[test]
fn not_a_list_of_out_fails() {
    let s = users();
    let f = function("returns_dict", "    return cast(Any, {})");
    fails(
        call(&f, &change(Op::Insert, &s, user_row()), &s),
        "fn: returned dict, not a list of walle.Out",
    );
    let f = function("returns_str_item", r#"    return cast(Any, ["x"])"#);
    fails(
        call(&f, &change(Op::Insert, &s, user_row()), &s),
        "fn: output 0: str is not a walle.Out",
    );
}

#[test]
fn temporal_kinds_are_checked() {
    let s = schema(vec![
        col("id", "int8", false, Some(1)),
        col("tz", "timestamptz", false, None),
        col("d", "date", false, None),
        col("f", "float8", false, None),
    ]);
    let row = vec![
        Value::Int(1),
        Value::TimestampTz(0),
        Value::Date(0),
        Value::Float(0.5),
    ];
    let f = function(
        "naive_in_tz",
        r#"    return [walle.Out.of(change, after={**change.after, "tz": cast(Any, datetime(2020, 1, 1))})]"#,
    );
    fails(
        call(&f, &change(Op::Insert, &s, row.clone()), &s),
        "fn: output 0: column tz expects aware datetime, got naive datetime",
    );
    let f = function(
        "datetime_in_date",
        r#"    return [walle.Out.of(change, after={**change.after, "d": cast(Any, datetime(2020, 1, 1))})]"#,
    );
    fails(
        call(&f, &change(Op::Insert, &s, row.clone()), &s),
        "fn: output 0: column d expects date, got naive datetime",
    );
    // An aware datetime in another zone is converted to UTC; an int is a float.
    let f = function(
        "offsets",
        r#"    tz = datetime(1970, 1, 1, 2, tzinfo=timezone(timedelta(hours=2)))
    return [walle.Out.of(change, after={**change.after, "tz": tz, "f": 2})]"#,
    );
    let out = call(&f, &change(Op::Insert, &s, row), &s).unwrap();
    let after = &out[0].change.after.as_ref().unwrap().0;
    assert_eq!(
        (&after[1], &after[3]),
        (&Value::TimestampTz(0), &Value::Float(2.0))
    );
}

#[test]
fn load_errors() {
    let missing = load("no_such_fn", "import walle\n", "fn").unwrap_err();
    assert!(matches!(missing, LoadError::Missing { .. }), "{missing}");
    let plain = load("not_decorated", "def fn(change):\n    return []\n", "fn").unwrap_err();
    assert!(matches!(plain, LoadError::NotDecorated { .. }), "{plain}");
    let broken = load("broken_import", "raise RuntimeError('boom')\n", "fn").unwrap_err();
    match broken {
        LoadError::Import {
            message, traceback, ..
        } => {
            assert_eq!(message, "RuntimeError: boom");
            assert!(traceback.unwrap().contains("broken_import.py"));
        }
        other => panic!("{other}"),
    }
    let clash = load("json", "import walle\n", "fn").unwrap_err();
    assert!(matches!(clash, LoadError::NameClash { .. }), "{clash}");
    let batch = load(
        "batch_kind",
        "import walle\nimport polars as pl\n\n@walle.batch_transform\ndef fn(batch: walle.Batch) -> pl.LazyFrame:\n    return batch.frame\n",
        "fn",
    )
    .unwrap();
    assert_eq!(batch.kind(), FunctionKind::Batch);
    let s = users();
    fails(
        call(&batch, &change(Op::Insert, &s, user_row()), &s),
        "fn: not a per-change function",
    );
}

#[test]
fn handles_cross_threads() {
    // The worker calls from blocking threads (Task 6).
    fn shared<T: Send + Sync>() {}
    shared::<Python>();
    shared::<Loaded>();
    let s = users();
    let f = Arc::new(function("threads", "    return [walle.Out.of(change)]"));
    let handles: Vec<_> = (0..4)
        .map(|_| {
            let (f, s) = (Arc::clone(&f), Arc::clone(&s));
            std::thread::spawn(move || call(&f, &change(Op::Insert, &s, user_row()), &s).unwrap())
        })
        .collect();
    for h in handles {
        assert_eq!(h.join().unwrap().len(), 1);
    }
}

#[test]
fn a_module_is_imported_once() {
    let source = "import walle\nCALLS = []\n\n@walle.transform\ndef fn(change):\n    CALLS.append(1)\n    return [walle.Out.of(change)]\n\n@walle.transform\ndef count(change):\n    return [walle.Out.of(change, route={'n': str(len(CALLS))})]\n";
    let first = load("import_once", source, "fn").unwrap();
    let second = python()
        .load(&dir().path().join("import_once.py"), "count")
        .unwrap();
    let s = users();
    call(&first, &change(Op::Insert, &s, user_row()), &s).unwrap();
    let out = call(&second, &change(Op::Insert, &s, user_row()), &s).unwrap();
    assert_eq!(
        out[0].route.as_ref().unwrap().text("n"),
        Some("1"),
        "both functions share one module"
    );
    assert_eq!(first.name(), "fn");
    assert_eq!(first.kind(), FunctionKind::Transform);
}

// R16: JSON null is not SQL NULL.
#[test]
fn json_null_and_sql_null_are_distinct() {
    let s = schema(vec![
        col("id", "int8", false, Some(1)),
        col("j", "jsonb", false, None),
        col("qty", "int4", false, None),
    ]);
    let row = vec![
        Value::Int(1),
        Value::Json(serde_json::json!({"a": 1})),
        Value::Int(2),
    ];
    let f = function(
        "json_null_out",
        r#"    return [walle.Out.of(change, after={**change.after, "j": walle.JSON_NULL, "n": {"x": None}})]"#,
    );
    let out = call(&f, &change(Op::Insert, &s, row.clone()), &s).unwrap();
    let after = &out[0].change.after.as_ref().unwrap().0;
    assert_eq!(after[1], Value::Json(serde_json::Value::Null));
    assert_eq!(after[3], Value::Json(serde_json::json!({"x": null})));
    let f = function(
        "json_none_not_null",
        r#"    return [walle.Out.of(change, after={**change.after, "j": cast(Any, None)})]"#,
    );
    fails(
        call(&f, &change(Op::Insert, &s, row.clone()), &s),
        "fn: output 0: column j is not nullable, got None",
    );
    let f = function(
        "json_null_in_int",
        r#"    return [walle.Out.of(change, after={**change.after, "qty": cast(Any, walle.JSON_NULL)})]"#,
    );
    fails(
        call(&f, &change(Op::Insert, &s, row), &s),
        "fn: output 0: column qty expects int, got JsonNull",
    );
}

// R17: a type walle has no kind for is delivered as text, so it takes a str.
#[test]
fn unknown_types_take_str() {
    let s = schema(vec![
        col("id", "int8", false, Some(1)),
        col("mood", "mood", false, None),
        col("moods", "_mood", false, None),
    ]);
    let row = vec![
        Value::Int(1),
        Value::Text("ok".into()),
        Value::Array(vec![Value::Text("ok".into())]),
    ];
    for (module, value, message) in [
        ("enum_int", "1", "column mood expects str, got int"),
        ("enum_dict", "{}", "column mood expects str, got dict"),
    ] {
        let body = format!(
            "    return [walle.Out.of(change, after={{**change.after, \"mood\": cast(Any, {value})}})]"
        );
        let f = function(module, &body);
        fails(
            call(&f, &change(Op::Insert, &s, row.clone()), &s),
            &format!("fn: output 0: {message}"),
        );
    }
    let f = function(
        "enum_array_int",
        r#"    return [walle.Out.of(change, after={**change.after, "moods": cast(Any, ["ok", 2])})]"#,
    );
    fails(
        call(&f, &change(Op::Insert, &s, row.clone()), &s),
        "fn: output 0: column moods expects str elements, got int",
    );
    let f = function("enum_ok", "    return [walle.Out.of(change)]");
    assert_eq!(
        call(&f, &change(Op::Insert, &s, row.clone()), &s).unwrap()[0]
            .change
            .after,
        Some(Row(row))
    );
}

// R18: an output's route sets only the sink's route fields, each of its kind.
#[test]
fn route_fields_follow_the_sink() {
    let s = users();
    for (module, route, message) in [
        (
            "route_unknown",
            r#"{"partition": "p"}"#,
            "route field partition is not a route field of this sink",
        ),
        (
            "route_text_as_map",
            r#"{"topic": {"a": "b"}}"#,
            "route field topic must be str, got dict",
        ),
        (
            "route_map_as_text",
            r#"{"headers": "h"}"#,
            "route field headers must be dict[str, str], got str",
        ),
        (
            "route_map_value",
            r#"{"headers": {"h": 1}}"#,
            "route field headers must be dict[str, str], got int",
        ),
    ] {
        let body = format!(
            "    return [walle.Out(change=change, after=dict(change.after), route=cast(Any, {route}))]"
        );
        let f = function(module, &body);
        fails(
            call(&f, &change(Op::Insert, &s, user_row()), &s),
            &format!("fn: output 0: {message}"),
        );
    }
    // A sink with no route fields takes no route at all.
    let f = function(
        "route_no_fields",
        r#"    return [walle.Out.of(change, route={"topic": "t"})]"#,
    );
    let error = f
        .call_change(&change(Op::Insert, &s, user_row()), &s, &[])
        .unwrap_err();
    assert_eq!(
        error.message,
        "fn: output 0: route field topic is not a route field of this sink"
    );
}

#[test]
fn integer_and_decimal_ranges() {
    let s = schema(vec![
        col("id", "int8", false, Some(1)),
        col("small", "int2", false, None),
        col("d", "numeric", false, None),
    ]);
    let row = vec![Value::Int(1), Value::Int(1), Value::Decimal("1".into())];
    for (module, after, message) in [
        (
            "int2_over",
            r#""small": 40000"#,
            "column small: int out of the int2 range",
        ),
        (
            "int8_over",
            r#""id": 2**64"#,
            "column id: int out of the int8 range",
        ),
        (
            "new_int_over",
            r#""extra": 2**64"#,
            "column extra: int out of the 64-bit range",
        ),
        (
            "decimal_huge",
            r#""d": Decimal("1E+200000")"#,
            "column d: Decimal out of the numeric range",
        ),
        (
            "decimal_scale",
            r#""d": Decimal("1E-20000")"#,
            "column d: Decimal out of the numeric range",
        ),
    ] {
        let body = format!("    return [walle.Out.of(change, after={{**change.after, {after}}})]");
        let f = function(module, &body);
        fails(
            call(&f, &change(Op::Insert, &s, row.clone()), &s),
            &format!("fn: output 0: {message}"),
        );
    }
    let f = function(
        "decimal_plain",
        r#"    return [walle.Out.of(change, after={**change.after, "d": Decimal("1.5E+5")})]"#,
    );
    let out = call(&f, &change(Op::Insert, &s, row), &s).unwrap();
    assert_eq!(
        out[0].change.after.as_ref().unwrap().0[2],
        Value::Decimal("150000".into())
    );
}

#[test]
fn deep_and_cyclic_values_fail() {
    let s = schema(vec![
        col("id", "int8", false, Some(1)),
        col("j", "jsonb", false, None),
        col("arr", "_int4", false, None),
    ]);
    let row = vec![
        Value::Int(1),
        Value::Json(serde_json::json!({})),
        Value::Array(vec![]),
    ];
    for (module, setup, after, message) in [
        (
            "cyclic_new",
            "l: list[Any] = []; l.append(l)",
            r#""extra": l"#,
            "column extra: a list in a new column must be flat (nest lists in a typed array column)",
        ),
        (
            "cyclic_array",
            "l: list[Any] = []; l.append(l)",
            r#""arr": l"#,
            "column arr: a value nested more than 64 levels deep",
        ),
        (
            "cyclic_json",
            "d: dict[str, Any] = {}; d['d'] = d",
            r#""j": d"#,
            "column j: a value nested more than 64 levels deep",
        ),
        (
            "mixed_new",
            "pass",
            r#""extra": [1, None, "x"]"#,
            "column extra: a list in a new column must hold one type, got int and str",
        ),
    ] {
        let body = format!(
            "    {setup}\n    return [walle.Out.of(change, after={{**change.after, {after}}})]"
        );
        let f = function(module, &body);
        fails(
            call(&f, &change(Op::Insert, &s, row.clone()), &s),
            &format!("fn: output 0: {message}"),
        );
    }
}

#[test]
fn aware_max_in_another_zone_is_not_infinity() {
    let s = schema(vec![
        col("id", "int8", false, Some(1)),
        col("tz", "timestamptz", false, None),
    ]);
    let f = function(
        "aware_max",
        r#"    tz = datetime.max.replace(tzinfo=timezone(timedelta(hours=2)))
    return [walle.Out.of(change, after={**change.after, "tz": tz})]"#,
    );
    let row = vec![Value::Int(1), Value::TimestampTz(0)];
    let out = call(&f, &change(Op::Insert, &s, row), &s).unwrap();
    // 9999-12-31T23:59:59.999999+02:00 is two hours before the UTC maximum: a real instant.
    assert_eq!(
        out[0].change.after.as_ref().unwrap().0[1],
        Value::TimestampTz(253_402_300_799_999_999 - 7_200_000_000)
    );
}

#[test]
fn sys_path_is_isolated() {
    let s = users();
    let site = std::fs::read_dir(venv().join("lib"))
        .unwrap()
        .filter_map(|e| Some(e.ok()?.path().join("site-packages")))
        .find(|p| p.is_dir())
        .unwrap();
    let f = function(
        "isolated",
        &r#"    import os, site, sys
    assert site.ENABLE_USER_SITE is False
    assert site.getusersitepackages() not in sys.path
    others = [p for p in sys.path if "site-packages" in p and os.path.realpath(p) != os.path.realpath(VENV_SITE)]
    assert not others, others
    return [walle.Out.of(change)]"#
            .replace("VENV_SITE", &format!("{site:?}")),
    );
    call(&f, &change(Op::Insert, &s, user_row()), &s).unwrap();
}

fn stub(s: &TableSchema, full_identity: bool) -> TableStub {
    TableStub {
        namespace: s.namespace.clone(),
        table: s.table.clone(),
        columns: s.columns.clone(),
        full_identity,
    }
}

/// The worker's positional fallback schema (`schemas.rs`): columns `"1"`, `"2"`, ... typed
/// `unknown`, nullable, with no key. Identity returns every value as it was.
#[test]
fn identity_on_a_positional_schema() {
    let columns = (1..=14)
        .map(|n| col(&n.to_string(), "unknown", true, None))
        .collect();
    let s = schema(columns);
    let row = vec![
        Value::Int(7),
        Value::Text("x".into()),
        Value::Timestamp(1_700_000_000_000_000),
        Value::Array(vec![
            Value::Array(vec![Value::Int(1), Value::Null]),
            Value::Array(vec![Value::Int(3), Value::Int(4)]),
        ]),
        Value::Json(serde_json::json!({"k": [1, null]})),
        Value::Json(serde_json::json!(5)),
        Value::Json(serde_json::Value::Null),
        Value::Null,
        Value::Decimal("2.50".into()),
        Value::Uuid(*b"0123456789abcdef"),
        // A jsonb[]: its elements stay JSON, a JSON list gains no dimension.
        Value::Array(vec![
            Value::Json(serde_json::json!(5)),
            Value::Json(serde_json::json!([1, 2])),
            Value::Null,
            Value::Json(serde_json::Value::Null),
        ]),
        // Mixed JSON elements, after a null: hinted by position.
        Value::Array(vec![
            Value::Null,
            Value::Json(serde_json::json!("s")),
            Value::Json(serde_json::json!({"a": [1]})),
            Value::Json(serde_json::json!(true)),
        ]),
        // A JSON input written back as another type (a datetime) is that type (P13).
        Value::Json(serde_json::json!("2020-01-01")),
        Value::Array(vec![Value::Text("a".into()), Value::Null]),
    ];
    let f = function("positional_identity", "    return [walle.Out.of(change)]");
    let input = change(Op::Insert, &s, row);
    assert_eq!(call(&f, &input, &s).unwrap()[0].change, input);
}

/// A computed column holds what CEL computed: JSON lists and maps are JSON again, never arrays,
/// and need not be flat or of one type.
#[test]
fn identity_on_computed_columns() {
    let s = schema(vec![
        col("id", "int8", false, Some(1)),
        col("list", "computed", true, None),
        col("map", "computed", true, None),
        col("n", "computed", true, None),
    ]);
    let row = vec![
        Value::Int(1),
        Value::Json(serde_json::json!([[1], "a"])),
        Value::Json(serde_json::json!({"k": {"x": [true]}})),
        Value::Int(3),
    ];
    let f = function("computed_identity", "    return [walle.Out.of(change)]");
    let input = change(Op::Insert, &s, row);
    assert_eq!(call(&f, &input, &s).unwrap()[0].change, input);
    // A dict or list written to a computed column is JSON.
    let f = function(
        "computed_write",
        r#"    return [walle.Out.of(change, after={**change.after, "n": [[1], "a"]})]"#,
    );
    let out = call(&f, &input, &s).unwrap();
    assert_eq!(
        out[0].change.after.as_ref().unwrap().0[3],
        Value::Json(serde_json::json!([[1], "a"]))
    );
}

/// `before` matches the stub type: the old row's key columns, or the full row under REPLICA
/// IDENTITY FULL.
#[test]
fn before_follows_the_identity() {
    let s = users();
    let mut input = change(Op::Update, &s, user_row());
    // As the source fills a default-identity old row: the key, and nulls.
    input.before = Some(Row(vec![
        Value::Int(1),
        Value::Null,
        Value::Null,
        Value::Null,
    ]));
    let f = function(
        "before_key_only",
        r#"    assert change.before == {"id": 1}, change.before
    return [walle.Out.of(change)]"#,
    );
    call(&f, &input, &s).unwrap();
    f.set_tables(&[stub(&s, false)]);
    call(&f, &input, &s).unwrap();

    input.before = Some(Row(user_row()));
    let f = function(
        "before_full",
        r#"    assert change.before == {"id": 1, "name": "ada", "qty": 3, "bio": "long text"}, change.before
    return [walle.Out.of(change)]"#,
    );
    f.set_tables(&[stub(&s, true)]);
    call(&f, &input, &s).unwrap();
    // Another table's identity does not apply.
    let mut other = stub(&s, true);
    other.table = "other".into();
    f.set_tables(&[other]);
    let error = call(&f, &input, &s).unwrap_err();
    assert_eq!(error.kind, PyCallErrorKind::Exception);
}

/// A non-JSON Python value in a column whose input was JSON is its own type (P13), and an
/// element past the input array's end is hinted by its first non-null element.
#[test]
fn positional_json_hint_takes_only_json_kinds() {
    let s = schema(vec![
        col("1", "unknown", true, None),
        col("2", "unknown", true, None),
    ]);
    let row = vec![
        Value::Json(serde_json::json!("x")),
        Value::Array(vec![Value::Null, Value::Json(serde_json::json!(1))]),
    ];
    let f = function(
        "positional_json_kinds",
        r#"    return [walle.Out.of(change, after={"1": datetime(2020, 1, 1), "2": [None, 1, [2], Decimal("1.5")]})]"#,
    );
    let out = call(&f, &change(Op::Insert, &s, row), &s).unwrap();
    let after = &out[0].change.after.as_ref().unwrap().0;
    assert_eq!(after[0], Value::Timestamp(1_577_836_800_000_000));
    assert_eq!(
        after[1],
        Value::Array(vec![
            Value::Null,
            Value::Json(serde_json::json!(1)),
            Value::Json(serde_json::json!([2])),
            Value::Decimal("1.5".into()),
        ])
    );
}

/// A positional schema has no key: `before` is the full old row, not `{}`.
#[test]
fn positional_before_is_the_full_row() {
    let s = schema(vec![
        col("1", "unknown", true, None),
        col("2", "unknown", true, None),
    ]);
    let mut input = change(Op::Delete, &s, vec![Value::Int(1), Value::Text("a".into())]);
    input.before = Some(Row(vec![Value::Int(1), Value::Text("a".into())]));
    let f = function(
        "positional_before",
        r#"    assert change.before == {"1": 1, "2": "a"} and change.key == {}, change.before
    return [walle.Out.of(change)]"#,
    );
    assert_eq!(call(&f, &input, &s).unwrap()[0].change, input);
}

/// Float NaN is a real source value (float8 'NaN'): it reaches Python as `nan` and comes back
/// bit for bit, in a column and in an array.
#[test]
fn nan_round_trips() {
    let s = schema(vec![
        col("id", "int8", false, Some(1)),
        col("f", "float8", false, None),
        col("fs", "_float8", false, None),
    ]);
    let row = vec![
        Value::Int(1),
        Value::Float(f64::NAN),
        Value::Array(vec![Value::Float(f64::NAN), Value::Float(1.5), Value::Null]),
    ];
    let f = function(
        "nan_identity",
        r#"    import math
    assert math.isnan(change.after["f"]) and math.isnan(change.after["fs"][0])
    return [walle.Out.of(change, after=dict(change.after))]"#,
    );
    let out = call(&f, &change(Op::Insert, &s, row), &s).unwrap();
    let after = &out[0].change.after.as_ref().unwrap().0;
    let Value::Float(f) = after[1] else {
        panic!("{after:?}")
    };
    assert_eq!(f.to_bits(), f64::NAN.to_bits());
    let Value::Array(items) = &after[2] else {
        panic!("{after:?}")
    };
    let Value::Float(f) = items[0] else {
        panic!("{items:?}")
    };
    assert_eq!(f.to_bits(), f64::NAN.to_bits());
    assert_eq!(items[1..], [Value::Float(1.5), Value::Null]);
}

/// ±infinity dates and timestamps are `walle.INFINITY`/`NEG_INFINITY` (R23); the extreme real
/// values (`datetime.max`, `date.max`, `datetime.min`) are themselves.
#[test]
fn infinity_and_extreme_values_round_trip() {
    let s = schema(vec![
        col("id", "int8", false, Some(1)),
        col("ts", "timestamp", false, None),
        col("tz", "timestamptz", false, None),
        col("d", "date", false, None),
        col("ts_max", "timestamp", false, None),
        col("ts_min", "timestamp", false, None),
        col("d_max", "date", false, None),
        col("ds", "_date", false, None),
    ]);
    let row = vec![
        Value::Int(1),
        Value::Timestamp(i64::MAX),
        Value::TimestampTz(i64::MIN),
        Value::Date(i32::MAX),
        Value::Timestamp(253_402_300_799_999_999),
        Value::Timestamp(-62_135_596_800_000_000),
        Value::Date(2_932_896),
        Value::Array(vec![
            Value::Date(i32::MIN),
            Value::Date(2_932_896),
            Value::Null,
        ]),
    ];
    let f = function(
        "infinity_identity",
        r#"    a = change.after
    assert a["ts"] is walle.INFINITY and a["tz"] is walle.NEG_INFINITY and a["d"] is walle.INFINITY
    assert a["ts_max"] == datetime.max and a["ts_min"] == datetime.min and a["d_max"] == date.max
    assert a["ds"] == [walle.NEG_INFINITY, date.max, None]
    return [walle.Out.of(change, after=dict(a))]"#,
    );
    let input = change(Op::Insert, &s, row.clone());
    assert_eq!(call(&f, &input, &s).unwrap()[0].change, input);
    // Infinity only in date and timestamp columns.
    for (module, after, message) in [
        (
            "infinity_in_int",
            r#""id": walle.INFINITY"#,
            "column id expects int, got Infinity",
        ),
        (
            "infinity_new_column",
            r#""extra": walle.INFINITY"#,
            "column extra: an infinity needs a date or timestamp column",
        ),
    ] {
        let body = format!("    return [walle.Out.of(change, after={{**change.after, {after}}})]");
        let f = function(module, &body);
        fails(
            call(&f, &change(Op::Insert, &s, row.clone()), &s),
            &format!("fn: output 0: {message}"),
        );
    }
}
