//! The batch API (plan 16c Task 7): frames over Arrow and Polars (P12, P15), lineage (P4a), the
//! load-time dry run, specials (R24 to R26) and the runtime checks on returned rows (R14).
//! `just ci-python` runs them.
#![cfg(feature = "runtime")]

mod support;

use std::sync::Arc;

use bytes::Bytes;
use walle_core::schema::{Column, TableSchema};
use walle_core::{Change, Op, Origin, Position, Row, SourceId, Specials, Txn, Value};
use walle_python::runtime::{Loaded, PyCallError, PyCallErrorKind, PyOut};

const DAY_MICROS: i64 = 86_400_000_000;

/// A batch function `fn` returning `body` (an expression over `frame`, the input `LazyFrame`).
/// `bad` is a Python UDF that raises on 3.
fn batch(module: &str, body: &str) -> Loaded {
    let source = format!(
        "import polars as pl\nimport walle\nfrom walle.batch import clear_special\n\
         from typing import Any\n\n\
         def bad(i: int) -> int:\n    if i == 3:\n        raise ValueError(\"bad row\")\n    return i\n\n\
         @walle.batch_transform\ndef fn(batch: walle.Batch[Any]) -> pl.LazyFrame:\n    \
         frame = batch.frame\n    return {body}\n"
    );
    support::load(module, &source, "fn").unwrap()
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
        table: "orders".into(),
        version: 1,
        columns,
        first_position: Position::from_bytes(Bytes::from_static(b"\x01")),
        last_position: Position::from_bytes(Bytes::from_static(b"\x01")),
    })
}

/// A numeric(precision, scale) column: its typmod in `source`, as the Postgres source records it.
fn numeric(name: &str, precision: i64, scale: i64, nullable: bool) -> Column {
    Column {
        source: serde_json::json!({ "typmod": ((precision << 16) | scale) + 4 }),
        ..col(name, "numeric", nullable, None)
    }
}

/// id int8 (key), total numeric(12, 2), note text (nullable).
fn orders() -> Arc<TableSchema> {
    schema(vec![
        col("id", "int8", false, Some(1)),
        numeric("total", 12, 2, false),
        col("note", "text", true, None),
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
        table: schema.table.clone(),
        op,
        key: Row(key),
        before: (op == Op::Delete).then(|| Row(row.clone())),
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

fn order(id: i64, total: &str) -> Change {
    change(
        Op::Insert,
        &orders(),
        vec![
            Value::Int(id),
            Value::Decimal(total.into()),
            Value::Text(format!("n{id}")),
        ],
    )
}

type Results = Vec<Result<Vec<PyOut>, PyCallError>>;

fn call(f: &Loaded, changes: &[Change], specials: Specials) -> Results {
    let schema = changes[0].schema.clone().unwrap();
    f.call_batch(changes, &schema, specials)
        .expect("no exception")
}

/// The single output of each change.
fn single(results: Results) -> Vec<Change> {
    results
        .into_iter()
        .map(|r| {
            let mut outs = r.expect("delivered");
            assert_eq!(outs.len(), 1);
            outs.remove(0).change
        })
        .collect()
}

fn failed(result: &Result<Vec<PyOut>, PyCallError>, message: &str) {
    match result {
        Err(e) => {
            assert_eq!(e.kind, PyCallErrorKind::Conversion);
            assert_eq!(e.message, message);
        }
        Ok(outs) => panic!("expected {message:?}, got {outs:?}"),
    }
}

fn column(c: &Change, name: &str) -> Value {
    let schema = c.schema.as_ref().unwrap();
    let i = schema
        .columns
        .iter()
        .position(|col| col.name == name)
        .unwrap();
    c.after.as_ref().unwrap().0[i].clone()
}

/// Every column type of the stubs' mapping, and arrays, through an identity frame and back.
#[test]
fn arrow_round_trip_every_type() {
    let s = schema(vec![
        col("id", "int8", false, Some(1)),
        col("small", "int2", true, None),
        col("f", "float8", true, None),
        col("n", "numeric", true, None),
        col("t", "text", true, None),
        col("b", "bool", true, None),
        col("bin", "bytea", true, None),
        col("j", "jsonb", true, None),
        col("u", "uuid", true, None),
        col("d", "date", true, None),
        col("tm", "time", true, None),
        col("ttz", "timetz", true, None),
        col("ts", "timestamp", true, None),
        col("tstz", "timestamptz", true, None),
        col("mood", "mood", true, None),
        col("ints", "_int4", true, None),
        col("grid", "_int8", true, None),
        col("docs", "_jsonb", true, None),
        col("extra", "computed", true, None),
    ]);
    let row = |id: i64| {
        vec![
            Value::Int(id),
            Value::Int(-7),
            Value::Float(f64::NAN),
            Value::Decimal("12.50".into()),
            Value::Text("ünï".into()),
            Value::Bool(true),
            Value::Bytes(Bytes::from_static(b"\x00\x01")),
            Value::Json(serde_json::json!({"a": [1, null, "x"]})),
            Value::Uuid([7; 16]),
            Value::Date(19_000),
            Value::Time(3_723_000_004),
            Value::TimeTz {
                micros: 3_600_000_000,
                offset_secs: -18_000,
            },
            Value::Timestamp(1_700_000_000_123_456),
            Value::TimestampTz(-62_135_596_800_000_000),
            Value::Text("happy".into()),
            Value::Array(vec![Value::Int(1), Value::Null]),
            Value::Array(vec![Value::Int(2), Value::Int(3)]),
            Value::Array(vec![
                Value::Json(serde_json::Value::Null),
                Value::Null,
                Value::Json(serde_json::json!([1])),
            ]),
            Value::Json(serde_json::json!({"k": 1})),
        ]
    };
    let mut nulls = row(2);
    for v in nulls.iter_mut().skip(1) {
        *v = Value::Null;
    }
    let changes = vec![
        change(Op::Insert, &s, row(1)),
        change(Op::Insert, &s, nulls),
    ];
    for f in [
        batch("rt_identity", "frame"),
        batch(
            "rt_rebuild",
            "frame.with_columns(pl.col(c) for c in frame.collect_schema().names())",
        ),
    ] {
        let outs = single(call(&f, &changes, Specials::Reject));
        for (out, input) in outs.iter().zip(&changes) {
            assert!(
                support::values::same_change(out, input),
                "\n out {out:?}\n  in {input:?}"
            );
        }
    }
}

#[test]
fn batch_with_column_expression() {
    let f = batch(
        "expr",
        "frame.with_columns((pl.col(\"total\") * 100).alias(\"cents\"), pl.lit(\"x\").alias(\"tag\"))",
    );
    let outs = single(call(
        &f,
        &[order(1, "12.34"), order(2, "0.50")],
        Specials::Reject,
    ));
    assert_eq!(column(&outs[0], "cents"), Value::Decimal("1234.00".into()));
    assert_eq!(column(&outs[1], "tag"), Value::Text("x".into()));
    // The input's columns are unchanged, the total keeping its text.
    assert_eq!(column(&outs[1], "total"), Value::Decimal("0.50".into()));
    let schema = outs[0].schema.as_ref().unwrap();
    assert_eq!(schema.columns[3].name, "cents");
    assert_eq!(schema.columns[3].type_name, "computed");
    assert_eq!(outs[0].key, Row(vec![Value::Int(1)]));
}

#[test]
fn batch_drop_row_column_rejected_at_dry_run() {
    let f = batch("drop_row", "frame.drop(\"_walle_row\")");
    assert_eq!(
        f.dry_run(&orders()),
        Err("the function dropped the _walle_row column".to_owned())
    );
    let ok = batch(
        "dry_ok",
        "frame.with_columns((pl.col(\"total\") * 2).alias(\"x\"))",
    );
    assert_eq!(ok.dry_run(&orders()), Ok(()));
    // At runtime too: every change of the frame fails.
    let results = call(&f, &[order(1, "1")], Specials::Reject);
    failed(
        &results[0],
        "fn: the function dropped the _walle_row column",
    );
}

#[test]
fn batch_dry_run_missing_column() {
    let f = batch("typo", "frame.with_columns(pl.col(\"totl\") * 2)");
    let error = f.dry_run(&orders()).unwrap_err();
    assert!(error.starts_with("ColumnNotFoundError: "), "{error}");
    assert!(error.contains("totl"), "{error}");
}

#[test]
fn batch_reorder_and_duplicate_restored() {
    // Reversed, the second row duplicated, the third filtered.
    let f = batch(
        "reorder",
        "pl.concat([frame, frame.filter(pl.col(\"id\") == 2).with_columns(pl.lit(\"dup\").alias(\"note\"))])\
         .filter(pl.col(\"id\") != 3).sort(\"id\", descending=True, maintain_order=True)",
    );
    let changes = [order(1, "1"), order(2, "2"), order(3, "3")];
    let results = call(&f, &changes, Specials::Reject);
    let notes = |r: &Result<Vec<PyOut>, PyCallError>| {
        r.as_ref()
            .unwrap()
            .iter()
            .map(|o| column(&o.change, "note"))
            .collect::<Vec<_>>()
    };
    assert_eq!(notes(&results[0]), vec![Value::Text("n1".into())]);
    // A fan-out in frame order.
    assert_eq!(
        notes(&results[1]),
        vec![Value::Text("n2".into()), Value::Text("dup".into())]
    );
    assert!(results[2].as_ref().unwrap().is_empty(), "filtered");
}

/// A raising UDF fails the whole call (the worker bisects, R27); a row-independent function
/// gives one row the same outputs in a full batch as alone.
#[test]
fn batch_exception_bisects() {
    let f = batch(
        "raises",
        "frame.with_columns(pl.col(\"id\").map_elements(bad, return_dtype=pl.Int64).alias(\"checked\"))",
    );
    let all: Vec<Change> = (1..=5).map(|i| order(i, "1")).collect();
    let schema = orders();
    let error = f.call_batch(&all, &schema, Specials::Reject).unwrap_err();
    assert_eq!(error.kind, PyCallErrorKind::Exception);
    assert!(error.message.starts_with("fn: "), "{}", error.message);
    assert!(error.message.contains("bad row"), "{}", error.message);
    let without: Vec<Change> = all
        .iter()
        .filter(|c| c.key.0[0] != Value::Int(3))
        .cloned()
        .collect();
    let full = single(call(&f, &without, Specials::Reject));
    for (i, c) in without.iter().enumerate() {
        let alone = single(call(&f, std::slice::from_ref(c), Specials::Reject));
        assert_eq!(alone[0], full[i], "row-independent");
    }
    assert!(
        f.call_batch(&[order(3, "1")], &schema, Specials::Reject)
            .is_err()
    );
}

/// R14: wrong dtypes, nulls in NOT NULL columns, a dropped key column and a changed `_walle_op`
/// are caught at runtime; a bad row fails only its change.
#[test]
fn batch_outputs_are_checked() {
    let changes = [order(1, "1.5"), order(2, "2")];
    let cases = [
        (
            "wrong_dtype",
            "frame.with_columns(pl.col(\"id\").cast(pl.Float64))",
            "fn: column id is Float64, expected Int64 (its P12 dtype)",
        ),
        (
            "wrong_text",
            "frame.with_columns(pl.col(\"total\").cast(pl.String))",
            "fn: column total is Utf8View, expected Decimal128(38, 2) (its P12 dtype)",
        ),
        (
            "drops_key",
            "frame.drop(\"id\")",
            "fn: missing key column id",
        ),
        (
            "bad_new_dtype",
            "frame.with_columns(pl.duration(days=1).alias(\"d\"))",
            "fn: column d has the dtype Duration(µs), which walle cannot deliver",
        ),
    ];
    for (module, body, message) in cases {
        let results = call(&batch(module, body), &changes, Specials::Reject);
        failed(&results[0], message);
        failed(&results[1], message);
    }
    // Per row: only the bad row's change fails.
    let f = batch(
        "null_total",
        "frame.with_columns(pl.when(pl.col(\"id\") == 2).then(None).otherwise(pl.col(\"total\")).alias(\"total\"))",
    );
    let results = call(&f, &changes, Specials::Reject);
    assert!(results[0].is_ok());
    failed(&results[1], "fn: column total is not nullable, got null");
    let f = batch(
        "op_change",
        "frame.with_columns(pl.when(pl.col(\"id\") == 1).then(pl.lit(\"delete\")).otherwise(pl.col(\"_walle_op\")).alias(\"_walle_op\"))",
    );
    let results = call(&f, &changes, Specials::Reject);
    failed(
        &results[0],
        "fn: _walle_op changed from insert to delete; a batch function cannot change the op",
    );
    assert!(results[1].is_ok());
    let f = batch(
        "int_range",
        "frame.with_columns(pl.lit(70000).alias(\"q\")).with_columns(pl.col(\"q\").cast(pl.Int64))",
    );
    assert!(
        call(&f, &changes, Specials::Reject)[0].is_ok(),
        "a new column has no range"
    );
}

fn timed() -> Arc<TableSchema> {
    schema(vec![
        col("id", "int8", false, Some(1)),
        col("d", "date", true, None),
        col("t", "time", true, None),
        col("tz", "timetz", true, None),
        col("n", "numeric", true, None),
    ])
}

fn timed_change(id: i64, d: i32, t: i64, n: &str) -> Change {
    change(
        Op::Insert,
        &timed(),
        vec![
            Value::Int(id),
            Value::Date(d),
            Value::Time(t),
            Value::TimeTz {
                micros: t,
                offset_secs: 3600,
            },
            Value::Decimal(n.into()),
        ],
    )
}

/// R26: under `reject` a change holding a special fails before the call, the rest run; under
/// `allow` specials round-trip, and touching one fails its change (R25).
#[test]
fn batch_specials_reject_and_allow() {
    let changes = [
        timed_change(1, i32::MAX, DAY_MICROS, "1"),
        timed_change(2, 0, 0, "NaN"),
        timed_change(3, 0, 0, "1.25"),
    ];
    let f = batch("specials_identity", "frame");
    let results = call(&f, &changes, Specials::Reject);
    failed(
        &results[0],
        "fn: column d holds ±infinity, column t holds 24:00, column tz holds 24:00; \
         use a per-change function or set specials: allow",
    );
    failed(
        &results[1],
        "fn: column n holds NaN; use a per-change function or set specials: allow",
    );
    assert_eq!(single(vec![results[2].clone()])[0], changes[2]);

    let outs = single(call(&f, &changes, Specials::Allow));
    assert_eq!(outs, changes.to_vec());

    let f = batch(
        "specials_write",
        "frame.with_columns(pl.col(\"d\").fill_null(pl.date(2000, 1, 1)))",
    );
    let results = call(&f, &changes, Specials::Allow);
    failed(
        &results[0],
        "fn: column d held ±infinity; replace it only after walle.batch.clear_special(frame, \"d\")",
    );
    assert!(results[1].is_ok() && results[2].is_ok());

    let f = batch(
        "specials_cleared",
        "clear_special(frame, \"d\").with_columns(pl.col(\"d\").fill_null(pl.date(2000, 1, 1)))",
    );
    let outs = single(call(&f, &changes, Specials::Allow));
    assert_eq!(column(&outs[0], "d"), Value::Date(10_957));
    assert_eq!(
        column(&outs[0], "t"),
        Value::Time(DAY_MICROS),
        "still restored"
    );

    let f = batch(
        "specials_dropped",
        "frame.with_columns(pl.col(\"_walle_special\").list.filter(pl.element().struct.field(\"column\") != \"t\"))",
    );
    let results = call(&f, &changes, Specials::Allow);
    failed(
        &results[0],
        "fn: column t held 24:00, and its _walle_special entry is gone; replace it only through \
         walle.batch.clear_special",
    );
    // A new column computed from a special cell is null: walle cannot trace lineage (R25).
    let f = batch(
        "specials_derived",
        "frame.with_columns(pl.col(\"d\").dt.year().alias(\"year\"))",
    );
    let outs = single(call(&f, &changes, Specials::Allow));
    assert_eq!(column(&outs[0], "year"), Value::Null);
    assert_eq!(column(&outs[0], "d"), Value::Date(i32::MAX));
}

/// An update's unchanged TOAST column is a null plus `_walle_unchanged`, and comes back
/// unchanged; writing it fails its change.
#[test]
fn batch_unchanged_toast() {
    let s = orders();
    let mut update = change(
        Op::Update,
        &s,
        vec![Value::Int(1), Value::Decimal("1".into()), Value::Null],
    );
    update.changed_cols = Some(vec![0, 1]);
    let delete = change(
        Op::Delete,
        &s,
        vec![Value::Int(2), Value::Decimal("2".into()), Value::Null],
    );
    let outs = single(call(
        &batch("toast_identity", "frame"),
        &[update.clone(), delete.clone()],
        Specials::Reject,
    ));
    assert_eq!(outs, vec![update.clone(), delete]);
    let results = call(
        &batch(
            "toast_write",
            "frame.with_columns(pl.lit(\"x\").alias(\"note\"))",
        ),
        &[update],
        Specials::Reject,
    );
    failed(
        &results[0],
        "fn: column note is unchanged; drop it from _walle_unchanged to set it",
    );
}

/// A function that returns no `LazyFrame` fails every change of the call.
#[test]
fn batch_must_return_a_lazy_frame() {
    let f = batch("eager", "frame.collect()");
    let results = call(&f, &[order(1, "1")], Specials::Reject);
    failed(
        &results[0],
        "fn: returned DataFrame, not a polars.LazyFrame",
    );
    assert_eq!(
        f.dry_run(&orders()),
        Err("returned DataFrame, not a polars.LazyFrame".to_owned())
    );
}

/// id int8 (key), total numeric(12, 2), raw numeric (unconstrained), tags int8[], extra computed.
fn priced() -> Arc<TableSchema> {
    schema(vec![
        col("id", "int8", false, Some(1)),
        numeric("total", 12, 2, true),
        col("raw", "numeric", true, None),
        col("tags", "_int8", true, None),
        col("extra", "computed", true, None),
    ])
}

fn priced_change(id: i64, total: Value, raw: Value, tags: Value, extra: Value) -> Change {
    change(
        Op::Insert,
        &priced(),
        vec![Value::Int(id), total, raw, tags, extra],
    )
}

/// R28: frame dtypes come from the schema alone. The same row gets the same frame dtypes, outcome
/// and delivered bytes alone, with batch-mates holding other values, or with all-null batch-mates;
/// a computed decimal's scale does not depend on its batch-mates.
#[test]
fn batch_frame_is_schema_driven() {
    let f = batch(
        "schema_driven",
        "frame.with_columns(\
         pl.lit(str(frame.collect_schema())).alias(\"dtypes\"), \
         (pl.col(\"total\") * 100).alias(\"cents\"))",
    );
    let row = priced_change(
        1,
        Value::Decimal("1.5".into()),
        Value::Decimal("2.25".into()),
        Value::Array(vec![Value::Int(1)]),
        Value::Int(3),
    );
    let present = priced_change(
        2,
        Value::Decimal("1234567890.25".into()),
        Value::Decimal("0.000000000001".into()),
        Value::Array(vec![Value::Int(5), Value::Null]),
        Value::Text("x".into()),
    );
    let nulls = priced_change(3, Value::Null, Value::Null, Value::Null, Value::Null);
    let first = |changes: &[Change]| single(call(&f, changes, Specials::Reject)).remove(0);
    let alone = first(std::slice::from_ref(&row));
    let with_present = first(&[row.clone(), present]);
    let with_nulls = first(&[row.clone(), nulls]);
    let bytes = |c: &Change| serde_json::to_vec(&walle_core::payload::ChangeV1::new(c)).unwrap();
    assert_eq!(alone, with_present);
    assert_eq!(alone, with_nulls);
    assert_eq!(bytes(&alone), bytes(&with_present));
    assert_eq!(bytes(&alone), bytes(&with_nulls));
    assert_eq!(column(&alone, "cents"), Value::Decimal("150.00".into()));
    assert_eq!(column(&alone, "total"), Value::Decimal("1.5".into()));
    assert_eq!(column(&alone, "extra"), Value::Int(3));
    let Value::Text(dtypes) = column(&alone, "dtypes") else {
        panic!("a text column")
    };
    for dtype in [
        "'total': Decimal(precision=38, scale=2)",
        "'raw': String",
        "'tags': List(Int64)",
        "'extra': String",
    ] {
        assert!(dtypes.contains(dtype), "{dtypes}");
    }
}

/// A value its frame column cannot hold fails its change, whatever the batch; a delete passes
/// untouched whatever its before image holds.
#[test]
fn unfit_values_fail_per_value() {
    let f = batch("unfit", "frame");
    let grid = priced_change(
        1,
        Value::Null,
        Value::Null,
        Value::Array(vec![Value::Array(vec![Value::Int(1)])]),
        Value::Null,
    );
    let wide = priced_change(
        2,
        Value::Decimal("1.125".into()),
        Value::Null,
        Value::Null,
        Value::Null,
    );
    let mut delete = change(
        Op::Delete,
        &priced(),
        vec![
            Value::Int(3),
            Value::Decimal("123456789012.5".into()),
            Value::Decimal("NaN".into()),
            Value::Array(vec![Value::Array(vec![])]),
            Value::Null,
        ],
    );
    delete.key = Row(vec![Value::Int(3)]);
    let results = call(&f, &[grid, wide, delete.clone()], Specials::Reject);
    failed(
        &results[0],
        "fn: column tags holds a multi-dimensional array, which a batch frame cannot carry; \
         use a per-change function",
    );
    failed(
        &results[1],
        "fn: column total holds a numeric that does not fit its type's Decimal(38, 2); \
         use a per-change function",
    );
    assert_eq!(single(vec![results[2].clone()])[0], delete);
}

/// R28: with fixed frame dtypes, the dry run checks the output layout at load: a wrong dtype, a
/// dropped key column or a dropped meta column fails load.
#[test]
fn batch_dry_run_checks_the_layout() {
    let cases = [
        (
            "dry_dtype",
            "frame.with_columns(pl.col(\"id\").cast(pl.Float64))",
            "column id is Float64, expected Int64 (its P12 dtype)",
        ),
        ("dry_key", "frame.drop(\"id\")", "missing key column id"),
        (
            "dry_meta",
            "frame.drop(\"_walle_special\")",
            "the function dropped the _walle_special column",
        ),
        (
            "dry_new",
            "frame.with_columns(pl.duration(days=1).alias(\"d\"))",
            "column d has the dtype Duration(µs), which walle cannot deliver",
        ),
    ];
    for (module, body, message) in cases {
        assert_eq!(
            batch(module, body).dry_run(&orders()),
            Err(message.to_owned())
        );
    }
    let ok = batch(
        "dry_fine",
        "frame.with_columns(pl.lit(None).alias(\"nothing\"), pl.col(\"note\").str.to_uppercase())",
    );
    assert_eq!(ok.dry_run(&orders()), Ok(()));
}

/// R14: a null key column, null meta lists and a `_walle_special` entry the input did not hold
/// fail their row's change; a row that cannot be traced to its input (`_walle_row` null,
/// negative or out of range) fails the call, which the worker bisects (R27).
#[test]
fn batch_rows_are_checked() {
    let changes = [order(1, "1"), order(2, "2")];
    let when_1 = |column: &str, value: &str| {
        format!(
            "frame.with_columns(pl.when(pl.col(\"id\") == 1).then({value}).otherwise(pl.col(\"{column}\")).alias(\"{column}\"))"
        )
    };
    let cases = [
        (
            "null_key",
            "frame.with_columns(pl.when(pl.col(\"id\") == 1).then(None).otherwise(pl.col(\"id\")).alias(\"id\"))".to_owned(),
            "fn: key column id is null",
        ),
        (
            "null_unchanged",
            when_1("_walle_unchanged", "None"),
            "fn: _walle_unchanged must stay a list (a null would turn unchanged columns into nulls)",
        ),
        (
            "null_special",
            when_1("_walle_special", "None"),
            "fn: _walle_special must stay a list",
        ),
        (
            "made_up_special",
            when_1(
                "_walle_special",
                "pl.lit([{\"column\": \"note\", \"value\": \"infinity\"}])",
            ),
            "fn: column note: _walle_special lists a value its input did not hold",
        ),
    ];
    for (module, body, message) in cases {
        let results = call(&batch(module, &body), &changes, Specials::Reject);
        failed(&results[0], message);
        assert!(
            results[1].is_ok(),
            "{module}: only the bad row's change fails"
        );
    }
    let schema = orders();
    for (module, value, shown) in [
        ("row_null", "None", "null"),
        ("row_negative", "-1", "-1"),
        ("row_out_of_range", "7", "7"),
    ] {
        let f = batch(
            module,
            &format!(
                "frame.with_columns(pl.when(pl.col(\"id\") == 1).then(pl.lit({value}, dtype=pl.Int64)).otherwise(pl.col(\"_walle_row\").cast(pl.Int64)).alias(\"_walle_row\"))"
            ),
        );
        let error = f
            .call_batch(&changes, &schema, Specials::Reject)
            .unwrap_err();
        assert_eq!(error.kind, PyCallErrorKind::Conversion);
        assert_eq!(
            error.message,
            format!(
                "fn: an output row has _walle_row {shown}, expected an input position in [0, 2)"
            )
        );
    }
}

/// A float the function writes into a wire cell (a column with no type) or into a JSON cell is
/// decoded bit for bit (serde_json's `float_roundtrip`, under the `runtime` feature): the
/// boundary case 1.0715660391465826e-75 and a sweep of random finite f64 bit patterns. NaN in a
/// wire cell is NaN (its payload bits are canonicalised: the wire form is the string "NaN").
#[test]
fn rewritten_floats_decode_exactly() {
    let s = schema(vec![
        col("id", "int8", false, Some(1)),
        col("bits", "int8", false, None),
        col("doc", "jsonb", true, None),
        col("extra", "computed", true, None),
    ]);
    let source = "import json, struct\nimport polars as pl\nimport walle\nfrom typing import Any\n\n\
        def value(bits: int) -> float:\n    return struct.unpack('<d', struct.pack('<q', bits))[0]\n\n\
        def wire(bits: int) -> str:\n    return json.dumps({'t': 'float', 'v': value(bits)}, separators=(',', ':'))\n\n\
        def doc(bits: int) -> str:\n    return json.dumps({'x': value(bits)})\n\n\
        @walle.batch_transform\ndef fn(batch: walle.Batch[Any]) -> pl.LazyFrame:\n    \
        return batch.frame.with_columns(\n        \
        pl.col('bits').map_elements(wire, return_dtype=pl.String).alias('extra'),\n        \
        pl.col('bits').map_elements(doc, return_dtype=pl.String).alias('doc'),\n    )\n";
    let f = support::load("floats_exact", source, "fn").unwrap();
    let mut bits = vec![1.0715660391465826e-75f64.to_bits()];
    let mut x: u64 = 0x9E37_79B9_7F4A_7C15;
    while bits.len() < 2000 {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        if f64::from_bits(x).is_finite() {
            bits.push(x);
        }
    }
    let changes: Vec<Change> = bits
        .iter()
        .enumerate()
        .map(|(i, b)| {
            change(
                Op::Insert,
                &s,
                vec![
                    Value::Int(i as i64),
                    Value::Int(*b as i64),
                    Value::Null,
                    Value::Null,
                ],
            )
        })
        .collect();
    let outs = single(call(&f, &changes, Specials::Reject));
    for (out, b) in outs.iter().zip(&bits) {
        let Value::Float(got) = column(out, "extra") else {
            panic!("a float in the wire cell")
        };
        assert_eq!(got.to_bits(), *b, "wire {}", f64::from_bits(*b));
        let Value::Json(doc) = column(out, "doc") else {
            panic!("JSON in the json cell")
        };
        let got = doc["x"].as_f64().unwrap();
        assert_eq!(got.to_bits(), *b, "json {}", f64::from_bits(*b));
    }

    let nan = batch(
        "nan_wire",
        "frame.with_columns(pl.lit('{\"t\":\"float\",\"v\":\"NaN\"}').alias(\"extra\"))",
    );
    let s2 = schema(vec![
        col("id", "int8", false, Some(1)),
        col("extra", "computed", true, None),
    ]);
    let input = change(Op::Insert, &s2, vec![Value::Int(1), Value::Null]);
    let out = single(call(&nan, &[input], Specials::Reject)).remove(0);
    assert!(matches!(column(&out, "extra"), Value::Float(f) if f.is_nan()));
}
