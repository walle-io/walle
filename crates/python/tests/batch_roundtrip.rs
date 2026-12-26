//! The batch API's identity round-trip property (plan 16c Task 7, R21): an identity batch
//! function, one returning the frame as it is and one rebuilding every column with
//! `with_columns`, delivers exactly the changes it got, for every value of every column type,
//! every op, unchanged TOAST columns, both identities, the positional fallback schema and
//! computed columns, several changes per frame. Frame dtypes come from the schema alone (R28), so
//! every change's outcome is decided by its own row: specials (±infinity, numeric NaN, 24:00)
//! round-trip under `specials: allow`, and under `reject` fail with the exact message; a value no
//! frame column of its type can hold (a multi-dimensional array, a special inside an array) fails
//! with the exact message; a delete always passes; columns with no type (computed, positional)
//! carry any value exactly. `just ci-python` runs it.
#![cfg(feature = "runtime")]

mod support;

use std::sync::{Arc, OnceLock};

use bytes::Bytes;
use proptest::prelude::*;
use support::values::{DAY_MICROS, cell, column_type, same_change};
use walle_core::payload::ChangeV1;
use walle_core::schema::{Column, TableSchema};
use walle_core::{Change, Op, Origin, Position, Row, SourceId, Specials, Txn, Value};
use walle_python::runtime::Loaded;

#[derive(Debug, Clone, Copy)]
enum Mode {
    Typed,
    /// The worker's positional fallback: columns `"1"`, `"2"`, ... typed `unknown`, no key.
    Positional,
}

#[derive(Debug, Clone)]
struct RowCase {
    op: Op,
    after: Vec<Value>,
    before: Vec<Value>,
    with_before: bool,
    unchanged: Vec<bool>,
}

#[derive(Debug, Clone)]
struct Case {
    mode: Mode,
    allow: bool,
    /// After `id`: (type, nullable); computed columns are typed `computed` (their values of one
    /// type per column, as a CEL expression gives).
    columns: Vec<(String, bool)>,
    rows: Vec<RowCase>,
}

fn op() -> impl Strategy<Value = Op> {
    prop_oneof![
        Just(Op::Insert),
        Just(Op::Read),
        Just(Op::Update),
        Just(Op::Delete)
    ]
}

fn case() -> impl Strategy<Value = Case> {
    let mode = prop_oneof![Just(Mode::Typed), Just(Mode::Positional)];
    let typed = proptest::collection::vec((column_type(), any::<bool>()), 1..5);
    let computed = proptest::collection::vec(column_type(), 0..2);
    (mode, any::<bool>(), typed, computed, 1..4usize)
        .prop_flat_map(|(mode, allow, typed, computed, n)| {
            let mut columns = vec![("int8".to_owned(), false)];
            let mut value_types = vec!["int8".to_owned()];
            for (t, nullable) in typed {
                value_types.push(t.clone());
                columns.push((t, nullable));
            }
            for t in computed {
                value_types.push(t);
                columns.push(("computed".to_owned(), true));
            }
            let row = {
                let cells: Vec<_> = columns
                    .iter()
                    .zip(&value_types)
                    .map(|((_, nullable), t)| cell(t, *nullable))
                    .collect();
                let width = columns.len();
                (
                    op(),
                    cells.clone(),
                    cells,
                    any::<bool>(),
                    proptest::collection::vec(any::<bool>(), width),
                )
                    .prop_map(|(op, after, before, with_before, unchanged)| {
                        RowCase {
                            op,
                            after,
                            before,
                            with_before,
                            unchanged,
                        }
                    })
            };
            (
                Just(mode),
                Just(allow),
                Just(columns),
                proptest::collection::vec(row, n),
            )
        })
        .prop_map(|(mode, allow, columns, rows)| Case {
            mode,
            allow,
            columns,
            rows,
        })
}

/// The fixed-length Postgres types (never an unchanged TOAST value), as `stubs.rs` lists them.
const FIXED_LENGTH: &[&str] = &[
    "bool",
    "int2",
    "int4",
    "int8",
    "oid",
    "float4",
    "float8",
    "date",
    "time",
    "timetz",
    "timestamp",
    "timestamptz",
    "uuid",
    "interval",
];

fn build(case: &Case) -> (Arc<TableSchema>, Vec<Change>) {
    let positional = matches!(case.mode, Mode::Positional);
    let columns: Vec<Column> = case
        .columns
        .iter()
        .enumerate()
        .map(|(i, (t, nullable))| match positional {
            true => Column {
                name: (i + 1).to_string(),
                type_name: "unknown".into(),
                nullable: true,
                key_ordinal: None,
                source: serde_json::Value::Null,
            },
            false => Column {
                name: if i == 0 { "id".into() } else { format!("c{i}") },
                type_name: t.clone(),
                nullable: *nullable,
                key_ordinal: (i == 0).then_some(1),
                source: serde_json::json!({}),
            },
        })
        .collect();
    let schema = Arc::new(TableSchema {
        source_id: SourceId::from("pg"),
        namespace: "public".into(),
        table: "t".into(),
        version: 1,
        columns,
        first_position: Position::from_bytes(Bytes::from_static(b"\x01")),
        last_position: Position::from_bytes(Bytes::from_static(b"\x01")),
    });
    let changes = case
        .rows
        .iter()
        .map(|row| {
            let mut after = row.after.clone();
            let mut changed_cols = None;
            if row.op == Op::Update {
                let unchanged: Vec<bool> = schema
                    .columns
                    .iter()
                    .zip(&row.unchanged)
                    .map(|(c, u)| {
                        *u && c.key_ordinal.is_none()
                            && !FIXED_LENGTH.contains(&c.type_name.as_str())
                    })
                    .collect();
                if unchanged.iter().any(|u| *u) {
                    for (value, u) in after.iter_mut().zip(&unchanged) {
                        if *u {
                            *value = Value::Null;
                        }
                    }
                    changed_cols = Some(
                        (0..unchanged.len())
                            .filter(|&i| !unchanged[i])
                            .map(|i| u16::try_from(i).unwrap())
                            .collect(),
                    );
                }
            }
            let key = match positional {
                true => Row(Vec::new()),
                false => Row(vec![row.after[0].clone()]),
            };
            let before = (matches!(row.op, Op::Update | Op::Delete) && row.with_before)
                .then(|| Row(row.before.clone()));
            Change {
                replay: None,
                source_id: SourceId::from("pg"),
                namespace: "public".into(),
                table: "t".into(),
                op: row.op,
                key,
                before,
                after: (row.op != Op::Delete).then_some(Row(after)),
                changed_cols,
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
                schema: Some(Arc::clone(&schema)),
                trace: None,
                route: None,
                output_index: 0,
                enriched: None,
            }
        })
        .collect();
    (schema, changes)
}

/// The row a change shows in its frame, with an update's unchanged columns left out (`Null`).
fn frame_row(change: &Change, schema: &TableSchema) -> Vec<Value> {
    match change.op {
        Op::Delete => match &change.before {
            Some(before) => before.0.clone(),
            None => {
                let mut row = vec![Value::Null; schema.columns.len()];
                if !change.key.0.is_empty() {
                    row[0] = change.key.0[0].clone();
                }
                row
            }
        },
        _ => change.after.as_ref().unwrap().0.clone(),
    }
}

/// How a special value is named in messages, if `v` is one.
fn special(v: &Value) -> Option<&'static str> {
    match v {
        Value::Timestamp(i64::MAX | i64::MIN)
        | Value::TimestampTz(i64::MAX | i64::MIN)
        | Value::Date(i32::MAX | i32::MIN) => Some("±infinity"),
        Value::Decimal(t) if t == "Infinity" || t == "-Infinity" => Some("±infinity"),
        Value::Decimal(t) if t == "NaN" => Some("NaN"),
        Value::Time(DAY_MICROS)
        | Value::TimeTz {
            micros: DAY_MICROS, ..
        } => Some("24:00"),
        _ => None,
    }
}

/// Why a typed array column's value has no frame cell, if it has none: a multi-dimensional
/// array, or a special element.
fn unfit(column: &str, v: &Value) -> Option<String> {
    let Value::Array(items) = v else { return None };
    items.iter().find_map(|item| match item {
        Value::Array(_) => Some(format!(
            "fn: column {column} holds a multi-dimensional array, which a batch frame cannot \
             carry; use a per-change function"
        )),
        item => special(item).map(|what| {
            format!(
                "fn: column {column} holds {what} in an array, which a batch frame cannot carry; \
                 use a per-change function"
            )
        }),
    })
}

/// What the call must make of `input`: `None` delivered exactly, else the exact failure.
fn expected(input: &Change, schema: &TableSchema, allow: bool) -> Option<String> {
    if input.op == Op::Delete {
        return None;
    }
    let row = frame_row(input, schema);
    let unchanged = |j: usize| {
        input
            .changed_cols
            .as_ref()
            .is_some_and(|c| !c.contains(&u16::try_from(j).unwrap()))
    };
    let mut held = Vec::new();
    for (j, (column, v)) in schema.columns.iter().zip(&row).enumerate() {
        // A column with no type carries any value in the wire fallback.
        let typed = !matches!(column.type_name.as_str(), "computed" | "unknown");
        if !typed || unchanged(j) || matches!(v, Value::Null) {
            continue;
        }
        if let Some(message) = unfit(&column.name, v) {
            return Some(message);
        }
        if let Some(what) = special(v) {
            held.push(format!("column {} holds {what}", column.name));
        }
    }
    (!allow && !held.is_empty()).then(|| {
        format!(
            "fn: {}; use a per-change function or set specials: allow",
            held.join(", ")
        )
    })
}

fn functions() -> &'static [Loaded; 2] {
    static FUNCTIONS: OnceLock<[Loaded; 2]> = OnceLock::new();
    FUNCTIONS.get_or_init(|| {
        let header = "import polars as pl\nimport walle\nfrom typing import Any\n\n\
                      @walle.batch_transform\ndef fn(batch: walle.Batch[Any]) -> pl.LazyFrame:\n";
        [
            support::load(
                "batch_identity",
                &format!("{header}    return batch.frame\n"),
                "fn",
            )
            .unwrap(),
            support::load(
                "batch_rebuild",
                &format!(
                    "{header}    names = batch.frame.collect_schema().names()\n    \
                     return batch.frame.with_columns(pl.col(n) for n in names)\n"
                ),
                "fn",
            )
            .unwrap(),
        ]
    })
}

const CASES: u32 = 1000;

proptest! {
    #![proptest_config(ProptestConfig { cases: CASES, ..ProptestConfig::default() })]

    #[test]
    fn batch_identity_round_trips(case in case()) {
        let (schema, inputs) = build(&case);
        let specials = match case.allow {
            true => Specials::Allow,
            false => Specials::Reject,
        };
        for f in functions() {
            let results = f
                .call_batch(&inputs, &schema, specials)
                .map_err(|e| TestCaseError::fail(format!("{e:?}")))?;
            prop_assert_eq!(results.len(), inputs.len());
            for (input, result) in inputs.iter().zip(results) {
                match (result, expected(input, &schema, case.allow)) {
                    (Ok(outs), None) => {
                        prop_assert_eq!(outs.len(), 1);
                        let out = &outs[0];
                        prop_assert!(
                            same_change(&out.change, input),
                            "delivered {:?}\n    input {:?}",
                            out.change,
                            input
                        );
                        prop_assert_eq!(
                            serde_json::to_vec(&ChangeV1::new(&out.change)).unwrap(),
                            serde_json::to_vec(&ChangeV1::new(input)).unwrap()
                        );
                    }
                    (Err(e), Some(message)) => prop_assert_eq!(e.message, message),
                    (Ok(_), Some(message)) => {
                        return Err(TestCaseError::fail(format!(
                            "delivered, expected {message}: {input:?}"
                        )));
                    }
                    (Err(e), None) => {
                        return Err(TestCaseError::fail(format!(
                            "failed: {} ({input:?})",
                            e.message
                        )));
                    }
                }
            }
        }
    }
}

/// How a row's schema differs from its table's, under the same version: as an earlier
/// per-change function's output or an `undeclared: pass` change can.
#[derive(Debug, Clone, Copy)]
enum Layout {
    /// The table's own columns.
    Same,
    /// Column `c1` renamed `r1`.
    Renamed,
    /// The last column dropped.
    Dropped,
    /// A text column appended.
    Added,
    /// A computed column appended (no type).
    Computed,
}

fn layout() -> impl Strategy<Value = Layout> {
    prop_oneof![
        Just(Layout::Same),
        Just(Layout::Renamed),
        Just(Layout::Dropped),
        Just(Layout::Added),
        Just(Layout::Computed),
    ]
}

/// A typed case whose rows each take a layout.
fn mixed_case() -> impl Strategy<Value = (Case, Vec<Layout>)> {
    case().prop_flat_map(|mut case| {
        case.mode = Mode::Typed;
        let n = case.rows.len();
        (Just(case), proptest::collection::vec(layout(), n))
    })
}

/// `change` (of [`build`]'s table) with `layout`: its own schema, a new `Arc` per change, so
/// grouping cannot rely on pointer identity.
fn reshape(mut change: Change, layout: Layout, i: usize) -> Change {
    let mut schema = TableSchema::clone(change.schema.as_ref().unwrap());
    let width = schema.columns.len();
    let extra = |name: &str, type_name: &str| Column {
        name: name.into(),
        type_name: type_name.into(),
        nullable: true,
        key_ordinal: None,
        source: serde_json::json!({}),
    };
    let append = |change: &mut Change, value: Value| {
        for row in [&mut change.after, &mut change.before]
            .into_iter()
            .flatten()
        {
            row.0.push(value.clone());
        }
        if let Some(changed) = &mut change.changed_cols {
            changed.push(u16::try_from(width).unwrap());
        }
    };
    match layout {
        Layout::Same => {}
        Layout::Renamed => schema.columns[1].name = "r1".into(),
        Layout::Dropped => {
            schema.columns.pop();
            for row in [&mut change.after, &mut change.before]
                .into_iter()
                .flatten()
            {
                row.0.pop();
            }
            let last = u16::try_from(width - 1).unwrap();
            change.changed_cols = change.changed_cols.take().and_then(|changed| {
                let kept: Vec<u16> = changed.into_iter().filter(|c| *c < last).collect();
                (kept.len() < width - 1).then_some(kept)
            });
        }
        Layout::Added => {
            schema.columns.push(extra("added", "text"));
            append(&mut change, Value::Text(format!("a{i}")));
        }
        Layout::Computed => {
            schema.columns.push(extra("computed", "computed"));
            append(&mut change, Value::Int(i as i64));
        }
    }
    change.schema = Some(Arc::new(schema));
    change
}

proptest! {
    #![proptest_config(ProptestConfig { cases: CASES / 2, ..ProptestConfig::default() })]

    /// C1: changes of one table and schema version but different column layouts, grouped for
    /// batch calls exactly as the worker groups them (`walle_core::batch_groups`), each group
    /// framed with its first change's schema as the step does: an identity batch function gives
    /// every value back under its own column name, byte for byte (ChangeV1).
    #[test]
    fn batch_groups_keep_layouts_apart((case, layouts) in mixed_case()) {
        let (_, built) = build(&case);
        let inputs: Vec<Change> = built
            .into_iter()
            .zip(&layouts)
            .enumerate()
            .map(|(i, (c, layout))| reshape(c, *layout, i))
            .collect();
        for f in functions() {
            for group in walle_core::batch_groups(&inputs) {
                let changes: Vec<Change> = group.iter().map(|&i| inputs[i].clone()).collect();
                let schema = changes[0].schema.clone().unwrap();
                let results = f
                    .call_batch(&changes, &schema, Specials::Allow)
                    .map_err(|e| TestCaseError::fail(format!("{e:?}")))?;
                prop_assert_eq!(results.len(), changes.len());
                for (input, result) in changes.iter().zip(results) {
                    let own = input.schema.as_ref().unwrap();
                    match (result, expected(input, own, true)) {
                        (Ok(outs), None) => {
                            prop_assert_eq!(outs.len(), 1);
                            prop_assert_eq!(
                                serde_json::to_vec(&ChangeV1::new(&outs[0].change)).unwrap(),
                                serde_json::to_vec(&ChangeV1::new(input)).unwrap(),
                                "layouts {:?}", layouts
                            );
                        }
                        (Err(e), Some(message)) => prop_assert_eq!(e.message, message),
                        (Ok(_), Some(message)) => {
                            return Err(TestCaseError::fail(format!(
                                "delivered, expected {message}: {input:?}"
                            )));
                        }
                        (Err(e), None) => {
                            return Err(TestCaseError::fail(format!(
                                "failed: {} ({input:?}, layouts {layouts:?})",
                                e.message
                            )));
                        }
                    }
                }
            }
        }
    }
}
