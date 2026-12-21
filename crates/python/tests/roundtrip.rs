//! The identity round-trip property (plan 16c Task 5): an identity per-change function delivers
//! exactly the change it got, for every value of every column type, every op, unchanged TOAST
//! columns, both identities, the positional fallback schema and computed columns. Unchanged
//! data must never change type on its way through Python. `just ci-python` runs it.
#![cfg(feature = "runtime")]

mod support;

use std::sync::{Arc, OnceLock};

use bytes::Bytes;
use proptest::prelude::*;
use support::values::{any_value, cell, column_type, same_change};
use walle_core::payload::ChangeV1;
use walle_core::schema::{Column, TableSchema};
use walle_core::{Change, Op, Origin, Position, RouteField, Row, SourceId, Txn, Value};
use walle_python::runtime::Loaded;
use walle_python::stubs::TableStub;

/// How the change's table is described.
#[derive(Debug, Clone, Copy)]
enum Mode {
    /// A registered schema: typed columns, an `id int8` key, REPLICA IDENTITY FULL or not.
    Typed { full: bool },
    /// The worker's positional fallback: columns `"1"`, `"2"`, ... typed `unknown`, no key.
    Positional,
}

#[derive(Debug, Clone)]
struct Case {
    mode: Mode,
    op: Op,
    /// After `id`: (type, nullable); computed columns are typed `computed`.
    columns: Vec<(String, bool)>,
    after: Vec<Value>,
    before: Vec<Value>,
    with_before: bool,
    /// Per column, whether an update leaves it unchanged (TOAST); only TOAST-able non-key
    /// columns are.
    unchanged: Vec<bool>,
}

fn case() -> impl Strategy<Value = Case> {
    let mode = prop_oneof![
        Just(Mode::Typed { full: false }),
        Just(Mode::Typed { full: true }),
        Just(Mode::Positional),
    ];
    let op = prop_oneof![
        Just(Op::Insert),
        Just(Op::Read),
        Just(Op::Update),
        Just(Op::Delete)
    ];
    let typed = proptest::collection::vec((column_type(), any::<bool>()), 1..6);
    (mode, op, typed, 0..3usize)
        .prop_flat_map(|(mode, op, typed, computed)| {
            let mut columns = vec![("int8".to_owned(), false)];
            columns.extend(typed);
            columns.extend((0..computed).map(|_| ("computed".to_owned(), true)));
            let row = || {
                columns
                    .iter()
                    .map(|(t, nullable)| match t.as_str() {
                        "computed" => any_value(),
                        t => cell(t, *nullable),
                    })
                    .collect::<Vec<_>>()
            };
            let n = columns.len();
            (
                Just(mode),
                Just(op),
                Just(columns.clone()),
                row(),
                row(),
                any::<bool>(),
                proptest::collection::vec(any::<bool>(), n),
            )
        })
        .prop_map(
            |(mode, op, columns, after, before, with_before, unchanged)| Case {
                mode,
                op,
                columns,
                after,
                before,
                with_before,
                unchanged,
            },
        )
}

/// The table schema and the change of a case.
fn build(case: &Case) -> (Arc<TableSchema>, Change) {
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
    let mut after = case.after.clone();
    // An update's unchanged TOAST columns: Null, left out of `changed_cols`.
    let mut changed_cols = None;
    if case.op == Op::Update {
        let unchanged: Vec<bool> = schema
            .columns
            .iter()
            .zip(&case.unchanged)
            .map(|(c, u)| {
                *u && c.key_ordinal.is_none() && !FIXED_LENGTH.contains(&c.type_name.as_str())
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
        false => Row(vec![case.after[0].clone()]),
    };
    let before = (matches!(case.op, Op::Update | Op::Delete) && case.with_before)
        .then(|| Row(case.before.clone()));
    let change = Change {
        replay: None,
        source_id: SourceId::from("pg"),
        namespace: "public".into(),
        table: "t".into(),
        op: case.op,
        key,
        before,
        after: (case.op != Op::Delete).then_some(Row(after)),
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
    };
    (schema, change)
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
    "money",
    "char",
    "name",
    "macaddr",
    "macaddr8",
    "point",
    "box",
    "line",
    "lseg",
    "circle",
    "pg_lsn",
];

/// The two identity functions: `Out.of(change)`, and one that hands Python's copy of `after`
/// back explicitly.
fn functions() -> &'static [Loaded; 2] {
    static FUNCTIONS: OnceLock<[Loaded; 2]> = OnceLock::new();
    FUNCTIONS.get_or_init(|| {
        let header = "import walle\nfrom typing import Any\n\n@walle.transform\ndef fn(change: Any) -> list[walle.Out]:\n";
        [
            support::load(
                "identity_out_of",
                &format!("{header}    return [walle.Out.of(change)]\n"),
                "fn",
            )
            .unwrap(),
            support::load(
                "identity_after_dict",
                &format!(
                    "{header}    after = getattr(change, \"after\", None)\n    \
                     if after is None:\n        return [walle.Out.of(change)]\n    \
                     return [walle.Out.of(change, after=dict(after))]\n"
                ),
                "fn",
            )
            .unwrap(),
        ]
    })
}

const CASES: u32 = 2000;

proptest! {
    #![proptest_config(ProptestConfig { cases: CASES, ..ProptestConfig::default() })]

    #[test]
    fn identity_round_trips(case in case()) {
        let (schema, input) = build(&case);
        let stub = TableStub {
            namespace: schema.namespace.clone(),
            table: schema.table.clone(),
            columns: schema.columns.clone(),
            full_identity: matches!(case.mode, Mode::Typed { full: true }),
        };
        let fields: &[RouteField] = &[];
        for f in functions() {
            f.set_tables(std::slice::from_ref(&stub));
            let outs = f.call_change(&input, &schema, fields);
            let outs = match outs {
                Ok(outs) => outs,
                Err(e) => return Err(TestCaseError::fail(format!("{e:?}"))),
            };
            prop_assert_eq!(outs.len(), 1);
            let out = &outs[0];
            prop_assert_eq!(&out.route, &None);
            prop_assert_eq!(&out.key, &None);
            prop_assert!(
                same_change(&out.change, &input),
                "delivered {:?}\n    input {:?}",
                out.change,
                input
            );
            prop_assert_eq!(
                serde_json::to_vec(&ChangeV1::new(&out.change)).unwrap(),
                serde_json::to_vec(&ChangeV1::new(&input)).unwrap()
            );
        }
    }
}
