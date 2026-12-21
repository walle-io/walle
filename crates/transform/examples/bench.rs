//! Micro-benchmark of `Runner::apply` (R9). Run in release:
//! `cargo run -p walle-transform --release --example bench`.
//!
//! Each case runs 1,000,000 changes after 10,000 warm-up, five times; the median ns/change is
//! printed. `apply` takes the change by value, so every iteration clones it; the `clone only`
//! line is that cost, included in every other line.

use std::hint::black_box;
use std::sync::Arc;
use std::time::Instant;

use bytes::Bytes;
use walle_core::schema::{Column, TableSchema};
use walle_core::{Change, Op, Origin, Position, RouteField, RouteKind, Row, SourceId, Value};
use walle_transform::{ColumnRule, TableSelection, Transform, TransformConfig, Verdict};

const ITERATIONS: u32 = 1_000_000;
const WARMUP: u32 = 10_000;
const RUNS: usize = 5;

const KAFKA: &[RouteField] = &[
    RouteField {
        name: "topic",
        kind: RouteKind::Text,
    },
    RouteField {
        name: "headers",
        kind: RouteKind::Map,
    },
];

/// public.users: int key, 5 text, 2 int, 1 timestamptz, 1 bool.
fn change() -> Change {
    let columns = [
        ("id", "int8"),
        ("status", "text"),
        ("email", "text"),
        ("name", "text"),
        ("city", "text"),
        ("country", "text"),
        ("age", "int4"),
        ("score", "int4"),
        ("created_at", "timestamptz"),
        ("active", "bool"),
    ];
    let schema = Arc::new(TableSchema {
        source_id: SourceId::from("main"),
        namespace: "public".into(),
        table: "users".into(),
        version: 1,
        columns: columns
            .iter()
            .enumerate()
            .map(|(i, (name, type_name))| Column {
                name: (*name).into(),
                type_name: (*type_name).into(),
                nullable: i != 0,
                key_ordinal: (i == 0).then_some(1),
                source: serde_json::json!({}),
            })
            .collect(),
        first_position: Position::from_bytes(Bytes::from_static(b"\x01")),
        last_position: Position::from_bytes(Bytes::from_static(b"\x01")),
    });
    Change {
        replay: None,
        output_index: 0,
        enriched: None,
        source_id: SourceId::from("main"),
        namespace: "public".into(),
        table: "users".into(),
        op: Op::Insert,
        key: Row(vec![Value::Int(42)]),
        before: None,
        after: Some(Row(vec![
            Value::Int(42),
            Value::Text("active".into()),
            Value::Text("jane.doe@example.com".into()),
            Value::Text("Jane Doe".into()),
            Value::Text("Lisbon".into()),
            Value::Text("Portugal".into()),
            Value::Int(34),
            Value::Int(1200),
            Value::TimestampTz(1_764_000_000_000_000),
            Value::Bool(true),
        ])),
        changed_cols: None,
        schema_version: 1,
        position: Position::from_bytes(Bytes::from_static(b"\x00\x00\x00\x00\x01\x02\x03\x04")),
        txn: None,
        origin: Origin::Stream,
        message: None,
        schema: Some(schema),
        trace: None,
        route: None,
    }
}

fn columns_rule() -> Vec<ColumnRule> {
    vec![ColumnRule {
        tables: vec!["public.users".into()],
        include: None,
        exclude: vec!["score".into()],
        rename: [("email".to_string(), "email_address".to_string())].into(),
        ..Default::default()
    }]
}

fn selects() -> TableSelection {
    TableSelection {
        include: Some(vec!["public.*".into()]),
        exclude: vec!["public.*_audit".into()],
    }
}

fn cases() -> Vec<(&'static str, TransformConfig)> {
    let filter = |f: &str| TransformConfig {
        filter: Some(f.into()),
        ..Default::default()
    };
    let topic = || {
        [(
            "topic".to_string(),
            "'cdc.' + schema + '.' + table".to_string(),
        )]
        .into()
    };
    vec![
        ("identity", TransformConfig::default()),
        (
            "selects only",
            TransformConfig {
                tables: selects(),
                ops: Some(vec![Op::Insert, Op::Update, Op::Delete, Op::Read]),
                ..Default::default()
            },
        ),
        (
            "filter op/status",
            filter("op != 'delete' && after.status == 'active'"),
        ),
        (
            "filter endsWith/age",
            filter("after.email.endsWith('@example.com') && after.age > 18"),
        ),
        (
            "route topic",
            TransformConfig {
                route: topic(),
                ..Default::default()
            },
        ),
        (
            "exclude + rename",
            TransformConfig {
                columns: columns_rule(),
                ..Default::default()
            },
        ),
        (
            "all together",
            TransformConfig {
                tables: selects(),
                ops: Some(vec![Op::Insert, Op::Update, Op::Delete, Op::Read]),
                filter: Some(
                    "op != 'delete' && after.status == 'active' \
                     && after.email.endsWith('@example.com') && after.age > 18"
                        .into(),
                ),
                columns: columns_rule(),
                route: topic(),
                ..Default::default()
            },
        ),
    ]
}

/// Median ns per iteration of `f` over [`RUNS`] runs.
fn measure(mut f: impl FnMut()) -> f64 {
    for _ in 0..WARMUP {
        f();
    }
    let mut runs: Vec<f64> = (0..RUNS)
        .map(|_| {
            let start = Instant::now();
            for _ in 0..ITERATIONS {
                f();
            }
            start.elapsed().as_nanos() as f64 / f64::from(ITERATIONS)
        })
        .collect();
    runs.sort_by(f64::total_cmp);
    runs[RUNS / 2]
}

fn main() {
    let template = change();
    println!(
        "walle-transform micro-benchmark: {ITERATIONS} changes x {RUNS} runs (median), \
         {WARMUP} warm-up; 10-column insert"
    );
    let clone = measure(|| {
        black_box(black_box(&template).clone());
    });
    println!("{:<22} {clone:>8.1} ns/change", "clone only");
    for (name, config) in cases() {
        let transform =
            Arc::new(Transform::compile(&config, KAFKA).expect("bench config compiles"));
        let mut runner = transform.runner();
        let verdict = runner.apply(template.clone());
        assert!(
            matches!(verdict, Verdict::Deliver(_)),
            "{name}: {verdict:?}"
        );
        let ns = measure(|| {
            let verdict = runner.apply(black_box(&template).clone());
            black_box(verdict);
        });
        println!(
            "{name:<22} {ns:>8.1} ns/change  ({:>7.1} ns without the clone)",
            ns - clone
        );
    }
}
