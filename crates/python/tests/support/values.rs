//! proptest strategies over walle `Value`s as the Postgres source delivers each column type, for
//! the identity round-trip properties (Task 5's per-change API; Task 7 reuses them for the batch
//! API).
//!
//! Every generated value is one Python can represent (P13) and maps back exactly: ±infinity
//! (`walle.INFINITY`, R23) and the extreme real dates and timestamps alike, time 24:00:00
//! (`walle.END_OF_DAY`, R22) and NaN floats (compare with [`same_change`], which is NaN-aware).
//! Excluded: multi-dimensional json/jsonb arrays, whose inner lists a typed `jsonb[]` column
//! cannot tell from JSON arrays (the source delivers flat arrays).

use bytes::Bytes;
use proptest::prelude::*;
use walle_core::{Change, Row, Value};

/// Microseconds in a day: time 24:00:00 (R22).
pub const DAY_MICROS: i64 = 86_400_000_000;
/// `0001-01-01T00:00:00` and `9999-12-31T23:59:59.999999` in microseconds since the epoch.
const TIMESTAMP_MIN: i64 = -62_135_596_800_000_000;
const TIMESTAMP_MAX: i64 = 253_402_300_799_999_999;
/// `0001-01-01` and `9999-12-31` in days since the epoch.
const DATE_MIN: i32 = -719_162;
const DATE_MAX: i32 = 2_932_896;

/// Scalar Postgres column types the stubs and the runtime know, plus text-delivered ones walle
/// does not model (an enum, a domain, citext, hstore, int2vector, a reg* type, ...).
pub const SCALAR_TYPES: &[&str] = &[
    "int2",
    "int4",
    "int8",
    "oid",
    "float4",
    "float8",
    "numeric",
    "text",
    "varchar",
    "bpchar",
    "bool",
    "bytea",
    "json",
    "jsonb",
    "uuid",
    "date",
    "time",
    "timetz",
    "timestamp",
    "timestamptz",
    "interval",
    "inet",
    // Unmodelled: delivered as text.
    "mood",
    "email_domain",
    "citext",
    "hstore",
    "int2vector",
    "regproc",
];

/// Every column type: the scalars and their arrays.
pub fn column_type() -> impl Strategy<Value = String> {
    let scalar = proptest::sample::select(SCALAR_TYPES).prop_map(str::to_owned);
    prop_oneof![
        3 => scalar.clone(),
        1 => scalar.prop_map(|t| format!("_{t}")),
    ]
}

/// A value of a column of `type_name`, `Null` among them when `nullable`.
pub fn cell(type_name: &str, nullable: bool) -> BoxedStrategy<Value> {
    let value = value(type_name);
    match nullable {
        true => prop_oneof![1 => Just(Value::Null), 5 => value].boxed(),
        false => value,
    }
}

/// A non-null value of a column of `type_name`, as the source delivers it.
pub fn value(type_name: &str) -> BoxedStrategy<Value> {
    if let Some(element) = type_name.strip_prefix('_') {
        return array(element);
    }
    match type_name {
        "int2" => (i64::from(i16::MIN)..=i64::from(i16::MAX))
            .prop_map(Value::Int)
            .boxed(),
        "int4" => (i64::from(i32::MIN)..=i64::from(i32::MAX))
            .prop_map(Value::Int)
            .boxed(),
        "int8" => any::<i64>().prop_map(Value::Int).boxed(),
        "oid" => (0..=i64::from(u32::MAX)).prop_map(Value::Int).boxed(),
        "float4" | "float8" => prop_oneof![
            8 => any::<f64>(),
            1 => Just(f64::NAN),
            1 => Just(f64::INFINITY),
            1 => Just(f64::NEG_INFINITY),
        ]
        .prop_map(Value::Float)
        .boxed(),
        "numeric" => numeric().prop_map(Value::Decimal).boxed(),
        "bool" => any::<bool>().prop_map(Value::Bool).boxed(),
        "bytea" => proptest::collection::vec(any::<u8>(), 0..16)
            .prop_map(|b| Value::Bytes(Bytes::from(b)))
            .boxed(),
        "json" | "jsonb" => json().prop_map(Value::Json).boxed(),
        "uuid" => any::<[u8; 16]>().prop_map(Value::Uuid).boxed(),
        // Random dates, ±infinity, and explicitly 0001-01-01 and 9999-12-31 (`date.min`/`max`),
        // which round-trip as themselves (R23).
        "date" => prop_oneof![
            8 => DATE_MIN..=DATE_MAX,
            1 => Just(DATE_MIN),
            1 => Just(DATE_MAX),
            1 => Just(i32::MAX),
            1 => Just(i32::MIN),
        ]
        .prop_map(Value::Date)
        .boxed(),
        "time" => time_micros().prop_map(Value::Time).boxed(),
        "timetz" => (time_micros(), -57_599..=57_599i32)
            .prop_map(|(micros, offset_secs)| Value::TimeTz {
                micros,
                offset_secs,
            })
            .boxed(),
        "timestamp" => timestamp().prop_map(Value::Timestamp).boxed(),
        "timestamptz" => timestamp().prop_map(Value::TimestampTz).boxed(),
        // text, varchar, bpchar, the text-output built-ins and every unmodelled type.
        _ => any::<String>().prop_map(Value::Text).boxed(),
    }
}

/// An array of `element`s, with `Null` elements; a non-JSON one sometimes two-dimensional.
fn array(element: &str) -> BoxedStrategy<Value> {
    let item = prop_oneof![1 => Just(Value::Null), 4 => value(element)];
    let flat = proptest::collection::vec(item, 0..4).prop_map(Value::Array);
    match element {
        "json" | "jsonb" => flat.boxed(),
        _ => prop_oneof![
            3 => flat.clone(),
            1 => proptest::collection::vec(flat, 1..3).prop_map(Value::Array),
        ]
        .boxed(),
    }
}

/// Microseconds since midnight, 24:00:00 included (R22).
fn time_micros() -> impl Strategy<Value = i64> {
    prop_oneof![
        8 => 0..DAY_MICROS,
        1 => Just(0),
        1 => Just(DAY_MICROS),
    ]
}

/// Microseconds since the epoch within Python's range, ±infinity, and explicitly the boundary
/// values `0001-01-01 00:00:00` and `9999-12-31 23:59:59.999999` (`datetime.min`/`max`), which
/// must round-trip as themselves, not as infinity (R23).
fn timestamp() -> impl Strategy<Value = i64> {
    prop_oneof![
        8 => TIMESTAMP_MIN..=TIMESTAMP_MAX,
        1 => Just(TIMESTAMP_MIN),
        1 => Just(TIMESTAMP_MAX),
        1 => Just(i64::MAX),
        1 => Just(i64::MIN),
    ]
}

/// Postgres numeric text: plain notation with a scale, and the non-finite ones.
fn numeric() -> impl Strategy<Value = String> {
    prop_oneof![
        1 => Just("NaN".to_owned()),
        1 => Just("Infinity".to_owned()),
        1 => Just("-Infinity".to_owned()),
        12 => ("-?(0|[1-9][0-9]{0,30})", "(\\.[0-9]{1,12})?")
            .prop_map(|(int, frac)| format!("{int}{frac}")),
    ]
}

/// A JSON document: null (a JSON null, not SQL NULL), the string "null", nested nulls.
pub fn json() -> impl Strategy<Value = serde_json::Value> {
    use serde_json::Value as J;
    let leaf = prop_oneof![
        Just(J::Null),
        Just(J::String("null".to_owned())),
        any::<bool>().prop_map(J::Bool),
        any::<i64>().prop_map(J::from),
        any::<u64>().prop_map(J::from),
        any::<f64>()
            .prop_filter_map("JSON has no NaN or infinity", serde_json::Number::from_f64)
            .prop_map(J::Number),
        any::<String>().prop_map(J::String),
    ];
    leaf.prop_recursive(3, 16, 4, |inner| {
        prop_oneof![
            proptest::collection::vec(inner.clone(), 0..4).prop_map(J::Array),
            proptest::collection::btree_map(any::<String>(), inner, 0..4)
                .prop_map(|m| J::Object(m.into_iter().collect())),
        ]
    })
}

/// Any value of any column type: what a computed column (CEL) or a positional schema's column
/// may hold.
pub fn any_value() -> BoxedStrategy<Value> {
    column_type().prop_flat_map(|t| cell(&t, true)).boxed()
}

/// `a` and `b` are the same value, a float compared bit for bit (so NaN equals NaN).
pub fn same_value(a: &Value, b: &Value) -> bool {
    match (a, b) {
        (Value::Float(x), Value::Float(y)) => x.to_bits() == y.to_bits(),
        (Value::Array(x), Value::Array(y)) => {
            x.len() == y.len() && x.iter().zip(y).all(|(x, y)| same_value(x, y))
        }
        _ => a == b,
    }
}

fn same_row(a: Option<&Row>, b: Option<&Row>) -> bool {
    match (a, b) {
        (Some(a), Some(b)) => {
            a.0.len() == b.0.len() && a.0.iter().zip(&b.0).all(|(x, y)| same_value(x, y))
        }
        (None, None) => true,
        _ => false,
    }
}

/// `a` and `b` are the same change, its rows compared NaN-aware ([`same_value`]).
pub fn same_change(a: &Change, b: &Change) -> bool {
    let rows_match = same_row(Some(&a.key), Some(&b.key))
        && same_row(a.before.as_ref(), b.before.as_ref())
        && same_row(a.after.as_ref(), b.after.as_ref());
    let strip = |c: &Change| Change {
        key: Row(Vec::new()),
        before: None,
        after: None,
        ..c.clone()
    };
    rows_match && strip(a) == strip(b)
}
