//! Putting the keys an operator typed into the form [`KeyMatcher`](super::KeyMatcher) compares.

use serde_json::{Map, Number, Value as Json, json};

use super::{ReplayError, key_columns, payload_value};
use crate::Value;
use crate::schema::{Column, TableSchema};

const MICROS_PER_DAY: i128 = 86_400_000_000;
/// The first day a Postgres date or timestamp can have (4714-11-24 BC), in days since the Unix
/// epoch.
const MIN_DAY: i128 = -2_440_588;
/// The last day a Postgres date can have (5874897-12-31).
const MAX_DAY: i128 = 2_145_042_905;
/// Postgres' limit on the offset of a `timetz`: below 16 hours either way.
const MAX_OFFSET_SECS: i128 = 16 * 3600 - 1;

/// `keys` as [`KeyMatcher`](super::KeyMatcher) compares them, checked against `schema`, the
/// latest schema of the table they select in. For creating a replay: a key that could never match
/// must not look like one that found nothing.
///
/// Each key must name exactly the table's key columns. Each value is read as its column's type and
/// written back as payload v1 writes that type, without the `{"t","v"}` tag:
///
/// - `int2`, `int4`, `int8`, `oid`: an integer as a number or a string (`42`, `42.0`, `4.2e1`,
///   `"42"`), in the type's range.
/// - `numeric` with a declared scale: a number, or a string for all its digits, written with
///   exactly that scale; `"NaN"`.
/// - `bool`: `true` or `false`, also as strings.
/// - `text`, `varchar`: a string, taken as it is (see the limit below).
/// - `char(n)`: a string; padded with spaces to `n` as Postgres does.
/// - `uuid`: a string, hyphenated or not, in either case.
/// - `bytea`: a base64 string.
/// - `date` (days), `timestamp`, `timestamptz` (microseconds), all since the Unix epoch, or
///   `"infinity"`, `"-infinity"`; `time`: microseconds since midnight; `timetz`:
///   `{"micros", "offset_secs"}`. A value finer than the column's precision is refused.
/// - `null` where the column is nullable (a table whose whole row is its key).
///
/// **Limit: enums, domains and extension types.** The schema has these columns as plain `text`, so
/// they cannot be told from text and their keys are taken as given. A change matches only if the
/// key is spelled exactly as Postgres prints the value: a `citext` key must have the case the row
/// was stored with, although Postgres compares it without case, and a key of a domain over `uuid`
/// must be hyphenated and in lower case. Another spelling is not an error; it selects nothing.
///
/// Every other type is refused, since one key can be logged in more than one form, or walle does
/// not know the form: floats, `numeric` and `char` without a declared scale or length, JSON,
/// arrays, the rest of Postgres' types, and a column logged as text because its type changed.
///
/// A number serde_json has rounded cannot be read exactly. That happens only without its
/// `arbitrary_precision` feature (the `walle` binary has it) to numbers with a fraction or an
/// exponent, or beyond 64 bits. One whose digits show that it may have been rounded is refused,
/// asking for a string; one rounded to a short number (`42.00000000000000000001` to `42.0`) does
/// not show it, and is read as that number.
///
/// Errors are [`ReplayError::KeyColumns`]. They name the table's columns and their types, and never
/// quote what was given, neither a value nor a field name: it is, or can be, row data.
pub fn canonical_keys(
    schema: &TableSchema,
    keys: &[Map<String, Json>],
) -> Result<Vec<Map<String, Json>>, ReplayError> {
    if keys.is_empty() {
        return Ok(Vec::new());
    }
    let table = format!("{}.{}", schema.namespace, schema.table);
    let columns = key_columns(schema);
    if columns.is_empty() {
        return Err(ReplayError::KeyColumns(format!(
            "{table} has no key columns, so no key selects its changes"
        )));
    }
    let canonical = keys.iter().zip(1..).map(|(key, nth)| {
        let found = columns.iter().filter(|c| key.contains_key(&c.name)).count();
        let unexpected = key.len() - found;
        if found != columns.len() || unexpected > 0 {
            let expected: Vec<&str> = columns.iter().map(|c| c.name.as_str()).collect();
            return Err(ReplayError::KeyColumns(format!(
                "key {nth} has {found} of the {} key columns of {table} ({}) and {unexpected} \
                 unexpected fields",
                columns.len(),
                expected.join(", ")
            )));
        }
        let values = columns.iter().map(|column| {
            // A serde error can quote the value, so none is passed on.
            let value = read(column, &key[&column.name])
                .and_then(|v| payload_value(&v).map_err(|_| "its value cannot be written".into()));
            match value {
                Ok(value) => Ok((column.name.clone(), value)),
                Err(reason) => Err(ReplayError::KeyColumns(format!(
                    "key {nth}: column {} ({}): {reason}",
                    column.name, column.type_name
                ))),
            }
        });
        values.collect()
    });
    canonical.collect()
}

/// `json` as a value of `column`, or why it is not one, without quoting it.
fn read(column: &Column, json: &Json) -> Result<Value, String> {
    let type_name = column.type_name.as_str();
    if column.source.get("fallback") == Some(&Json::Bool(true)) {
        return Err(unselectable(
            "its type changed, and it is logged as the text of either type",
        ));
    }
    let typmod = column.source.get("typmod").and_then(Json::as_i64);
    let kind = match type_name {
        "int2" => Kind::Int(i16::MIN.into(), i16::MAX.into()),
        "int4" => Kind::Int(i32::MIN.into(), i32::MAX.into()),
        "int8" => Kind::Int(i64::MIN.into(), i64::MAX.into()),
        "oid" => Kind::Int(0, u32::MAX.into()),
        "numeric" => match typmod.and_then(|t| t.checked_sub(4)).filter(|t| *t >= 0) {
            // `((precision << 16) | scale) + 4`, the scale in 11 bits of two's complement.
            Some(packed) => Kind::Numeric {
                precision: packed >> 16,
                scale: ((packed & 0x7ff) ^ 0x400) - 0x400,
            },
            None => {
                return Err(unselectable(
                    "a numeric without a declared scale logs equal values in different forms",
                ));
            }
        },
        "bool" => Kind::Bool,
        "text" => Kind::Text { max: None },
        "varchar" => Kind::Text {
            max: typmod.and_then(length),
        },
        "bpchar" => match typmod.and_then(length) {
            Some(length) => Kind::Char(length),
            None => {
                return Err(unselectable(
                    "a char without a declared length logs equal values in different forms",
                ));
            }
        },
        "uuid" => Kind::Uuid,
        "bytea" => Kind::Bytea,
        "date" => Kind::Date,
        "timestamp" => Kind::Timestamp(Value::Timestamp),
        "timestamptz" => Kind::Timestamp(Value::TimestampTz),
        "time" => Kind::Time,
        "timetz" => Kind::TimeTz,
        "float4" | "float8" => {
            return Err(unselectable("a float has no single exact text form"));
        }
        "json" | "jsonb" => {
            return Err(unselectable(
                "equal JSON values are logged in different forms",
            ));
        }
        t if t.starts_with('_') => return Err(unselectable("it is an array")),
        _ => {
            return Err(unselectable(
                "walle does not know the text form of this type",
            ));
        }
    };
    if json.is_null() {
        return if column.nullable {
            Ok(Value::Null)
        } else {
            Err("the column cannot be null".to_owned())
        };
    }
    kind.read(json, typmod)
}

fn unselectable(why: &str) -> String {
    format!("cannot be selected by key: {why}; select its table instead")
}

/// The declared length of a `varchar` or `char` column, from its typmod (length + 4).
fn length(typmod: i64) -> Option<usize> {
    let length = typmod.checked_sub(4).filter(|n| *n > 0)?;
    usize::try_from(length).ok()
}

/// What a selectable column's values are.
enum Kind {
    /// Its bounds.
    Int(i128, i128),
    Numeric {
        precision: i64,
        scale: i64,
    },
    Bool,
    Text {
        max: Option<usize>,
    },
    /// `char(n)`.
    Char(usize),
    Uuid,
    Bytea,
    Date,
    Timestamp(fn(i64) -> Value),
    Time,
    TimeTz,
}

impl Kind {
    fn read(self, json: &Json, typmod: Option<i64>) -> Result<Value, String> {
        let text = json.as_str();
        match self {
            Self::Int(min, max) => {
                let value = integer(json, min, max)?;
                value.map(Value::Int).ok_or_else(|| {
                    format!("the value does not fit: expected an integer from {min} to {max}")
                })
            }
            Self::Numeric { precision, scale } => {
                if text == Some("NaN") {
                    return Ok(Value::Decimal("NaN".to_owned()));
                }
                let value = Decimal::of(json)?.and_then(|d| d.at_scale(precision, scale));
                value.map(Value::Decimal).ok_or_else(|| {
                    format!("the value does not fit: expected a numeric({precision},{scale})")
                })
            }
            Self::Bool => match (json, text) {
                (Json::Bool(b), _) => Ok(Value::Bool(*b)),
                (_, Some("true")) => Ok(Value::Bool(true)),
                (_, Some("false")) => Ok(Value::Bool(false)),
                _ => Err("the value does not fit: expected true or false".to_owned()),
            },
            Self::Text { max } => {
                let text = string(text)?;
                match max {
                    Some(max) if text.chars().count() > max => Err(too_long(max)),
                    _ => Ok(Value::Text(text.to_owned())),
                }
            }
            Self::Char(length) => {
                let text = string(text)?.trim_end_matches(' ');
                match length.checked_sub(text.chars().count()) {
                    Some(padding) => Ok(Value::Text(format!("{text}{}", " ".repeat(padding)))),
                    None => Err(too_long(length)),
                }
            }
            Self::Uuid => tagged("uuid", text)
                .ok_or_else(|| "the value does not fit: expected a UUID string".to_owned()),
            Self::Bytea => tagged("bytes", text)
                .ok_or_else(|| "the value does not fit: expected a base64 string".to_owned()),
            Self::Date => {
                let value = match text {
                    Some("infinity") => Some(i32::MAX),
                    Some("-infinity") => Some(i32::MIN),
                    _ => integer(json, MIN_DAY, MAX_DAY)?.and_then(|d| i32::try_from(d).ok()),
                };
                value.map(Value::Date).ok_or_else(|| {
                    "the value does not fit: expected days since the Unix epoch, \"infinity\" or \
                     \"-infinity\""
                        .to_owned()
                })
            }
            Self::Timestamp(value) => {
                let micros = match text {
                    Some("infinity") => Some(i64::MAX),
                    Some("-infinity") => Some(i64::MIN),
                    // `i64::MAX` itself means infinity.
                    _ => integer(json, MIN_DAY * MICROS_PER_DAY, i128::from(i64::MAX) - 1)?
                        .filter(|t| is_precise(*t, typmod)),
                };
                micros.map(value).ok_or_else(|| {
                    "the value does not fit: expected microseconds since the Unix epoch, no finer \
                     than the column's precision, \"infinity\" or \"-infinity\""
                        .to_owned()
                })
            }
            Self::Time => {
                let micros = integer(json, 0, MICROS_PER_DAY)?.filter(|t| is_precise(*t, typmod));
                micros.map(Value::Time).ok_or_else(|| {
                    "the value does not fit: expected microseconds since midnight, no finer than \
                     the column's precision"
                        .to_owned()
                })
            }
            Self::TimeTz => {
                let field = |name: &str, min, max| match json.get(name) {
                    Some(value) => integer(value, min, max),
                    None => Ok(None),
                };
                let micros = field("micros", 0, MICROS_PER_DAY)?.filter(|t| is_precise(*t, typmod));
                let offset = field("offset_secs", -MAX_OFFSET_SECS, MAX_OFFSET_SECS)?
                    .and_then(|secs| i32::try_from(secs).ok());
                match (micros, offset, json.as_object().map(Map::len)) {
                    (Some(micros), Some(offset_secs), Some(2)) => Ok(Value::TimeTz {
                        micros,
                        offset_secs,
                    }),
                    _ => Err(
                        "the value does not fit: expected an object with \"micros\" since \
                         midnight, no finer than the column's precision, and \"offset_secs\" east \
                         of UTC"
                            .to_owned(),
                    ),
                }
            }
        }
    }
}

/// A string Postgres can store.
fn string(text: Option<&str>) -> Result<&str, String> {
    text.filter(|t| !t.contains('\0'))
        .ok_or_else(|| "the value does not fit: expected a string".to_owned())
}

fn too_long(max: usize) -> String {
    format!("the value does not fit: expected at most {max} characters")
}

/// `text` read by [`Value`]'s own parser for the tag `tag`.
fn tagged(tag: &str, text: Option<&str>) -> Option<Value> {
    serde_json::from_value(json!({"t": tag, "v": text?})).ok()
}

/// Whether `micros` has no digits below the precision a time column's typmod declares (0 to 6
/// fractional digits of a second).
fn is_precise(micros: i64, typmod: Option<i64>) -> bool {
    match typmod.and_then(|p| u32::try_from(p).ok()) {
        Some(digits @ 0..6) => micros % 10_i64.pow(6 - digits) == 0,
        _ => true,
    }
}

/// `json` as an integer in `[min, max]` (`None`: it is not one). An error when it is a number
/// that may have been rounded.
fn integer(json: &Json, min: i128, max: i128) -> Result<Option<i64>, String> {
    let value = Decimal::of(json)?.and_then(|d| d.to_integer());
    Ok(value
        .filter(|v| (min..=max).contains(v))
        .and_then(|v| i64::try_from(v).ok()))
}

/// The exact value of a decimal numeral: `digits * 10^exponent`, with no leading or trailing zero
/// in `digits` (none at all for zero).
struct Decimal {
    negative: bool,
    digits: String,
    exponent: i64,
}

impl Decimal {
    /// `json`, a number or a string holding one; `None` when it is neither. An error when it is a
    /// number that may have been rounded.
    fn of(json: &Json) -> Result<Option<Self>, String> {
        match json {
            Json::String(text) => Ok(Self::parse(text)),
            Json::Number(number) => {
                let decimal = Self::parse(&number.to_string());
                if decimal.as_ref().is_some_and(|d| d.may_be_rounded(number)) {
                    return Err("the number may have been rounded: write it as a string".to_owned());
                }
                Ok(decimal)
            }
            _ => Ok(None),
        }
    }

    /// Whether `number`, of this value, may be another one than was written: without
    /// `arbitrary_precision` all but 64-bit integers are floats, which keep 15 digits for sure.
    fn may_be_rounded(&self, number: &Number) -> bool {
        const KEPT: usize = 15;
        !(number.is_i64()
            || number.is_u64()
            || keeps_digits()
            || (self.digits.len() <= KEPT
                && self.digits.len() as i64 + self.exponent <= KEPT as i64))
    }

    /// `[+-] digits [. digits] [e exponent]`, with a digit on either side of the point.
    fn parse(text: &str) -> Option<Self> {
        let (negative, text) = match text.strip_prefix('-') {
            Some(rest) => (true, rest),
            None => (false, text.strip_prefix('+').unwrap_or(text)),
        };
        let (mantissa, exponent) = match text.split_once(['e', 'E']) {
            // An exponent beyond 32 bits is beyond every type.
            Some((mantissa, exponent)) => (mantissa, i64::from(exponent.parse::<i32>().ok()?)),
            None => (text, 0),
        };
        let (whole, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
        let all = format!("{whole}{fraction}");
        if all.is_empty() || !all.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        let digits = all.trim_end_matches('0');
        let dropped = i64::try_from(all.len() - digits.len()).ok()?;
        let digits = digits.trim_start_matches('0').to_owned();
        let exponent = exponent - i64::try_from(fraction.len()).ok()? + dropped;
        Some(Self {
            negative: negative && !digits.is_empty(),
            exponent: if digits.is_empty() { 0 } else { exponent },
            digits,
        })
    }

    /// The value times `10^scale` as digits, `None` when that is no integer or has more than
    /// `max` digits.
    fn unscaled(&self, scale: i64, max: i64) -> Option<String> {
        if self.digits.is_empty() {
            return Some(String::new());
        }
        let zeros = self.exponent + scale;
        let length = i64::try_from(self.digits.len()).ok()? + zeros;
        if zeros < 0 || length > max {
            return None;
        }
        Some(format!("{}{}", self.digits, "0".repeat(zeros as usize)))
    }

    fn to_integer(&self) -> Option<i128> {
        // `i64` has at most 19 digits, `u32` 10.
        let digits = self.unscaled(0, 19)?;
        let value: i128 = if digits.is_empty() {
            0
        } else {
            digits.parse().ok()?
        };
        Some(if self.negative { -value } else { value })
    }

    /// As Postgres writes it in a `numeric(precision, scale)` column; `None` when it does not fit
    /// without rounding.
    fn at_scale(&self, precision: i64, scale: i64) -> Option<String> {
        let mut digits = self.unscaled(scale, precision)?;
        if digits.is_empty() {
            digits.push('0');
        } else if scale < 0 {
            digits.push_str(&"0".repeat(scale.unsigned_abs() as usize));
        }
        let fraction = scale.max(0) as usize;
        let sign = if self.negative { "-" } else { "" };
        if fraction == 0 {
            return Some(format!("{sign}{digits}"));
        }
        // At least one digit before the point.
        let digits = format!("{digits:0>width$}", width = fraction + 1);
        let (whole, fraction) = digits.split_at(digits.len() - fraction);
        Some(format!("{sign}{whole}.{fraction}"))
    }
}

/// Whether serde_json keeps a number's text (`arbitrary_precision`), which depends on the crates
/// it is built with.
fn keeps_digits() -> bool {
    serde_json::from_str::<Number>("1.00").is_ok_and(|n| n.to_string() == "1.00")
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use bytes::Bytes;
    use serde_json::json;

    use super::*;
    use crate::replay::KeyMatcher;
    use crate::schema::Column;
    use crate::{Change, Op, Origin, Position, Row, SourceId, Value};

    fn column(name: &str, type_name: &str, typmod: i64, key_ordinal: Option<u16>) -> Column {
        Column {
            name: name.into(),
            type_name: type_name.into(),
            nullable: false,
            key_ordinal,
            source: json!({"attnum": 1, "type_oid": 0, "typmod": typmod}),
        }
    }

    fn table(columns: Vec<Column>) -> TableSchema {
        let at = Position::from_bytes(Bytes::from_static(b"\x01"));
        TableSchema {
            source_id: SourceId::from("pg"),
            namespace: "public".into(),
            table: "orders".into(),
            version: 1,
            columns,
            first_position: at.clone(),
            last_position: at,
        }
    }

    fn keyed(type_name: &str, typmod: i64) -> TableSchema {
        table(vec![
            column("id", type_name, typmod, Some(1)),
            column("note", "text", -1, None),
        ])
    }

    /// Key objects as an operator's JSON text, so numbers come as serde_json parses them.
    fn object(text: &str) -> Map<String, Json> {
        serde_json::from_str(text).unwrap()
    }

    fn canonical(schema: &TableSchema, value: &str) -> Result<Map<String, Json>, String> {
        canonical_keys(schema, &[object(&format!(r#"{{"id":{value}}}"#))])
            .map(|mut keys| keys.remove(0))
            .map_err(|e| e.to_string())
    }

    fn change(schema: &TableSchema, key: Vec<Value>) -> Change {
        Change {
            replay: None,
            output_index: 0,
            enriched: None,
            source_id: schema.source_id.clone(),
            namespace: schema.namespace.clone(),
            table: schema.table.clone(),
            op: Op::Insert,
            key: Row(key),
            before: None,
            after: None,
            changed_cols: None,
            schema_version: 1,
            position: schema.first_position.clone(),
            txn: None,
            origin: Origin::Stream,
            message: None,
            schema: Some(Arc::new(schema.clone())),
            trace: None,
            route: None,
        }
    }

    /// Whether the canonical form of `value` selects a change whose key is `logged`, also after
    /// the store has written it as JSON text and read it back.
    fn selects(schema: &TableSchema, value: &str, logged: Value) -> bool {
        let key = canonical(schema, value).unwrap_or_else(|e| panic!("{value}: {e}"));
        let stored = object(&serde_json::to_string(&key).unwrap());
        assert_eq!(stored, key);
        // The canonical form is its own canonical form.
        let again = canonical_keys(schema, std::slice::from_ref(&key));
        assert_eq!(again.unwrap_or_else(|e| panic!("{value}: {e}")), [key]);
        let matcher = KeyMatcher::new(&["public.orders".to_owned()], &[stored]).unwrap();
        matcher.matches(&change(schema, vec![logged]))
    }

    fn numeric(precision: i64, scale: i64) -> i64 {
        ((precision << 16) | (scale & 0x7ff)) + 4
    }

    #[test]
    fn accepted_values_match_the_logged_key() {
        let text = |s: &str| Value::Text(s.into());
        let decimal = |s: &str| Value::Decimal(s.into());
        let mut uuid = [0u8; 16];
        uuid[15] = 0xab;
        let cases: Vec<(&str, i64, &str, Value)> = vec![
            ("int4", -1, "42", Value::Int(42)),
            ("int4", -1, "42.0", Value::Int(42)),
            ("int4", -1, "4.2e1", Value::Int(42)),
            ("int4", -1, r#""42""#, Value::Int(42)),
            ("int4", -1, r#""4200e-2""#, Value::Int(42)),
            ("int4", -1, "-0", Value::Int(0)),
            ("int2", -1, "-32768", Value::Int(-32768)),
            ("int8", -1, "9223372036854775807", Value::Int(i64::MAX)),
            ("int8", -1, "-9223372036854775808", Value::Int(i64::MIN)),
            (
                "int8",
                -1,
                r#""9007199254740993.0""#,
                Value::Int(9007199254740993),
            ),
            ("oid", -1, "4294967295", Value::Int(4294967295)),
            ("bool", -1, "true", Value::Bool(true)),
            ("bool", -1, r#""false""#, Value::Bool(false)),
            ("numeric", numeric(10, 2), "42", decimal("42.00")),
            ("numeric", numeric(10, 2), "4.2e1", decimal("42.00")),
            (
                "numeric",
                numeric(10, 2),
                r#""0042.5000""#,
                decimal("42.50"),
            ),
            ("numeric", numeric(10, 2), "0.05", decimal("0.05")),
            ("numeric", numeric(10, 2), "-0.5", decimal("-0.50")),
            ("numeric", numeric(10, 2), "0", decimal("0.00")),
            ("numeric", numeric(10, 2), "-0.0", decimal("0.00")),
            ("numeric", numeric(10, 0), "7.0", decimal("7")),
            ("numeric", numeric(10, 2), r#""NaN""#, decimal("NaN")),
            ("numeric", numeric(3, -2), "12300", decimal("12300")),
            ("numeric", numeric(2, 4), "0.0012", decimal("0.0012")),
            (
                "numeric",
                numeric(30, 10),
                r#""12345678901234567890.123456789""#,
                decimal("12345678901234567890.1234567890"),
            ),
            ("text", -1, r#""42""#, text("42")),
            ("text", -1, r#""""#, text("")),
            ("text", -1, r#""Ab ""#, text("Ab ")),
            ("varchar", 7, r#""abc""#, text("abc")),
            ("bpchar", 9, r#""ab""#, text("ab   ")),
            ("bpchar", 9, r#""ab       ""#, text("ab   ")),
            ("bpchar", 9, r#""h\u00e9llo""#, text("h\u{e9}llo")),
            (
                "uuid",
                -1,
                r#""00000000-0000-0000-0000-0000000000AB""#,
                Value::Uuid(uuid),
            ),
            (
                "uuid",
                -1,
                r#""000000000000000000000000000000ab""#,
                Value::Uuid(uuid),
            ),
            (
                "bytea",
                -1,
                r#""AP8=""#,
                Value::Bytes(Bytes::from_static(b"\x00\xff")),
            ),
            ("date", -1, "19000", Value::Date(19000)),
            ("date", -1, r#""infinity""#, Value::Date(i32::MAX)),
            (
                "timestamp",
                -1,
                "1700000000000001",
                Value::Timestamp(1_700_000_000_000_001),
            ),
            (
                "timestamp",
                0,
                "1700000000000000",
                Value::Timestamp(1_700_000_000_000_000),
            ),
            (
                "timestamp",
                -1,
                r#""-infinity""#,
                Value::Timestamp(i64::MIN),
            ),
            ("timestamptz", 3, "-1000", Value::TimestampTz(-1000)),
            ("time", -1, "86400000000", Value::Time(86_400_000_000)),
            (
                "timetz",
                -1,
                r#"{"offset_secs":-18000,"micros":3600000000.0}"#,
                Value::TimeTz {
                    micros: 3_600_000_000,
                    offset_secs: -18_000,
                },
            ),
        ];
        for (type_name, typmod, value, logged) in cases {
            let schema = keyed(type_name, typmod);
            assert!(
                selects(&schema, value, logged.clone()),
                "{type_name}({typmod}): {value} does not match {logged:?}"
            );
        }
    }

    #[test]
    fn canonical_integer_is_the_plain_number() {
        for value in ["42", "42.0", "4.2e1", r#""42""#] {
            let key = canonical(&keyed("int4", -1), value).unwrap();
            assert_eq!(serde_json::to_string(&key).unwrap(), r#"{"id":42}"#);
        }
    }

    #[test]
    fn values_the_type_cannot_hold_are_refused_without_quoting_them() {
        // Every value has 7731 or SECRET in it, and no message may.
        let cases: &[(&str, i64, &str)] = &[
            ("int4", -1, "7731.5"),
            ("int4", -1, "77317731773177"),
            ("int4", -1, r#""7731e99999999999999999999""#),
            ("int4", -1, r#""7731e999999999""#),
            ("int4", -1, r#""SECRET""#),
            ("int4", -1, r#""7731 ""#),
            ("int4", -1, r#""""#),
            ("int4", -1, "true"),
            ("int4", -1, "null"),
            ("int4", -1, r#"{"t":"int","v":7731}"#),
            ("int2", -1, "77310"),
            ("oid", -1, "-7731"),
            ("int8", -1, "7731773177317731773177"),
            ("bool", -1, "7731"),
            ("bool", -1, r#""SECRET""#),
            ("numeric", numeric(10, 2), "0.7731"),
            ("numeric", numeric(4, 2), "7731"),
            ("numeric", numeric(10, 2), r#""Infinity""#),
            ("numeric", numeric(10, 2), r#""7731e999999999""#),
            ("numeric", numeric(6, -2), "7731"),
            ("text", -1, "7731"),
            ("text", -1, r#""7731\u0000""#),
            ("varchar", 7, r#""SECRET""#),
            ("bpchar", 7, r#""SECRET""#),
            ("uuid", -1, r#""SECRET""#),
            ("bytea", -1, r#""\\x7731""#),
            ("bytea", -1, "7731"),
            ("date", -1, r#""7731-01-01""#),
            ("date", -1, "2147483647"),
            ("date", -1, "7731.5"),
            ("timestamp", 0, "7731"),
            ("timestamp", -1, "9223372036854775807"),
            ("timestamp", -1, "-9223372036854775808"),
            ("timestamptz", -1, r#""7731-01-01T00:00:00Z""#),
            ("time", -1, "86400007731"),
            ("time", -1, "-7731"),
            ("timetz", -1, r#"{"micros":7731}"#),
            (
                "timetz",
                -1,
                r#"{"micros":7731,"offset_secs":0,"SECRET":1}"#,
            ),
            ("timetz", -1, r#"{"micros":0,"offset_secs":77310}"#),
            ("timetz", -1, "7731"),
        ];
        for (type_name, typmod, value) in cases {
            let refused = canonical(&keyed(type_name, *typmod), value);
            let Err(message) = refused else {
                panic!("{type_name}({typmod}) accepted {value}");
            };
            let prefix = format!("bad replay keys: key 1: column id ({type_name}): ");
            assert!(message.starts_with(&prefix), "{message}");
            for part in ["7731", "SECRET", "2147483647,", "9223372036854775807,"] {
                assert!(!message.contains(part), "{value} quoted: {message}");
            }
        }
    }

    #[test]
    fn types_without_one_certain_form_are_refused() {
        for (type_name, value) in [
            ("numeric", "7731"),
            ("float4", "7731"),
            ("float8", "7731.5"),
            ("json", "7731"),
            ("jsonb", "7731"),
            ("bpchar", r#""7731""#),
            ("_int4", "[7731]"),
            ("inet", r#""7731""#),
            ("interval", r#""7731""#),
            ("money", r#""7731""#),
            ("unknown", "7731"),
        ] {
            let message = canonical(&keyed(type_name, -1), value).unwrap_err();
            let prefix = format!("bad replay keys: key 1: column id ({type_name}): ");
            assert!(message.starts_with(&prefix), "{message}");
            assert!(message.contains("cannot be selected by key"), "{message}");
            assert!(!message.contains("7731"), "{message}");
        }
        // A column logged as text because its type changed holds another type's output.
        let mut changed = keyed("text", -1);
        changed.columns[0].source["fallback"] = json!(true);
        let message = canonical(&changed, r#""7731""#).unwrap_err();
        assert!(message.contains("cannot be selected by key"), "{message}");
        // Without the column's facts a numeric's scale is unknown.
        let mut bare = keyed("numeric", numeric(10, 2));
        bare.columns[0].source = json!({});
        canonical(&bare, "7731").unwrap_err();
    }

    /// serde_json without `arbitrary_precision` rounds these when it parses them; with it they
    /// are exact. Either way no other key is selected.
    #[test]
    fn numbers_json_may_round_are_exact_or_refused() {
        for (type_name, typmod, value, exact) in [
            (
                "int8",
                -1,
                "9007199254740993.0",
                Value::Int(9_007_199_254_740_993),
            ),
            (
                "numeric",
                numeric(30, 0),
                "100000000000000000001",
                Value::Decimal("100000000000000000001".into()),
            ),
            (
                "numeric",
                numeric(30, 20),
                "0.12345678901234567891",
                Value::Decimal("0.12345678901234567891".into()),
            ),
        ] {
            let schema = keyed(type_name, typmod);
            match canonical(&schema, value) {
                Ok(_) => assert!(selects(&schema, value, exact), "{value}"),
                Err(message) => assert!(message.contains("as a string"), "{message}"),
            }
            assert!(canonical(&schema, &format!("\"{value}\"")).is_ok());
        }
    }

    #[test]
    fn a_null_is_a_key_value_only_of_a_nullable_column() {
        let mut schema = keyed("int4", -1);
        schema.columns[0].nullable = true;
        let stored = canonical(&schema, "null").unwrap();
        assert_eq!(serde_json::to_string(&stored).unwrap(), r#"{"id":null}"#);
        assert!(selects(&schema, "null", Value::Null));
        assert!(!selects(&schema, "0", Value::Null));
    }

    #[test]
    fn key_columns_must_be_exactly_the_tables() {
        let schema = table(vec![
            column("line", "int4", -1, Some(2)),
            column("note", "text", -1, None),
            column("id", "int8", -1, Some(1)),
        ]);
        let refused = |text: &str| match canonical_keys(&schema, &[object(text)]) {
            Err(ReplayError::KeyColumns(message)) => message,
            other => panic!("expected KeyColumns, got {other:?}"),
        };
        // Field names are typed too: with name and value swapped they are row data.
        for (text, found) in [
            (r#"{"id":7731}"#, "1 of the 2"),
            (r#"{"SECRET":"id"}"#, "0 of the 2"),
            (r#"{"id":7731,"SECRET":"line"}"#, "1 of the 2"),
            (r#"{"id":7731,"line":1,"SECRET":2,"7731":3}"#, "2 of the 2"),
            ("{}", "0 of the 2"),
        ] {
            let unexpected = text.matches("SECRET").count() + text.matches("\"7731\"").count();
            assert_eq!(
                refused(text),
                format!(
                    "key 1 has {found} key columns of public.orders (id, line) and {unexpected} \
                     unexpected fields"
                )
            );
        }
        let keys = [
            object(r#"{"line":"2","id":1}"#),
            object(r#"{"line":3,"id":1.0}"#),
        ];
        let canonical = canonical_keys(&schema, &keys).unwrap();
        assert_eq!(
            canonical,
            [
                object(r#"{"id":1,"line":2}"#),
                object(r#"{"id":1,"line":3}"#)
            ]
        );
        // The key at fault is named by its place.
        let keys = [
            object(r#"{"line":2,"id":1}"#),
            object(r#"{"line":"x","id":1}"#),
        ];
        let message = canonical_keys(&schema, &keys).unwrap_err().to_string();
        assert!(message.contains("key 2: column line (int4): "), "{message}");

        let keyless = table(vec![column("note", "text", -1, None)]);
        let message = canonical_keys(&keyless, &[object(r#"{"note":"SECRET"}"#)]).unwrap_err();
        assert_eq!(
            message.to_string(),
            "bad replay keys: public.orders has no key columns, so no key selects its changes"
        );
        assert!(canonical_keys(&keyless, &[]).unwrap().is_empty());
    }
}
