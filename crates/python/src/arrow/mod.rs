//! A batch's rows as one Arrow `RecordBatch` and back (plan 16c, P12, P15), for the batch API:
//! [`frame`] builds the frame a function gets, [`read`] reads the frame it returns.
//!
//! The frame has one column per table column, plus `_walle_row` (UInt32, P4a), `_walle_op`
//! (Utf8), `_walle_unchanged` (`List<Utf8>`, R9) and `_walle_special`
//! (`List<Struct{column: Utf8, value: Utf8}>`, R24 to R26). Each table column's dtype comes from
//! its schema entry alone ([`FrameType`], R28), never from the batch's values, so a row gets the
//! same frame whatever its batch-mates hold. The SDK's test harness (`walle.testing`) builds the
//! same layout from the generated stubs' `__walle_frames__`; keep the two in step.
//!
//! A value a frame cannot hold as a cell, ±infinity (date, timestamp, numeric), numeric NaN and
//! time 24:00:00, is a "special": under `specials: reject` its change fails before the call;
//! under `allow` its cell is null and listed in the row's `_walle_special`, and restored on
//! return (R25). Polars arithmetic on such a value's physical form would silently give garbage.
//!
//! Every returned row is checked before delivery (R14); a bad row fails only its change, a bad
//! frame (a dropped meta column, a table column of the wrong dtype) every change of it, and a row
//! that cannot be traced to its input (a bad `_walle_row`) fails the call, which the worker
//! bisects (R27).

mod frame;
mod read;

use std::sync::Arc;

use arrow_schema::{DataType, Field, Fields, TimeUnit};
use walle_core::{Op, Value};

use crate::stubs::{FrameType, MAX_DECIMAL_PRECISION};

pub(crate) use frame::{Frame, empty_frame, to_frame};
pub(crate) use read::{check_layout, from_frame};

pub(crate) const ROW: &str = "_walle_row";
pub(crate) const OP: &str = "_walle_op";
pub(crate) const UNCHANGED: &str = "_walle_unchanged";
pub(crate) const SPECIAL: &str = "_walle_special";
/// The value `walle.batch.clear_special` puts in a `_walle_special` entry: the function took the
/// cell over (R25, R29).
pub(crate) const CLEARED: &str = "cleared";
/// The meta columns, in frame order.
pub(crate) const META: [&str; 4] = [ROW, OP, UNCHANGED, SPECIAL];

const DAY_MICROS: i64 = 86_400_000_000;
const MAX_OFFSET_SECS: i32 = 15 * 3600 + 59 * 60 + 59;
const MAX_PRECISION: usize = MAX_DECIMAL_PRECISION as usize;

/// A frame column's kind: its dtype, and how its values map to cells and back. A table column's
/// is its [`FrameType`]; a column new in the output takes the kind of its dtype.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Kind {
    /// A new column of the Null dtype.
    Null,
    Bool,
    Int,
    Float,
    /// `Decimal(38, scale)`.
    Decimal(i8),
    /// The exact decimal text, in Utf8.
    DecimalText,
    Text,
    /// The JSON text, in Utf8.
    Json,
    /// Hyphenated lowercase, in Utf8.
    Uuid,
    Bytes,
    Timestamp,
    TimestampTz,
    Date,
    /// `Time` (nanoseconds, as Polars has it).
    Time,
    /// `Struct{time: Time, offset_secs: Int32}`.
    TimeTz,
    /// The payload v1 typed value's JSON, in Utf8.
    Wire,
    List(Box<Kind>),
}

impl From<FrameType> for Kind {
    fn from(t: FrameType) -> Kind {
        match t {
            FrameType::Bool => Kind::Bool,
            FrameType::Int => Kind::Int,
            FrameType::Float => Kind::Float,
            FrameType::Decimal(s) => Kind::Decimal(s),
            FrameType::DecimalText => Kind::DecimalText,
            FrameType::Text => Kind::Text,
            FrameType::Bytes => Kind::Bytes,
            FrameType::Json => Kind::Json,
            FrameType::Uuid => Kind::Uuid,
            FrameType::Timestamp => Kind::Timestamp,
            FrameType::TimestampTz => Kind::TimestampTz,
            FrameType::Date => Kind::Date,
            FrameType::Time => Kind::Time,
            FrameType::TimeTz => Kind::TimeTz,
            FrameType::Wire => Kind::Wire,
            FrameType::List(inner) => Kind::List(Box::new(Kind::from(*inner))),
        }
    }
}

fn item(dt: DataType) -> Arc<Field> {
    Arc::new(Field::new("item", dt, true))
}

fn time_tz_fields() -> Fields {
    Fields::from(vec![
        Field::new("time", DataType::Time64(TimeUnit::Nanosecond), true),
        Field::new("offset_secs", DataType::Int32, true),
    ])
}

fn special_fields() -> Fields {
    Fields::from(vec![
        Field::new("column", DataType::Utf8, true),
        Field::new("value", DataType::Utf8, true),
    ])
}

impl Kind {
    pub(crate) fn data_type(&self) -> DataType {
        match self {
            Kind::Null => DataType::Null,
            Kind::Bool => DataType::Boolean,
            Kind::Int => DataType::Int64,
            Kind::Float => DataType::Float64,
            Kind::Decimal(s) => DataType::Decimal128(MAX_PRECISION as u8, *s),
            Kind::DecimalText | Kind::Text | Kind::Json | Kind::Uuid | Kind::Wire => DataType::Utf8,
            Kind::Bytes => DataType::Binary,
            Kind::Timestamp => DataType::Timestamp(TimeUnit::Microsecond, None),
            Kind::TimestampTz => DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            Kind::Date => DataType::Date32,
            Kind::Time => DataType::Time64(TimeUnit::Nanosecond),
            Kind::TimeTz => DataType::Struct(time_tz_fields()),
            Kind::List(inner) => DataType::List(item(inner.data_type())),
        }
    }
}

/// The kinds of `schema`'s columns, in order.
pub(crate) fn kinds(schema: &walle_core::schema::TableSchema) -> Vec<Kind> {
    schema
        .columns
        .iter()
        .map(|c| Kind::from(FrameType::of(c)))
        .collect()
}

/// A Postgres numeric's text as an Arrow decimal: its digits and scale.
struct Decimal {
    /// The unscaled value.
    raw: i128,
    scale: i8,
    /// Digits before the point (leading zeros left out).
    integer_digits: usize,
}

impl Decimal {
    /// `None` for NaN, ±Infinity, or a text that does not fit an `i128` at its scale.
    fn parse(text: &str) -> Option<Decimal> {
        let (negative, digits) = match text.strip_prefix('-') {
            Some(rest) => (true, rest),
            None => (false, text),
        };
        if !plain_decimal(text) {
            return None;
        }
        let (int, frac) = digits.split_once('.').unwrap_or((digits, ""));
        let int = int.trim_start_matches('0');
        if int.len() + frac.len() > MAX_PRECISION {
            return None;
        }
        let mut raw: i128 = format!("0{int}{frac}").parse().ok()?;
        if negative {
            raw = -raw;
        }
        Some(Decimal {
            raw,
            scale: i8::try_from(frac.len()).ok()?,
            integer_digits: int.len(),
        })
    }

    /// The unscaled value at `scale` (at least its own), if it fits 38 digits.
    fn at(&self, scale: i8) -> Option<i128> {
        let extra = u32::try_from(scale - self.scale).ok()?;
        if self.integer_digits + scale as usize > MAX_PRECISION {
            return None;
        }
        self.raw.checked_mul(10i128.checked_pow(extra)?)
    }
}

/// Whether `text` is a decimal in plain notation: `-?digits(.digits)?`.
fn plain_decimal(text: &str) -> bool {
    let digits = text.strip_prefix('-').unwrap_or(text);
    let (int, frac) = match digits.split_once('.') {
        Some((int, frac)) => (int, Some(frac)),
        None => (digits, None),
    };
    let all_digits = |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit());
    all_digits(int) && frac.is_none_or(all_digits)
}

/// `text` without trailing fraction zeros or leading zeros, for comparing two decimals' values.
fn normalized(text: &str) -> String {
    let text = match text.split_once('.') {
        Some((int, frac)) => {
            let frac = frac.trim_end_matches('0');
            match frac.is_empty() {
                true => int.to_owned(),
                false => format!("{int}.{frac}"),
            }
        }
        None => text.to_owned(),
    };
    let (sign, digits) = match text.strip_prefix('-') {
        Some(d) => ("-", d),
        None => ("", text.as_str()),
    };
    let digits = digits.trim_start_matches('0');
    let digits = match digits.is_empty() || digits.starts_with('.') {
        true => format!("0{digits}"),
        false => digits.to_owned(),
    };
    match digits == "0" {
        true => digits,
        false => format!("{sign}{digits}"),
    }
}

/// The `_walle_special` value of a special scalar `value` of a column of `kind`, and how messages
/// name it ("±infinity", "NaN", "24:00").
fn special(kind: &Kind, value: &Value) -> Option<(&'static str, String)> {
    Some(match (kind, value) {
        (Kind::Timestamp, Value::Timestamp(i64::MAX))
        | (Kind::TimestampTz, Value::TimestampTz(i64::MAX))
        | (Kind::Date, Value::Date(i32::MAX)) => ("±infinity", "infinity".to_owned()),
        (Kind::Timestamp, Value::Timestamp(i64::MIN))
        | (Kind::TimestampTz, Value::TimestampTz(i64::MIN))
        | (Kind::Date, Value::Date(i32::MIN)) => ("±infinity", "-infinity".to_owned()),
        (Kind::Decimal(_) | Kind::DecimalText, Value::Decimal(t)) if t == "Infinity" => {
            ("±infinity", "infinity".to_owned())
        }
        (Kind::Decimal(_) | Kind::DecimalText, Value::Decimal(t)) if t == "-Infinity" => {
            ("±infinity", "-infinity".to_owned())
        }
        (Kind::Decimal(_) | Kind::DecimalText, Value::Decimal(t)) if t == "NaN" => {
            ("NaN", "nan".to_owned())
        }
        (Kind::Time, Value::Time(DAY_MICROS)) => ("24:00", "end_of_day".to_owned()),
        (
            Kind::TimeTz,
            Value::TimeTz {
                micros: DAY_MICROS,
                offset_secs,
            },
        ) => {
            let sign = if *offset_secs < 0 { '-' } else { '+' };
            let o = offset_secs.unsigned_abs();
            (
                "24:00",
                format!(
                    "end_of_day{sign}{:02}:{:02}:{:02}",
                    o / 3600,
                    o / 60 % 60,
                    o % 60
                ),
            )
        }
        _ => return None,
    })
}

/// An input's row in the frame.
#[derive(Debug)]
pub(crate) struct InputRow {
    /// Per table column; an unchanged or special cell is `Null` in the frame, its real value here.
    values: Vec<Value>,
    unchanged: Vec<bool>,
    /// The special cells: column index, `_walle_special` value, and how messages name it.
    specials: Vec<(usize, String, &'static str)>,
    /// Cells null in the frame without a listing: a delete's values the frame cannot hold (a
    /// delete passes through untouched, so they are never read back).
    blank: Vec<bool>,
}

fn op_name(op: Op) -> &'static str {
    match op {
        Op::Insert => "insert",
        Op::Read => "read",
        Op::Update => "update",
        Op::Delete => "delete",
        Op::Truncate => "truncate",
        Op::Message => "message",
    }
}

fn uuid_text(u: &[u8; 16]) -> String {
    let hex: String = u.iter().map(|b| format!("{b:02x}")).collect();
    format!(
        "{}-{}-{}-{}-{}",
        &hex[..8],
        &hex[8..12],
        &hex[12..16],
        &hex[16..20],
        &hex[20..]
    )
}

fn parse_uuid(text: &str) -> Option<[u8; 16]> {
    let bytes = text.as_bytes();
    if bytes.len() != 36 || [8, 13, 18, 23].iter().any(|&i| bytes[i] != b'-') {
        return None;
    }
    let hex: Vec<u8> = bytes.iter().copied().filter(|b| *b != b'-').collect();
    let mut out = [0u8; 16];
    for (i, pair) in hex.chunks(2).enumerate() {
        let pair = std::str::from_utf8(pair).ok()?;
        *out.get_mut(i)? = u8::from_str_radix(pair, 16).ok()?;
    }
    Some(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decimals_parse_and_scale() {
        let d = Decimal::parse("-12.50").unwrap();
        assert_eq!((d.raw, d.scale, d.integer_digits), (-1250, 2, 2));
        assert_eq!(d.at(4), Some(-125_000));
        assert!(Decimal::parse("NaN").is_none());
        assert!(Decimal::parse("1e5").is_none());
        assert!(Decimal::parse(&"9".repeat(39)).is_none());
        assert!(Decimal::parse(&"9".repeat(30)).unwrap().at(9).is_none());
        assert!(
            plain_decimal("-0.5")
                && plain_decimal("12")
                && !plain_decimal("1.")
                && !plain_decimal(".5")
        );
        assert_eq!(normalized("1.500"), "1.5");
        assert_eq!(normalized("-0.00"), "0");
        assert_eq!(normalized("10"), "10");
        assert_eq!(normalized("00.10"), "0.1");
    }

    #[test]
    fn uuids_round_trip() {
        let u = [
            0x12, 0x34, 0x56, 0x78, 0x9a, 0xbc, 0xde, 0xf0, 0, 1, 2, 3, 4, 5, 6, 7,
        ];
        let text = uuid_text(&u);
        assert_eq!(text, "12345678-9abc-def0-0001-020304050607");
        assert_eq!(parse_uuid(&text), Some(u));
        assert_eq!(parse_uuid("not a uuid"), None);
    }

    #[test]
    fn specials_are_named() {
        let v = Value::TimeTz {
            micros: DAY_MICROS,
            offset_secs: -(5 * 3600 + 30 * 60),
        };
        assert_eq!(
            special(&Kind::TimeTz, &v),
            Some(("24:00", "end_of_day-05:30:00".to_owned()))
        );
        assert_eq!(
            special(&Kind::Date, &Value::Date(i32::MIN)),
            Some(("±infinity", "-infinity".to_owned()))
        );
        assert_eq!(
            special(&Kind::DecimalText, &Value::Decimal("NaN".into())),
            Some(("NaN", "nan".to_owned()))
        );
        assert_eq!(special(&Kind::Date, &Value::Date(0)), None);
        assert_eq!(special(&Kind::Wire, &Value::Date(i32::MAX)), None);
    }
}
