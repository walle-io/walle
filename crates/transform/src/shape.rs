//! Value operations of the shaping built-ins: canonical text, `cast`, `mask` and the keyed hash.
//!
//! None of these ever puts a value into an error: the callers name the column and the two types.

use std::borrow::Cow;

use chrono::{DateTime, Datelike, Timelike};
use hmac::{Hmac, KeyInit, Mac};
use sha2::Sha256;
use walle_core::Value;
use walle_core::payload::hex;

use crate::cel::{time_tz, uuid};
use crate::config::{CastType, MaskSpec};

const INFINITY: &str = "infinity";
const NEG_INFINITY: &str = "-infinity";

/// The text a value is masked, hashed and cast to text as. Stable across releases: hashes
/// depend on it.
///
/// Text is itself; numbers are decimal text (a float's infinities and NaN as `Infinity`,
/// `-Infinity` and `NaN`); a boolean is `true` or `false`; a UUID is hyphenated lowercase; a date
/// is `YYYY-MM-DD`; a timestamp is RFC 3339 with microseconds, ending in `Z` when it has a time
/// zone and without an offset when it has none; infinite dates and timestamps are `infinity` and
/// `-infinity`; JSON is compact; bytes are lowercase hex; an array is a compact JSON array, or
/// `None` when it holds a non-finite float.
pub(crate) fn canonical_text(value: &Value) -> Option<Cow<'_, str>> {
    Some(match value {
        Value::Null => Cow::Borrowed(""),
        Value::Text(t) | Value::Decimal(t) => Cow::Borrowed(t),
        Value::Bool(b) => Cow::Borrowed(if *b { "true" } else { "false" }),
        Value::Int(i) => Cow::Owned(i.to_string()),
        Value::Float(f) => Cow::Owned(float_text(*f)),
        Value::Bytes(b) => Cow::Owned(hex(b)),
        Value::Json(j) => Cow::Owned(j.to_string()),
        Value::Timestamp(t) => Cow::Owned(timestamp_text(*t, false)),
        Value::TimestampTz(t) => Cow::Owned(timestamp_text(*t, true)),
        Value::Date(d) => Cow::Owned(date_text(*d)),
        Value::Time(t) => Cow::Owned(time_text(*t)),
        Value::TimeTz {
            micros,
            offset_secs,
        } => Cow::Owned(time_tz(*micros, *offset_secs)),
        Value::Uuid(u) => Cow::Owned(uuid(u)),
        // `None` when an element is a NaN or infinite float: JSON cannot hold it.
        Value::Array(_) => Cow::Owned(to_json(value)?.to_string()),
    })
}

fn float_text(f: f64) -> String {
    if f.is_nan() {
        "NaN".to_owned()
    } else if f.is_infinite() {
        if f > 0.0 { "Infinity" } else { "-Infinity" }.to_owned()
    } else {
        f.to_string()
    }
}

fn infinity(positive: bool) -> String {
    if positive { INFINITY } else { NEG_INFINITY }.to_owned()
}

fn timestamp_text(micros: i64, zone: bool) -> String {
    if micros == i64::MAX || micros == i64::MIN {
        return infinity(micros > 0);
    }
    let Some(t) = DateTime::from_timestamp_micros(micros) else {
        return infinity(micros > 0);
    };
    format!(
        "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}.{:06}{}",
        t.year(),
        t.month(),
        t.day(),
        t.hour(),
        t.minute(),
        t.second(),
        t.nanosecond() / 1000,
        if zone { "Z" } else { "" }
    )
}

fn date_text(days: i32) -> String {
    if days == i32::MAX || days == i32::MIN {
        return infinity(days > 0);
    }
    match DateTime::from_timestamp(i64::from(days) * 86_400, 0) {
        Some(t) => format!("{:04}-{:02}-{:02}", t.year(), t.month(), t.day()),
        None => infinity(days > 0),
    }
}

fn time_text(micros: i64) -> String {
    let (secs, frac) = (micros.div_euclid(1_000_000), micros.rem_euclid(1_000_000));
    format!(
        "{:02}:{:02}:{:02}.{frac:06}",
        secs / 3600,
        secs / 60 % 60,
        secs % 60
    )
}

/// The name of a value's type, as `cast` errors say it.
pub(crate) fn type_name(value: &Value) -> &'static str {
    match value {
        Value::Null => "null",
        Value::Bool(_) => "bool",
        Value::Int(_) => "int",
        Value::Float(_) => "float",
        Value::Decimal(_) => "decimal",
        Value::Text(_) => "text",
        Value::Bytes(_) => "bytes",
        Value::Json(_) => "json",
        Value::Timestamp(_) => "timestamp",
        Value::TimestampTz(_) => "timestamptz",
        Value::Date(_) => "date",
        Value::Time(_) => "time",
        Value::TimeTz { .. } => "timetz",
        Value::Uuid(_) => "uuid",
        Value::Array(_) => "array",
    }
}

/// `value` as JSON, for `cast: json`: numbers and booleans as themselves, an array as an array,
/// everything else as its canonical text. `None` for a non-finite float, which JSON cannot hold.
fn to_json(value: &Value) -> Option<serde_json::Value> {
    use serde_json::Value as J;
    Some(match value {
        Value::Null => J::Null,
        Value::Bool(b) => J::Bool(*b),
        Value::Int(i) => J::from(*i),
        Value::Float(f) => J::Number(serde_json::Number::from_f64(*f)?),
        Value::Json(j) => j.clone(),
        Value::Array(items) => J::Array(items.iter().map(to_json).collect::<Option<_>>()?),
        other => J::String(canonical_text(other)?.into_owned()),
    })
}

/// Whether `s` is a plain decimal number: optional sign, digits with at most one point, optional
/// exponent. Excludes `inf` and `nan`, which Rust's float parser accepts.
fn is_decimal(s: &str) -> bool {
    let s = s.strip_prefix(['+', '-']).unwrap_or(s);
    let (mantissa, exponent) = match s.split_once(['e', 'E']) {
        Some((m, e)) => (m, Some(e)),
        None => (s, None),
    };
    let all_digits = |t: &str| t.bytes().all(|b| b.is_ascii_digit());
    let digits = |t: &str| !t.is_empty() && all_digits(t);
    let mantissa_ok = match mantissa.split_once('.') {
        Some((int, frac)) => {
            (!int.is_empty() || !frac.is_empty()) && all_digits(int) && all_digits(frac)
        }
        None => digits(mantissa),
    };
    mantissa_ok && exponent.is_none_or(|e| digits(e.strip_prefix(['+', '-']).unwrap_or(e)))
}

/// Converts `value` to `to`; `None` when it cannot be. A null stays null.
pub(crate) fn cast(value: &Value, to: CastType) -> Option<Value> {
    if matches!(value, Value::Null) {
        return Some(Value::Null);
    }
    match to {
        CastType::Text => Some(Value::Text(canonical_text(value)?.into_owned())),
        CastType::Int => match value {
            Value::Int(_) => Some(value.clone()),
            Value::Bool(b) => Some(Value::Int(i64::from(*b))),
            Value::Float(f) if f.fract() == 0.0 && *f >= -(2f64.powi(63)) && *f < 2f64.powi(63) =>
            {
                #[allow(clippy::cast_possible_truncation)]
                Some(Value::Int(*f as i64))
            }
            Value::Text(s) | Value::Decimal(s) => s.trim().parse().ok().map(Value::Int),
            _ => None,
        },
        CastType::Float => match value {
            Value::Float(_) => Some(value.clone()),
            #[allow(clippy::cast_precision_loss)]
            Value::Int(i) => Some(Value::Float(*i as f64)),
            Value::Text(s) | Value::Decimal(s) if is_decimal(s.trim()) => {
                s.trim().parse().ok().map(Value::Float)
            }
            _ => None,
        },
        CastType::Decimal => match value {
            Value::Decimal(_) => Some(value.clone()),
            Value::Int(i) => Some(Value::Decimal(i.to_string())),
            Value::Float(f) if f.is_finite() => Some(Value::Decimal(f.to_string())),
            Value::Text(s) if is_decimal(s.trim()) => Some(Value::Decimal(s.trim().to_owned())),
            _ => None,
        },
        CastType::Bool => match value {
            Value::Bool(_) => Some(value.clone()),
            Value::Int(0) => Some(Value::Bool(false)),
            Value::Int(1) => Some(Value::Bool(true)),
            Value::Text(s) if s.trim().eq_ignore_ascii_case("true") => Some(Value::Bool(true)),
            Value::Text(s) if s.trim().eq_ignore_ascii_case("false") => Some(Value::Bool(false)),
            _ => None,
        },
        CastType::Json => to_json(value).map(Value::Json),
    }
}

const MASK: &str = "****";

/// `value`'s canonical text with all but the first `keep_first` and last `keep_last` characters
/// replaced by one `****`. A text that is not longer than the kept characters is only `****`, so
/// the length of a hidden value never shows. A null stays null. `None` when the value has no
/// canonical text.
pub(crate) fn mask(value: &Value, spec: MaskSpec) -> Option<Value> {
    if matches!(value, Value::Null) {
        return Some(Value::Null);
    }
    let text = canonical_text(value)?;
    let (first, last) = (usize::from(spec.keep_first), usize::from(spec.keep_last));
    let chars = text.chars().count();
    if chars <= first + last {
        return Some(Value::Text(MASK.to_owned()));
    }
    let head: String = text.chars().take(first).collect();
    let tail: String = text.chars().skip(chars - last).collect();
    Some(Value::Text(format!("{head}{MASK}{tail}")))
}

/// The keyed hash: lowercase hex HMAC-SHA256. Holds the key only as keyed state, and prints as
/// `<redacted>`.
#[derive(Clone)]
pub(crate) struct Hasher(Hmac<Sha256>);

impl std::fmt::Debug for Hasher {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("<redacted>")
    }
}

impl Hasher {
    pub(crate) fn new(key: &[u8]) -> Self {
        // HMAC accepts a key of any length.
        Self(Hmac::new_from_slice(key).expect("HMAC takes any key length"))
    }

    /// The hash of `value`'s canonical text, or of its raw bytes for a bytes value. A null stays
    /// null; `None` when the value has no canonical text.
    pub(crate) fn hash(&self, value: &Value) -> Option<Value> {
        let mut mac = self.0.clone();
        match value {
            Value::Null => return Some(Value::Null),
            Value::Bytes(b) => mac.update(b),
            other => mac.update(canonical_text(other)?.as_bytes()),
        }
        Some(Value::Text(hex(&mac.finalize().into_bytes())))
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use serde_json::json;

    use super::*;

    fn text(s: &str) -> Value {
        Value::Text(s.into())
    }

    #[test]
    fn canonical_text_forms() {
        let t = |v: Value| canonical_text(&v).unwrap().into_owned();
        assert_eq!(t(text("a b")), "a b");
        assert_eq!(t(Value::Int(-42)), "-42");
        assert_eq!(t(Value::Float(1.5)), "1.5");
        assert_eq!(t(Value::Float(2.0)), "2");
        assert_eq!(t(Value::Decimal("12.3400".into())), "12.3400");
        assert_eq!(t(Value::Bool(true)), "true");
        assert_eq!(t(Value::Bool(false)), "false");
        let id = [
            0xAB, 0xCD, 0xEF, 0x01, 0x23, 0x45, 0x67, 0x89, 0xAB, 0xCD, 0xEF, 0x01, 0x23, 0x45,
            0x67, 0x89,
        ];
        assert_eq!(t(Value::Uuid(id)), "abcdef01-2345-6789-abcd-ef0123456789");
        assert_eq!(t(Value::Date(0)), "1970-01-01");
        assert_eq!(t(Value::Date(19_723)), "2024-01-01");
        assert_eq!(t(Value::Date(i32::MAX)), "infinity");
        assert_eq!(t(Value::Date(i32::MIN)), "-infinity");
        // 2024-01-01T12:34:56.000789
        let micros = 19_723 * 86_400 * 1_000_000 + (12 * 3600 + 34 * 60 + 56) * 1_000_000 + 789;
        assert_eq!(t(Value::TimestampTz(micros)), "2024-01-01T12:34:56.000789Z");
        assert_eq!(t(Value::Timestamp(micros)), "2024-01-01T12:34:56.000789");
        assert_eq!(t(Value::Timestamp(0)), "1970-01-01T00:00:00.000000");
        assert_eq!(t(Value::TimestampTz(i64::MAX)), "infinity");
        assert_eq!(t(Value::Timestamp(i64::MIN)), "-infinity");
        assert_eq!(
            t(Value::Json(json!({"a": [1, "x"], "b": null}))),
            r#"{"a":[1,"x"],"b":null}"#
        );
        assert_eq!(t(Value::Bytes(Bytes::from_static(&[0, 255, 16]))), "00ff10");
        assert_eq!(t(Value::Time(3_661_000_005)), "01:01:01.000005");
        assert_eq!(
            t(Value::Array(vec![Value::Int(1), text("a"), Value::Null])),
            r#"[1,"a",null]"#
        );
    }

    #[test]
    fn mask_keeps_ends_and_hides_length() {
        let keep = |first, last| MaskSpec {
            keep_first: first,
            keep_last: last,
        };
        assert_eq!(
            mask(&text("5551234567"), keep(0, 4)),
            Some(text("****4567"))
        );
        assert_eq!(
            mask(&text("5551234567"), keep(2, 2)),
            Some(text("55****67"))
        );
        assert_eq!(mask(&text("ab"), keep(1, 4)), Some(text("****")));
        assert_eq!(mask(&text("abcde"), keep(1, 4)), Some(text("****")));
        assert_eq!(mask(&text("abcdef"), keep(1, 4)), Some(text("a****cdef")));
        // Characters, not bytes.
        assert_eq!(
            mask(&text("héllo wörld"), keep(0, 3)),
            Some(text("****rld"))
        );
        assert_eq!(mask(&Value::Null, keep(0, 4)), Some(Value::Null));
        // Always text.
        assert_eq!(mask(&Value::Int(123_456), keep(0, 2)), Some(text("****56")));
        assert_eq!(mask(&text(""), keep(0, 0)), Some(text("****")));
    }

    #[test]
    fn hash_is_hmac_sha256_hex() {
        let key = "aaaaaaaabbbbbbbb";
        let mut mac = <Hmac<Sha256> as KeyInit>::new_from_slice(key.as_bytes()).unwrap();
        mac.update(b"alice@example.com");
        let expected = hex(&mac.finalize().into_bytes());
        assert_eq!(expected.len(), 64);

        let hasher = Hasher::new(key.as_bytes());
        assert_eq!(
            hasher.hash(&text("alice@example.com")),
            Some(Value::Text(expected))
        );
        assert_eq!(hasher.hash(&Value::Null), Some(Value::Null));

        let mut mac = <Hmac<Sha256> as KeyInit>::new_from_slice(key.as_bytes()).unwrap();
        mac.update(&[1, 2, 3]);
        assert_eq!(
            hasher.hash(&Value::Bytes(Bytes::from_static(&[1, 2, 3]))),
            Some(Value::Text(hex(&mac.finalize().into_bytes())))
        );
        // The hash of a number is the hash of its canonical text.
        assert_eq!(hasher.hash(&Value::Int(7)), hasher.hash(&text("7")));
        assert_eq!(format!("{hasher:?}"), "<redacted>");
        // An array holding a non-finite float has no canonical text: no mask, no hash.
        let nan = Value::Array(vec![Value::Int(1), Value::Float(f64::NAN)]);
        assert_eq!(canonical_text(&nan), None);
        assert_eq!(hasher.hash(&nan), None);
        assert_eq!(mask(&nan, MaskSpec::default()), None);
        assert_eq!(cast(&nan, CastType::Text), None);
    }

    #[test]
    fn cast_conversions_and_failures() {
        assert_eq!(cast(&text("42"), CastType::Int), Some(Value::Int(42)));
        assert_eq!(cast(&text(" 42 "), CastType::Int), Some(Value::Int(42)));
        assert_eq!(cast(&text("x"), CastType::Int), None);
        assert_eq!(cast(&text("1.5"), CastType::Int), None);
        assert_eq!(cast(&Value::Float(3.0), CastType::Int), Some(Value::Int(3)));
        assert_eq!(cast(&Value::Float(3.5), CastType::Int), None);
        assert_eq!(cast(&Value::Float(1e30), CastType::Int), None);
        assert_eq!(cast(&Value::Int(42), CastType::Text), Some(text("42")));
        assert_eq!(
            cast(&Value::Json(json!({"a": 1})), CastType::Text),
            Some(text(r#"{"a":1}"#))
        );
        assert_eq!(
            cast(&Value::Decimal("12.5".into()), CastType::Float),
            Some(Value::Float(12.5))
        );
        assert_eq!(cast(&text("inf"), CastType::Float), None);
        assert_eq!(
            cast(&text("1e3"), CastType::Decimal),
            Some(Value::Decimal("1e3".into()))
        );
        assert_eq!(cast(&text("1.2.3"), CastType::Decimal), None);
        assert_eq!(
            cast(&Value::Int(5), CastType::Decimal),
            Some(Value::Decimal("5".into()))
        );
        assert_eq!(cast(&text("true"), CastType::Bool), Some(Value::Bool(true)));
        assert_eq!(
            cast(&text("False"), CastType::Bool),
            Some(Value::Bool(false))
        );
        assert_eq!(
            cast(&Value::Int(1), CastType::Bool),
            Some(Value::Bool(true))
        );
        assert_eq!(cast(&text("yes"), CastType::Bool), None);
        assert_eq!(cast(&Value::Int(2), CastType::Bool), None);
        assert_eq!(cast(&Value::Null, CastType::Int), Some(Value::Null));
        // Any value to json.
        assert_eq!(
            cast(&Value::Int(1), CastType::Json),
            Some(Value::Json(json!(1)))
        );
        assert_eq!(
            cast(&text("a"), CastType::Json),
            Some(Value::Json(json!("a")))
        );
        assert_eq!(
            cast(&Value::Bool(true), CastType::Json),
            Some(Value::Json(json!(true)))
        );
        assert_eq!(
            cast(
                &Value::Array(vec![Value::Int(1), text("b")]),
                CastType::Json
            ),
            Some(Value::Json(json!([1, "b"])))
        );
        assert_eq!(cast(&Value::Float(f64::NAN), CastType::Json), None);
        assert_eq!(type_name(&Value::TimestampTz(0)), "timestamptz");
    }
}
