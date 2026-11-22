//! Source-agnostic column values.

use bytes::Bytes;
use serde::{Deserialize, Serialize};

/// A column value. No source-specific types leak past a reader.
///
/// JSON form is adjacently tagged (`{"t": "int", "v": 1}`); non-finite floats are the strings
/// `"NaN"`, `"Infinity"`, `"-Infinity"`, bytes are standard base64, UUIDs are hyphenated hex.
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(from = "repr::Value")]
pub enum Value {
    Null,
    Bool(bool),
    Int(i64),
    Float(f64),
    /// Exact decimal as text (arbitrary precision).
    Decimal(String),
    Text(String),
    Bytes(Bytes),
    Json(serde_json::Value),
    /// Microseconds since the Unix epoch, UTC.
    Timestamp(i64),
    /// Days since the Unix epoch.
    Date(i32),
    Uuid([u8; 16]),
    Array(Vec<Value>),
}

impl Serialize for Value {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        repr::ValueRef::from(self).serialize(s)
    }
}

/// Wire representation. Serialization borrows (`ValueRef`, no clones); deserialization owns.
/// Field-level `with` is not honoured by serde for newtype variants of
/// adjacently tagged enums on deserialize, so wrapper types carry the custom encodings.
mod repr {
    use bytes::Bytes;
    use serde::{Deserialize, Deserializer, Serialize, Serializer};

    #[derive(Serialize, Deserialize)]
    #[serde(tag = "t", content = "v", rename_all = "snake_case")]
    pub(super) enum Value {
        Null,
        Bool(bool),
        Int(i64),
        Float(Float),
        Decimal(String),
        Text(String),
        Bytes(B64),
        Json(serde_json::Value),
        Timestamp(i64),
        Date(i32),
        Uuid(Uuid),
        Array(Vec<super::Value>),
    }

    #[derive(Serialize)]
    #[serde(tag = "t", content = "v", rename_all = "snake_case")]
    pub(super) enum ValueRef<'a> {
        Null,
        Bool(bool),
        Int(i64),
        Float(Float),
        Decimal(&'a str),
        Text(&'a str),
        Bytes(B64Ref<'a>),
        Json(&'a serde_json::Value),
        Timestamp(i64),
        Date(i32),
        Uuid(UuidRef<'a>),
        Array(&'a [super::Value]),
    }

    pub(super) struct Float(pub f64);
    pub(super) struct B64(pub Bytes);
    pub(super) struct Uuid(pub [u8; 16]);
    pub(super) struct B64Ref<'a>(&'a Bytes);
    pub(super) struct UuidRef<'a>(&'a [u8; 16]);

    impl Serialize for B64Ref<'_> {
        fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
            crate::b64::serialize(self.0, s)
        }
    }
    impl Serialize for UuidRef<'_> {
        fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
            super::uuid::serialize(self.0, s)
        }
    }

    impl Serialize for Float {
        fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
            super::float::serialize(&self.0, s)
        }
    }
    impl<'de> Deserialize<'de> for Float {
        fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
            super::float::deserialize(d).map(Float)
        }
    }
    impl Serialize for B64 {
        fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
            crate::b64::serialize(&self.0, s)
        }
    }
    impl<'de> Deserialize<'de> for B64 {
        fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
            crate::b64::deserialize(d).map(B64)
        }
    }
    impl Serialize for Uuid {
        fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
            super::uuid::serialize(&self.0, s)
        }
    }
    impl<'de> Deserialize<'de> for Uuid {
        fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
            super::uuid::deserialize(d).map(Uuid)
        }
    }

    impl From<Value> for super::Value {
        fn from(v: Value) -> Self {
            match v {
                Value::Null => Self::Null,
                Value::Bool(b) => Self::Bool(b),
                Value::Int(i) => Self::Int(i),
                Value::Float(Float(f)) => Self::Float(f),
                Value::Decimal(d) => Self::Decimal(d),
                Value::Text(t) => Self::Text(t),
                Value::Bytes(B64(b)) => Self::Bytes(b),
                Value::Json(j) => Self::Json(j),
                Value::Timestamp(t) => Self::Timestamp(t),
                Value::Date(d) => Self::Date(d),
                Value::Uuid(Uuid(u)) => Self::Uuid(u),
                Value::Array(a) => Self::Array(a),
            }
        }
    }

    impl<'a> From<&'a super::Value> for ValueRef<'a> {
        fn from(v: &'a super::Value) -> Self {
            use super::Value as V;
            match v {
                V::Null => Self::Null,
                V::Bool(b) => Self::Bool(*b),
                V::Int(i) => Self::Int(*i),
                V::Float(f) => Self::Float(Float(*f)),
                V::Decimal(d) => Self::Decimal(d),
                V::Text(t) => Self::Text(t),
                V::Bytes(b) => Self::Bytes(B64Ref(b)),
                V::Json(j) => Self::Json(j),
                V::Timestamp(t) => Self::Timestamp(*t),
                V::Date(d) => Self::Date(*d),
                V::Uuid(u) => Self::Uuid(UuidRef(u)),
                V::Array(a) => Self::Array(a),
            }
        }
    }
}

mod float {
    use serde::{Deserialize, Deserializer, Serializer, de};

    pub fn serialize<S: Serializer>(f: &f64, s: S) -> Result<S::Ok, S::Error> {
        if f.is_nan() {
            s.serialize_str("NaN")
        } else if *f == f64::INFINITY {
            s.serialize_str("Infinity")
        } else if *f == f64::NEG_INFINITY {
            s.serialize_str("-Infinity")
        } else {
            s.serialize_f64(*f)
        }
    }

    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Repr<'a> {
        Num(f64),
        #[serde(borrow)]
        Str(std::borrow::Cow<'a, str>),
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<f64, D::Error> {
        match Repr::deserialize(d)? {
            Repr::Num(f) => Ok(f),
            Repr::Str(s) => match s.as_ref() {
                "NaN" => Ok(f64::NAN),
                "Infinity" => Ok(f64::INFINITY),
                "-Infinity" => Ok(f64::NEG_INFINITY),
                other => Err(de::Error::custom(format!("invalid float: {other}"))),
            },
        }
    }
}

mod uuid {
    use serde::{Deserialize, Deserializer, Serializer, de};

    pub fn serialize<S: Serializer>(u: &[u8; 16], s: S) -> Result<S::Ok, S::Error> {
        let hex: String = u.iter().map(|b| format!("{b:02x}")).collect();
        s.serialize_str(&format!(
            "{}-{}-{}-{}-{}",
            &hex[0..8],
            &hex[8..12],
            &hex[12..16],
            &hex[16..20],
            &hex[20..32]
        ))
    }

    /// Accepts the canonical 8-4-4-4-12 form or 32 bare hex digits, ASCII only.
    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<[u8; 16], D::Error> {
        let s = <std::borrow::Cow<'de, str>>::deserialize(d)?;
        parse(s.as_bytes()).ok_or_else(|| de::Error::custom(format!("invalid uuid: {s}")))
    }

    fn parse(s: &[u8]) -> Option<[u8; 16]> {
        let digits: Vec<u8> = match s.len() {
            32 => s.to_vec(),
            36 if [8, 13, 18, 23].iter().all(|&i| s[i] == b'-') => s
                .iter()
                .enumerate()
                .filter(|(i, _)| ![8, 13, 18, 23].contains(i))
                .map(|(_, b)| *b)
                .collect(),
            _ => return None,
        };
        let nibble = |b: u8| (b as char).to_digit(16).map(|n| n as u8);
        let mut out = [0u8; 16];
        for (i, byte) in out.iter_mut().enumerate() {
            *byte = nibble(digits[i * 2])? << 4 | nibble(digits[i * 2 + 1])?;
        }
        Some(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;

    fn roundtrip(v: &Value) -> Value {
        let json = serde_json::to_string(v).expect("serialize");
        serde_json::from_str(&json).expect("deserialize")
    }

    #[test]
    fn value_json_roundtrip() {
        let values = vec![
            Value::Null,
            Value::Bool(true),
            Value::Int(-42),
            Value::Float(1.5),
            Value::Float(f64::INFINITY),
            Value::Float(f64::NEG_INFINITY),
            Value::Decimal("12345.678900".into()),
            Value::Text("héllo".into()),
            Value::Bytes(Bytes::from_static(b"\x00\xff")),
            Value::Json(serde_json::json!({"a": [1, 2]})),
            Value::Timestamp(1_700_000_000_000_000),
            Value::Date(19_000),
            Value::Uuid([7u8; 16]),
            Value::Array(vec![Value::Int(1), Value::Null]),
        ];
        for v in &values {
            assert_eq!(&roundtrip(v), v);
        }
    }

    #[test]
    fn nan_roundtrips() {
        match roundtrip(&Value::Float(f64::NAN)) {
            Value::Float(f) => assert!(f.is_nan()),
            other => panic!("expected float, got {other:?}"),
        }
    }

    #[test]
    fn non_finite_floats_are_strings() {
        assert_eq!(
            serde_json::to_string(&Value::Float(f64::NAN)).unwrap(),
            r#"{"t":"float","v":"NaN"}"#
        );
        assert_eq!(
            serde_json::to_string(&Value::Float(f64::NEG_INFINITY)).unwrap(),
            r#"{"t":"float","v":"-Infinity"}"#
        );
    }

    #[test]
    fn bytes_are_base64() {
        let json = serde_json::to_string(&Value::Bytes(Bytes::from_static(b"\x00\xff"))).unwrap();
        assert!(json.contains("\"AP8=\""), "{json}");
    }

    fn parse_uuid(s: &str) -> Result<Value, serde_json::Error> {
        serde_json::from_str(&format!(r#"{{"t":"uuid","v":"{s}"}}"#))
    }

    #[test]
    fn uuid_rejects_non_ascii_without_panicking() {
        assert!(parse_uuid("a\u{e9}00000000000000000000000000000").is_err());
    }

    #[test]
    fn uuid_rejects_sign_characters() {
        assert!(parse_uuid("+f+f+f+f+f+f+f+f+f+f+f+f+f+f+f+f").is_err());
    }

    #[test]
    fn uuid_rejects_misplaced_hyphens() {
        assert!(parse_uuid("0000-00000000-0000-0000-000000000001").is_err());
    }

    #[test]
    fn uuid_accepts_canonical_and_simple_forms() {
        let mut u = [0u8; 16];
        u[15] = 0xab;
        assert_eq!(
            parse_uuid("00000000-0000-0000-0000-0000000000AB").unwrap(),
            Value::Uuid(u)
        );
        assert_eq!(
            parse_uuid("000000000000000000000000000000ab").unwrap(),
            Value::Uuid(u)
        );
    }

    #[test]
    fn uuid_is_hyphenated_string() {
        let mut u = [0u8; 16];
        u[15] = 1;
        let json = serde_json::to_string(&Value::Uuid(u)).unwrap();
        assert_eq!(
            json,
            r#"{"t":"uuid","v":"00000000-0000-0000-0000-000000000001"}"#
        );
    }
}
