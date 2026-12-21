//! Canonical, versioned binary encoding of a change's ordering group.
//!
//! Stable on purpose: `partition_for(group_key)` decides where every change lives, so any change
//! here reshuffles all keys. Bump `VERSION` and migrate instead of editing an encoding.
//!
//! v1 layout: `0x01`, then `source_id`, `namespace`, `table` (each u32 LE length + UTF-8), then a
//! u32 LE key-value count and each value as a tag byte plus payload (integers big-endian,
//! strings/bytes length-prefixed, floats as canonical bits: one NaN, `-0.0 == 0.0`).

use bytes::{BufMut, Bytes, BytesMut};
use data_encoding::BASE32_NOPAD;

use crate::{Change, Value};

const VERSION: u8 = 0x01;

pub(crate) fn encode(change: &Change) -> Bytes {
    let mut buf = BytesMut::with_capacity(64);
    buf.put_u8(VERSION);
    put_str(&mut buf, &change.source_id.0);
    put_str(&mut buf, &change.namespace);
    put_str(&mut buf, &change.table);
    put_len(&mut buf, change.key.0.len());
    for value in &change.key.0 {
        put_value(&mut buf, value);
    }
    buf.freeze()
}

/// The `{key}` token of `c`: the first 16 bytes of `blake3(group_key)` as 26 lowercase base32
/// characters (RFC 4648 alphabet, no padding). Fixed length and safe in a NATS subject, a stream
/// key or a topic name; equal group keys give equal tokens.
pub fn key_token(c: &Change) -> String {
    let digest = blake3::hash(&c.group_key());
    let mut token = BASE32_NOPAD.encode(&digest.as_bytes()[..16]);
    token.make_ascii_lowercase();
    token
}

fn put_len(buf: &mut BytesMut, len: usize) {
    buf.put_u32_le(u32::try_from(len).expect("group key component longer than u32::MAX"));
}

fn put_str(buf: &mut BytesMut, s: &str) {
    put_bytes(buf, s.as_bytes());
}

fn put_bytes(buf: &mut BytesMut, b: &[u8]) {
    put_len(buf, b.len());
    buf.put_slice(b);
}

fn put_value(buf: &mut BytesMut, value: &Value) {
    match value {
        Value::Null => buf.put_u8(0x00),
        Value::Bool(b) => {
            buf.put_u8(0x01);
            buf.put_u8(u8::from(*b));
        }
        Value::Int(i) => {
            buf.put_u8(0x02);
            buf.put_i64(*i);
        }
        Value::Float(f) => {
            buf.put_u8(0x03);
            let canonical = if f.is_nan() {
                f64::NAN
            } else if *f == 0.0 {
                0.0
            } else {
                *f
            };
            buf.put_u64(canonical.to_bits());
        }
        Value::Decimal(d) => {
            buf.put_u8(0x04);
            put_str(buf, d);
        }
        Value::Text(t) => {
            buf.put_u8(0x05);
            put_str(buf, t);
        }
        Value::Bytes(b) => {
            buf.put_u8(0x06);
            put_bytes(buf, b);
        }
        Value::Json(j) => {
            buf.put_u8(0x07);
            put_str(buf, &j.to_string());
        }
        Value::Timestamp(t) => {
            buf.put_u8(0x08);
            buf.put_i64(*t);
        }
        Value::Date(d) => {
            buf.put_u8(0x09);
            buf.put_i32(*d);
        }
        Value::TimestampTz(t) => {
            buf.put_u8(0x0C);
            buf.put_i64(*t);
        }
        Value::Time(t) => {
            buf.put_u8(0x0D);
            buf.put_i64(*t);
        }
        Value::TimeTz {
            micros,
            offset_secs,
        } => {
            buf.put_u8(0x0E);
            buf.put_i64(*micros);
            buf.put_i32(*offset_secs);
        }
        Value::Uuid(u) => {
            buf.put_u8(0x0A);
            buf.put_slice(u);
        }
        Value::Array(items) => {
            buf.put_u8(0x0B);
            put_len(buf, items.len());
            for item in items {
                put_value(buf, item);
            }
        }
    }
}

/// A change like `walle_testkit::change` builds (core cannot depend on the testkit, which depends
/// on core): an insert of key `key` into `public.t` of `source` at `lsn`.
#[cfg(test)]
pub(crate) fn test_change(source: &str, lsn: u64, key: i64) -> Change {
    use crate::{Op, Origin, Position, Row, SourceId};
    Change {
        replay: None,
        output_index: 0,
        enriched: None,
        source_id: SourceId::from(source),
        namespace: "public".into(),
        table: "t".into(),
        op: Op::Insert,
        key: Row(vec![Value::Int(key)]),
        before: None,
        after: Some(Row(vec![Value::Int(key)])),
        changed_cols: None,
        schema_version: 1,
        position: Position::postgres(lsn, 0),
        txn: None,
        origin: Origin::Stream,
        message: None,
        schema: None,
        trace: None,
        route: None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The same token as `key_token_golden` in walle-sink-nats, where the function lived before:
    /// the move changed no byte.
    #[test]
    fn key_token_moved_unchanged() {
        let token = key_token(&test_change("main", 1, 7));
        assert_eq!(token, "7yagnwrz22leygm6wpnd23rmiq"); // gitleaks:allow
    }

    /// A JSON key value is encoded as its compact text with keys sorted at every level. That text
    /// comes from serde_json, so this pins it: serde_json's `preserve_order` feature (insertion
    /// order) would change these bytes and so reshuffle partitions.
    #[test]
    fn json_value_golden_bytes() {
        let mut buf = BytesMut::new();
        put_value(
            &mut buf,
            &Value::Json(serde_json::json!({ "b": 1, "aa": { "d": 1, "c": 2 } })),
        );
        let text = br#"{"aa":{"c":2,"d":1},"b":1}"#;
        let mut expected = vec![0x07];
        expected.extend_from_slice(&u32::try_from(text.len()).unwrap().to_le_bytes());
        expected.extend_from_slice(text);
        assert_eq!(buf.as_ref(), expected.as_slice());
        let hex: String = buf.iter().map(|b| format!("{b:02x}")).collect();
        assert_eq!(
            hex,
            "071a0000007b226161223a7b2263223a322c2264223a317d2c2262223a317d"
        );
    }
}
