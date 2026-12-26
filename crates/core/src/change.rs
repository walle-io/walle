//! The canonical change envelope.

use std::fmt;
use std::sync::Arc;

use bytes::Bytes;
use serde::{Deserialize, Serialize};

use crate::schema::TableSchema;
use crate::{Position, Value};

/// Stable identifier of a configured source.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct SourceId(pub String);

impl fmt::Display for SourceId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl From<&str> for SourceId {
    fn from(s: &str) -> Self {
        Self(s.to_owned())
    }
}

/// Column values in schema column order.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Row(pub Vec<Value>);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum Op {
    Insert,
    Update,
    Delete,
    Truncate,
    Message,
    /// A row read by a backfill or an initial snapshot: its current state, not a change.
    Read,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Txn {
    pub id: u64,
    /// Commit time, microseconds since the Unix epoch.
    pub commit_ts: i64,
    /// Ordinal of this change within the transaction.
    pub seq: u32,
    /// True for the last change of the transaction.
    pub last: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "kind")]
pub enum Origin {
    Stream,
    /// A row emitted by a backfill. `pipelines` limits delivery to the named pipelines; `None`
    /// delivers to every pipeline.
    Backfill {
        backfill_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pipelines: Option<Vec<String>>,
    },
}

impl Origin {
    /// Whether a change with this origin is meant for `pipeline`.
    pub fn targets(&self, pipeline: &str) -> bool {
        match self {
            Self::Stream
            | Self::Backfill {
                pipelines: None, ..
            } => true,
            Self::Backfill {
                pipelines: Some(names),
                ..
            } => names.iter().any(|n| n == pipeline),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LogicalMessage {
    pub prefix: String,
    #[serde(with = "crate::b64")]
    pub content: Bytes,
}

/// One change from any source.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Change {
    pub source_id: SourceId,
    pub namespace: String,
    pub table: String,
    pub op: Op,
    pub key: Row,
    pub before: Option<Row>,
    pub after: Option<Row>,
    /// Indexes of changed columns, when the source knows them.
    pub changed_cols: Option<Vec<u16>>,
    pub schema_version: u32,
    pub position: Position,
    pub txn: Option<Txn>,
    pub origin: Origin,
    pub message: Option<LogicalMessage>,
    /// The table schema at `schema_version`, resolved by the worker. Never stored in the log or
    /// in parked rows.
    #[serde(skip)]
    pub schema: Option<Arc<TableSchema>>,
    /// W3C `traceparent`, set only on sampled changes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trace: Option<String>,
    /// What the pipeline's `route` expressions chose for this change, set by the worker's
    /// transform. Never stored in the log or in parked rows.
    #[serde(skip)]
    pub route: Option<Arc<crate::Route>>,
    /// Which output of its input change this is, set by the worker's transform: 0 for an
    /// unfanned change and for the first output of a fanned one. Never stored in the log or in
    /// parked rows. Part of the idempotency key, the payload and the headers only above 0.
    #[serde(skip)]
    pub output_index: u32,
    /// What the pipeline's enrichments attached to this change, set by the worker before the
    /// transform. Never stored in the log or in parked rows.
    #[serde(skip)]
    pub enriched: Option<Arc<crate::Enriched>>,
    /// Set by a replay's worker on the changes it re-delivers; `None` for live delivery. Never
    /// stored in the log or in parked rows. It makes the idempotency key a per-replay key and
    /// adds the `replay` field to the payload.
    #[serde(skip)]
    pub replay: Option<Arc<crate::replay::ReplayMark>>,
}

impl Change {
    /// blake3 over the length-prefixed (`u32` LE) source id, namespace, table and position, first
    /// 16 bytes: identical for redeliveries of one change, distinct for the per-table changes of
    /// one position (multi-table truncate), and unambiguous for any field contents. A change with
    /// `output_index` above 0 also hashes it (as a 4-byte LE length-prefixed field after the
    /// position), so the outputs of one input change get distinct keys.
    ///
    /// A replayed change (`replay` set) hashes one more such field, the replay id's bytes, after
    /// the position and the output index: a per-replay key, distinct from the live key.
    pub fn idempotency_key(&self) -> [u8; 16] {
        self.key_with(self.replay.as_deref())
    }

    /// The key this change has in live delivery: [`Self::idempotency_key`] without the replay
    /// field. Equal to it for a change that is not a replay.
    pub fn live_idempotency_key(&self) -> [u8; 16] {
        self.key_with(None)
    }

    fn key_with(&self, replay: Option<&crate::replay::ReplayMark>) -> [u8; 16] {
        let mut hasher = blake3::Hasher::new();
        for field in [
            self.source_id.0.as_bytes(),
            self.namespace.as_bytes(),
            self.table.as_bytes(),
            self.position.as_bytes(),
        ] {
            let len = u32::try_from(field.len()).expect("field longer than u32::MAX bytes");
            hasher.update(&len.to_le_bytes());
            hasher.update(field);
        }
        // A fanned-out output (index above 0) hashes its index too, as a fifth field; index 0 is
        // the unfanned key, byte for byte.
        if self.output_index > 0 {
            let index = self.output_index.to_le_bytes();
            hasher.update(&4u32.to_le_bytes());
            hasher.update(&index);
        }
        if let Some(mark) = replay {
            let id = mark.id.0.as_bytes();
            let len = u32::try_from(id.len()).expect("field longer than u32::MAX bytes");
            hasher.update(&len.to_le_bytes());
            hasher.update(id);
        }
        let mut out = [0u8; 16];
        out.copy_from_slice(&hasher.finalize().as_bytes()[..16]);
        out
    }

    /// Ordering/partitioning key: source, namespace, table and primary key in a canonical,
    /// versioned binary encoding (see `group_key` module). Changes with equal group keys are
    /// delivered in order.
    pub fn group_key(&self) -> Bytes {
        crate::group_key::encode(self)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Position, Value};
    use bytes::Bytes;

    fn change(source: &str, position: Position) -> Change {
        Change {
            replay: None,
            output_index: 0,
            enriched: None,
            source_id: SourceId::from(source),
            namespace: "public".into(),
            table: "users".into(),
            op: Op::Update,
            key: Row(vec![Value::Int(1)]),
            before: Some(Row(vec![Value::Int(1), Value::Text("old".into())])),
            after: Some(Row(vec![Value::Int(1), Value::Text("new".into())])),
            changed_cols: Some(vec![1]),
            schema_version: 3,
            position,
            txn: Some(Txn {
                id: 99,
                commit_ts: 1_700_000_000_000_000,
                seq: 0,
                last: true,
            }),
            origin: Origin::Backfill {
                backfill_id: "bf-1".into(),
                pipelines: None,
            },
            message: Some(LogicalMessage {
                prefix: "p".into(),
                content: Bytes::from_static(b"\x01"),
            }),
            schema: None,
            trace: None,
            route: None,
        }
    }

    #[test]
    fn route_is_not_serialized() {
        let plain = change("pg", Position::from_bytes(Bytes::from_static(b"\x01")));
        let mut routed = plain.clone();
        routed.route = Some(Arc::new(crate::Route(
            [("topic".to_owned(), crate::RouteValue::Text("t".into()))].into(),
        )));
        let json = serde_json::to_string(&routed).unwrap();
        assert_eq!(json, serde_json::to_string(&plain).unwrap());
        let back: Change = serde_json::from_str(&json).unwrap();
        assert!(back.route.is_none());
    }

    #[test]
    fn enriched_is_not_serialized() {
        let plain = change("pg", Position::from_bytes(Bytes::from_static(b"\x01")));
        let mut enriched = plain.clone();
        enriched.enriched = Some(Arc::new(
            [(
                "customer".to_owned(),
                Some(serde_json::json!({"name": "Acme"})),
            )]
            .into(),
        ));
        let json = serde_json::to_string(&enriched).unwrap();
        assert_eq!(json, serde_json::to_string(&plain).unwrap());
        let back: Change = serde_json::from_str(&json).unwrap();
        assert!(back.enriched.is_none());
    }

    #[test]
    fn read_op_and_backfill_origin_roundtrip() {
        assert_eq!(serde_json::to_string(&Op::Read).unwrap(), "\"read\"");
        assert_eq!(serde_json::from_str::<Op>("\"read\"").unwrap(), Op::Read);

        let plain = Origin::Backfill {
            backfill_id: "bf-1".into(),
            pipelines: None,
        };
        let json = serde_json::to_value(&plain).unwrap();
        assert_eq!(
            json,
            serde_json::json!({"kind": "backfill", "backfill_id": "bf-1"})
        );
        assert_eq!(serde_json::from_value::<Origin>(json).unwrap(), plain);

        let scoped = Origin::Backfill {
            backfill_id: "bf-2".into(),
            pipelines: Some(vec!["a".into()]),
        };
        let json = serde_json::to_value(&scoped).unwrap();
        assert_eq!(json["pipelines"], serde_json::json!(["a"]));
        assert_eq!(serde_json::from_value::<Origin>(json).unwrap(), scoped);

        assert!(Origin::Stream.targets("p"));
        assert!(plain.targets("anything"));
        assert!(scoped.targets("a"));
        assert!(!scoped.targets("b"));
    }

    #[test]
    fn idempotency_key_golden() {
        // blake3 over u32-LE-length-prefixed "src1", "public", "users" and the 16-byte position
        // (be(1) ++ be(0)), first 16 bytes; computed independently with Python's `blake3`.
        let key = change("src1", Position::postgres(1, 0)).idempotency_key();
        let hex: String = key.iter().map(|b| format!("{b:02x}")).collect();
        assert_eq!(hex, "3be738d67db0037a66d822c3ef322f4e");
    }

    #[test]
    fn idempotency_key_ignores_output_index_zero() {
        let mut c = change("src1", Position::postgres(1, 0));
        c.output_index = 0;
        let hex: String = c
            .idempotency_key()
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect();
        assert_eq!(hex, "3be738d67db0037a66d822c3ef322f4e");
    }

    #[test]
    fn idempotency_key_differs_by_output_index() {
        let p = Position::postgres(5, 5);
        let zero = change("s", p.clone());
        let mut one = change("s", p.clone());
        one.output_index = 1;
        let mut two = change("s", p);
        two.output_index = 2;
        let keys = [
            zero.idempotency_key(),
            one.idempotency_key(),
            two.idempotency_key(),
        ];
        assert_ne!(keys[0], keys[1]);
        assert_ne!(keys[0], keys[2]);
        assert_ne!(keys[1], keys[2]);
    }

    fn hex16(key: [u8; 16]) -> String {
        key.iter().map(|b| format!("{b:02x}")).collect()
    }

    fn mark(id: &str) -> Option<Arc<crate::replay::ReplayMark>> {
        Some(Arc::new(crate::replay::ReplayMark {
            id: crate::replay::ReplayId(id.into()),
            epoch: 3,
        }))
    }

    #[test]
    fn replay_key_differs_from_live_and_is_stable() {
        let live = change("src1", Position::postgres(1, 0));
        let mut a = live.clone();
        a.replay = mark("rp-1");
        assert_eq!(a.idempotency_key(), a.idempotency_key());
        assert_ne!(a.idempotency_key(), live.idempotency_key());
        assert_eq!(a.live_idempotency_key(), live.idempotency_key());
        let mut b = live.clone();
        b.replay = mark("rp-2");
        assert_ne!(a.idempotency_key(), b.idempotency_key());
        // A fanned output stays distinct from the first output within one replay.
        let mut fanned = a.clone();
        fanned.output_index = 1;
        assert_ne!(fanned.idempotency_key(), a.idempotency_key());
        assert_ne!(fanned.live_idempotency_key(), a.live_idempotency_key());
    }

    /// The id is one more length-prefixed field, after the output index of a fanned output. Computed
    /// independently, as [`idempotency_key_golden`]'s is. A consumer may keep these keys, so they
    /// must not change between versions.
    #[test]
    fn replay_key_golden() {
        let mut c = change("src1", Position::postgres(1, 0));
        c.replay = mark("rp-7-4f2a9c1e");
        assert_eq!(
            hex16(c.idempotency_key()),
            "b4e6fcff7d0c16f4885a6392fc754a0f"
        );
        c.output_index = 1;
        assert_eq!(
            hex16(c.idempotency_key()),
            "2d0eac3200a500edf7576056e899da4c"
        );
    }

    #[test]
    fn live_key_unchanged_by_replay_field() {
        let mut c = change("src1", Position::postgres(1, 0));
        assert_eq!(
            hex16(c.idempotency_key()),
            "3be738d67db0037a66d822c3ef322f4e"
        );
        c.replay = mark("rp-9");
        assert_eq!(
            hex16(c.live_idempotency_key()),
            "3be738d67db0037a66d822c3ef322f4e"
        );
    }

    #[test]
    fn replay_is_not_serialized() {
        let plain = change("src1", Position::postgres(10, 2));
        let mut replayed = plain.clone();
        replayed.replay = mark("rp-1");
        let json = serde_json::to_string(&replayed).unwrap();
        assert_eq!(json, serde_json::to_string(&plain).unwrap());
        let back: Change = serde_json::from_str(&json).unwrap();
        assert!(back.replay.is_none());
    }

    #[test]
    fn output_index_is_not_serialized() {
        let mut c = change("src1", Position::postgres(10, 2));
        c.output_index = 5;
        let json = serde_json::to_string(&c).unwrap();
        assert!(!json.contains("output_index"), "{json}");
        let back: Change = serde_json::from_str(&json).unwrap();
        assert_eq!(back.output_index, 0);
    }

    #[test]
    fn idempotency_key_differs_by_table() {
        let p = Position::postgres(5, 5);
        let mut a = change("s", p.clone());
        let mut b = change("s", p);
        a.table = "a".into();
        b.table = "b".into();
        assert_ne!(a.idempotency_key(), b.idempotency_key());
    }

    #[test]
    fn idempotency_key_unambiguous_with_nul() {
        let p = Position::postgres(5, 5);
        let mut a = change("a\0", p.clone());
        a.namespace = "x".into();
        let mut b = change("a", p);
        b.namespace = "\0x".into();
        assert_ne!(a.idempotency_key(), b.idempotency_key());
    }

    #[test]
    fn idempotency_key_differs_by_source() {
        let p = Position::postgres(5, 5);
        assert_ne!(
            change("a", p.clone()).idempotency_key(),
            change("b", p).idempotency_key()
        );
    }

    #[test]
    fn change_json_roundtrip() {
        let c = change("src1", Position::postgres(10, 2));
        let json = serde_json::to_string(&c).unwrap();
        let back: Change = serde_json::from_str(&json).unwrap();
        assert_eq!(back, c);
    }

    fn keyed(source: &str, table: &str, key: Vec<Value>) -> Change {
        let mut c = change(source, Position::postgres(1, 1));
        c.table = table.into();
        c.key = Row(key);
        c
    }

    #[test]
    fn group_key_golden_bytes() {
        // v1 encoding computed independently: 0x01, len-prefixed source/namespace/table,
        // u32 key count, then tagged values (Int = 0x02 + i64 BE, Text = 0x05 + len + utf8).
        let c = keyed(
            "src1",
            "users",
            vec![Value::Int(1), Value::Text("a".into())],
        );
        let hex: String = c.group_key().iter().map(|b| format!("{b:02x}")).collect();
        assert_eq!(
            hex,
            "010400000073726331060000007075626c696305000000757365727302000000020000000000000001050100000061"
        );
        assert_eq!(crate::partition_for(&c.group_key(), 16), 14);
    }

    #[test]
    fn group_key_new_tags() {
        let hex = |v: Value| -> String {
            keyed("s", "t", vec![v])
                .group_key()
                .iter()
                .map(|b| format!("{b:02x}"))
                .collect()
        };
        assert!(hex(Value::TimestampTz(1)).ends_with("0c0000000000000001"));
        assert!(hex(Value::Time(1)).ends_with("0d0000000000000001"));
        assert!(
            hex(Value::TimeTz {
                micros: 1,
                offset_secs: -1
            })
            .ends_with("0e0000000000000001ffffffff")
        );
    }

    #[test]
    fn group_key_distinguishes_tables() {
        assert_ne!(
            keyed("s", "users", vec![Value::Int(1)]).group_key(),
            keyed("s", "orders", vec![Value::Int(1)]).group_key()
        );
    }

    #[test]
    fn group_key_distinguishes_sources() {
        assert_ne!(
            keyed("a", "t", vec![Value::Int(1)]).group_key(),
            keyed("b", "t", vec![Value::Int(1)]).group_key()
        );
    }

    #[test]
    fn group_key_is_unambiguous_across_field_boundaries() {
        // "ab" + "c" must not collide with "a" + "bc".
        let mut x = keyed("ab", "c", vec![]);
        let mut y = keyed("a", "bc", vec![]);
        x.namespace = String::new();
        y.namespace = String::new();
        assert_ne!(x.group_key(), y.group_key());
    }

    #[test]
    fn group_key_distinguishes_value_types() {
        assert_ne!(
            keyed("s", "t", vec![Value::Int(1)]).group_key(),
            keyed("s", "t", vec![Value::Text("1".into())]).group_key()
        );
    }

    #[test]
    fn group_key_canonicalizes_nan_and_negative_zero() {
        let nan_a = f64::from_bits(0x7ff8_0000_0000_0001);
        assert_eq!(
            keyed("s", "t", vec![Value::Float(nan_a)]).group_key(),
            keyed("s", "t", vec![Value::Float(f64::NAN)]).group_key()
        );
        assert_eq!(
            keyed("s", "t", vec![Value::Float(-0.0)]).group_key(),
            keyed("s", "t", vec![Value::Float(0.0)]).group_key()
        );
    }

    #[test]
    fn change_json_omits_schema_and_absent_trace() {
        let mut c = change("src1", Position::postgres(10, 2));
        c.schema = Some(Arc::new(TableSchema {
            source_id: SourceId::from("src1"),
            namespace: "public".into(),
            table: "users".into(),
            version: 3,
            columns: vec![],
            first_position: Position::postgres(1, 0),
            last_position: Position::postgres(1, 0),
        }));
        let value = serde_json::to_value(&c).unwrap();
        let obj = value.as_object().unwrap();
        assert!(!obj.contains_key("schema"));
        assert!(!obj.contains_key("trace"));
        let back: Change = serde_json::from_value(value).unwrap();
        assert_eq!(back.schema, None);
    }

    #[test]
    fn trace_roundtrips_when_set() {
        let mut c = change("src1", Position::postgres(10, 2));
        c.trace = Some("00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01".into());
        let json = serde_json::to_string(&c).unwrap();
        assert!(json.contains("\"trace\""));
        let back: Change = serde_json::from_str(&json).unwrap();
        assert_eq!(back, c);
    }

    #[test]
    fn idempotency_key_ignores_trace() {
        let a = change("src1", Position::postgres(10, 2));
        let mut b = a.clone();
        b.trace = Some("00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01".into());
        assert_eq!(a.idempotency_key(), b.idempotency_key());
        assert_eq!(a.group_key(), b.group_key());
    }

    #[test]
    fn source_id_display() {
        assert_eq!(SourceId::from("pg-main").to_string(), "pg-main");
    }
}
