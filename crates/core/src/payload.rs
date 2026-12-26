//! Payload v1: the wire form of a change for the webhook and stdout sinks.
//!
//! `op` is `insert`, `update`, `delete`, `truncate`, `message` or `read` (a row read by a
//! backfill).
//!
//! Rows are JSON objects keyed by column name (in column order) whose values keep the tagged
//! `{"t","v"}` form. Names come from the change's resolved [`TableSchema`]; a change without one
//! uses positional names `"1"`, `"2"`, ... (the same names the worker synthesizes for an unknown
//! schema version).

use serde::ser::{Serialize, SerializeMap, Serializer};

use crate::schema::TableSchema;
use crate::{Change, Row};

// Names of the headers walle sets on a message; shared by the Kafka and NATS sinks, which send
// the same names and values.
pub const HEADER_IDEMPOTENCY_KEY: &str = "walle-idempotency-key";
pub const HEADER_SCHEMA_VERSION: &str = "walle-schema-version";
pub const HEADER_OP: &str = "walle-op";
pub const HEADER_ORIGIN: &str = "walle-origin";
pub const HEADER_BACKFILL_ID: &str = "walle-backfill-id";
pub const HEADER_SOURCE: &str = "walle-source";
pub const HEADER_PAYLOAD_VERSION: &str = "walle-payload-version";
/// The id of the pipeline a delivery comes from. Partition leases, and so epochs, are per
/// pipeline: the fencing scope is ([`HEADER_PIPELINE`], [`HEADER_PARTITION`]).
pub const HEADER_PIPELINE: &str = "walle-pipeline";
/// The partition a delivery comes from (fencing token, with [`HEADER_PIPELINE`] and
/// [`HEADER_EPOCH`]).
pub const HEADER_PARTITION: &str = "walle-partition";
/// The delivering owner's lease epoch for the pipeline's partition: a receiver rejects a delivery
/// whose epoch is below the highest it has seen for the same ([`HEADER_PIPELINE`],
/// [`HEADER_PARTITION`]). Epochs of different pipelines, or of different partitions, are not
/// comparable.
pub const HEADER_EPOCH: &str = "walle-epoch";
pub const HEADER_TRACEPARENT: &str = "traceparent";
/// Which output of one input change a message is: set only for a fanned-out change (index above
/// 0). A fenced receiver orders by `(offset, output_index)` lexicographically, an absent header
/// being 0.
pub const HEADER_OUTPUT_INDEX: &str = "walle-output-index";
/// The replay a delivery belongs to (`rp-<seq>-<random>`). Takes the place of [`HEADER_EPOCH`] in a
/// replay delivery's fencing headers: a replay never carries `walle-epoch`.
pub const HEADER_REPLAY_ID: &str = "walle-replay-id";
/// The idempotency key (lowercase hex) the replayed change has in live delivery.
pub const HEADER_REPLAY_OF: &str = "walle-replay-of";
/// The epoch of the lease the replay was running under.
pub const HEADER_REPLAY_EPOCH: &str = "walle-replay-epoch";

/// The replay headers of `change` beyond the fencing headers: [`HEADER_REPLAY_EPOCH`] and
/// [`HEADER_REPLAY_OF`] for a replayed change, none for a live one.
pub fn replay_headers(change: &Change) -> Vec<(&'static str, String)> {
    match &change.replay {
        Some(mark) => vec![
            (HEADER_REPLAY_EPOCH, mark.epoch.to_string()),
            (HEADER_REPLAY_OF, hex(&change.live_idempotency_key())),
        ],
        None => Vec::new(),
    }
}

/// Name of the column at zero-based `index` when no schema names it.
pub fn positional_name(index: usize) -> String {
    (index + 1).to_string()
}

/// Lowercase hex of `bytes`.
pub fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write;
    bytes
        .iter()
        .fold(String::with_capacity(bytes.len() * 2), |mut s, b| {
            let _ = write!(s, "{b:02x}");
            s
        })
}

/// A change as payload v1, with its log `offset` in the partition when the sink has one.
/// `offset` is serialized (after `position`) only when present, so a change without one has the
/// same bytes as before the field existed. Likewise `output_index` (after `offset`, or after
/// `position` without one) only when the change's is above 0. `enriched` (right after `after`)
/// only when the change has an enrichment map. `replay` (after `origin`) only on a replayed
/// change.
#[derive(Debug, Clone, Copy)]
pub struct ChangeV1<'a> {
    pub change: &'a Change,
    pub offset: Option<u64>,
}

impl<'a> ChangeV1<'a> {
    /// `change` without an offset.
    pub fn new(change: &'a Change) -> Self {
        Self {
            change,
            offset: None,
        }
    }

    /// `change` with its log `offset` (`None`: as [`Self::new`]).
    pub fn with_offset(change: &'a Change, offset: Option<u64>) -> Self {
        Self { change, offset }
    }
}

/// A row as an object: `names[i]` (or the positional name) keys `row[i]`.
struct Object<'a> {
    names: &'a [String],
    row: &'a Row,
}

impl Serialize for Object<'_> {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        let mut map = s.serialize_map(Some(self.row.0.len()))?;
        for (i, value) in self.row.0.iter().enumerate() {
            match self.names.get(i) {
                Some(name) => map.serialize_entry(name, value)?,
                None => map.serialize_entry(&positional_name(i), value)?,
            }
        }
        map.end()
    }
}

fn column_names(schema: Option<&TableSchema>) -> Vec<String> {
    schema.map_or_else(Vec::new, |s| {
        s.columns.iter().map(|c| c.name.clone()).collect()
    })
}

/// Names of the key columns in key order.
pub(crate) fn key_names(schema: Option<&TableSchema>) -> Vec<String> {
    let Some(schema) = schema else {
        return Vec::new();
    };
    let mut keyed: Vec<(u16, &str)> = schema
        .columns
        .iter()
        .filter_map(|c| c.key_ordinal.map(|o| (o, c.name.as_str())))
        .collect();
    keyed.sort_by_key(|(ordinal, _)| *ordinal);
    keyed.into_iter().map(|(_, n)| n.to_owned()).collect()
}

#[derive(serde::Serialize)]
struct ReplayField<'a> {
    id: &'a str,
    of: String,
    epoch: u64,
}

impl Serialize for ChangeV1<'_> {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        let c = self.change;
        let schema = c.schema.as_deref();
        let columns = column_names(schema);
        let keys = key_names(schema);
        let changed: Option<Vec<String>> = c.changed_cols.as_ref().map(|indexes| {
            indexes
                .iter()
                .map(|&i| {
                    let i = usize::from(i);
                    columns
                        .get(i)
                        .cloned()
                        .unwrap_or_else(|| positional_name(i))
                })
                .collect()
        });

        let mut map = s.serialize_map(Some(
            14 + usize::from(self.offset.is_some())
                + usize::from(c.output_index > 0)
                + usize::from(c.enriched.is_some())
                + usize::from(c.replay.is_some()),
        ))?;
        map.serialize_entry("idempotency_key", &hex(&c.idempotency_key()))?;
        map.serialize_entry("source_id", &c.source_id)?;
        map.serialize_entry("namespace", &c.namespace)?;
        map.serialize_entry("table", &c.table)?;
        map.serialize_entry("op", &c.op)?;
        map.serialize_entry("schema_version", &c.schema_version)?;
        map.serialize_entry(
            "key",
            &Object {
                names: &keys,
                row: &c.key,
            },
        )?;
        map.serialize_entry(
            "before",
            &c.before.as_ref().map(|row| Object {
                names: &columns,
                row,
            }),
        )?;
        map.serialize_entry(
            "after",
            &c.after.as_ref().map(|row| Object {
                names: &columns,
                row,
            }),
        )?;
        if let Some(enriched) = &c.enriched {
            map.serialize_entry("enriched", &**enriched)?;
        }
        map.serialize_entry("changed", &changed)?;
        map.serialize_entry("position", &c.position)?;
        if let Some(offset) = self.offset {
            map.serialize_entry("offset", &offset)?;
        }
        if c.output_index > 0 {
            map.serialize_entry("output_index", &c.output_index)?;
        }
        map.serialize_entry("txn", &c.txn)?;
        map.serialize_entry("origin", &c.origin)?;
        if let Some(mark) = &c.replay {
            map.serialize_entry(
                "replay",
                &ReplayField {
                    id: &mark.id.0,
                    of: hex(&c.live_idempotency_key()),
                    epoch: mark.epoch,
                },
            )?;
        }
        map.serialize_entry("message", &c.message)?;
        map.end()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::schema::Column;
    use crate::{Op, Origin, Position, SourceId, Txn, Value};

    fn column(name: &str, type_name: &str, key_ordinal: Option<u16>) -> Column {
        Column {
            name: name.into(),
            type_name: type_name.into(),
            nullable: key_ordinal.is_none(),
            key_ordinal,
            source: serde_json::json!({"fallback": true}),
        }
    }

    fn update() -> Change {
        Change {
            replay: None,
            output_index: 0,
            enriched: None,
            source_id: SourceId::from("main"),
            namespace: "public".into(),
            table: "users".into(),
            op: Op::Update,
            key: Row(vec![Value::Int(1)]),
            before: Some(Row(vec![Value::Int(1), Value::Text("old".into())])),
            after: Some(Row(vec![Value::Int(1), Value::Text("new".into())])),
            changed_cols: Some(vec![1]),
            schema_version: 2,
            position: Position::postgres(1, 0),
            txn: Some(Txn {
                id: 9,
                commit_ts: 1_700_000_000_000_000,
                seq: 0,
                last: true,
            }),
            origin: Origin::Stream,
            route: None,
            message: None,
            schema: None,
            trace: Some("00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01".into()),
        }
    }

    fn with_schema(mut c: Change) -> Change {
        c.schema = Some(Arc::new(TableSchema {
            source_id: c.source_id.clone(),
            namespace: c.namespace.clone(),
            table: c.table.clone(),
            version: 2,
            columns: vec![column("id", "int4", Some(1)), column("name", "text", None)],
            first_position: Position::postgres(1, 0),
            last_position: Position::postgres(1, 0),
        }));
        c
    }

    #[test]
    fn payload_v1_golden() {
        let c = with_schema(update());
        let expected = concat!(
            r#"{"idempotency_key":"IDEM","source_id":"main","namespace":"public","table":"users","#,
            r#""op":"update","schema_version":2,"key":{"id":{"t":"int","v":1}},"#,
            r#""before":{"id":{"t":"int","v":1},"name":{"t":"text","v":"old"}},"#,
            r#""after":{"id":{"t":"int","v":1},"name":{"t":"text","v":"new"}},"#,
            r#""changed":["name"],"position":"POS","#,
            r#""txn":{"id":9,"commit_ts":1700000000000000,"seq":0,"last":true},"#,
            r#""origin":{"kind":"stream"},"message":null}"#
        )
        .replace("IDEM", &hex(&c.idempotency_key()))
        .replace(
            "POS",
            serde_json::to_value(&c.position).unwrap().as_str().unwrap(),
        );
        assert_eq!(serde_json::to_string(&ChangeV1::new(&c)).unwrap(), expected);
    }

    fn replayed(id: &str) -> Change {
        let mut c = with_schema(update());
        c.replay = Some(Arc::new(crate::replay::ReplayMark {
            id: crate::replay::ReplayId(id.into()),
            epoch: 3,
        }));
        c
    }

    #[test]
    fn payload_v1_replay_field_after_origin() {
        let c = replayed("rp-7");
        let live = hex(&c.live_idempotency_key());
        let json = serde_json::to_string(&ChangeV1::new(&c)).unwrap();
        let expected_tail = format!(
            r#""origin":{{"kind":"stream"}},"replay":{{"id":"rp-7","of":"{live}","epoch":3}},"message":null}}"#
        );
        assert!(json.ends_with(&expected_tail), "{json}");
        assert!(
            json.starts_with(&format!(
                r#"{{"idempotency_key":"{}""#,
                hex(&c.idempotency_key())
            )),
            "{json}"
        );
        assert_ne!(hex(&c.idempotency_key()), live);
    }

    #[test]
    fn payload_v1_without_replay_is_byte_identical() {
        let live = with_schema(update());
        let json = serde_json::to_string(&ChangeV1::new(&live)).unwrap();
        assert!(!json.contains("\"replay\""), "{json}");
        let mut marked = live.clone();
        marked.replay = replayed("rp-1").replay;
        let with = serde_json::to_string(&ChangeV1::new(&marked)).unwrap();
        // Apart from the key, the replay object and nothing else differs.
        let stripped = with.replace(
            &format!(
                r#""replay":{{"id":"rp-1","of":"{}","epoch":3}},"#,
                hex(&live.idempotency_key())
            ),
            "",
        );
        let strip_key = |s: &str| s.split_once(',').unwrap().1.to_owned();
        assert_eq!(strip_key(&stripped), strip_key(&json));
    }

    #[test]
    fn replay_headers_for_replay_and_live() {
        let c = replayed("rp-7");
        assert_eq!(
            replay_headers(&c),
            vec![
                ("walle-replay-epoch", "3".to_owned()),
                ("walle-replay-of", hex(&c.live_idempotency_key())),
            ]
        );
        assert!(replay_headers(&update()).is_empty());
    }

    #[test]
    fn payload_v1_new_has_no_offset_and_matches_golden_bytes() {
        let c = with_schema(update());
        let v1 = ChangeV1::new(&c);
        assert_eq!(v1.offset, None);
        let without = serde_json::to_string(&v1).unwrap();
        assert!(!without.contains("\"offset\""), "{without}");
        assert_eq!(
            without,
            serde_json::to_string(&ChangeV1::with_offset(&c, None)).unwrap()
        );
    }

    #[test]
    fn payload_v1_golden_with_offset() {
        let c = with_schema(update());
        let expected = concat!(
            r#"{"idempotency_key":"IDEM","source_id":"main","namespace":"public","table":"users","#,
            r#""op":"update","schema_version":2,"key":{"id":{"t":"int","v":1}},"#,
            r#""before":{"id":{"t":"int","v":1},"name":{"t":"text","v":"old"}},"#,
            r#""after":{"id":{"t":"int","v":1},"name":{"t":"text","v":"new"}},"#,
            r#""changed":["name"],"position":"POS","offset":42,"#,
            r#""txn":{"id":9,"commit_ts":1700000000000000,"seq":0,"last":true},"#,
            r#""origin":{"kind":"stream"},"message":null}"#
        )
        .replace("IDEM", &hex(&c.idempotency_key()))
        .replace(
            "POS",
            serde_json::to_value(&c.position).unwrap().as_str().unwrap(),
        );
        assert_eq!(
            serde_json::to_string(&ChangeV1::with_offset(&c, Some(42))).unwrap(),
            expected
        );
    }

    #[test]
    fn payload_v1_output_index_only_when_fanned() {
        let mut c = with_schema(update());
        let plain = serde_json::to_string(&ChangeV1::new(&c)).unwrap();
        assert!(!plain.contains("output_index"), "{plain}");
        c.output_index = 0;
        assert_eq!(serde_json::to_string(&ChangeV1::new(&c)).unwrap(), plain);

        c.output_index = 2;
        let idem = hex(&c.idempotency_key());
        let pos = serde_json::to_value(&c.position).unwrap();
        let pos = pos.as_str().unwrap();
        // Without an offset: right after `position`.
        let fanned = serde_json::to_string(&ChangeV1::new(&c)).unwrap();
        assert!(
            fanned.contains(&format!(r#""position":"{pos}","output_index":2,"txn""#)),
            "{fanned}"
        );
        // With an offset: right after `offset`.
        let fanned = serde_json::to_string(&ChangeV1::with_offset(&c, Some(42))).unwrap();
        assert!(
            fanned.contains(&format!(
                r#""position":"{pos}","offset":42,"output_index":2,"txn""#
            )),
            "{fanned}"
        );
        assert!(fanned.starts_with(&format!(r#"{{"idempotency_key":"{idem}""#)));
    }

    #[test]
    fn payload_v1_enriched_only_when_present() {
        let mut c = with_schema(update());
        let plain = serde_json::to_string(&ChangeV1::new(&c)).unwrap();
        assert!(!plain.contains("enriched"), "{plain}");
        // Without an `enriched` map, the exact golden bytes of plan 16a.
        let golden = concat!(
            r#"{"idempotency_key":"IDEM","source_id":"main","namespace":"public","table":"users","#,
            r#""op":"update","schema_version":2,"key":{"id":{"t":"int","v":1}},"#,
            r#""before":{"id":{"t":"int","v":1},"name":{"t":"text","v":"old"}},"#,
            r#""after":{"id":{"t":"int","v":1},"name":{"t":"text","v":"new"}},"#,
            r#""changed":["name"],"position":"POS","#,
            r#""txn":{"id":9,"commit_ts":1700000000000000,"seq":0,"last":true},"#,
            r#""origin":{"kind":"stream"},"message":null}"#
        )
        .replace("IDEM", &hex(&c.idempotency_key()))
        .replace(
            "POS",
            serde_json::to_value(&c.position).unwrap().as_str().unwrap(),
        );
        assert_eq!(plain, golden);

        c.enriched = Some(Arc::new(
            [
                (
                    "customer".to_owned(),
                    Some(serde_json::json!({"name": "Acme"})),
                ),
                ("plan".to_owned(), None),
            ]
            .into(),
        ));
        let with = serde_json::to_string(&ChangeV1::new(&c)).unwrap();
        let after = r#""after":{"id":{"t":"int","v":1},"name":{"t":"text","v":"new"}},"#;
        let field = r#""enriched":{"customer":{"name":"Acme"},"plan":null},"#;
        assert_eq!(with, plain.replacen(after, &format!("{after}{field}"), 1));
    }

    #[test]
    fn fencing_header_names() {
        assert_eq!(HEADER_PIPELINE, "walle-pipeline");
        assert_eq!(HEADER_PARTITION, "walle-partition");
        assert_eq!(HEADER_EPOCH, "walle-epoch");
    }

    #[test]
    fn payload_v1_backfill_read_origin() {
        let mut c = update();
        c.op = Op::Read;
        c.before = None;
        c.txn = None;
        c.position = Position::backfill(3, 4);
        c.origin = Origin::Backfill {
            backfill_id: "bf-1".into(),
            pipelines: Some(vec!["a".into()]),
        };
        let v = serde_json::to_value(ChangeV1::new(&c)).unwrap();
        assert_eq!(v["op"], "read");
        assert_eq!(
            v["origin"],
            serde_json::json!({"kind": "backfill", "backfill_id": "bf-1", "pipelines": ["a"]})
        );
        c.origin = Origin::Backfill {
            backfill_id: "bf-1".into(),
            pipelines: None,
        };
        let v = serde_json::to_value(ChangeV1::new(&c)).unwrap();
        assert_eq!(
            v["origin"],
            serde_json::json!({"kind": "backfill", "backfill_id": "bf-1"})
        );
    }

    #[test]
    fn payload_v1_positional_fallback() {
        let c = update();
        let v = serde_json::to_value(ChangeV1::new(&c)).unwrap();
        assert_eq!(v["key"], serde_json::json!({"1": {"t": "int", "v": 1}}));
        assert_eq!(
            v["after"],
            serde_json::json!({"1": {"t": "int", "v": 1}, "2": {"t": "text", "v": "new"}})
        );
        assert_eq!(v["changed"], serde_json::json!(["2"]));
        assert!(v.get("trace").is_none() && v.get("schema").is_none());
    }

    #[test]
    fn payload_v1_unknown_changed_is_null_and_composite_key_follows_ordinals() {
        let mut c = with_schema(update());
        c.changed_cols = None;
        c.before = None;
        let schema = Arc::get_mut(c.schema.as_mut().unwrap()).unwrap();
        schema.columns = vec![
            column("b", "int4", Some(2)),
            column("a", "int4", Some(1)),
            column("v", "text", None),
        ];
        c.key = Row(vec![Value::Int(10), Value::Int(20)]);
        c.after = Some(Row(vec![Value::Int(20), Value::Int(10), Value::Null]));
        let v = serde_json::to_value(ChangeV1::new(&c)).unwrap();
        assert_eq!(v["changed"], serde_json::Value::Null);
        assert_eq!(v["before"], serde_json::Value::Null);
        let key = serde_json::to_string(&v["key"]).unwrap();
        assert!(key.starts_with(r#"{"a":"#), "{key}");
    }
}
