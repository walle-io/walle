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
pub const HEADER_TRACEPARENT: &str = "traceparent";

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

/// A change as payload v1.
pub struct ChangeV1<'a>(pub &'a Change);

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
fn key_names(schema: Option<&TableSchema>) -> Vec<String> {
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

impl Serialize for ChangeV1<'_> {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        let c = self.0;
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

        let mut map = s.serialize_map(Some(14))?;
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
        map.serialize_entry("changed", &changed)?;
        map.serialize_entry("position", &c.position)?;
        map.serialize_entry("txn", &c.txn)?;
        map.serialize_entry("origin", &c.origin)?;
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
        assert_eq!(serde_json::to_string(&ChangeV1(&c)).unwrap(), expected);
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
        let v = serde_json::to_value(ChangeV1(&c)).unwrap();
        assert_eq!(v["op"], "read");
        assert_eq!(
            v["origin"],
            serde_json::json!({"kind": "backfill", "backfill_id": "bf-1", "pipelines": ["a"]})
        );
        c.origin = Origin::Backfill {
            backfill_id: "bf-1".into(),
            pipelines: None,
        };
        let v = serde_json::to_value(ChangeV1(&c)).unwrap();
        assert_eq!(
            v["origin"],
            serde_json::json!({"kind": "backfill", "backfill_id": "bf-1"})
        );
    }

    #[test]
    fn payload_v1_positional_fallback() {
        let c = update();
        let v = serde_json::to_value(ChangeV1(&c)).unwrap();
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
        let v = serde_json::to_value(ChangeV1(&c)).unwrap();
        assert_eq!(v["changed"], serde_json::Value::Null);
        assert_eq!(v["before"], serde_json::Value::Null);
        let key = serde_json::to_string(&v["key"]).unwrap();
        assert!(key.starts_with(r#"{"a":"#), "{key}");
    }
}
