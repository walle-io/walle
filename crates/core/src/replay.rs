//! Change replay: re-delivering a stored range of the log to a pipeline's sink under its own
//! consumer group, without touching live delivery.
//!
//! This module holds the types every layer shares: the id and group names, the stored spec and
//! state, the mark a replayed [`Change`] carries, the failures and errors, and the [`KeyMatcher`]
//! that applies a replay's `tables`/`keys` selection.

use std::collections::BTreeSet;
use std::fmt;

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value as Json};

use crate::Change;
use crate::log::{ConsumerGroup, LogError, Offset};
use crate::retention::LimitKind;
use crate::schema::TableSchema;

/// Identifier of one replay, `rp-<seq>`.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ReplayId(pub String);

impl fmt::Display for ReplayId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// The consumer group a replay of `pipeline` reads the log under: `"{pipeline}~{id}"`. Distinct
/// from the pipeline's live group, so a replay never moves or fences it.
pub fn replay_group(pipeline: &str, id: &ReplayId) -> ConsumerGroup {
    ConsumerGroup(replay_scope(pipeline, id))
}

/// The sink-position scope of a replay (an `exactly_once` sink's own positions): the same string
/// as [`replay_group`].
pub fn replay_scope(pipeline: &str, id: &ReplayId) -> String {
    format!("{pipeline}~{id}")
}

/// One partition's range of a replay: `[from, to)`, with `cursor` the next offset to deliver once
/// the replay has started.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReplayRange {
    pub partition: u32,
    pub from: Offset,
    pub to: Offset,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<Offset>,
}

/// How a replay's ranges were chosen. Times are microseconds since the Unix epoch.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Selection {
    Time { since: i64, until: i64 },
    Offsets,
}

/// What a replay was asked to do, with its ranges resolved.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ReplaySpec {
    pub pipeline: String,
    /// The target (sink) within the pipeline; `None` is the pipeline's only or default target.
    pub target: Option<String>,
    pub selection: Selection,
    pub ranges: Vec<ReplayRange>,
    /// `schema.table` names; empty selects every table.
    pub tables: Vec<String>,
    /// Key objects (every key column of one table), compared on the payload v1 value.
    pub keys: Vec<Map<String, Json>>,
    /// Changes per second, `None` unlimited.
    pub rate: Option<u32>,
    /// Clamp a trimmed `from` to the log start instead of failing.
    pub from_log_start: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReplayState {
    Pending,
    Running,
    Completed,
    Cancelled,
    Failed,
}

impl ReplayState {
    /// Completed, cancelled and failed replays no longer run and hold nothing.
    pub fn is_terminal(self) -> bool {
        matches!(self, Self::Completed | Self::Cancelled | Self::Failed)
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Running => "running",
            Self::Completed => "completed",
            Self::Cancelled => "cancelled",
            Self::Failed => "failed",
        }
    }
}

impl fmt::Display for ReplayState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// What a replay did with the changes it read.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReplayCounters {
    pub delivered: u64,
    /// Dropped by the selection or by the pipeline's current config.
    pub filtered: u64,
    /// Dropped by a transform failure under `on_transform_error: skip`.
    pub skipped: u64,
}

/// On a replayed [`Change`]: which replay re-delivers it and under which lease epoch.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReplayMark {
    pub id: ReplayId,
    pub epoch: u64,
}

/// Why a replay failed (stored as `error`, `error_partition`, `error_offset`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReplayFailure {
    /// The sink rejected the change at this offset (too large, invalid topic) or its transform
    /// failed under `on_transform_error: dead`.
    Rejected {
        partition: u32,
        offset: Offset,
        reason: String,
    },
    /// The held backlog passed `log.replay.max_backlog` limit.
    HoldExceeded {
        limit: LimitKind,
    },
    Fatal(String),
}

#[derive(Debug, thiserror::Error)]
pub enum ReplayError {
    /// A selected `from` is below the partition's log start: `(partition, from, log start)`.
    #[error("replay range trimmed: {partitions:?} (partition, from, log start)")]
    RangeTrimmed {
        partitions: Vec<(u32, Offset, Offset)>,
    },
    /// Nothing to replay; for a time selection, the append time of the oldest retained batch.
    #[error("replay selects no entries")]
    Empty { oldest_append_us: Option<i64> },
    #[error("partition {0} out of range")]
    NoSuchPartition(u32),
    #[error("bad range for partition {partition}")]
    BadRange { partition: u32 },
    #[error("bad replay keys: {0}")]
    KeyColumns(String),
    #[error("unknown target {0}")]
    UnknownTarget(String),
    #[error("replay already {0}")]
    Finished(ReplayState),
    #[error(transparent)]
    Log(#[from] LogError),
}

/// A replay's `tables`/`keys` selection.
#[derive(Debug, Clone, PartialEq)]
pub struct KeyMatcher {
    tables: Vec<String>,
    keys: Vec<Map<String, Json>>,
}

impl KeyMatcher {
    /// Builds the matcher. Only shape errors are rejected here, as [`ReplayError::KeyColumns`]:
    /// keys with other than exactly one table, an empty key object, key objects with different
    /// column sets. Whether the columns are the table's key columns is checked against the schema
    /// registry when the replay is created.
    pub fn new(tables: &[String], keys: &[Map<String, Json>]) -> Result<Self, ReplayError> {
        if let Some(first) = keys.first() {
            if tables.len() != 1 {
                return Err(ReplayError::KeyColumns(
                    "keys need exactly one table".to_owned(),
                ));
            }
            if first.is_empty() {
                return Err(ReplayError::KeyColumns("a key object is empty".to_owned()));
            }
            let columns: BTreeSet<&String> = first.keys().collect();
            if keys
                .iter()
                .any(|k| k.keys().collect::<BTreeSet<_>>() != columns)
            {
                return Err(ReplayError::KeyColumns(
                    "key objects must all name the same columns".to_owned(),
                ));
            }
        }
        Ok(Self {
            tables: tables.to_vec(),
            keys: keys.to_vec(),
        })
    }

    /// Whether `change` is selected: its `namespace.table` is in `tables` (empty: any) and, with
    /// keys, its key columns (named by its schema, positionally without one) are exactly one key
    /// object's columns with equal values. Values compare as payload v1 renders them: a tagged
    /// `{"t","v"}` value as its `v`, numbers by their JSON text. A change with another number of
    /// key values than key columns (a truncate has none) matches no key.
    pub fn matches(&self, change: &Change) -> bool {
        if !self.tables.is_empty() {
            let name = format!("{}.{}", change.namespace, change.table);
            if !self.tables.contains(&name) {
                return false;
            }
        }
        if self.keys.is_empty() {
            return true;
        }
        let names = key_column_names(change.schema.as_deref(), change.key.0.len());
        // A truncate has no key values and a short key row has fewer than its key columns:
        // neither is any one key's change.
        if change.key.0.len() != names.len() {
            return false;
        }
        // A value that does not serialize matches nothing, not a `null` key.
        let Ok(values) = change
            .key
            .0
            .iter()
            .map(|v| serde_json::to_value(v).map(plain))
            .collect::<Result<Vec<Json>, _>>()
        else {
            return false;
        };
        self.keys.iter().any(|object| {
            object.len() == names.len()
                && names
                    .iter()
                    .zip(&values)
                    .all(|(name, value)| object.get(name).is_some_and(|want| json_eq(want, value)))
        })
    }
}

/// Key column names in key order: from the schema, positional (`"1"`, `"2"`, ...) without one.
fn key_column_names(schema: Option<&TableSchema>, len: usize) -> Vec<String> {
    let Some(schema) = schema else {
        return (0..len).map(crate::payload::positional_name).collect();
    };
    let mut keyed: Vec<(u16, &str)> = schema
        .columns
        .iter()
        .filter_map(|c| c.key_ordinal.map(|o| (o, c.name.as_str())))
        .collect();
    keyed.sort_by_key(|(ordinal, _)| *ordinal);
    let mut names: Vec<String> = keyed.into_iter().map(|(_, n)| n.to_owned()).collect();
    // A schema that names fewer key columns than the change has: fall back to positions for the
    // rest, as payload v1 does.
    for i in names.len()..len {
        names.push(crate::payload::positional_name(i));
    }
    names
}

/// `{"t","v"}` as its `v`; anything else unchanged.
fn plain(value: Json) -> Json {
    match value {
        Json::Object(mut map) if map.contains_key("t") && map.contains_key("v") => {
            map.remove("v").unwrap_or(Json::Null)
        }
        other => other,
    }
}

fn json_eq(a: &Json, b: &Json) -> bool {
    match (a, b) {
        (Json::Number(x), Json::Number(y)) => x.to_string() == y.to_string(),
        _ => a == b,
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use bytes::Bytes;
    use serde_json::json;

    use super::*;
    use crate::schema::Column;
    use crate::{Op, Origin, Position, Row, SourceId, Value};

    fn change(key: Value, table: &str) -> Change {
        Change {
            replay: None,
            output_index: 0,
            enriched: None,
            source_id: SourceId::from("pg"),
            namespace: "public".into(),
            table: table.into(),
            op: Op::Insert,
            key: Row(vec![key]),
            before: None,
            after: None,
            changed_cols: None,
            schema_version: 1,
            position: Position::from_bytes(Bytes::from_static(b"\x01")),
            txn: None,
            origin: Origin::Stream,
            message: None,
            schema: Some(Arc::new(TableSchema {
                source_id: SourceId::from("pg"),
                namespace: "public".into(),
                table: table.into(),
                version: 1,
                columns: vec![Column {
                    name: "id".into(),
                    type_name: "int8".into(),
                    nullable: false,
                    key_ordinal: Some(1),
                    source: json!({}),
                }],
                first_position: Position::from_bytes(Bytes::from_static(b"\x01")),
                last_position: Position::from_bytes(Bytes::from_static(b"\x01")),
            })),
            trace: None,
            route: None,
        }
    }

    fn obj(v: Json) -> Map<String, Json> {
        v.as_object().unwrap().clone()
    }

    fn tables(names: &[&str]) -> Vec<String> {
        names.iter().map(|s| (*s).to_owned()).collect()
    }

    #[test]
    fn replay_group_name() {
        let id = ReplayId("rp-7".into());
        assert_eq!(
            replay_group("orders", &id),
            ConsumerGroup("orders~rp-7".into())
        );
        assert_eq!(replay_scope("orders", &id), "orders~rp-7");
        assert_eq!(id.to_string(), "rp-7");
    }

    #[test]
    fn key_matcher_matches_text_and_number_forms() {
        let t = tables(&["public.orders"]);
        let numeric = KeyMatcher::new(&t, &[obj(json!({"id": 42}))]).unwrap();
        assert!(numeric.matches(&change(Value::Int(42), "orders")));
        assert!(!numeric.matches(&change(Value::Int(43), "orders")));
        assert!(!numeric.matches(&change(Value::Text("42".into()), "orders")));
        let text = KeyMatcher::new(&t, &[obj(json!({"id": "42"}))]).unwrap();
        assert!(text.matches(&change(Value::Text("42".into()), "orders")));
        assert!(!text.matches(&change(Value::Int(42), "orders")));
        assert!(!numeric.matches(&change(Value::Int(42), "other")));
    }

    #[test]
    fn key_matcher_tables_only_and_any_of_many_keys() {
        let all = KeyMatcher::new(&[], &[]).unwrap();
        assert!(all.matches(&change(Value::Int(1), "anything")));
        let t = tables(&["public.orders"]);
        let only = KeyMatcher::new(&t, &[]).unwrap();
        assert!(only.matches(&change(Value::Int(9), "orders")));
        assert!(!only.matches(&change(Value::Int(9), "users")));
        let many = KeyMatcher::new(&t, &[obj(json!({"id": 1})), obj(json!({"id": 2}))]).unwrap();
        assert!(many.matches(&change(Value::Int(2), "orders")));
        assert!(!many.matches(&change(Value::Int(3), "orders")));
    }

    #[test]
    fn key_matcher_rejects_shape_errors_and_mismatched_columns_do_not_match() {
        let t = tables(&["public.orders"]);
        assert!(matches!(
            KeyMatcher::new(&t, &[obj(json!({"id": 1})), obj(json!({"other": 1}))]),
            Err(ReplayError::KeyColumns(_))
        ));
        assert!(matches!(
            KeyMatcher::new(&t, &[obj(json!({}))]),
            Err(ReplayError::KeyColumns(_))
        ));
        assert!(matches!(
            KeyMatcher::new(&[], &[obj(json!({"id": 1}))]),
            Err(ReplayError::KeyColumns(_))
        ));
        assert!(matches!(
            KeyMatcher::new(&tables(&["a.b", "a.c"]), &[obj(json!({"id": 1}))]),
            Err(ReplayError::KeyColumns(_))
        ));
        // At match time a key object naming other columns than the change's key never matches.
        let wrong = KeyMatcher::new(&t, &[obj(json!({"order_id": 42}))]).unwrap();
        assert!(!wrong.matches(&change(Value::Int(42), "orders")));
        let extra = KeyMatcher::new(&t, &[obj(json!({"id": 42, "x": 1}))]).unwrap();
        assert!(!extra.matches(&change(Value::Int(42), "orders")));
        // Without a schema the names are positional.
        let mut bare = change(Value::Int(42), "orders");
        bare.schema = None;
        let positional = KeyMatcher::new(&t, &[obj(json!({"1": 42}))]).unwrap();
        assert!(positional.matches(&bare));
    }

    #[test]
    fn keys_filter_never_matches_a_truncate() {
        let t = tables(&["public.orders"]);
        let mut truncate = change(Value::Int(42), "orders");
        truncate.op = Op::Truncate;
        truncate.key = Row(Vec::new());
        let keyed = KeyMatcher::new(&t, &[obj(json!({"id": 42}))]).unwrap();
        assert!(!keyed.matches(&truncate));
        assert!(KeyMatcher::new(&t, &[]).unwrap().matches(&truncate));
    }

    #[test]
    fn keys_filter_never_matches_a_key_shorter_than_the_key_columns() {
        let t = tables(&["public.orders"]);
        // A composite key with fewer values than key columns matches nothing, not a prefix.
        let mut short = change(Value::Int(42), "orders");
        let mut schema = (**short.schema.as_ref().unwrap()).clone();
        let mut line = schema.columns[0].clone();
        line.name = "line".into();
        line.key_ordinal = Some(2);
        schema.columns.push(line);
        short.schema = Some(Arc::new(schema));
        let composite = KeyMatcher::new(&t, &[obj(json!({"id": 42, "line": 1}))]).unwrap();
        assert!(!composite.matches(&short));
        short.key = Row(vec![Value::Int(42), Value::Int(1)]);
        assert!(composite.matches(&short));
    }

    #[test]
    fn state_terminal_and_names() {
        assert!(!ReplayState::Pending.is_terminal());
        assert!(!ReplayState::Running.is_terminal());
        assert!(ReplayState::Completed.is_terminal());
        assert!(ReplayState::Cancelled.is_terminal());
        assert!(ReplayState::Failed.is_terminal());
        assert_eq!(
            serde_json::to_string(&ReplayState::Running).unwrap(),
            "\"running\""
        );
    }
}
