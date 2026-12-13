//! Transform configuration types, as parsed from a pipeline's YAML.

use std::collections::BTreeMap;
use std::time::Duration;

use serde::Deserialize;
use walle_core::Op;

/// `pipelines[].tables`: schema-qualified globs (`public.orders`, `sales.*`); `*` and `?` never
/// match a dot.
#[derive(Debug, Clone, PartialEq, Default, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct TableSelection {
    /// Tables whose changes reach the sink. Omitted: every published table.
    #[serde(default)]
    pub include: Option<Vec<String>>,
    /// Tables whose changes never reach the sink; exclude wins over include.
    #[serde(default)]
    pub exclude: Vec<String>,
}

/// One rule of `pipelines[].columns`: shapes and projects the columns of the tables it matches.
///
/// Inside one rule the steps run in this order: `compute`, then `cast`, `mask` and `hash` (all
/// three read the source column names), then `include`, `exclude` and `rename`, then the
/// `compute` and `set` columns are appended to `after` (the include, exclude and rename steps
/// never touch them), and last `drop_if` and `explode`.
#[derive(Clone, PartialEq, Default, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ColumnRule {
    /// Schema-qualified globs of the tables this rule applies to.
    pub tables: Vec<String>,
    /// The rule's name in metrics. Default: `columns[<index>]`, its position in the list.
    #[serde(default)]
    pub name: Option<String>,
    /// Only these columns are kept; not together with `exclude`. Key columns always stay.
    #[serde(default)]
    pub include: Option<Vec<String>>,
    /// These columns are dropped; not together with `include`. Key columns always stay.
    #[serde(default)]
    pub exclude: Vec<String>,
    /// Column name to the name it is delivered under.
    #[serde(default)]
    pub rename: BTreeMap<String, String>,
    /// New columns, by name, each a CEL expression. The expression reads the change as it was
    /// read from the source, with source column names, like `filter` and `route`; any result
    /// type is allowed (a list or map becomes JSON). A computed column is appended to `after`
    /// only, after the source columns, and is not renamed, included or excluded. Its name must
    /// not be a column of the table.
    #[serde(default)]
    pub compute: BTreeMap<String, String>,
    /// Column name to the type its value is converted to. Applied to `key`, `before` and `after`.
    /// A value that cannot be converted fails the change as `on_transform_error` says. A null
    /// stays null. A column is listed in only one of `cast`, `mask` and `hash`.
    #[serde(default)]
    pub cast: BTreeMap<String, CastType>,
    /// Column name to how much of its text is kept; the rest becomes `****`. Applied to `key`,
    /// `before` and `after`. The result is always text, and a null stays null. A column is listed
    /// in only one of `cast`, `mask` and `hash`.
    #[serde(default)]
    pub mask: BTreeMap<String, MaskSpec>,
    /// Replaces the values of the listed columns with a keyed hash: the lowercase hex
    /// HMAC-SHA256 of the value's canonical text (the raw bytes for a bytes value). The same
    /// value and key always give the same hash, so hashed columns can still be joined on. Applied
    /// to `key`, `before` and `after`. A null stays null. A column is listed in only one of
    /// `cast`, `mask` and `hash`.
    #[serde(default)]
    pub hash: Option<HashSpec>,
    /// New columns with a fixed value, by name: a string, number, boolean or null. Appended to
    /// `after` only, after the computed columns. Use `${NAME}` to take a value from the
    /// environment. A name must not be a column of the table or computed.
    #[serde(default)]
    pub set: BTreeMap<String, serde_json::Value>,
    /// A CEL expression returning a boolean; when it is true the change is filtered out. It runs
    /// after the rule's other steps. Like `filter` it reads the change as read, with source
    /// column names; the variable `out` is the change as it will be delivered (renamed, shaped,
    /// computed and static columns).
    #[serde(default)]
    pub drop_if: Option<String>,
    /// Fans the change out: one change per element of a list, each element in a new column of
    /// `after`. Runs after `drop_if`. A change without an `after` (a delete) is not fanned out.
    #[serde(default)]
    pub explode: Option<ExplodeSpec>,
}

// Names only: `compute`, `drop_if`, `explode` and `set` can hold `${NAME}`-interpolated secrets.
impl std::fmt::Debug for ColumnRule {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ColumnRule")
            .field("tables", &self.tables)
            .field("name", &self.name)
            .field("include", &self.include)
            .field("exclude", &self.exclude)
            .field("rename", &self.rename)
            .field("compute", &self.compute.keys().collect::<Vec<_>>())
            .field("cast", &self.cast)
            .field("mask", &self.mask)
            .field("hash", &self.hash.as_ref().map(|h| &h.columns))
            .field("set", &self.set.keys().collect::<Vec<_>>())
            .field("drop_if", &self.drop_if.is_some())
            .field("explode", &self.explode.as_ref().map(|e| &e.r#as))
            .finish()
    }
}

/// `explode`: the list to fan out over, and the column each element goes in.
#[derive(Clone, PartialEq, Eq, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ExplodeSpec {
    /// A CEL expression returning a list, read like `drop_if` (`out` is available). Each element
    /// becomes one change, in list order; an empty list filters the change out
    /// (`explode_empty`). Any other result fails the change as `on_transform_error` says.
    pub expr: String,
    /// The column of `after` each element is put in, appended last. Its name must not be a
    /// column of the table, or a computed, static or renamed one.
    pub r#as: String,
}

impl std::fmt::Debug for ExplodeSpec {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ExplodeSpec")
            .field("as", &self.r#as)
            .finish_non_exhaustive()
    }
}

/// The type `cast` converts a column to.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum CastType {
    /// The value's canonical text.
    Text,
    /// A 64-bit integer, from a number, a numeric text, or a boolean (0 or 1).
    Int,
    /// A 64-bit float, from a number or a numeric text.
    Float,
    /// An exact decimal, from a number or a numeric text.
    Decimal,
    /// A boolean, from `true` or `false` text, or the integers 0 and 1.
    Bool,
    /// A JSON value holding the value: text becomes a JSON string, it is not parsed.
    Json,
}

impl CastType {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Text => "text",
            Self::Int => "int",
            Self::Float => "float",
            Self::Decimal => "decimal",
            Self::Bool => "bool",
            Self::Json => "json",
        }
    }
}

/// How much of a masked column's text stays visible.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct MaskSpec {
    /// Characters kept at the start.
    #[serde(default)]
    pub keep_first: u8,
    /// Characters kept at the end. Masking `5551234567` with `keep_last: 4` gives `****4567`.
    /// A text no longer than `keep_first + keep_last` becomes just `****`, so the length of a
    /// hidden value never shows.
    #[serde(default)]
    pub keep_last: u8,
}

/// The columns `hash` replaces, and the key.
#[derive(Debug, Clone, PartialEq, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct HashSpec {
    /// Columns to hash.
    pub columns: Vec<String>,
    /// The HMAC key: at least 16 bytes, normally `${NAME}` taken from the environment. It is
    /// never shown: `walle describe`, the API and error messages print `<redacted>`.
    pub key: Secret,
}

/// A secret string: its `Debug` and `Serialize` print `<redacted>`.
#[derive(Clone, PartialEq, Eq, Deserialize, schemars::JsonSchema)]
#[serde(transparent)]
pub struct Secret(String);

impl Secret {
    pub fn new(value: impl Into<String>) -> Self {
        Self(value.into())
    }

    /// The secret itself; handle with care.
    pub fn expose(&self) -> &str {
        &self.0
    }
}

impl std::fmt::Debug for Secret {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("<redacted>")
    }
}

impl serde::Serialize for Secret {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str("<redacted>")
    }
}

/// One entry of `pipelines[].enrich`: a query whose rows are attached to the changes of the
/// tables it matches, once per batch.
///
/// The query takes exactly one parameter, `$1`, a `text[]` of the batch's distinct join values in
/// their canonical text; cast it as the column needs, e.g. `id = ANY($1::int8[])`. Enrichment is
/// read-only and adds one query round trip per batch.
#[derive(Clone, PartialEq, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct EnrichConfig {
    /// The enrichment's name: the key of its row in `enriched`. Unique in the pipeline and a CEL
    /// identifier (`[A-Za-z_][A-Za-z0-9_]*`).
    pub name: String,
    /// Schema-qualified globs of the tables whose changes are enriched; not empty.
    pub tables: Vec<String>,
    /// The SQL query, with the one parameter `$1`.
    pub query: String,
    /// The result column whose text is matched against the join value.
    pub key: String,
    /// A CEL expression on the change as read; its value (int, text, uuid, decimal or bool)
    /// selects the row. A null value means no lookup.
    pub join_on: String,
    /// Fail a change that has no matching row, as `on_transform_error` says. Default: false, the
    /// enrichment is then `null`.
    #[serde(default)]
    pub required: bool,
    /// Where the query runs. Default: the pipeline's source connection. Never shown.
    #[serde(default)]
    pub dsn: Option<Secret>,
    /// Longest a query may run (1ms to 60s). A humantime duration, e.g. `5s`.
    #[serde(
        default = "EnrichConfig::default_timeout",
        deserialize_with = "duration",
        serialize_with = "walle_core::config_schema::ser_duration"
    )]
    #[schemars(with = "String")]
    pub timeout: Duration,
    /// Connections in this enrichment's pool (1 to 64).
    #[serde(default = "EnrichConfig::default_max_connections")]
    #[schemars(range(min = 1, max = 64))]
    pub max_connections: u32,
}

impl EnrichConfig {
    pub const MIN_TIMEOUT: Duration = Duration::from_millis(1);
    pub const MAX_TIMEOUT: Duration = Duration::from_secs(60);
    pub const MAX_CONNECTIONS: u32 = 64;

    pub fn default_timeout() -> Duration {
        Duration::from_secs(5)
    }

    pub fn default_max_connections() -> u32 {
        4
    }
}

fn duration<'de, D: serde::Deserializer<'de>>(deserializer: D) -> Result<Duration, D::Error> {
    let text = String::deserialize(deserializer)?;
    humantime::parse_duration(&text).map_err(serde::de::Error::custom)
}

// `query` and `join_on` can hold `${NAME}`-interpolated secrets and `dsn` is one: names only.
impl std::fmt::Debug for EnrichConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EnrichConfig")
            .field("name", &self.name)
            .field("tables", &self.tables)
            .field("key", &self.key)
            .field("required", &self.required)
            .field("dsn", &self.dsn)
            .field("timeout", &self.timeout)
            .field("max_connections", &self.max_connections)
            .finish_non_exhaustive()
    }
}

/// What a filter, route or column error does to the change.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize, serde::Serialize, schemars::JsonSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum OnTransformError {
    /// The change is parked dead.
    #[default]
    Dead,
    /// The change is skipped, leaving a tombstone.
    Skip,
}

impl OnTransformError {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Dead => "dead",
            Self::Skip => "skip",
        }
    }
}

/// Every transform field of a pipeline; `Default` is the identity.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct TransformConfig {
    pub tables: TableSelection,
    pub ops: Option<Vec<Op>>,
    pub filter: Option<String>,
    pub columns: Vec<ColumnRule>,
    /// Route field to CEL expression. The variables are the change as read (R2); `out` is the
    /// output. A route that never reads `out` is evaluated once per change, before the column
    /// rules, so a change failing both reports stage `route`. One that reads `out` is evaluated
    /// per output, after the column rules, whose errors (`columns`, `compute`) then come first.
    pub route: BTreeMap<String, String>,
    /// SQL enrichments, in the order written.
    pub enrich: Vec<EnrichConfig>,
    pub on_transform_error: OnTransformError,
}

/// A transform field that failed to compile; `field` is its config path.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{field}: {message}")]
pub struct CompileError {
    pub field: String,
    pub message: String,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn column_rule_debug_prints_names_only() {
        let rule = ColumnRule {
            tables: vec!["public.t".into()],
            compute: [("c".to_owned(), "'tok-compute'".to_owned())].into(),
            set: [("s".to_owned(), serde_json::json!("tok-set"))].into(),
            drop_if: Some("after.x == 'tok-drop'".into()),
            explode: Some(ExplodeSpec {
                expr: "['tok-explode']".into(),
                r#as: "e".into(),
            }),
            hash: Some(HashSpec {
                columns: vec!["h".into()],
                key: Secret::new("tok-hash-key-0123456789"),
            }),
            ..ColumnRule::default()
        };
        let shown = format!("{rule:?}");
        assert!(!shown.contains("tok-"), "{shown}");
        for name in ["\"c\"", "\"s\"", "\"e\"", "\"h\""] {
            assert!(shown.contains(name), "{name} in {shown}");
        }
    }
}
