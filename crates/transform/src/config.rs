//! Transform configuration types, as parsed from a pipeline's YAML.

use std::collections::BTreeMap;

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

/// One rule of `pipelines[].columns`: a column projection for the tables it matches.
#[derive(Debug, Clone, PartialEq, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ColumnRule {
    /// Schema-qualified globs of the tables this rule applies to.
    pub tables: Vec<String>,
    /// Only these columns are kept; not together with `exclude`. Key columns always stay.
    #[serde(default)]
    pub include: Option<Vec<String>>,
    /// These columns are dropped; not together with `include`. Key columns always stay.
    #[serde(default)]
    pub exclude: Vec<String>,
    /// Column name to the name it is delivered under.
    #[serde(default)]
    pub rename: BTreeMap<String, String>,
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
    pub route: BTreeMap<String, String>,
    pub on_transform_error: OnTransformError,
}

/// A transform field that failed to compile; `field` is its config path.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{field}: {message}")]
pub struct CompileError {
    pub field: String,
    pub message: String,
}
