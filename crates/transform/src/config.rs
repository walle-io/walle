//! Transform configuration types, as parsed from a pipeline's YAML.

use std::collections::BTreeMap;

use serde::Deserialize;
use walle_core::Op;

#[derive(Debug, Clone, PartialEq, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TableSelection {
    #[serde(default)]
    pub include: Option<Vec<String>>,
    #[serde(default)]
    pub exclude: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ColumnRule {
    pub tables: Vec<String>,
    #[serde(default)]
    pub include: Option<Vec<String>>,
    #[serde(default)]
    pub exclude: Vec<String>,
    #[serde(default)]
    pub rename: BTreeMap<String, String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OnTransformError {
    #[default]
    Dead,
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
