//! The redacted view of the configured sources and pipelines the API serves.
//!
//! Built by the binary from `walle describe`'s offline description, so nothing here holds a
//! secret: connection URLs have lost their password and a sink's config is never included.

use std::collections::BTreeMap;
use std::sync::Arc;

use serde::Serialize;
use walle_transform::Transform;

/// The configured sources and pipelines.
#[derive(Debug)]
pub struct Catalog {
    pub sources: Vec<SourceEntry>,
    pub pipelines: Vec<PipelineEntry>,
    /// The blake3 hex digest of the bytes `walle describe --json` prints (see [`digest`]), so
    /// instances running different configs can be told apart.
    pub digest: String,
}

impl Catalog {
    /// A catalog whose digest is [`digest`] of `describe_json`, the bytes `walle describe
    /// --json` prints.
    pub fn new(
        sources: Vec<SourceEntry>,
        pipelines: Vec<PipelineEntry>,
        describe_json: &[u8],
    ) -> Self {
        Self {
            sources,
            pipelines,
            digest: digest(describe_json),
        }
    }
}

/// The config digest: the blake3 hex hash of `describe_json`, the exact bytes `walle describe
/// --json` prints (trailing newline included), so `walle describe --json | b3sum` reproduces it.
pub fn digest(describe_json: &[u8]) -> String {
    blake3::hash(describe_json).to_hex().to_string()
}

#[derive(Debug)]
pub struct SourceEntry {
    pub description: SourceDescription,
}

#[derive(Debug)]
pub struct PipelineEntry {
    pub description: PipelineDescription,
    /// `on_failure.exhausted: skip`.
    pub exhausted_skip: bool,
    /// The compiled transform (the table selection decides what a pipeline reads).
    pub transform: Arc<Transform>,
}

#[derive(Debug, Clone, Serialize)]
pub struct SourceDescription {
    pub id: String,
    /// Without its password.
    pub connection: String,
    pub publication: String,
    pub slot: String,
    pub initial_snapshot: bool,
    /// `schema.table`, sorted; only with `--connect`.
    pub published_tables: Option<Vec<String>>,
}

#[derive(Debug, Clone, Serialize)]
pub struct PipelineDescription {
    pub id: String,
    pub source: String,
    pub sink_kind: String,
    pub delivery: String,
    pub tables_include: Option<Vec<String>>,
    pub tables_exclude: Vec<String>,
    /// The ops that pass, the default set when `ops` is omitted.
    pub ops: Vec<String>,
    pub filter: Option<String>,
    pub route: BTreeMap<String, String>,
    /// One human line per column rule.
    pub columns: Vec<String>,
    /// One line.
    pub on_failure: String,
    pub on_transform_error: String,
    pub initial_snapshot: bool,
    /// The published tables of the source this pipeline selects; only with `--connect`.
    pub selected_tables: Option<Vec<String>>,
}
