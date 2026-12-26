//! The redacted view of the configured sources and pipelines the API serves.
//!
//! Built by the binary from `walle describe`'s offline description, so nothing here holds a
//! secret: connection URLs have lost their password and a sink's config is never included.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use serde::Serialize;
use walle_core::retention::BacklogLimits;
use walle_transform::Transform;

/// The configured sources and pipelines.
#[derive(Debug)]
pub struct Catalog {
    pub sources: Vec<SourceEntry>,
    pub pipelines: Vec<PipelineEntry>,
    /// The blake3 hex digest of the bytes `walle describe --json` prints (see [`digest`]), so
    /// instances running different configs can be told apart.
    pub digest: String,
    /// The `log.*` settings the log status shows.
    pub log: LogSettings,
}

/// The `log.*` settings the API reports (D12) or goes by.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LogSettings {
    /// `log.retention.keep`.
    pub keep: Duration,
    /// `log.retention.interval`.
    pub interval: Duration,
    /// `log.orphan_grace`; `None` never forgets an orphaned group.
    pub orphan_grace: Option<Duration>,
    /// `log.backlog`: the limits a namespace no pipeline reads is held to (decision N8).
    pub backlog: BacklogLimits,
    /// `log.replay.max_running`: how many replays of one pipeline run at once.
    pub replay_max_running: u32,
}

impl Default for LogSettings {
    fn default() -> Self {
        Self {
            keep: Duration::from_secs(3600),
            interval: Duration::from_secs(60),
            orphan_grace: Some(Duration::from_secs(24 * 3600)),
            backlog: BacklogLimits::default(),
            replay_max_running: 1,
        }
    }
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
            log: LogSettings::default(),
        }
    }

    /// This catalog with the `log.*` settings the log status shows.
    pub fn with_log_settings(mut self, log: LogSettings) -> Self {
        self.log = log;
        self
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
    /// The effective backlog limits (`log.backlog` under the pipeline's `backlog`).
    pub limits: BacklogLimits,
    /// The compiled transform (the table selection decides what a pipeline reads).
    pub transform: Arc<Transform>,
    /// The sinks a replay can deliver to besides the pipeline's own (`replay.targets`), by name.
    /// Not part of the description, so not of the config digest.
    pub replay_targets: BTreeMap<String, ReplayTarget>,
}

/// A replay target's sink: its kind and delivery guarantee, never its config.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplayTarget {
    pub kind: String,
    /// `at_most_once`, `at_least_once` or `exactly_once`.
    pub delivery: String,
    /// The fields the pipeline's `route` sets that take the place of this sink's own address
    /// (topic, subject, stream, queue): with any, a replay may go where live changes go.
    pub routed_by: Vec<String>,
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
    /// Its log namespace as the system DB records it; only with `--connect` (and left out of
    /// the JSON otherwise, so the config digest does not change).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub namespace: Option<NamespaceDescription>,
}

/// A source's log namespace (decision N1): its id is the source id.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct NamespaceDescription {
    pub id: String,
    /// Its first and last physical partition in the system DB; `null` until its reader first
    /// starts and creates it.
    pub physical: Option<[u32; 2]>,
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
    /// The SQL enrichments, as written (`dsn` always `<redacted>`). Left out of the JSON when
    /// there are none, so the config digest of a pipeline without any does not change.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub enrich: Vec<EnrichDescription>,
    /// The Python functions, in order. Left out of the JSON when there are none, so the config
    /// digest of a pipeline without any does not change.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub functions: Vec<FunctionDescription>,
    /// One line.
    pub on_failure: String,
    /// The effective backlog limits, one line; an inherited value is marked `(default)`.
    pub backlog: String,
    pub on_transform_error: String,
    pub initial_snapshot: bool,
    /// The published tables of the source this pipeline selects; only with `--connect`.
    pub selected_tables: Option<Vec<String>>,
}

/// One enrichment of a pipeline: `query` and `join_on` as written (`${NAME}` intact), and never
/// its `dsn`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct EnrichDescription {
    pub name: String,
    pub tables: Vec<String>,
    pub query: String,
    pub key: String,
    pub join_on: String,
    pub required: bool,
    /// `<redacted>` when the enrichment sets a `dsn`, `source` when it runs on the pipeline's
    /// source connection.
    pub dsn: String,
    /// A humantime duration.
    pub timeout: String,
    pub max_connections: u32,
}

/// One Python function of a pipeline.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct FunctionDescription {
    /// `path:function`.
    pub function: String,
    /// A humantime duration.
    pub timeout: String,
    /// `pass` or `drop`; `None` when the function must declare every row op of its tables.
    pub undeclared: Option<String>,
    /// `reject` or `allow` (batch functions only).
    pub specials: String,
}

impl EnrichDescription {
    /// How a `dsn` is shown: never itself.
    pub fn shown_dsn(dsn: Option<&str>) -> String {
        match dsn {
            Some(_) => "<redacted>".to_owned(),
            None => "source".to_owned(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// No part of a `dsn` (its password, its host, its user) is ever shown: `<redacted>` is.
    #[test]
    fn enrich_dsn_redacted() {
        let dsn = "postgres://reader:open-sesame-word@replica.internal:5432/app";
        let description = EnrichDescription {
            name: "customer".into(),
            tables: vec!["public.orders".into()],
            query: "SELECT id FROM customers WHERE id = ANY($1::int8[])".into(),
            key: "id".into(),
            join_on: "after.customer_id".into(),
            required: false,
            dsn: EnrichDescription::shown_dsn(Some(dsn)),
            timeout: "5s".into(),
            max_connections: 4,
        };
        let shown = serde_json::to_string(&description).unwrap();
        for part in ["open-sesame-word", "replica.internal", "reader", "5432/app"] {
            assert!(!shown.contains(part), "{part} in {shown}");
        }
        assert!(shown.contains("\"dsn\":\"<redacted>\""), "{shown}");
        assert_eq!(EnrichDescription::shown_dsn(None), "source");
    }
}
