//! `walle.yaml`: parsing, `${ENV}` interpolation and validation.

use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::time::Duration;

use bytesize::ByteSize;
use serde::{Deserialize, Deserializer};
use walle_core::sink::{DeliveryGuarantee, SinkRegistry};
use walle_source_postgres::{BackfillConfig, PostgresSourceConfig};
use walle_telemetry::TelemetryConfig;
use walle_worker::{Discard, Exhausted, FailurePolicy, ParkLimits, RetryPolicy};

use crate::registry::default_sink_registry;

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    /// walle's own Postgres: etl state and the log.
    pub system_db: String,
    #[serde(default)]
    pub log: LogConfig,
    #[serde(default)]
    pub sources: Vec<SourceConfig>,
    #[serde(default)]
    pub pipelines: Vec<PipelineConfig>,
    /// Metrics and trace export. Omitted: telemetry is off.
    #[serde(default)]
    pub telemetry: Option<TelemetryConfig>,
    /// Connection pool sizes for the system DB. Omitted: sized from `log.partitions`.
    #[serde(default)]
    pub system_db_pool: SystemDbPoolConfig,
}

/// Connections per walle process to the system DB, one pool per role. A role a process does not
/// run opens no connections.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct SystemDbPoolConfig {
    /// Appends and schema registration. Omitted: `log.partitions + 4` (measured: 10 connections
    /// were slower at 16 partitions, 32 not faster).
    #[serde(default)]
    pub reader: Option<u32>,
    /// Reads, commits, parking, schema lookups and the gauge sampler. Omitted:
    /// `log.partitions + 8` (measured, see `reader`).
    #[serde(default)]
    pub worker: Option<u32>,
}

impl SystemDbPoolConfig {
    const MAX_SIZE: u32 = 1024;

    /// The reader pool's `max_connections` for a log with `partitions` partitions.
    pub fn reader_size(&self, partitions: u32) -> u32 {
        self.reader.unwrap_or_else(|| partitions.saturating_add(4))
    }

    /// The worker pool's `max_connections` for a log with `partitions` partitions.
    pub fn worker_size(&self, partitions: u32) -> u32 {
        self.worker.unwrap_or_else(|| partitions.saturating_add(8))
    }

    fn validate(&self) -> Result<(), String> {
        for (name, size) in [("reader", self.reader), ("worker", self.worker)] {
            if let Some(size) = size
                && !(1..=Self::MAX_SIZE).contains(&size)
            {
                return Err(format!(
                    "system_db_pool.{name} must be in 1..={}",
                    Self::MAX_SIZE
                ));
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LogConfig {
    #[serde(default = "LogConfig::default_partitions")]
    pub partitions: u32,
}

impl LogConfig {
    fn default_partitions() -> u32 {
        16
    }
}

impl Default for LogConfig {
    fn default() -> Self {
        Self {
            partitions: Self::default_partitions(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SourceConfig {
    /// Also names the etl pipeline (and so the replication slot); keep it stable.
    pub id: String,
    pub kind: String,
    pub connection: String,
    pub publication: String,
    /// Pause reading while memory use is high. Omitted: never pause.
    #[serde(default)]
    pub memory_backpressure: Option<MemoryBackpressureConfig>,
    /// Longest a partially filled etl batch waits for more changes (1ms to 10s).
    #[serde(
        default = "SourceConfig::default_batch_max_fill",
        deserialize_with = "duration"
    )]
    pub batch_max_fill: Duration,
    /// Most batches whose log emits may be in flight at once (1 to 16). 1 makes each batch
    /// durable before the next one is dispatched.
    #[serde(default = "SourceConfig::default_max_in_flight_batches")]
    pub max_in_flight_batches: u32,
    /// Copy every published table, for every pipeline of this source, the first time the source
    /// starts with this set. Later starts (and later tables) copy nothing.
    #[serde(default)]
    pub initial_snapshot: bool,
    /// How this source's backfills are paced. Omitted: all defaults.
    #[serde(default)]
    pub backfill: BackfillSettings,
}

/// `backfill:` of a source: the knobs of the backfill manager. Every default equals
/// [`BackfillConfig::default`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct BackfillSettings {
    /// Rows per chunk (1 to 1,000,000).
    pub chunk_size: u32,
    /// Tables copied at once (1 to 64).
    pub max_tables: u32,
    /// Chunks of one table between read and durable (1 to 16).
    pub max_pending_chunks: u32,
    /// Rows read per second across the source's tables (at least 1). `null`: unlimited.
    pub max_rows_per_second: Option<u32>,
    /// The `statement_timeout` of each chunk query (`0`, or 1ms to 24h). `0`: no limit.
    #[serde(deserialize_with = "duration_or_zero")]
    pub statement_timeout: Duration,
}

impl Default for BackfillSettings {
    fn default() -> Self {
        let defaults = BackfillConfig::default();
        Self {
            chunk_size: defaults.chunk_size,
            max_tables: defaults.max_tables,
            max_pending_chunks: defaults.max_pending_chunks,
            max_rows_per_second: defaults.max_rows_per_second,
            statement_timeout: defaults.statement_timeout,
        }
    }
}

impl BackfillSettings {
    const MAX_CHUNK_SIZE: u32 = 1_000_000;
    const MAX_TABLES: u32 = 64;
    const MAX_PENDING_CHUNKS: u32 = 16;
    const MAX_STATEMENT_TIMEOUT: Duration = Duration::from_secs(24 * 60 * 60);

    /// Names the offending field, without the `sources[n].` prefix.
    fn validate(&self) -> Result<(), String> {
        let ranges = [
            ("chunk_size", self.chunk_size, Self::MAX_CHUNK_SIZE),
            ("max_tables", self.max_tables, Self::MAX_TABLES),
            (
                "max_pending_chunks",
                self.max_pending_chunks,
                Self::MAX_PENDING_CHUNKS,
            ),
        ];
        for (name, value, max) in ranges {
            if !(1..=max).contains(&value) {
                return Err(format!("backfill.{name} must be in 1..={max}"));
            }
        }
        if self.max_rows_per_second == Some(0) {
            return Err("backfill.max_rows_per_second must be >= 1 (or null for unlimited)".into());
        }
        let timeout = self.statement_timeout;
        if !timeout.is_zero()
            && !(Duration::from_millis(1)..=Self::MAX_STATEMENT_TIMEOUT).contains(&timeout)
        {
            return Err(
                "backfill.statement_timeout must be 0 (no limit) or between 1ms and 24h".into(),
            );
        }
        Ok(())
    }
}

impl SourceConfig {
    /// The backfill manager's config: these knobs, the manager's own timings by default.
    pub fn backfill_config(&self) -> BackfillConfig {
        BackfillConfig {
            chunk_size: self.backfill.chunk_size,
            max_tables: self.backfill.max_tables,
            max_pending_chunks: self.backfill.max_pending_chunks,
            max_rows_per_second: self.backfill.max_rows_per_second,
            statement_timeout: self.backfill.statement_timeout,
            ..BackfillConfig::default()
        }
    }

    const MIN_BATCH_MAX_FILL: Duration = Duration::from_millis(1);
    const MAX_BATCH_MAX_FILL: Duration = Duration::from_secs(10);
    const MAX_IN_FLIGHT_BATCHES: u32 = 16;

    fn default_max_in_flight_batches() -> u32 {
        PostgresSourceConfig::DEFAULT_MAX_IN_FLIGHT
    }

    fn default_batch_max_fill() -> Duration {
        Duration::from_millis(PostgresSourceConfig::DEFAULT_BATCH_MAX_FILL_MS)
    }
}

/// Pause reading at `pause_ratio` of memory capacity, resume below `resume_ratio`. Capacity is
/// the cgroup limit on Linux when one applies, otherwise the whole host's memory (always on
/// macOS), so on a busy host a pause can last indefinitely.
#[derive(Debug, Clone, Copy, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MemoryBackpressureConfig {
    pub pause_ratio: f32,
    pub resume_ratio: f32,
}

impl MemoryBackpressureConfig {
    /// Both ratios in (0, 1], and `resume_ratio < pause_ratio`.
    fn validate(&self) -> Result<(), String> {
        let in_range = |r: f32| r > 0.0 && r <= 1.0;
        if !in_range(self.pause_ratio) || !in_range(self.resume_ratio) {
            return Err("ratios must be in (0, 1]".into());
        }
        if self.resume_ratio >= self.pause_ratio {
            return Err("resume_ratio must be lower than pause_ratio".into());
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PipelineConfig {
    pub id: String,
    /// Id of one of `sources`.
    pub source: String,
    pub sink: SinkConfig,
    /// What to do with changes the sink fails to take. Omitted: all defaults.
    #[serde(default)]
    pub on_failure: OnFailureConfig,
    /// Copy every published table of `source` to this pipeline only, the first time the source
    /// starts with this set. Later starts copy nothing.
    #[serde(default)]
    pub initial_snapshot: bool,
}

/// `on_failure`: retry schedule, dead-letter behaviour and parked-store limits. Every default
/// equals the worker's own [`FailurePolicy::default`].
#[derive(Debug, Clone, PartialEq, Deserialize, Default)]
#[serde(deny_unknown_fields, default)]
pub struct OnFailureConfig {
    pub retry: RetryConfig,
    pub exhausted: ExhaustedConfig,
    pub limits: LimitsConfig,
    pub discard: DiscardConfig,
}

/// Backoff `initial` doubling up to `max`; after `max_attempts` delivery attempts (the first one
/// included) a change goes dead. `null` or omitted: retry forever.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct RetryConfig {
    #[serde(deserialize_with = "duration")]
    pub initial: Duration,
    #[serde(deserialize_with = "duration")]
    pub max: Duration,
    pub max_attempts: Option<u32>,
}

impl Default for RetryConfig {
    fn default() -> Self {
        let policy = RetryPolicy::default();
        Self {
            initial: policy.initial,
            max: policy.max,
            max_attempts: policy.max_attempts,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum ExhaustedConfig {
    /// A dead change keeps blocking its key until an operator retries or removes it.
    #[default]
    Block,
    /// Later changes of the key flow past the dead change.
    Skip,
}

/// Bounds on the pipeline's parked store. `max_age` applies to dead changes only; `null` or
/// omitted: they never expire.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct LimitsConfig {
    pub max_messages: u64,
    pub max_bytes: ByteSize,
    #[serde(deserialize_with = "optional_duration")]
    pub max_age: Option<Duration>,
}

impl Default for LimitsConfig {
    fn default() -> Self {
        let limits = ParkLimits::default();
        Self {
            max_messages: limits.max_messages,
            max_bytes: ByteSize::b(limits.max_bytes),
            max_age: limits.max_age,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum DiscardConfig {
    /// Stop advancing the partition until there is room (backpressure).
    #[default]
    Block,
    /// Delete the pipeline's oldest parked changes to make room.
    Old,
}

impl OnFailureConfig {
    const MIN_INITIAL: Duration = Duration::from_millis(10);
    const MAX_RETRY_DELAY: Duration = Duration::from_secs(30 * 86_400);
    const MIN_MAX_BYTES: ByteSize = ByteSize::kib(1);

    /// Names the offending field, without the pipeline prefix.
    fn validate(&self) -> Result<(), String> {
        let retry = &self.retry;
        if retry.initial.is_zero() {
            return Err("on_failure.retry.initial must be > 0".into());
        }
        if retry.initial < Self::MIN_INITIAL {
            return Err("on_failure.retry.initial must be >= 10ms".into());
        }
        if retry.max > Self::MAX_RETRY_DELAY {
            return Err("on_failure.retry.max must be <= 30d".into());
        }
        if retry.max < retry.initial {
            return Err("on_failure.retry.max must be >= on_failure.retry.initial".into());
        }
        if retry.max_attempts == Some(0) {
            return Err("on_failure.retry.max_attempts must be >= 1".into());
        }
        if self.limits.max_age == Some(Duration::ZERO) {
            return Err("on_failure.limits.max_age must be > 0".into());
        }
        if self.limits.max_messages == 0 {
            return Err("on_failure.limits.max_messages must be >= 1".into());
        }
        if self.limits.max_bytes < Self::MIN_MAX_BYTES {
            return Err("on_failure.limits.max_bytes must be >= 1KiB".into());
        }
        Ok(())
    }
}

impl From<&OnFailureConfig> for FailurePolicy {
    fn from(config: &OnFailureConfig) -> Self {
        Self {
            retry: RetryPolicy {
                initial: config.retry.initial,
                max: config.retry.max,
                max_attempts: config.retry.max_attempts,
                ..RetryPolicy::default()
            },
            exhausted: match config.exhausted {
                ExhaustedConfig::Block => Exhausted::Block,
                ExhaustedConfig::Skip => Exhausted::Skip,
            },
            limits: ParkLimits {
                max_messages: config.limits.max_messages,
                max_bytes: config.limits.max_bytes.as_u64(),
                max_age: config.limits.max_age,
            },
            discard: match config.discard {
                DiscardConfig::Block => Discard::Block,
                DiscardConfig::Old => Discard::Old,
            },
        }
    }
}

/// A duration written as `1s`, `10m`, `7d`, ...
fn duration<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Duration, D::Error> {
    let text = String::deserialize(deserializer)?;
    humantime::parse_duration(&text).map_err(serde::de::Error::custom)
}

/// `backfill.statement_timeout`: a duration, or the number `0` for none.
fn duration_or_zero<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Duration, D::Error> {
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Text {
        Number(u64),
        Text(String),
    }
    match Text::deserialize(deserializer)? {
        Text::Number(0) => Ok(Duration::ZERO),
        Text::Number(n) => Err(serde::de::Error::custom(format!(
            "backfill.statement_timeout {n} has no unit: write a duration such as 5min, or 0 \
             for none"
        ))),
        Text::Text(text) => humantime::parse_duration(&text).map_err(|e| {
            serde::de::Error::custom(format!("backfill.statement_timeout {text:?}: {e}"))
        }),
    }
}

fn optional_duration<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<Duration>, D::Error> {
    Option::<String>::deserialize(deserializer)?
        .map(|text| humantime::parse_duration(&text).map_err(serde::de::Error::custom))
        .transpose()
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SinkConfig {
    pub kind: String,
    /// Handed to the sink factory as is.
    #[serde(default)]
    pub config: serde_json::Value,
    /// Delivery guarantee the pipeline promises; the sink kind must support it.
    #[serde(default = "SinkConfig::default_delivery")]
    pub delivery: DeliveryGuarantee,
}

impl SinkConfig {
    fn default_delivery() -> DeliveryGuarantee {
        DeliveryGuarantee::AtLeastOnce
    }
}

#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    #[error("cannot read {}: {source}", path.display())]
    Read {
        path: PathBuf,
        source: std::io::Error,
    },
    #[error("invalid config: {0}")]
    Parse(String),
    #[error("environment variable {var} is not set (referenced as ${{{var}}} in the config)")]
    MissingEnv { var: String },
    #[error("invalid config: {0}")]
    Invalid(String),
}

impl Config {
    /// Read, interpolate (`${VAR}` from the process environment) and validate a config file.
    pub fn load(path: &Path) -> Result<Config, ConfigError> {
        let text = std::fs::read_to_string(path).map_err(|source| ConfigError::Read {
            path: path.to_owned(),
            source,
        })?;
        Self::parse_with_env(&text, |name| std::env::var(name).ok())
    }

    /// Like `load` on YAML text, with `env` supplying variable values.
    pub fn parse_with_env(
        yaml: &str,
        env: impl Fn(&str) -> Option<String>,
    ) -> Result<Config, ConfigError> {
        let mut tree: serde_json::Value =
            serde_saphyr::from_str(yaml).map_err(|e| ConfigError::Parse(e.to_string()))?;
        interpolate_tree(&mut tree, &env)?;
        let config: Config =
            serde_json::from_value(tree).map_err(|e| ConfigError::Parse(e.to_string()))?;
        config.validate(&default_sink_registry())?;
        Ok(config)
    }

    fn validate(&self, registry: &SinkRegistry) -> Result<(), ConfigError> {
        let invalid = |msg: String| Err(ConfigError::Invalid(msg));
        if self.log.partitions == 0 {
            return invalid("log.partitions must be greater than 0".into());
        }
        if let Err(why) = self.system_db_pool.validate() {
            return invalid(why);
        }
        if let Some(telemetry) = &self.telemetry
            && let Err(why) = telemetry.validate()
        {
            return invalid(why.to_string());
        }
        let mut source_ids = HashSet::new();
        for (index, source) in self.sources.iter().enumerate() {
            if !(SourceConfig::MIN_BATCH_MAX_FILL..=SourceConfig::MAX_BATCH_MAX_FILL)
                .contains(&source.batch_max_fill)
            {
                return invalid(format!(
                    "sources[{index}].batch_max_fill must be between 1ms and 10s"
                ));
            }
            if !(1..=SourceConfig::MAX_IN_FLIGHT_BATCHES).contains(&source.max_in_flight_batches) {
                return invalid(format!(
                    "sources[{index}].max_in_flight_batches must be in 1..={}",
                    SourceConfig::MAX_IN_FLIGHT_BATCHES
                ));
            }
            if let Err(why) = source.backfill.validate() {
                return invalid(format!("sources[{index}].{why}"));
            }
            if !source_ids.insert(source.id.as_str()) {
                return invalid(format!("duplicate source id {:?}", source.id));
            }
            if source.kind != "postgres" {
                return invalid(format!(
                    "source {:?}: unknown kind {:?} (known: postgres)",
                    source.id, source.kind
                ));
            }
            if let Some(backpressure) = &source.memory_backpressure
                && let Err(why) = backpressure.validate()
            {
                return invalid(format!(
                    "source {:?}: memory_backpressure: {why}",
                    source.id
                ));
            }
            // The id names the etl pipeline and so the replication slot.
            if etl_postgres::slots::validate_pipeline_id(&source.id).is_err() {
                return invalid(format!(
                    "source id {:?}: must be 1 to 28 lowercase ASCII letters, numbers or underscores",
                    source.id
                ));
            }
        }
        let kinds = registry.kinds();
        let mut pipeline_ids = HashSet::new();
        for pipeline in &self.pipelines {
            if !pipeline_ids.insert(pipeline.id.as_str()) {
                return invalid(format!("duplicate pipeline id {:?}", pipeline.id));
            }
            if !source_ids.contains(pipeline.source.as_str()) {
                return invalid(format!(
                    "pipeline {:?}: unknown source {:?}",
                    pipeline.id, pipeline.source
                ));
            }
            if !kinds.contains(&pipeline.sink.kind.as_str()) {
                return invalid(format!(
                    "pipeline {:?}: unknown sink kind {:?} (known: {})",
                    pipeline.id,
                    pipeline.sink.kind,
                    kinds.join(", ")
                ));
            }
            let supported = registry
                .capabilities(&pipeline.sink.kind)
                .is_some_and(|caps| caps.guarantees.contains(&pipeline.sink.delivery));
            if !supported {
                return invalid(format!(
                    "pipeline {}: sink {} does not support {}",
                    pipeline.id, pipeline.sink.kind, pipeline.sink.delivery
                ));
            }
            if let Err(why) = pipeline.on_failure.validate() {
                return invalid(format!("pipeline {}: {why}", pipeline.id));
            }
        }
        Ok(())
    }
}

fn interpolate_tree(
    value: &mut serde_json::Value,
    env: &impl Fn(&str) -> Option<String>,
) -> Result<(), ConfigError> {
    match value {
        serde_json::Value::String(s) => *s = interpolate(s, env)?,
        serde_json::Value::Array(items) => {
            for item in items {
                interpolate_tree(item, env)?;
            }
        }
        serde_json::Value::Object(map) => {
            for item in map.values_mut() {
                interpolate_tree(item, env)?;
            }
        }
        _ => {}
    }
    Ok(())
}

/// Replace every `${NAME}` (`NAME` = `[A-Za-z_][A-Za-z0-9_]*`) with its value. Any other `$`,
/// including a `${` that is not a well-formed reference, is kept as is.
fn interpolate(s: &str, env: &impl Fn(&str) -> Option<String>) -> Result<String, ConfigError> {
    let mut out = String::with_capacity(s.len());
    let mut rest = s;
    while let Some(start) = rest.find("${") {
        out.push_str(&rest[..start]);
        let after = &rest[start + 2..];
        let name_len = after
            .find(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
            .unwrap_or(after.len());
        let name = &after[..name_len];
        let well_formed = after[name_len..].starts_with('}')
            && name
                .chars()
                .next()
                .is_some_and(|c| c.is_ascii_alphabetic() || c == '_');
        if well_formed {
            let value = env(name).ok_or_else(|| ConfigError::MissingEnv {
                var: name.to_owned(),
            })?;
            out.push_str(&value);
            rest = &after[name_len + 1..];
        } else {
            out.push_str("${");
            rest = after;
        }
    }
    out.push_str(rest);
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use walle_worker::{Discard, Exhausted};

    fn no_env(_: &str) -> Option<String> {
        None
    }

    const MINIMAL: &str = "
system_db: postgres://sys
sources:
  - { id: main, kind: postgres, connection: postgres://src, publication: pub }
pipelines:
  - id: p1
    source: main
    sink: { kind: stdout }
";

    fn parse(yaml: &str) -> Result<Config, ConfigError> {
        Config::parse_with_env(yaml, no_env)
    }

    #[test]
    fn loads_example_yaml() {
        let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../examples/walle.yaml");
        let config = Config::load(&path).unwrap();
        assert_eq!(config.log.partitions, 16);
        assert_eq!(config.sources[0].id, "main");
        assert_eq!(config.sources[0].publication, "walle_pub");
        assert_eq!(config.pipelines[0].id, "users-to-hook");
        assert_eq!(config.pipelines[0].sink.kind, "webhook");
        assert_eq!(
            config.pipelines[0].sink.config["url"],
            "http://localhost:9000/hook"
        );
    }

    #[test]
    fn env_interpolation() {
        let yaml = "
system_db: postgres://u:${PW}@${HOST}:5432/db
sources:
  - { id: main, kind: postgres, connection: 'postgres://x', publication: pub }
pipelines:
  - id: p1
    source: main
    sink: { kind: webhook, config: { url: 'http://${HOST}/hook', cost: '$5 and $$ and ${' } }
";
        let env = |name: &str| match name {
            "PW" => Some("s3cret".to_owned()),
            "HOST" => Some("db.internal".to_owned()),
            _ => None,
        };
        let config = Config::parse_with_env(yaml, env).unwrap();
        assert_eq!(config.system_db, "postgres://u:s3cret@db.internal:5432/db");
        assert_eq!(
            config.pipelines[0].sink.config["url"],
            "http://db.internal/hook"
        );
        assert_eq!(config.pipelines[0].sink.config["cost"], "$5 and $$ and ${");
    }

    #[test]
    fn missing_env_var_errors() {
        let err = parse("system_db: ${WALLE_NOPE}\n").unwrap_err();
        assert!(matches!(err, ConfigError::MissingEnv { .. }));
        assert!(err.to_string().contains("WALLE_NOPE"), "{err}");
    }

    #[test]
    fn telemetry_section_parses() {
        let yaml = format!(
            "{MINIMAL}telemetry:
  service_name: walle-eu
  otlp: {{ endpoint: \"http://collector:4317\", protocol: http, export_interval: 5s }}
  traces: {{ sample_ratio: 0.25 }}
  prometheus: {{ listen: \"127.0.0.1:9464\" }}
  sample_interval: 2s
"
        );
        let telemetry = parse(&yaml).unwrap().telemetry.expect("telemetry parsed");
        assert_eq!(telemetry.service_name, "walle-eu");
        assert_eq!(telemetry.traces.sample_ratio, 0.25);
        assert_eq!(telemetry.sample_interval, Duration::from_secs(2));
        let otlp = telemetry.otlp.expect("otlp");
        assert_eq!(otlp.endpoint, "http://collector:4317");
        assert_eq!(otlp.export_interval, Duration::from_secs(5));
        assert_eq!(telemetry.prometheus.unwrap().listen.port(), 9464);
    }

    #[test]
    fn telemetry_omitted_is_none() {
        assert_eq!(parse(MINIMAL).unwrap().telemetry, None);
    }

    #[test]
    fn invalid_telemetry_is_rejected_with_the_rest_of_the_config() {
        let yaml = format!("{MINIMAL}telemetry: {{ traces: {{ sample_ratio: 0.5 }} }}\n");
        let error = parse(&yaml).unwrap_err().to_string();
        assert!(error.contains("sample_ratio"), "{error}");
    }

    #[test]
    fn minimal_is_valid() {
        let config = parse(MINIMAL).unwrap();
        assert_eq!(config.log.partitions, 16);
        assert_eq!(config.pipelines[0].sink.config, serde_json::Value::Null);
    }

    #[test]
    fn unknown_key_rejected() {
        let err = parse(&format!("{MINIMAL}extra: 1\n")).unwrap_err();
        assert!(err.to_string().contains("extra"), "{err}");
        let err =
            parse(&MINIMAL.replace("publication: pub", "publication: pub, nope: 1")).unwrap_err();
        assert!(err.to_string().contains("nope"), "{err}");
    }

    #[test]
    fn pipeline_unknown_source_rejected() {
        let err = parse(&MINIMAL.replace("source: main", "source: other")).unwrap_err();
        assert!(err.to_string().contains("other"), "{err}");
    }

    #[test]
    fn unknown_sink_kind_rejected() {
        let err = parse(&MINIMAL.replace("kind: stdout", "kind: carrier-pigeon")).unwrap_err();
        assert!(err.to_string().contains("carrier-pigeon"), "{err}");
    }

    #[test]
    fn delivery_defaults_to_at_least_once() {
        let config = parse(MINIMAL).unwrap();
        assert_eq!(
            config.pipelines[0].sink.delivery,
            DeliveryGuarantee::AtLeastOnce
        );
    }

    #[test]
    fn exactly_once_rejected_for_webhook() {
        let yaml = MINIMAL.replace(
            "sink: { kind: stdout }",
            "sink: { kind: webhook, delivery: exactly_once, config: { url: 'http://x' } }",
        );
        let err = parse(&yaml).unwrap_err();
        assert_eq!(
            err.to_string(),
            "invalid config: pipeline p1: sink webhook does not support exactly_once"
        );
    }

    #[test]
    fn exactly_once_rejected_for_stdout() {
        let yaml = MINIMAL.replace(
            "sink: { kind: stdout }",
            "sink: { kind: stdout, delivery: exactly_once }",
        );
        let err = parse(&yaml).unwrap_err();
        assert_eq!(
            err.to_string(),
            "invalid config: pipeline p1: sink stdout does not support exactly_once"
        );
    }

    #[test]
    #[cfg(feature = "kafka")]
    fn exactly_once_accepted_for_kafka() {
        let yaml = MINIMAL.replace(
            "sink: { kind: stdout }",
            "sink: { kind: kafka, delivery: exactly_once, \
             config: { brokers: 'k:9092', topic: cdc } }",
        );
        parse(&yaml).expect("kafka lists exactly_once");
    }

    #[test]
    #[cfg(feature = "kafka")]
    fn kafka_pipeline_parses() {
        let yaml = MINIMAL.replace(
            "    sink: { kind: stdout }\n",
            r#"    sink:
      kind: kafka
      delivery: at_least_once
      config:
        brokers: ["k1:9092", "k2:9092"]
        topic: "cdc.{source}.{table}"
        client_id: walle-eu
        acks: all
        compression: zstd
        compression_level: 3
        linger_ms: 10
        message_timeout_ms: 60000
        security:
          sasl: { mechanism: scram_sha_512, username: walle, password: "${KAFKA_PASSWORD}" }
          tls: { ca_file: /etc/ca.pem }
        properties: { "socket.keepalive.enable": "true" }
"#,
        );
        let env = |name: &str| (name == "KAFKA_PASSWORD").then(|| "s3cret$".to_owned());
        let config = Config::parse_with_env(&yaml, env).unwrap();
        let sink = &config.pipelines[0].sink;
        assert_eq!(sink.kind, "kafka");
        assert_eq!(sink.delivery, DeliveryGuarantee::AtLeastOnce);
        assert_eq!(
            sink.config,
            serde_json::json!({
                "brokers": ["k1:9092", "k2:9092"],
                "topic": "cdc.{source}.{table}",
                "client_id": "walle-eu",
                "acks": "all",
                "compression": "zstd",
                "compression_level": 3,
                "linger_ms": 10,
                "message_timeout_ms": 60000,
                "security": {
                    "sasl": {"mechanism": "scram_sha_512", "username": "walle", "password": "s3cret$"},
                    "tls": {"ca_file": "/etc/ca.pem"}
                },
                "properties": {"socket.keepalive.enable": "true"}
            })
        );
        // The sink accepts what reached it.
        walle_sink_kafka::KafkaConfig::from_value(sink.config.clone())
            .unwrap()
            .client_properties()
            .unwrap();
    }

    /// The commented Kafka pipeline in `examples/walle.yaml`, uncommented, is valid and every
    /// typed field it shows reaches the sink.
    #[test]
    #[cfg(feature = "kafka")]
    fn example_kafka_pipeline_is_valid() {
        let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../examples/walle.yaml");
        let example = std::fs::read_to_string(path).unwrap();
        let block: String = example
            .lines()
            .skip_while(|l| *l != "  # - id: users-to-kafka")
            .take_while(|l| l.starts_with("  #"))
            .map(|l| format!("  {}\n", &l[4..]))
            .collect();
        assert!(block.contains("kind: kafka"), "{block}");
        let yaml = MINIMAL.replace(
            "  - id: p1\n    source: main\n    sink: { kind: stdout }\n",
            &block,
        );
        let env = |name: &str| (name == "KAFKA_PASSWORD").then(|| "pw".to_owned());
        let config = Config::parse_with_env(&yaml, env).unwrap();
        let sink = &config.pipelines[0].sink;
        assert_eq!(sink.kind, "kafka");
        let fields: Vec<&str> = sink
            .config
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect();
        assert_eq!(fields.len(), 18, "{fields:?}");
        walle_sink_kafka::KafkaConfig::from_value(sink.config.clone())
            .unwrap()
            .client_properties()
            .unwrap();
    }

    /// The commented exactly_once block of `examples/walle.yaml` parses, is accepted for the
    /// kafka sink, and passes the Kafka sink's own exactly_once validation.
    #[test]
    #[cfg(feature = "kafka")]
    fn example_exactly_once_pipeline_is_valid() {
        let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../examples/walle.yaml");
        let example = std::fs::read_to_string(path).unwrap();
        let block: String = example
            .lines()
            .skip_while(|l| *l != "  # - id: users-to-kafka-eos")
            .take_while(|l| l.starts_with("  #"))
            .map(|l| format!("  {}\n", &l[4..]))
            .collect();
        assert!(block.contains("delivery: exactly_once"), "{block}");
        let yaml = MINIMAL.replace(
            "  - id: p1\n    source: main\n    sink: { kind: stdout }\n",
            &block,
        );
        let config = parse(&yaml).unwrap();
        let sink = &config.pipelines[0].sink;
        assert_eq!(sink.kind, "kafka");
        assert_eq!(sink.delivery, DeliveryGuarantee::ExactlyOnce);
        let kafka = walle_sink_kafka::KafkaConfig::from_value(sink.config.clone()).unwrap();
        assert_eq!(kafka.transactions().offsets_topic, "walle-offsets");
        let props = kafka.transactional_properties("p", 0).unwrap();
        assert_eq!(props["transactional.id"], "walle-p-0");
    }

    #[test]
    fn at_most_once_accepted_for_webhook() {
        let yaml = MINIMAL.replace(
            "sink: { kind: stdout }",
            "sink: { kind: webhook, delivery: at_most_once, config: { url: 'http://x' } }",
        );
        let config = parse(&yaml).unwrap();
        assert_eq!(
            config.pipelines[0].sink.delivery,
            DeliveryGuarantee::AtMostOnce
        );
    }

    #[test]
    fn unknown_delivery_value_rejected() {
        let yaml = MINIMAL.replace(
            "sink: { kind: stdout }",
            "sink: { kind: stdout, delivery: sometimes }",
        );
        let err = parse(&yaml).unwrap_err();
        assert!(err.to_string().contains("sometimes"), "{err}");
    }

    #[test]
    fn zero_partitions_rejected() {
        let err = parse(&format!("{MINIMAL}log: {{ partitions: 0 }}\n")).unwrap_err();
        assert!(err.to_string().contains("partitions"), "{err}");
    }

    #[test]
    fn duplicate_ids_rejected() {
        let dup_source = MINIMAL.replace(
            "pipelines:",
            "  - { id: main, kind: postgres, connection: x, publication: p }\npipelines:",
        );
        assert!(
            parse(&dup_source)
                .unwrap_err()
                .to_string()
                .contains("duplicate source")
        );
        let dup_pipeline =
            format!("{MINIMAL}  - id: p1\n    source: main\n    sink: {{ kind: stdout }}\n");
        assert!(
            parse(&dup_pipeline)
                .unwrap_err()
                .to_string()
                .contains("duplicate pipeline")
        );
    }

    #[test]
    fn source_id_must_fit_etl_rules() {
        let err = parse(&MINIMAL.replace("id: main", "id: Main-1")).unwrap_err();
        assert!(err.to_string().contains("Main-1"), "{err}");
    }
    #[test]
    fn memory_backpressure_omitted_is_off() {
        assert_eq!(parse(MINIMAL).unwrap().sources[0].memory_backpressure, None);
    }

    fn with_backpressure(block: &str) -> String {
        MINIMAL.replace(
            "publication: pub }",
            &format!("publication: pub, memory_backpressure: {block} }}"),
        )
    }

    #[test]
    fn memory_backpressure_block_parsed() {
        let config = parse(&with_backpressure(
            "{ pause_ratio: 0.9, resume_ratio: 0.8 }",
        ))
        .unwrap();
        assert_eq!(
            config.sources[0].memory_backpressure,
            Some(MemoryBackpressureConfig {
                pause_ratio: 0.9,
                resume_ratio: 0.8
            })
        );
    }

    #[test]
    fn memory_backpressure_invalid_ratios_rejected() {
        for block in [
            "{ pause_ratio: 0.0, resume_ratio: 0.0 }",
            "{ pause_ratio: 1.1, resume_ratio: 0.5 }",
            "{ pause_ratio: 0.5, resume_ratio: 0.0 }",
            "{ pause_ratio: 0.5, resume_ratio: -0.1 }",
            "{ pause_ratio: 0.8, resume_ratio: 0.8 }",
            "{ pause_ratio: 0.7, resume_ratio: 0.8 }",
            "{ pause_ratio: .nan, resume_ratio: 0.5 }",
        ] {
            let err = parse(&with_backpressure(block)).unwrap_err();
            assert!(
                err.to_string().contains("memory_backpressure"),
                "{block}: {err}"
            );
        }
    }

    #[test]
    fn memory_backpressure_unknown_field_rejected() {
        let block = "{ pause_ratio: 0.9, resume_ratio: 0.8, extra: 1 }";
        let err = parse(&with_backpressure(block)).unwrap_err();
        assert!(err.to_string().contains("extra"), "{err}");
    }

    fn with_on_failure(block: &str) -> String {
        format!("{MINIMAL}    on_failure: {block}\n")
    }

    #[test]
    fn on_failure_defaults() {
        let config = parse(MINIMAL).unwrap();
        let on_failure = &config.pipelines[0].on_failure;
        assert_eq!(on_failure, &OnFailureConfig::default());
        assert_eq!(FailurePolicy::from(on_failure), FailurePolicy::default());
        // An empty block and empty nested blocks are the defaults too.
        for block in ["{}", "{ retry: {}, limits: {} }"] {
            let config = parse(&with_on_failure(block)).unwrap();
            assert_eq!(config.pipelines[0].on_failure, OnFailureConfig::default());
        }
    }

    #[test]
    fn on_failure_full_block_parses() {
        let config = parse(&with_on_failure(
            "{ retry: { initial: 2s, max: 5m, max_attempts: 7 }, exhausted: skip, \
             limits: { max_messages: 50, max_bytes: 2MiB, max_age: 1h }, discard: old }",
        ))
        .unwrap();
        let policy = FailurePolicy::from(&config.pipelines[0].on_failure);
        assert_eq!(policy.retry.initial, Duration::from_secs(2));
        assert_eq!(policy.retry.max, Duration::from_secs(300));
        assert_eq!(policy.retry.max_attempts, Some(7));
        assert_eq!(policy.exhausted, Exhausted::Skip);
        assert_eq!(policy.limits.max_messages, 50);
        assert_eq!(policy.limits.max_bytes, 2 * 1024 * 1024);
        assert_eq!(policy.limits.max_age, Some(Duration::from_secs(3600)));
        assert_eq!(policy.discard, Discard::Old);
    }

    #[test]
    fn null_max_attempts_and_max_age_mean_unbounded() {
        let config = parse(&with_on_failure(
            "{ retry: { max_attempts: null }, limits: { max_age: null } }",
        ))
        .unwrap();
        let policy = FailurePolicy::from(&config.pipelines[0].on_failure);
        assert_eq!(policy.retry.max_attempts, None);
        assert_eq!(policy.limits.max_age, None);
    }

    #[test]
    fn durations_and_sizes_parse() {
        let config = parse(&with_on_failure(
            "{ retry: { initial: 1s, max: 10m }, limits: { max_bytes: 256MiB, max_age: 7d } }",
        ))
        .unwrap();
        let policy = FailurePolicy::from(&config.pipelines[0].on_failure);
        assert_eq!(policy.retry.initial, Duration::from_secs(1));
        assert_eq!(policy.retry.max, Duration::from_secs(600));
        assert_eq!(policy.limits.max_bytes, 256 * 1024 * 1024);
        assert_eq!(policy.limits.max_age, Some(Duration::from_secs(7 * 86_400)));
        let config = parse(&with_on_failure("{ limits: { max_bytes: 4096 } }")).unwrap();
        assert_eq!(
            config.pipelines[0].on_failure.limits.max_bytes,
            ByteSize::b(4096)
        );
    }

    #[test]
    fn invalid_retry_rejected() {
        for (block, field) in [
            (
                "{ retry: { initial: 0s } }",
                "on_failure.retry.initial must be > 0",
            ),
            (
                "{ retry: { initial: 10s, max: 5s } }",
                "on_failure.retry.max must be >= on_failure.retry.initial",
            ),
            (
                "{ retry: { initial: 1ns } }",
                "on_failure.retry.initial must be >= 10ms",
            ),
            (
                "{ retry: { max: 31d } }",
                "on_failure.retry.max must be <= 30d",
            ),
            (
                "{ limits: { max_age: 0s } }",
                "on_failure.limits.max_age must be > 0",
            ),
            (
                "{ retry: { max_attempts: 0 } }",
                "on_failure.retry.max_attempts must be >= 1",
            ),
            (
                "{ limits: { max_messages: 0 } }",
                "on_failure.limits.max_messages must be >= 1",
            ),
            (
                "{ limits: { max_bytes: 1023 } }",
                "on_failure.limits.max_bytes must be >= 1KiB",
            ),
        ] {
            let err = parse(&with_on_failure(block)).unwrap_err();
            assert_eq!(
                err.to_string(),
                format!("invalid config: pipeline p1: {field}"),
                "{block}"
            );
        }
    }

    #[test]
    fn unparsable_duration_or_size_rejected() {
        for block in [
            "{ retry: { initial: soon } }",
            "{ limits: { max_bytes: lots } }",
            "{ limits: { max_age: -1d } }",
        ] {
            assert!(parse(&with_on_failure(block)).is_err(), "{block}");
        }
    }

    #[test]
    fn unknown_discard_value_rejected() {
        let err = parse(&with_on_failure("{ discard: new }")).unwrap_err();
        assert!(err.to_string().contains("new"), "{err}");
        let err = parse(&with_on_failure("{ exhausted: sometimes }")).unwrap_err();
        assert!(err.to_string().contains("sometimes"), "{err}");
    }

    #[test]
    fn on_failure_unknown_field_rejected() {
        for block in [
            "{ nope: 1 }",
            "{ retry: { nope: 1 } }",
            "{ limits: { nope: 1 } }",
        ] {
            let err = parse(&with_on_failure(block)).unwrap_err();
            assert!(err.to_string().contains("nope"), "{err}");
        }
    }

    #[test]
    fn config_without_new_keys_uses_defaults() {
        let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../examples/walle.yaml");
        let config = Config::load(&path).unwrap();
        assert_eq!(config.sources[0].batch_max_fill, Duration::from_millis(50));
        assert_eq!(config.sources[0].max_in_flight_batches, 1);
        assert_eq!(config.system_db_pool, SystemDbPoolConfig::default());
        assert_eq!(config.system_db_pool.reader_size(16), 20);
        assert_eq!(config.system_db_pool.worker_size(16), 24);
    }

    #[test]
    fn new_keys_parse() {
        let config = parse(
            "
system_db: postgres://sys
system_db_pool: { reader: 7, worker: 9 }
sources:
  - { id: main, kind: postgres, connection: postgres://src, publication: pub, batch_max_fill: 5ms, max_in_flight_batches: 4 }
",
        )
        .unwrap();
        assert_eq!(config.sources[0].batch_max_fill, Duration::from_millis(5));
        assert_eq!(config.sources[0].max_in_flight_batches, 4);
        assert_eq!(config.system_db_pool.reader_size(16), 7);
        assert_eq!(config.system_db_pool.worker_size(16), 9);
    }

    #[test]
    fn batch_max_fill_out_of_range_is_rejected() {
        for bad in ["0ms", "11s"] {
            let yaml = format!(
                "
system_db: postgres://sys
sources:
  - {{ id: main, kind: postgres, connection: postgres://src, publication: pub, batch_max_fill: {bad} }}
"
            );
            let err = parse(&yaml).unwrap_err().to_string();
            assert!(err.contains("sources[0].batch_max_fill"), "{bad}: {err}");
        }
        for ok in ["1ms", "10s"] {
            let yaml = format!(
                "
system_db: postgres://sys
sources:
  - {{ id: main, kind: postgres, connection: postgres://src, publication: pub, batch_max_fill: {ok} }}
"
            );
            parse(&yaml).unwrap();
        }
    }

    #[test]
    fn max_in_flight_batches_out_of_range_is_rejected() {
        let yaml = |n: &str| {
            format!(
                "
system_db: postgres://sys
sources:
  - {{ id: main, kind: postgres, connection: postgres://src, publication: pub }}
  - {{ id: other, kind: postgres, connection: postgres://src, publication: pub, max_in_flight_batches: {n} }}
"
            )
        };
        for bad in ["0", "17"] {
            let err = parse(&yaml(bad)).unwrap_err().to_string();
            assert!(
                err.contains("sources[1].max_in_flight_batches"),
                "{bad}: {err}"
            );
        }
        for ok in ["1", "16"] {
            parse(&yaml(ok)).unwrap();
        }
    }

    #[test]
    fn pool_size_zero_is_rejected() {
        for (key, bad) in [("reader", "0"), ("worker", "0"), ("reader", "1025")] {
            let yaml = format!("system_db: postgres://sys\nsystem_db_pool: {{ {key}: {bad} }}\n");
            let err = parse(&yaml).unwrap_err().to_string();
            assert!(err.contains(&format!("system_db_pool.{key}")), "{err}");
        }
        parse("system_db: postgres://sys\nsystem_db_pool: { reader: 1024 }\n").unwrap();
    }

    #[test]
    fn backfill_knobs_parse_and_validate() {
        let config = parse(
            "
system_db: postgres://sys
sources:
  - id: main
    kind: postgres
    connection: postgres://src
    publication: pub
    initial_snapshot: true
    backfill: { chunk_size: 1000, max_tables: 3, max_pending_chunks: 4, max_rows_per_second: 200, statement_timeout: 90s }
",
        )
        .unwrap();
        let source = &config.sources[0];
        assert!(source.initial_snapshot);
        let backfill = source.backfill_config();
        assert_eq!(backfill.chunk_size, 1000);
        assert_eq!(backfill.max_tables, 3);
        assert_eq!(backfill.max_pending_chunks, 4);
        assert_eq!(backfill.max_rows_per_second, Some(200));
        assert_eq!(backfill.statement_timeout, Duration::from_secs(90));

        let yaml = |knob: &str, value: &str| {
            format!(
                "
system_db: postgres://sys
sources:
  - {{ id: main, kind: postgres, connection: postgres://src, publication: pub }}
  - {{ id: other, kind: postgres, connection: postgres://src, publication: pub, backfill: {{ {knob}: {value} }} }}
"
            )
        };
        for (knob, bad, ok) in [
            ("chunk_size", ["0", "1000001"], ["1", "1000000"]),
            ("max_tables", ["0", "65"], ["1", "64"]),
            ("max_pending_chunks", ["0", "17"], ["1", "16"]),
            ("max_rows_per_second", ["0", "0"], ["1", "1000000"]),
            ("statement_timeout", ["500us", "25h"], ["0", "1ms"]),
            ("statement_timeout", ["1d 1s", "1d 1s"], ["24h", "0s"]),
        ] {
            for bad in bad {
                let err = parse(&yaml(knob, bad)).unwrap_err().to_string();
                assert!(
                    err.contains(&format!("sources[1].backfill.{knob}")),
                    "{knob}={bad}: {err}"
                );
            }
            for ok in ok {
                parse(&yaml(knob, ok)).unwrap();
            }
        }
        parse(&yaml("max_rows_per_second", "null")).unwrap();
        for bad in ["soon", "30"] {
            let err = parse(&yaml("statement_timeout", bad))
                .unwrap_err()
                .to_string();
            assert!(err.contains("backfill.statement_timeout"), "{err}");
        }
        let err = parse(&yaml("chunk", "5")).unwrap_err().to_string();
        assert!(err.contains("chunk"), "{err}");
    }

    #[test]
    fn config_without_backfill_keys_uses_defaults() {
        let config = parse(MINIMAL).unwrap();
        assert!(!config.sources[0].initial_snapshot);
        assert!(!config.pipelines[0].initial_snapshot);
        assert_eq!(
            config.sources[0].backfill_config(),
            walle_source_postgres::BackfillConfig::default()
        );
    }

    #[test]
    fn pipeline_initial_snapshot_needs_its_source() {
        let yaml = |source: &str| {
            format!(
                "
system_db: postgres://sys
sources:
  - {{ id: main, kind: postgres, connection: postgres://src, publication: pub }}
pipelines:
  - {{ id: p1, source: {source}, initial_snapshot: true, sink: {{ kind: stdout }} }}
"
            )
        };
        let config = parse(&yaml("main")).unwrap();
        assert!(config.pipelines[0].initial_snapshot);
        let err = parse(&yaml("gone")).unwrap_err().to_string();
        assert!(err.contains("p1") && err.contains("gone"), "{err}");
    }
}
