//! `walle.yaml`: parsing, `${ENV}` interpolation and validation.

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use bytesize::ByteSize;
use serde::{Deserialize, Deserializer};
use walle_api::config::ApiConfig;
use walle_core::cluster::ClusterMode;
use walle_core::replay::ReplayError;
use walle_core::retention::{BacklogDiscard, BacklogLimits, ReplayLimits};
use walle_core::sink::{DeliveryGuarantee, SinkRegistry};
use walle_core::{Op, RouteField};
use walle_source_postgres::{BackfillConfig, PostgresSourceConfig, ThrottleConfig};
use walle_telemetry::TelemetryConfig;
use walle_transform::{
    ColumnRule, CompileError, EnrichConfig, OnTransformError, TableSelection, Transform,
    TransformConfig,
};
use walle_worker::{Discard, Exhausted, FailurePolicy, ParkLimits, RetryPolicy};

use walle_log_sqlite::SqliteUrl;

use crate::redact::{passwords, redact_url};
use crate::registry::default_sink_registry;

/// `walle.yaml`.
// `Debug` is redacting: see the impl.
#[derive(Clone, PartialEq, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Config {
    /// walle's system DB: the log, etl state, parking, schemas, backfills, audit, instances,
    /// controls and sessions. Either a Postgres connection URL (`postgres://` or
    /// `postgresql://`), or `sqlite:` and a file path for single-container mode: one local file,
    /// created with its directory at the first `walle run` or `walle migrate`.
    /// `sqlite:///var/lib/walle/walle.db` is absolute; `sqlite://walle.db` and `sqlite:walle.db`
    /// are relative to the working directory. A SQLite system DB takes no query parameters, refuses
    /// `sqlite::memory:` (not durable) and `cluster.mode: distributed`, and admits one `walle run`
    /// at a time (a lock on `<file>.lock`).
    pub system_db: String,
    /// The internal log: partitions, retention and default backlog limits.
    #[serde(default)]
    pub log: LogConfig,
    /// The Postgres databases changes are read from.
    #[serde(default)]
    pub sources: Vec<SourceConfig>,
    /// Which changes of a source reach which sink.
    #[serde(default)]
    pub pipelines: Vec<PipelineConfig>,
    /// Metrics and trace export. Omitted: telemetry is off.
    #[serde(default)]
    pub telemetry: Option<TelemetryConfig>,
    /// The internal admin listener: `/livez`, `/readyz` and, with `telemetry.prometheus`,
    /// `/metrics`.
    #[serde(default)]
    pub admin: AdminConfig,
    /// The management API. Omitted: no API listener, whatever the roles.
    #[serde(default)]
    pub api: Option<ApiConfig>,
    /// How long a stop (SIGTERM or SIGINT) may take before the process exits with status 1.
    /// 1s to 10min. A humantime duration, e.g. `30s`.
    #[serde(
        default = "default_shutdown_timeout",
        deserialize_with = "duration",
        serialize_with = "walle_core::config_schema::ser_duration"
    )]
    #[schemars(with = "String")]
    pub shutdown_timeout: Duration,
    /// Connection pool sizes for the system DB. Omitted: sized from `log.partitions`.
    #[serde(default)]
    pub system_db_pool: SystemDbPoolConfig,
    /// Whether a start applies pending system DB migrations (`auto`) or refuses to start with
    /// any pending (`verify`, for `walle migrate` run as a separate step). The environment
    /// variable `WALLE_SYSTEM_DB_MIGRATIONS` (set and non-empty) overrides it.
    #[serde(default)]
    pub system_db_migrations: SystemDbMigrations,
    /// How walle processes sharing this system DB divide the work. Omitted: `mode: single`.
    #[serde(default)]
    pub cluster: Option<ClusterConfig>,
    /// Settings of the pipelines' Python `functions` (the `walle:<version>-python` image).
    #[serde(default)]
    pub python: PythonConfig,
    /// The `${NAME}` values interpolated into this config, masked in its errors.
    #[serde(skip)]
    pub interpolated: Arc<Interpolated>,
    /// The literal session keys written in the file, masked like `interpolated`.
    #[serde(skip)]
    literal_keys: Arc<LiteralKeys>,
}

/// Where the system DB lives, from the scheme of `system_db` (S3).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SystemBackend {
    /// `postgres://` or `postgresql://`.
    Postgres,
    /// `sqlite:`: one local file (single-container mode).
    Sqlite(SqliteUrl),
}

/// The refusal of `cluster.mode: distributed` on a SQLite system DB (S4).
pub const DISTRIBUTED_NEEDS_POSTGRES: &str = "cluster.mode: distributed needs a postgres:// \
     system_db (single-container mode stores the system DB in SQLite)";

/// The startup warning for `system_db_pool` on a SQLite system DB (S4).
const SQLITE_IGNORES_POOL: &str = "system_db_pool is ignored with a sqlite: system_db (one writer \
     connection and a fixed reader pool)";

/// `cluster`: single or distributed mode and the lease timings.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields, default)]
pub struct ClusterConfig {
    /// `single`: every process runs what it is told, with no leases. `distributed`: processes
    /// share the work through leases. All processes on one system DB must use the same mode;
    /// a process refuses to start beside one in the other mode.
    pub mode: ClusterMode,
    /// How long a lease lasts without renewal (3s to 5min). A humantime duration. Used only in
    /// `distributed` mode.
    #[serde(
        deserialize_with = "duration",
        serialize_with = "walle_core::config_schema::ser_duration"
    )]
    #[schemars(with = "String")]
    pub lease_ttl: Duration,
    /// How often a holder renews its leases. `renew_interval * 3` must not exceed `lease_ttl`.
    /// A humantime duration.
    #[serde(
        deserialize_with = "duration",
        serialize_with = "walle_core::config_schema::ser_duration"
    )]
    #[schemars(with = "String")]
    pub renew_interval: Duration,
    /// How long before its lease expires a holder stops acting on it. Must be at least
    /// `lease_ttl / 10`, and leave at least two renewals: `lease_ttl - safety_margin >= 2 *
    /// renew_interval`. A humantime duration.
    #[serde(
        deserialize_with = "duration",
        serialize_with = "walle_core::config_schema::ser_duration"
    )]
    #[schemars(with = "String")]
    pub safety_margin: Duration,
}

impl Default for ClusterConfig {
    fn default() -> Self {
        Self {
            mode: ClusterMode::Single,
            lease_ttl: Duration::from_secs(10),
            renew_interval: Duration::from_secs(2),
            safety_margin: Duration::from_secs(2),
        }
    }
}

impl ClusterConfig {
    const MIN_LEASE_TTL: Duration = Duration::from_secs(3);
    const MAX_LEASE_TTL: Duration = Duration::from_secs(300);

    /// Names the offending field.
    fn validate(&self) -> Result<(), String> {
        if !(Self::MIN_LEASE_TTL..=Self::MAX_LEASE_TTL).contains(&self.lease_ttl) {
            return Err("cluster.lease_ttl must be within 3s and 5min".into());
        }
        if self.renew_interval.is_zero() || self.renew_interval * 3 > self.lease_ttl {
            return Err(
                "cluster.renew_interval must be greater than 0 and at most a third of \
                 cluster.lease_ttl"
                    .into(),
            );
        }
        // The margin absorbs the clock drift and pause a holder may have; a tenth of the ttl
        // is the least that is meaningful.
        if self.safety_margin * 10 < self.lease_ttl {
            return Err(
                "cluster.safety_margin must be at least a tenth of cluster.lease_ttl".into(),
            );
        }
        // A guard lasts `lease_ttl - safety_margin` from each renewal's send: room for two
        // renewals, so one failed or slow renewal does not fence a healthy holder.
        if self
            .lease_ttl
            .checked_sub(self.safety_margin)
            .is_none_or(|guard| guard < self.renew_interval * 2)
        {
            return Err(
                "cluster.safety_margin must leave at least two renewals: cluster.lease_ttl - \
                 cluster.safety_margin must be at least 2 * cluster.renew_interval"
                    .into(),
            );
        }
        Ok(())
    }
}

/// `system_db_migrations`: see [`Config::system_db_migrations`].
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Deserialize, serde::Serialize, schemars::JsonSchema, Default,
)]
#[serde(rename_all = "lowercase")]
pub enum SystemDbMigrations {
    /// A start applies pending migrations.
    #[default]
    Auto,
    /// A start with pending migrations fails; `walle migrate` applies them.
    Verify,
}

impl SystemDbMigrations {
    /// Overrides `system_db_migrations`; an empty value is ignored.
    const ENV: &str = "WALLE_SYSTEM_DB_MIGRATIONS";
}

/// The internal admin listener. Keep its port off public networks.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct AdminConfig {
    /// Serve the admin listener.
    #[serde(default = "default_admin_enabled")]
    pub enabled: bool,
    /// Its address. Two walle processes on one host need distinct ports.
    #[serde(default = "default_admin_listen")]
    pub listen: SocketAddr,
}

impl Default for AdminConfig {
    fn default() -> Self {
        Self {
            enabled: default_admin_enabled(),
            listen: default_admin_listen(),
        }
    }
}

fn default_shutdown_timeout() -> Duration {
    Duration::from_secs(25)
}

fn default_admin_enabled() -> bool {
    true
}

fn default_admin_listen() -> SocketAddr {
    SocketAddr::from(([0, 0, 0, 0], 9464))
}

/// Connections per walle process to the system DB, one pool per role. A role a process does not
/// run opens no connections.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, schemars::JsonSchema, Default)]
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
    /// The management API's queries, its heartbeat, rate sampler and audit writes, and one tail
    /// reader per partition of each source being tailed. Omitted: `log.partitions + 4`.
    #[serde(default)]
    pub api: Option<u32>,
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

    /// The API pool's `max_connections` for a log with `partitions` partitions.
    pub fn api_size(&self, partitions: u32) -> u32 {
        self.api.unwrap_or_else(|| partitions.saturating_add(4))
    }

    fn validate(&self) -> Result<(), String> {
        for (name, size) in [
            ("reader", self.reader),
            ("worker", self.worker),
            ("api", self.api),
        ] {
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

/// `log`: the internal log.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct LogConfig {
    /// Partitions of each source's log namespace; greater than 0. Fixed when the log is
    /// created: a start with another count fails.
    #[serde(default = "LogConfig::default_partitions")]
    pub partitions: u32,
    /// Forget a consumer group whose pipeline no running instance has, after this (1m to 365d);
    /// `null`: never. A humantime duration, e.g. `30s`.
    #[serde(
        default = "LogConfig::default_orphan_grace",
        deserialize_with = "optional_duration",
        serialize_with = "walle_core::config_schema::ser_optional_duration"
    )]
    #[schemars(schema_with = "walle_core::config_schema::optional_duration")]
    pub orphan_grace: Option<Duration>,
    /// How the janitor trims the log.
    #[serde(default)]
    pub retention: RetentionConfig,
    /// The default backlog limits of every consumer group, configured or orphaned, and of a
    /// source's namespace no pipeline reads.
    #[serde(default)]
    pub backlog: BacklogConfig,
    /// Replays of the log.
    #[serde(default)]
    pub replay: ReplayConfig,
}

impl LogConfig {
    const MIN_ORPHAN_GRACE: Duration = Duration::from_secs(60);
    /// A larger grace overflows the RFC 3339 formatting of an orphan's forget time.
    const MAX_ORPHAN_GRACE: Duration = Duration::from_secs(365 * 86_400);

    fn default_partitions() -> u32 {
        16
    }

    #[allow(clippy::unnecessary_wraps)]
    fn default_orphan_grace() -> Option<Duration> {
        Some(Duration::from_secs(24 * 3600))
    }

    /// Names the offending field.
    fn validate(&self) -> Result<(), String> {
        if let Some(grace) = self.orphan_grace
            && !(Self::MIN_ORPHAN_GRACE..=Self::MAX_ORPHAN_GRACE).contains(&grace)
        {
            return Err("log.orphan_grace must be null or within 1m and 365d".into());
        }
        self.retention.validate()?;
        self.backlog.validate("log.backlog")?;
        self.replay.validate()
    }
}

impl Default for LogConfig {
    fn default() -> Self {
        Self {
            partitions: Self::default_partitions(),
            orphan_grace: Self::default_orphan_grace(),
            retention: RetentionConfig::default(),
            backlog: BacklogConfig::default(),
            replay: ReplayConfig::default(),
        }
    }
}

/// `log.retention`: how the janitor trims the log (D1, D3, D11).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields, default)]
pub struct RetentionConfig {
    /// Delivered entries are kept at least this long. At most 365d. A humantime duration, e.g.
    /// `30s`.
    #[serde(
        deserialize_with = "duration",
        serialize_with = "walle_core::config_schema::ser_duration"
    )]
    #[schemars(with = "String")]
    pub keep: Duration,
    /// The janitor's tick, 100ms to 60s. A humantime duration, e.g. `30s`.
    #[serde(
        deserialize_with = "duration",
        serialize_with = "walle_core::config_schema::ser_duration"
    )]
    #[schemars(with = "String")]
    pub interval: Duration,
    /// Batches deleted per partition per tick, at least 100.
    pub batch: u32,
    /// How often the janitor vacuums `log_batches` after trims, 1s to 10min. A humantime
    /// duration, e.g. `30s`.
    #[serde(
        deserialize_with = "duration",
        serialize_with = "walle_core::config_schema::ser_duration"
    )]
    #[schemars(with = "String")]
    pub vacuum_every: Duration,
}

impl Default for RetentionConfig {
    fn default() -> Self {
        Self {
            keep: Duration::ZERO,
            interval: Duration::from_secs(1),
            batch: 5000,
            vacuum_every: Duration::from_secs(5),
        }
    }
}

impl RetentionConfig {
    /// A larger `keep` overflows the interval arithmetic of a Postgres trim.
    const MAX_KEEP: Duration = Duration::from_secs(365 * 86_400);
    const MIN_INTERVAL: Duration = Duration::from_millis(100);
    const MAX_INTERVAL: Duration = Duration::from_secs(60);
    const MIN_BATCH: u32 = 100;
    const MIN_VACUUM_EVERY: Duration = Duration::from_secs(1);
    const MAX_VACUUM_EVERY: Duration = Duration::from_secs(600);

    fn validate(&self) -> Result<(), String> {
        if self.keep > Self::MAX_KEEP {
            return Err("log.retention.keep must be <= 365d".into());
        }
        if !(Self::MIN_INTERVAL..=Self::MAX_INTERVAL).contains(&self.interval) {
            return Err("log.retention.interval must be within 100ms and 60s".into());
        }
        if self.batch < Self::MIN_BATCH {
            return Err("log.retention.batch must be >= 100".into());
        }
        if !(Self::MIN_VACUUM_EVERY..=Self::MAX_VACUUM_EVERY).contains(&self.vacuum_every) {
            return Err("log.retention.vacuum_every must be within 1s and 10min".into());
        }
        Ok(())
    }
}

/// `log.backlog`: the default limits of a consumer group's backlog (D6, D11). `null` is no limit.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields, default)]
pub struct BacklogConfig {
    /// Most changes in a backlog, at least 1. `null`: no limit.
    pub max_messages: Option<u64>,
    /// Most bytes in a backlog, at least 1MiB. `null`: no limit. A byte size, e.g. `512MiB`.
    #[serde(serialize_with = "ser_optional_byte_size")]
    #[schemars(schema_with = "walle_core::config_schema::optional_byte_size")]
    pub max_bytes: Option<ByteSize>,
    /// Oldest change in a backlog, above 0. `null`: no limit. A humantime duration, e.g. `30s`.
    #[serde(
        deserialize_with = "optional_duration",
        serialize_with = "walle_core::config_schema::ser_optional_duration"
    )]
    #[schemars(schema_with = "walle_core::config_schema::optional_duration")]
    pub max_age: Option<Duration>,
    /// What a backlog at a limit does: `block` stops the pipeline's source's reader, `old`
    /// drops the oldest batches. walle never discards new changes.
    #[serde(deserialize_with = "backlog_discard")]
    #[schemars(with = "BacklogDiscard")]
    pub discard: BacklogDiscard,
}

impl Default for BacklogConfig {
    fn default() -> Self {
        Self {
            max_messages: None,
            max_bytes: Some(ByteSize::gib(10)),
            max_age: None,
            discard: BacklogDiscard::Block,
        }
    }
}

/// `log.replay`: replays of the log.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields, default)]
pub struct ReplayConfig {
    /// The most of the log one replay may hold on its own: changes that every pipeline is past
    /// and that are older than `log.retention.keep`, kept only for the replay. A replay above a
    /// limit fails and releases them.
    pub max_backlog: ReplayBacklogConfig,
    /// Partitions one replay reads and delivers at once, at least 1.
    pub parallelism: u32,
    /// Replays of one pipeline that run at once, at least 1, over all instances. The others wait as
    /// `pending`, oldest first. Lowering it stops no replay that is running.
    pub max_running: u32,
}

impl Default for ReplayConfig {
    fn default() -> Self {
        Self {
            max_backlog: ReplayBacklogConfig::default(),
            parallelism: 4,
            max_running: 1,
        }
    }
}

impl ReplayConfig {
    fn validate(&self) -> Result<(), String> {
        for (key, value) in [
            ("parallelism", self.parallelism),
            ("max_running", self.max_running),
        ] {
            if value == 0 {
                return Err(format!("log.replay.{key} must be at least 1"));
            }
        }
        let ReplayBacklogConfig {
            max_messages,
            max_bytes,
        } = self.max_backlog;
        check_backlog("log.replay.max_backlog", max_messages, max_bytes, None)
    }

    /// The limits the janitor holds every replay to.
    pub fn limits(&self) -> ReplayLimits {
        ReplayLimits {
            max_messages: self.max_backlog.max_messages,
            max_bytes: self.max_backlog.max_bytes.map(|bytes| bytes.as_u64()),
        }
    }
}

/// `log.replay.max_backlog`. `null` is no limit. Replays read old changes by design, so there is
/// no age limit.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields, default)]
pub struct ReplayBacklogConfig {
    /// Most changes one replay may hold on its own, at least 1. `null`: no limit.
    pub max_messages: Option<u64>,
    /// Most bytes one replay may hold on its own, at least 1MiB. `null`: no limit. A byte size,
    /// e.g. `512MiB`.
    #[serde(serialize_with = "ser_optional_byte_size")]
    #[schemars(schema_with = "walle_core::config_schema::optional_byte_size")]
    pub max_bytes: Option<ByteSize>,
}

impl Default for ReplayBacklogConfig {
    fn default() -> Self {
        Self {
            max_messages: None,
            max_bytes: Some(ByteSize::gib(10)),
        }
    }
}

/// `pipelines[].backlog`: overrides `log.backlog` field by field. An omitted field inherits; an
/// explicit `null` removes an inherited limit.
// `skip_serializing_if` only keeps the schema from showing a `null` default: an omitted field
// inherits, which is not the same as `null`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, schemars::JsonSchema, Default)]
#[serde(deny_unknown_fields, default)]
pub struct BacklogOverride {
    /// `log.backlog.max_messages` for this pipeline; `null`: no limit.
    #[serde(
        deserialize_with = "set_nullable",
        skip_serializing_if = "Option::is_none"
    )]
    #[schemars(with = "Option<u64>")]
    pub max_messages: Option<Option<u64>>,
    /// `log.backlog.max_bytes` for this pipeline; `null`: no limit. A byte size, e.g. `512MiB`.
    #[serde(
        deserialize_with = "set_nullable",
        skip_serializing_if = "Option::is_none"
    )]
    #[schemars(schema_with = "walle_core::config_schema::optional_byte_size")]
    pub max_bytes: Option<Option<ByteSize>>,
    /// `log.backlog.max_age` for this pipeline; `null`: no limit. A humantime duration, e.g.
    /// `30s`.
    #[serde(
        deserialize_with = "set_nullable_duration",
        skip_serializing_if = "Option::is_none"
    )]
    #[schemars(schema_with = "walle_core::config_schema::optional_duration")]
    pub max_age: Option<Option<Duration>>,
    /// `log.backlog.discard` for this pipeline: `block` or `old`.
    #[serde(
        deserialize_with = "set_discard",
        skip_serializing_if = "Option::is_none"
    )]
    #[schemars(with = "BacklogDiscard")]
    pub discard: Option<BacklogDiscard>,
}

const MIN_BACKLOG_BYTES: ByteSize = ByteSize::mib(1);

fn check_backlog(
    prefix: &str,
    max_messages: Option<u64>,
    max_bytes: Option<ByteSize>,
    max_age: Option<Duration>,
) -> Result<(), String> {
    if max_messages == Some(0) {
        return Err(format!("{prefix}.max_messages must be >= 1"));
    }
    if max_bytes.is_some_and(|bytes| bytes < MIN_BACKLOG_BYTES) {
        return Err(format!("{prefix}.max_bytes must be >= 1MiB"));
    }
    if max_age == Some(Duration::ZERO) {
        return Err(format!("{prefix}.max_age must be > 0"));
    }
    Ok(())
}

impl BacklogConfig {
    fn validate(&self, prefix: &str) -> Result<(), String> {
        check_backlog(prefix, self.max_messages, self.max_bytes, self.max_age)
    }

    fn limits(&self) -> BacklogLimits {
        BacklogLimits {
            max_messages: self.max_messages,
            max_bytes: self.max_bytes.map(|bytes| bytes.as_u64()),
            max_age: self.max_age,
            discard: self.discard,
        }
    }

    /// `self` with every field `over` sets replaced.
    fn merged(&self, over: &BacklogOverride) -> BacklogConfig {
        BacklogConfig {
            max_messages: over.max_messages.unwrap_or(self.max_messages),
            max_bytes: over.max_bytes.unwrap_or(self.max_bytes),
            max_age: over.max_age.unwrap_or(self.max_age),
            discard: over.discard.unwrap_or(self.discard),
        }
    }
}

impl BacklogOverride {
    /// Only the fields set here.
    fn validate(&self) -> Result<(), String> {
        check_backlog(
            "backlog",
            self.max_messages.flatten(),
            self.max_bytes.flatten(),
            self.max_age.flatten(),
        )
    }
}

fn parse_discard(text: &str) -> Result<BacklogDiscard, String> {
    match text {
        "block" => Ok(BacklogDiscard::Block),
        "old" => Ok(BacklogDiscard::Old),
        _ => Err("discard must be block or old (walle never discards new changes)".into()),
    }
}

fn backlog_discard<'de, D: Deserializer<'de>>(deserializer: D) -> Result<BacklogDiscard, D::Error> {
    parse_discard(&String::deserialize(deserializer)?).map_err(serde::de::Error::custom)
}

fn set_discard<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<BacklogDiscard>, D::Error> {
    backlog_discard(deserializer).map(Some)
}

/// A field present in the yaml: `Some(null)` or `Some(value)`.
fn set_nullable<'de, D: Deserializer<'de>, T: Deserialize<'de>>(
    deserializer: D,
) -> Result<Option<Option<T>>, D::Error> {
    Option::<T>::deserialize(deserializer).map(Some)
}

fn set_nullable_duration<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<Option<Duration>>, D::Error> {
    optional_duration(deserializer).map(Some)
}

/// A Postgres database changes are read from, through logical replication.
// `Debug` is redacting: see the impl.
#[derive(Clone, PartialEq, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SourceConfig {
    /// Unique; 1 to 28 lowercase ASCII letters, numbers or underscores. Also names the etl
    /// pipeline (and so the replication slot); keep it stable.
    pub id: String,
    /// The source kind.
    #[schemars(extend("enum" = ["postgres"]))]
    pub kind: String,
    /// The database's connection URL, as a user that may replicate.
    pub connection: String,
    /// The publication whose tables are read.
    pub publication: String,
    /// Pause reading while memory use is high. Omitted: never pause.
    #[serde(default)]
    pub memory_backpressure: Option<MemoryBackpressureConfig>,
    /// Longest a partially filled etl batch waits for more changes (1ms to 10s). A humantime
    /// duration, e.g. `30s`.
    #[serde(
        default = "SourceConfig::default_batch_max_fill",
        deserialize_with = "duration",
        serialize_with = "walle_core::config_schema::ser_duration"
    )]
    #[schemars(with = "String")]
    pub batch_max_fill: Duration,
    /// Most batches whose log emits may be in flight at once (1 to 16). 1 makes each batch
    /// durable before the next one is dispatched.
    #[serde(default = "SourceConfig::default_max_in_flight_batches")]
    pub max_in_flight_batches: u32,
    /// Copy every published table, for every pipeline of this source, the first time the source
    /// starts with this set. Later starts (and later tables) copy nothing.
    #[serde(default)]
    pub initial_snapshot: bool,
    /// `distributed` mode only (ignored in `single`): when this source's replication slot is
    /// still held by a walsender of a previous reader that is no longer alive, terminate that
    /// backend (`pg_terminate_backend`) so the new reader can take the slot at once, instead of
    /// waiting for the source's TCP timeouts. The only action walle ever takes on a source
    /// besides reading it.
    #[serde(default = "SourceConfig::default_takeover_terminate")]
    pub takeover_terminate: bool,
    /// How this source's backfills are paced. Omitted: all defaults.
    #[serde(default)]
    pub backfill: BackfillSettings,
}

/// `backfill:` of a source: how its backfills (initial snapshot and `walle backfill`) are paced.
// Every default equals [`BackfillConfig::default`].
#[derive(Debug, Clone, Copy, PartialEq, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields, default)]
pub struct BackfillSettings {
    /// Most rows per chunk (1 to 1,000,000). The row limit starts at 100 and follows
    /// `chunk_bytes`, up to this cap.
    pub chunk_size: u32,
    /// Bytes a chunk aims at (64KiB to 1GiB): the next chunk's rows are this many bytes at the
    /// size of the rows read so far, so wide rows read fewer, and a chunk stops after the row
    /// that reaches it. A byte size, e.g. `8MiB`.
    #[serde(deserialize_with = "chunk_bytes", serialize_with = "ser_byte_size")]
    #[schemars(schema_with = "walle_core::config_schema::byte_size")]
    pub chunk_bytes: ByteSize,
    /// Tables copied at once (1 to 64).
    pub max_tables: u32,
    /// Chunks of one table between read and durable (1 to 16).
    pub max_pending_chunks: u32,
    /// Rows read per second across the source's tables (at least 1). `null`: unlimited.
    pub max_rows_per_second: Option<u32>,
    /// The `statement_timeout` of each chunk query (`0`, or 1ms to 24h). `0`: no limit. A
    /// humantime duration, e.g. `30s`.
    #[serde(
        deserialize_with = "duration_or_zero",
        serialize_with = "walle_core::config_schema::ser_duration"
    )]
    #[schemars(schema_with = "duration_or_zero_schema")]
    pub statement_timeout: Duration,
    /// Key ranges a table is split into (1 to 64), from its first key column's statistics
    /// (`pg_stats`), when the backfill does not say. `1`: one range. A table without statistics
    /// (never analyzed) is read in one range.
    pub parallelism: u32,
    /// The fewest estimated rows per range (at least 1): a table is split into at most its
    /// estimated rows divided by this.
    pub min_rows_per_range: u64,
    /// Chunk reads in flight at once across this source's tables and ranges (1 to 64), each on
    /// its own source connection, held only while its chunk query runs. At least
    /// `parallelism`. The reader opens one more connection for its own bookkeeping.
    pub max_connections: u32,
    /// How the chunk reads are throttled below `max_connections` from the source's load and
    /// walle's own backlog. Omitted: all defaults (on).
    pub throttle: ThrottleSettings,
}

/// `backfill.throttle:` of a source. Every interval while backfills run, walle reads the signals
/// below and lowers (halves) the chunk reads allowed at once while any is over its limit, pauses
/// them while the source is blocked by `discard: block`, and raises them by one per interval
/// while every signal is under 80 % of its limit. A signal the source role cannot read (without
/// `pg_monitor`) is ignored. `null` turns a signal off.
// Every default equals [`ThrottleConfig::default`].
#[derive(Debug, Clone, Copy, PartialEq, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields, default)]
pub struct ThrottleSettings {
    /// `false`: reads run at `max_connections` and no load signal is read. `yield_to_ddl` is
    /// separate and still applies.
    pub enabled: bool,
    /// How often the signals are read while backfills run (100ms to 10min). A humantime
    /// duration, e.g. `5s`.
    #[serde(
        deserialize_with = "duration",
        serialize_with = "walle_core::config_schema::ser_duration"
    )]
    #[schemars(with = "String")]
    pub interval: Duration,
    /// The most WAL walle's replication slot may be behind the source (at least 1MiB). A byte
    /// size, e.g. `1GiB`.
    #[serde(serialize_with = "ser_optional_byte_size")]
    #[schemars(schema_with = "walle_core::config_schema::optional_byte_size")]
    pub max_slot_lag: Option<ByteSize>,
    /// The most active client sessions of the source database, walle's own excluded (at least
    /// 1). Needs `pg_monitor` to see other roles' sessions.
    pub max_active_backends: Option<u32>,
    /// The most sessions of the source database waiting on a lock (at least 1).
    pub max_lock_waiters: Option<u32>,
    /// The longest an active client query (not walle's) may have run, above 0. Needs
    /// `pg_monitor` to see other roles' queries. A humantime duration, e.g. `5min`.
    #[serde(
        deserialize_with = "optional_duration",
        serialize_with = "walle_core::config_schema::ser_optional_duration"
    )]
    #[schemars(schema_with = "walle_core::config_schema::optional_duration")]
    pub max_query_age: Option<Duration>,
    /// The fullest backlog of this source's `discard: block` pipelines, as a fraction of its
    /// limit (above 0, at most 1): slow down before the backlog stops the source.
    pub max_log_backlog: Option<f64>,
    /// The most replay lag of a physical standby (`pg_stat_replication.replay_lag`), above 0.
    /// Needs `pg_monitor`. A humantime duration, e.g. `30s`.
    #[serde(
        deserialize_with = "optional_duration",
        serialize_with = "walle_core::config_schema::ser_optional_duration"
    )]
    #[schemars(schema_with = "walle_core::config_schema::optional_duration")]
    pub max_replay_lag: Option<Duration>,
    /// Cancel walle's own chunk read when another session waits on a lock it holds (e.g. an
    /// `ALTER TABLE`), and pause the reads for one interval; the chunk is read again after a
    /// backoff. walle never cancels another session. Independent of `enabled`: checked every
    /// `interval` while backfills run, whether or not the reads are throttled.
    pub yield_to_ddl: bool,
}

impl Default for ThrottleSettings {
    fn default() -> Self {
        let defaults = ThrottleConfig::default();
        Self {
            enabled: defaults.enabled,
            interval: defaults.interval,
            max_slot_lag: defaults.max_slot_lag.map(ByteSize::b),
            max_active_backends: defaults.max_active_backends,
            max_lock_waiters: defaults.max_lock_waiters,
            max_query_age: defaults.max_query_age,
            max_log_backlog: defaults.max_log_backlog,
            max_replay_lag: defaults.max_replay_lag,
            yield_to_ddl: defaults.yield_to_ddl,
        }
    }
}

impl ThrottleSettings {
    const MIN_INTERVAL: Duration = Duration::from_millis(100);
    const MAX_INTERVAL: Duration = Duration::from_secs(600);
    const MIN_SLOT_LAG: ByteSize = ByteSize::mib(1);

    /// Names the offending field, without the `sources[n].` prefix.
    fn validate(&self) -> Result<(), String> {
        if !(Self::MIN_INTERVAL..=Self::MAX_INTERVAL).contains(&self.interval) {
            return Err("backfill.throttle.interval must be between 100ms and 10min".into());
        }
        if self
            .max_slot_lag
            .is_some_and(|lag| lag < Self::MIN_SLOT_LAG)
        {
            return Err("backfill.throttle.max_slot_lag must be at least 1MiB (or null)".into());
        }
        for (name, value) in [
            ("max_active_backends", self.max_active_backends),
            ("max_lock_waiters", self.max_lock_waiters),
        ] {
            if value == Some(0) {
                return Err(format!(
                    "backfill.throttle.{name} must be at least 1 (or null)"
                ));
            }
        }
        for (name, value) in [
            ("max_query_age", self.max_query_age),
            ("max_replay_lag", self.max_replay_lag),
        ] {
            if value.is_some_and(|d| d.is_zero()) {
                return Err(format!(
                    "backfill.throttle.{name} must be above 0 (or null)"
                ));
            }
        }
        if self.max_log_backlog.is_some_and(|f| !(f > 0.0 && f <= 1.0)) {
            return Err(
                "backfill.throttle.max_log_backlog must be above 0 and at most 1 (or null)".into(),
            );
        }
        Ok(())
    }

    fn config(&self) -> ThrottleConfig {
        ThrottleConfig {
            enabled: self.enabled,
            interval: self.interval,
            max_slot_lag: self.max_slot_lag.map(|b| b.as_u64()),
            max_active_backends: self.max_active_backends,
            max_lock_waiters: self.max_lock_waiters,
            max_query_age: self.max_query_age,
            max_log_backlog: self.max_log_backlog,
            max_replay_lag: self.max_replay_lag,
            yield_to_ddl: self.yield_to_ddl,
        }
    }
}

impl Default for BackfillSettings {
    fn default() -> Self {
        let defaults = BackfillConfig::default();
        Self {
            chunk_size: defaults.chunk_size,
            chunk_bytes: ByteSize::b(defaults.chunk_bytes),
            max_tables: defaults.max_tables,
            max_pending_chunks: defaults.max_pending_chunks,
            max_rows_per_second: defaults.max_rows_per_second,
            statement_timeout: defaults.statement_timeout,
            parallelism: defaults.parallelism,
            min_rows_per_range: defaults.min_rows_per_range,
            max_connections: defaults.max_connections,
            throttle: ThrottleSettings::default(),
        }
    }
}

impl BackfillSettings {
    const MAX_CHUNK_SIZE: u32 = 1_000_000;
    const MIN_CHUNK_BYTES: ByteSize = ByteSize::kib(64);
    const MAX_CHUNK_BYTES: ByteSize = ByteSize::gib(1);
    const MAX_TABLES: u32 = 64;
    const MAX_PENDING_CHUNKS: u32 = 16;
    const MAX_PARALLELISM: u32 = walle_source_postgres::MAX_BACKFILL_PARALLELISM;
    const MAX_CONNECTIONS: u32 = walle_source_postgres::MAX_BACKFILL_PARALLELISM;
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
            ("parallelism", self.parallelism, Self::MAX_PARALLELISM),
            (
                "max_connections",
                self.max_connections,
                Self::MAX_CONNECTIONS,
            ),
        ];
        for (name, value, max) in ranges {
            if !(1..=max).contains(&value) {
                return Err(format!("backfill.{name} must be in 1..={max}"));
            }
        }
        if !(Self::MIN_CHUNK_BYTES..=Self::MAX_CHUNK_BYTES).contains(&self.chunk_bytes) {
            return Err("backfill.chunk_bytes must be between 64KiB and 1GiB".into());
        }
        if self.parallelism > self.max_connections {
            return Err(format!(
                "backfill.parallelism ({}) must be <= backfill.max_connections ({}): a range reads on a connection of its own",
                self.parallelism, self.max_connections
            ));
        }
        if self.min_rows_per_range == 0 {
            return Err("backfill.min_rows_per_range must be >= 1".into());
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
        self.throttle.validate()
    }
}

impl SourceConfig {
    fn default_takeover_terminate() -> bool {
        true
    }

    /// The backfill manager's config: these knobs, the manager's own timings by default.
    pub fn backfill_config(&self) -> BackfillConfig {
        BackfillConfig {
            chunk_size: self.backfill.chunk_size,
            chunk_bytes: self.backfill.chunk_bytes.as_u64(),
            max_tables: self.backfill.max_tables,
            max_pending_chunks: self.backfill.max_pending_chunks,
            max_rows_per_second: self.backfill.max_rows_per_second,
            statement_timeout: self.backfill.statement_timeout,
            parallelism: self.backfill.parallelism,
            min_rows_per_range: self.backfill.min_rows_per_range,
            max_connections: self.backfill.max_connections,
            throttle: self.backfill.throttle.config(),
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
#[derive(Debug, Clone, Copy, PartialEq, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct MemoryBackpressureConfig {
    /// Pause at this fraction of memory capacity, in (0, 1].
    pub pause_ratio: f32,
    /// Resume below this fraction, in (0, 1] and lower than `pause_ratio`.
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

/// A pipeline: which changes of one source reach one sink, and how.
// `Debug` is redacting: see the impl.
#[derive(Clone, PartialEq, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct PipelineConfig {
    /// Unique; also names the pipeline's consumer group of the log. Sent in the `walle-pipeline`
    /// header of every delivery, so it must not be empty or contain control characters (CR, LF,
    /// tab, NUL, DEL); letters of any script and spaces are fine. `~` is reserved for replays.
    pub id: String,
    /// Id of one of `sources`.
    pub source: String,
    /// Where the changes are delivered.
    pub sink: SinkConfig,
    /// What to do with changes the sink fails to take. Omitted: all defaults.
    #[serde(default)]
    pub on_failure: OnFailureConfig,
    /// Overrides of `log.backlog` for this pipeline, field by field.
    #[serde(default)]
    pub backlog: BacklogOverride,
    /// Copy every published table of `source` to this pipeline only, the first time the source
    /// starts with this set. Later starts copy nothing.
    #[serde(default)]
    pub initial_snapshot: bool,
    /// Tables whose changes reach the sink (schema-qualified globs). Omitted: every table.
    #[serde(default)]
    pub tables: TableSelection,
    /// Ops that reach the sink. Omitted: every op.
    #[serde(default)]
    pub ops: Option<Vec<Op>>,
    /// CEL expression; a change reaches the sink only when it is `true`. Omitted: every change.
    #[serde(default)]
    pub filter: Option<String>,
    /// Column projection: the first rule whose tables match a change applies.
    #[serde(default)]
    pub columns: Vec<ColumnRule>,
    /// Route field (declared by the sink kind) to CEL expression.
    #[serde(default)]
    pub route: BTreeMap<String, String>,
    /// SQL enrichments: per batch, one read-only query each, whose rows are attached to the
    /// changes of the tables it matches under `enriched.<name>`. Omitted: none.
    #[serde(default)]
    pub enrich: Vec<EnrichConfig>,
    /// Python functions, run in list order after the built-ins (`columns`) and before the
    /// route; each receives the previous one's outputs. Needs the `walle:<version>-python`
    /// image (a binary built with the `python` feature). Omitted: none.
    #[serde(default)]
    pub functions: Vec<FunctionConfig>,
    /// What a filter, route or column error does to the change. Omitted: `dead`.
    #[serde(default)]
    pub on_transform_error: OnTransformError,
    /// How this pipeline's Python `functions` run. Omitted: in this process.
    /// Needs `functions`.
    #[serde(default)]
    pub python: Option<PipelinePythonConfig>,
    /// Where replays of this pipeline can go besides its own sink. Omitted: nowhere else.
    #[serde(default)]
    pub replay: PipelineReplayConfig,
    /// `filter` and `route` as written in the file, before `${NAME}` interpolation; `None` for a
    /// pipeline not loaded from YAML (nothing was interpolated). See [`Written`].
    #[serde(skip)]
    pub written: Option<Written>,
    /// The config's interpolated values (see [`Config::interpolated`]), so an error building
    /// this pipeline's sink or transform can be masked.
    #[serde(skip)]
    pub interpolated: Arc<Interpolated>,
}

/// One of `pipelines[].functions`: a Python function decorated `@walle.transform` (one change
/// per call) or `@walle.batch_transform` (a Polars frame per call).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct FunctionConfig {
    /// The `.py` file, absolute or relative to the working directory. Imported once per
    /// process, so one file serves pipelines of one source only.
    #[schemars(with = "String")]
    pub path: PathBuf,
    /// The function's name in the file; also the `function` label of its metrics (`py:<name>`).
    pub function: String,
    /// The longest one call may take, 1ms to 60s; past it walle stops waiting, never uses the
    /// late result and fails the call's changes retryably. A humantime duration.
    #[serde(
        default = "FunctionConfig::default_timeout",
        deserialize_with = "duration",
        serialize_with = "walle_core::config_schema::ser_duration"
    )]
    #[schemars(with = "String")]
    pub timeout: Duration,
    /// A per-change function's row ops (insert, update, delete, read) of its tables that its
    /// parameter type does not declare: `pass` delivers them untouched, `drop` filters them.
    /// Omitted: the function must declare every row op of its tables, or it fails to load.
    #[serde(default)]
    pub undeclared: Option<UndeclaredConfig>,
    /// A batch function's changes holding a value a frame cannot carry (±infinity, numeric NaN,
    /// time 24:00:00): `reject` fails each such change before the call, `allow` passes the cell
    /// as a null listed in `_walle_special`. Unused by a per-change function.
    #[serde(default)]
    pub specials: SpecialsConfig,
}

impl FunctionConfig {
    pub const MIN_TIMEOUT: Duration = Duration::from_millis(1);
    pub const MAX_TIMEOUT: Duration = Duration::from_secs(60);

    fn default_timeout() -> Duration {
        Duration::from_secs(1)
    }

    /// `path:function`, as `walle describe` and `walle check` show it.
    pub fn shown(&self) -> String {
        format!("{}:{}", self.path.display(), self.function)
    }
}

/// `pipelines[].functions[].undeclared`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum UndeclaredConfig {
    /// Delivered untouched by the function.
    Pass,
    /// Filtered out (reason `python`).
    Drop,
}

impl UndeclaredConfig {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Pass => "pass",
            Self::Drop => "drop",
        }
    }
}

/// `pipelines[].functions[].specials`.
// Serialize, so the generated reference shows its default.
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize, serde::Serialize, schemars::JsonSchema,
)]
#[serde(rename_all = "lowercase")]
pub enum SpecialsConfig {
    /// Each change holding one fails before the call, under `on_transform_error`.
    #[default]
    Reject,
    /// The cell is a null listed in the row's `_walle_special`, restored on return.
    Allow,
}

impl SpecialsConfig {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Reject => "reject",
            Self::Allow => "allow",
        }
    }
}

/// `pipelines[].python`: where a pipeline's Python functions run, and the pool's settings.
#[derive(Debug, Clone, PartialEq, Eq, Default, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct PipelinePythonConfig {
    /// Where the functions run. Omitted: `in_process`.
    #[serde(default)]
    pub runtime: PythonRuntime,
    /// Settings of the worker pool. Only with `runtime: process_pool`. Omitted: the defaults.
    #[serde(default)]
    pub pool: Option<PoolConfig>,
}

/// `pipelines[].python.runtime`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum PythonRuntime {
    /// In the walle process, on its Python interpreter.
    #[default]
    InProcess,
    /// In a pool of child processes, so a function that hangs or crashes is killed alone.
    ProcessPool,
}

/// `pipelines[].python.pool`: a process pool's settings.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields, default)]
pub struct PoolConfig {
    /// Child processes, 1 to 64. Omitted: 2.
    pub size: usize,
    /// Most resident memory of one child; past it the child is killed and replaced. A byte
    /// size, e.g. `512MiB`. Omitted: no limit.
    #[serde(serialize_with = "ser_optional_byte_size")]
    #[schemars(schema_with = "walle_core::config_schema::optional_byte_size")]
    pub max_memory: Option<ByteSize>,
}

impl PoolConfig {
    pub const MIN_SIZE: usize = 1;
    pub const MAX_SIZE: usize = 64;
}

impl Default for PoolConfig {
    fn default() -> Self {
        Self {
            size: 2,
            max_memory: None,
        }
    }
}

/// `python`: settings of the pipelines' Python functions.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields, default)]
pub struct PythonConfig {
    /// Per pipeline, the most Python calls abandoned past their timeout whose thread has not
    /// returned yet. At the cap the pipeline halts (degraded) until one returns. At least 1.
    pub max_stuck_calls: usize,
}

impl Default for PythonConfig {
    fn default() -> Self {
        Self { max_stuck_calls: 1 }
    }
}

/// A pipeline's CEL text as written, before `${NAME}` interpolation. `filter` and `route` are
/// compiled interpolated, but shown (by `walle describe`, the API's catalog and the config
/// digest) and quoted in compile errors as written, so a secret interpolated into an expression
/// (e.g. a `route.headers` bearer token) is never shown.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct Written {
    pub filter: Option<String>,
    pub route: BTreeMap<String, String>,
    /// One entry per `columns[]` rule.
    pub columns: Vec<WrittenColumn>,
    /// One entry per `enrich[]` entry.
    pub enrich: Vec<WrittenEnrich>,
}

/// The `query` and `join_on` of one enrichment, as written. Its `dsn` has no entry: it is shown
/// as `<redacted>` always.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct WrittenEnrich {
    pub query: Option<String>,
    pub join_on: Option<String>,
}

impl WrittenEnrich {
    fn of_config(enrich: &EnrichConfig) -> Self {
        Self {
            query: Some(enrich.query.clone()),
            join_on: Some(enrich.join_on.clone()),
        }
    }

    fn of_tree(enrich: &serde_json::Value) -> Self {
        let text = |name: &str| enrich.get(name).and_then(|v| v.as_str()).map(str::to_owned);
        Self {
            query: text("query"),
            join_on: text("join_on"),
        }
    }
}

/// The index `i` of an `enrich[i].join_on` config path.
fn enrich_join_on(path: &str) -> Option<usize> {
    let rest = path.strip_prefix("enrich[")?;
    let (index, rest) = rest.split_once(']')?;
    (rest == ".join_on").then_some(())?;
    index.parse().ok()
}

/// What walle itself says of an enrichment query at start: it quotes nothing of the query.
const OWN_ENRICH_MESSAGES: [&str; 3] = [
    "the query takes exactly one parameter",
    "result has no column ",
    "key holds a NUL character",
];

/// The `compute`, `set`, `drop_if` and `explode` of one column rule, as written. A `hash.key`
/// has no entry: it is shown as `<redacted>` always.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct WrittenColumn {
    pub compute: BTreeMap<String, String>,
    pub set: BTreeMap<String, serde_json::Value>,
    pub drop_if: Option<String>,
    /// The `explode.expr` text.
    pub explode: Option<String>,
}

impl WrittenColumn {
    fn of_rule(rule: &ColumnRule) -> Self {
        Self {
            compute: rule.compute.clone(),
            set: rule.set.clone(),
            drop_if: rule.drop_if.clone(),
            explode: rule.explode.as_ref().map(|e| e.expr.clone()),
        }
    }

    fn of_tree(rule: &serde_json::Value) -> Self {
        let text = |v: &serde_json::Value| v.as_str().map(str::to_owned);
        let object = |name: &str| rule.get(name).and_then(|v| v.as_object());
        Self {
            compute: object("compute")
                .into_iter()
                .flatten()
                .filter_map(|(name, src)| Some((name.clone(), text(src)?)))
                .collect(),
            set: object("set")
                .into_iter()
                .flatten()
                .map(|(name, value)| (name.clone(), value.clone()))
                .collect(),
            drop_if: rule.get("drop_if").and_then(text),
            explode: rule
                .get("explode")
                .and_then(|e| e.get("expr"))
                .and_then(text),
        }
    }
}

/// A column rule's expression field, by its config path (`columns[i].compute.NAME`,
/// `columns[i].drop_if`, `columns[i].explode.expr`).
enum ColumnField {
    Compute(String),
    DropIf,
    Explode,
}

impl ColumnField {
    fn parse(path: &str) -> Option<(usize, Self)> {
        let rest = path.strip_prefix("columns[")?;
        let (index, rest) = rest.split_once(']')?;
        let field = match rest.strip_prefix('.')? {
            "drop_if" => Self::DropIf,
            "explode" | "explode.expr" => Self::Explode,
            other => Self::Compute(other.strip_prefix("compute.")?.to_owned()),
        };
        Some((index.parse().ok()?, field))
    }

    fn of<'a>(&self, column: &'a WrittenColumn) -> Option<&'a str> {
        match self {
            Self::Compute(name) => column.compute.get(name).map(String::as_str),
            Self::DropIf => column.drop_if.as_deref(),
            Self::Explode => column.explode.as_deref(),
        }
    }

    fn of_rule<'a>(&self, rule: &'a ColumnRule) -> Option<&'a str> {
        match self {
            Self::Compute(name) => rule.compute.get(name).map(String::as_str),
            Self::DropIf => rule.drop_if.as_deref(),
            Self::Explode => rule.explode.as_ref().map(|e| e.expr.as_str()),
        }
    }

    /// A one-rule transform holding only `text` in this field, as written.
    fn single(&self, text: &str, used: &ColumnRule) -> TransformConfig {
        let mut rule = ColumnRule {
            tables: vec!["a.b".to_owned()],
            ..ColumnRule::default()
        };
        match self {
            Self::Compute(name) => {
                rule.compute.insert(name.clone(), text.to_owned());
            }
            Self::DropIf => rule.drop_if = Some(text.to_owned()),
            Self::Explode => {
                rule.explode = Some(walle_transform::ExplodeSpec {
                    expr: text.to_owned(),
                    r#as: used
                        .explode
                        .as_ref()
                        .map_or_else(String::new, |e| e.r#as.clone()),
                });
            }
        }
        TransformConfig {
            columns: vec![rule],
            ..TransformConfig::default()
        }
    }

    /// This field's path in a one-rule transform.
    fn path(&self) -> String {
        match self {
            Self::Compute(name) => format!("columns[0].compute.{name}"),
            Self::DropIf => "columns[0].drop_if".to_owned(),
            Self::Explode => "columns[0].explode.expr".to_owned(),
        }
    }
}

impl Written {
    /// The written `filter` and `route` of every pipeline in the uninterpolated config `tree`,
    /// in order.
    fn of_pipelines(tree: &serde_json::Value) -> Vec<Self> {
        let Some(pipelines) = tree.get("pipelines").and_then(|p| p.as_array()) else {
            return Vec::new();
        };
        pipelines
            .iter()
            .map(|pipeline| Written {
                filter: pipeline
                    .get("filter")
                    .and_then(|f| f.as_str())
                    .map(str::to_owned),
                route: pipeline
                    .get("route")
                    .and_then(|r| r.as_object())
                    .into_iter()
                    .flatten()
                    .filter_map(|(name, src)| Some((name.clone(), src.as_str()?.to_owned())))
                    .collect(),
                columns: pipeline
                    .get("columns")
                    .and_then(|c| c.as_array())
                    .into_iter()
                    .flatten()
                    .map(WrittenColumn::of_tree)
                    .collect(),
                enrich: pipeline
                    .get("enrich")
                    .and_then(|e| e.as_array())
                    .into_iter()
                    .flatten()
                    .map(WrittenEnrich::of_tree)
                    .collect(),
            })
            .collect()
    }
}

impl PipelineConfig {
    /// Where this pipeline's Python functions run.
    pub fn python_runtime(&self) -> PythonRuntime {
        self.python.as_ref().map(|p| p.runtime).unwrap_or_default()
    }

    /// This pipeline's pool settings, the defaults when unset.
    pub fn pool(&self) -> PoolConfig {
        self.python
            .as_ref()
            .and_then(|p| p.pool)
            .unwrap_or_default()
    }

    /// `filter` as shown: as written, `${NAME}` references intact.
    pub fn shown_filter(&self) -> Option<&str> {
        match &self.written {
            Some(written) => written.filter.as_deref(),
            None => self.filter.as_deref(),
        }
    }

    /// `route` as shown: as written, `${NAME}` references intact.
    pub fn shown_route(&self) -> &BTreeMap<String, String> {
        match &self.written {
            Some(written) => &written.route,
            None => &self.route,
        }
    }

    /// The column rules' expressions as shown: as written, `${NAME}` references intact.
    pub fn shown_columns(&self) -> Vec<WrittenColumn> {
        match &self.written {
            Some(written) => written.columns.clone(),
            None => self.columns.iter().map(WrittenColumn::of_rule).collect(),
        }
    }

    /// The enrichments' `query` and `join_on` as shown: as written, `${NAME}` references intact.
    pub fn shown_enrich(&self) -> Vec<WrittenEnrich> {
        match &self.written {
            Some(written) => written.enrich.clone(),
            None => self.enrich.iter().map(WrittenEnrich::of_config).collect(),
        }
    }

    /// The message of a start error of enrichment `index` (preparing its query, or reaching its
    /// database) that is safe to show. Its `dsn` (whole, its password and its host) is
    /// `<redacted>` and interpolated values are masked. When its `query` has a `${NAME}`
    /// interpolated, a database message quoting any word of that value is not shown: Postgres
    /// quotes tokens of the query (`syntax error at or near "..."`), which can be part of the
    /// value, so a message naming the references is shown instead.
    pub fn shown_enrich_error(&self, index: usize, message: &str) -> String {
        let mut shown = message.to_owned();
        if let Some(dsn) = self.enrich.get(index).and_then(|e| e.dsn.as_ref()) {
            let dsn = dsn.expose();
            let mut parts = vec![dsn.to_owned()];
            parts.extend(passwords(dsn));
            if let Ok(url) = url::Url::parse(dsn) {
                parts.extend(url.host_str().map(str::to_owned));
            }
            parts.retain(|p| !p.is_empty());
            parts.sort_by_key(|p| std::cmp::Reverse(p.len()));
            for part in parts {
                shown = shown.replace(&part, "<redacted>");
            }
        }
        let used = self.enrich.get(index).map(|e| e.query.as_str());
        let written = self.shown_enrich().get(index).and_then(|e| e.query.clone());
        if let (Some(used), Some(written)) = (used, written)
            && used != written
            && !OWN_ENRICH_MESSAGES.iter().any(|own| shown.starts_with(own))
        {
            let names = std::cell::RefCell::new(Vec::new());
            let _ = interpolate(&written, &|name: &str| {
                names.borrow_mut().push(name.to_owned());
                Some(String::new())
            });
            let names = names.into_inner();
            let word = |c: char| c.is_alphanumeric() || c == '_';
            let in_message: BTreeSet<&str> = shown.split(|c: char| !word(c)).collect();
            // A word under 4 characters is too common to mean the value (`1`, `at`, `id`); the
            // mask below still hides a short value that is a whole token.
            let quotes_a_value = self
                .interpolated
                .0
                .iter()
                .filter(|(name, _)| names.contains(name))
                .flat_map(|(_, value)| value.split(|c: char| !word(c)))
                .any(|w| w.chars().count() >= 4 && in_message.contains(w));
            if quotes_a_value {
                let references: Vec<String> = names.iter().map(|n| format!("${{{n}}}")).collect();
                return format!(
                    "the database's message is not shown: it could quote the value of {}, \
                     interpolated into the query",
                    references.join(", ")
                );
            }
        }
        self.interpolated.mask(shown)
    }

    /// The message of `error` that is safe to show. When the failing expression had a
    /// `${NAME}` interpolated, the compiler's message can quote the value (the whole text, or a
    /// token of it), so the message is that of compiling the expression as written instead or,
    /// when that compiles, one naming the references.
    fn shown_message(&self, error: &CompileError, route_fields: &[RouteField]) -> String {
        let Some(written) = &self.written else {
            return error.message.clone();
        };
        let mut single = TransformConfig::default();
        let mut field = error.field.as_str().to_owned();
        let (used, shown) = match error.field.strip_prefix("route.") {
            Some(name) => {
                let shown = written.route.get(name).map(String::as_str);
                if let Some(shown) = shown {
                    single.route.insert(name.to_owned(), shown.to_owned());
                }
                (self.route.get(name).map(String::as_str), shown)
            }
            None if error.field == "filter" => {
                single.filter = written.filter.clone();
                (self.filter.as_deref(), written.filter.as_deref())
            }
            None => match (
                ColumnField::parse(&error.field),
                enrich_join_on(&error.field),
            ) {
                (Some((i, column)), _) => {
                    let rule = self.columns.get(i);
                    let shown = written.columns.get(i).and_then(|c| column.of(c));
                    if let (Some(rule), Some(shown)) = (rule, shown) {
                        single = column.single(shown, rule);
                        field = column.path();
                    }
                    (rule.and_then(|r| column.of_rule(r)), shown)
                }
                (None, Some(i)) => {
                    let used = self.enrich.get(i);
                    let shown = written.enrich.get(i).and_then(|e| e.join_on.as_deref());
                    if let (Some(used), Some(shown)) = (used, shown) {
                        single.enrich = vec![EnrichConfig {
                            join_on: shown.to_owned(),
                            ..used.clone()
                        }];
                        field = "enrich[0].join_on".to_owned();
                    }
                    (used.map(|e| e.join_on.as_str()), shown)
                }
                (None, None) => return error.message.clone(),
            },
        };
        let (Some(used), Some(shown)) = (used, shown) else {
            return error.message.clone();
        };
        if used == shown {
            return error.message.clone();
        }
        match Transform::compile(&single, route_fields) {
            Err(as_written) if as_written.field == field => as_written.message,
            _ => {
                let names = std::cell::RefCell::new(Vec::new());
                let _ = interpolate(shown, &|name: &str| {
                    names.borrow_mut().push(format!("${{{name}}}"));
                    Some(String::new())
                });
                format!(
                    "does not compile once {} is interpolated (the compiler's message is not \
                     shown: it would quote the value)",
                    names.into_inner().join(", ")
                )
            }
        }
    }

    /// The pipeline's transform fields, as the transform crate takes them.
    pub fn transform_config(&self) -> TransformConfig {
        TransformConfig {
            tables: self.tables.clone(),
            ops: self.ops.clone(),
            filter: self.filter.clone(),
            columns: self.columns.clone(),
            route: self.route.clone(),
            enrich: self.enrich.clone(),
            on_transform_error: self.on_transform_error,
        }
    }

    /// Whether the route sets the sink's record key (`key`, Kafka only): re-keying (T3).
    pub fn rekeys(&self) -> bool {
        self.route.contains_key("key")
    }

    /// The fields `route` sets that take the place of the address in the sink's config.
    pub fn routed_address(&self, registry: &SinkRegistry) -> Vec<String> {
        let fields = registry.address_fields(&self.sink.kind).iter();
        let set = fields.filter(|field| self.route.contains_key(**field));
        set.map(|field| (*field).to_owned()).collect()
    }

    /// Compile the transform against the route fields `registry` declares for the sink kind (a
    /// kind it does not know declares none). An error on an expression always quotes it, as
    /// written: never an interpolated value.
    pub fn compile_transform(&self, registry: &SinkRegistry) -> Result<Transform, CompileError> {
        let route_fields = registry.route_fields(&self.sink.kind).unwrap_or(&[]);
        Transform::compile(&self.transform_config(), route_fields).map_err(|mut error| {
            error.message = self.shown_message(&error, route_fields);
            let expression = match error.field.strip_prefix("route.") {
                Some(name) if route_fields.iter().any(|f| f.name == name) => {
                    self.shown_route().get(name).map(String::as_str)
                }
                Some(_) => None,
                None => match (
                    ColumnField::parse(&error.field),
                    enrich_join_on(&error.field),
                ) {
                    (Some((i, column)), _) => self
                        .written
                        .as_ref()
                        .and_then(|w| w.columns.get(i))
                        .and_then(|c| column.of(c))
                        .or_else(|| self.columns.get(i).and_then(|r| column.of_rule(r))),
                    (None, Some(i)) => self
                        .written
                        .as_ref()
                        .and_then(|w| w.enrich.get(i))
                        .and_then(|e| e.join_on.as_deref())
                        .or_else(|| self.enrich.get(i).map(|e| e.join_on.as_str())),
                    (None, None) => self.shown_filter().filter(|_| error.field == "filter"),
                },
            };
            if let Some(src) = expression {
                let quoted = format!("`{src}`");
                if !error.message.contains(&quoted) {
                    error.message = format!("{quoted}: {}", error.message);
                }
            }
            error
        })
    }
}

/// `on_failure`: retry schedule, dead-letter behaviour and parked-store limits.
// Every default equals the worker's own [`FailurePolicy::default`].
#[derive(Debug, Clone, PartialEq, Deserialize, schemars::JsonSchema, Default)]
#[serde(deny_unknown_fields, default)]
pub struct OnFailureConfig {
    pub retry: RetryConfig,
    pub exhausted: ExhaustedConfig,
    pub limits: LimitsConfig,
    pub discard: DiscardConfig,
}

/// Backoff `initial` doubling up to `max`; after `max_attempts` delivery attempts (the first one
/// included) a change goes dead. `null` or omitted: retry forever.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields, default)]
pub struct RetryConfig {
    /// The first backoff, at least 10ms. A humantime duration, e.g. `30s`.
    #[serde(
        deserialize_with = "duration",
        serialize_with = "walle_core::config_schema::ser_duration"
    )]
    #[schemars(with = "String")]
    pub initial: Duration,
    /// The longest backoff, at least `initial` and at most 30d. A humantime duration, e.g.
    /// `30s`.
    #[serde(
        deserialize_with = "duration",
        serialize_with = "walle_core::config_schema::ser_duration"
    )]
    #[schemars(with = "String")]
    pub max: Duration,
    /// Delivery attempts before a change goes dead, at least 1. `null`: retry forever.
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

/// What a dead change means for its key.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Deserialize, serde::Serialize, schemars::JsonSchema, Default,
)]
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
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields, default)]
pub struct LimitsConfig {
    /// Most parked changes, at least 1.
    pub max_messages: u64,
    /// Most parked bytes, at least 1KiB. A byte size, e.g. `512MiB`.
    #[serde(serialize_with = "ser_byte_size")]
    #[schemars(schema_with = "walle_core::config_schema::byte_size")]
    pub max_bytes: ByteSize,
    /// Dead changes older than this are deleted; above 0. `null`: never. A humantime duration,
    /// e.g. `30s`.
    #[serde(
        deserialize_with = "optional_duration",
        serialize_with = "walle_core::config_schema::ser_optional_duration"
    )]
    #[schemars(schema_with = "walle_core::config_schema::optional_duration")]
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

/// What to do when the parked store's limits are reached.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Deserialize, serde::Serialize, schemars::JsonSchema, Default,
)]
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

/// `backfill.chunk_bytes`: a byte count or text such as `8MiB`.
fn chunk_bytes<'de, D: Deserializer<'de>>(deserializer: D) -> Result<ByteSize, D::Error> {
    ByteSize::deserialize(deserializer)
        .map_err(|e| serde::de::Error::custom(format!("backfill.chunk_bytes: {e}")))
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

/// Serializes `size` in its largest exact binary unit (`10GiB`), for the schema `default` of a
/// byte size field (`ByteSize` itself serializes as `10.0 GiB`).
fn ser_byte_size<S: serde::Serializer>(size: &ByteSize, serializer: S) -> Result<S::Ok, S::Error> {
    let bytes = size.as_u64();
    match [(1 << 30, "GiB"), (1 << 20, "MiB"), (1 << 10, "KiB")]
        .into_iter()
        .find(|(unit, _)| bytes != 0 && bytes.is_multiple_of(*unit))
    {
        Some((unit, name)) => serializer.collect_str(&format_args!("{}{name}", bytes / unit)),
        None => serializer.serialize_u64(bytes),
    }
}

/// [`ser_byte_size`] for an optional size; `None` is `null`.
fn ser_optional_byte_size<S: serde::Serializer>(
    size: &Option<ByteSize>,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    match size {
        Some(size) => ser_byte_size(size, serializer),
        None => serializer.serialize_none(),
    }
}

/// The schema of [`duration_or_zero`]: humantime text, or the number `0`.
fn duration_or_zero_schema(_: &mut schemars::SchemaGenerator) -> schemars::Schema {
    schemars::json_schema!({
        "anyOf": [{ "type": "string" }, { "const": 0 }],
    })
}

fn optional_duration<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<Duration>, D::Error> {
    Option::<String>::deserialize(deserializer)?
        .map(|text| humantime::parse_duration(&text).map_err(serde::de::Error::custom))
        .transpose()
}

/// A pipeline's sink.
// `Debug` is redacting: see the impl.
#[derive(Clone, PartialEq, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SinkConfig {
    /// The sink kind.
    pub kind: String,
    /// The options of the sink kind, handed to its factory as is: see Sinks.
    #[serde(default)]
    pub config: serde_json::Value,
    /// Delivery guarantee the pipeline promises; the sink kind must support it.
    #[serde(default = "SinkConfig::default_delivery")]
    pub delivery: DeliveryGuarantee,
}

/// `pipelines[].replay`: replays of the pipeline.
#[derive(Debug, Clone, PartialEq, Default, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields, default)]
pub struct PipelineReplayConfig {
    /// The sinks a replay can deliver to in place of the pipeline's own, by the name it is started
    /// with. A replay uses the pipeline's current selection, transform and `route`, so the target's
    /// kind must take the fields `route` sets. A replay that is resumed after a restart goes on
    /// with the target as it is configured then; one whose target is gone from the config fails.
    pub targets: BTreeMap<String, ReplayTargetConfig>,
}

/// One of `pipelines[].replay.targets`: a sink.
// `Debug` is redacting: see the impl.
#[derive(Clone, PartialEq, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ReplayTargetConfig {
    /// The sink kind.
    pub kind: String,
    /// The options of the sink kind, as in `sink.config`: see Sinks.
    #[serde(default)]
    pub config: serde_json::Value,
    /// Delivery guarantee of replays to this target; the sink kind must support it. Omitted: the
    /// pipeline's `sink.delivery`.
    #[serde(default)]
    pub delivery: Option<DeliveryGuarantee>,
}

impl PipelineConfig {
    /// This pipeline as a replay to `target` (`None`: the pipeline's own sink) delivers it: with
    /// the target as its sink. [`ReplayError::UnknownTarget`] when the config has no such target.
    /// What starts a replay checks its target with this too.
    pub fn for_replay(&self, target: Option<&str>) -> Result<PipelineConfig, ReplayError> {
        let mut pipeline = self.clone();
        if let Some(name) = target {
            let target = (self.replay.targets.get(name))
                .ok_or_else(|| ReplayError::UnknownTarget(name.to_owned()))?;
            pipeline.sink = SinkConfig {
                kind: target.kind.clone(),
                config: target.config.clone(),
                delivery: target.delivery.unwrap_or(self.sink.delivery),
            };
        }
        Ok(pipeline)
    }

    /// Every replay target, by name, as [`Self::for_replay`] gives it.
    pub fn replay_targets(&self) -> impl Iterator<Item = (&str, PipelineConfig)> {
        self.replay.targets.keys().map(|name| {
            let pipeline = self.for_replay(Some(name)).expect("a configured target");
            (name.as_str(), pipeline)
        })
    }
}

/// Why a sink's kind and delivery are refused.
#[derive(Debug, thiserror::Error)]
enum SinkInvalid {
    #[error("unknown sink kind {kind:?} (known: {known})")]
    UnknownKind { kind: String, known: String },
    #[error("sink {kind} does not support {delivery}")]
    Unsupported {
        kind: String,
        delivery: DeliveryGuarantee,
    },
}

impl SinkConfig {
    /// The kind is registered and supports the delivery: what a pipeline's own sink and each
    /// replay target must pass. The transform, compiled with the route fields the kind takes
    /// ([`PipelineConfig::compile_transform`]), is the other half.
    fn validate(&self, registry: &SinkRegistry) -> Result<(), SinkInvalid> {
        let Some(capabilities) = registry.capabilities(&self.kind) else {
            return Err(SinkInvalid::UnknownKind {
                kind: self.kind.clone(),
                known: registry.kinds().join(", "),
            });
        };
        if !capabilities.guarantees.contains(&self.delivery) {
            return Err(SinkInvalid::Unsupported {
                kind: self.kind.clone(),
                delivery: self.delivery,
            });
        }
        Ok(())
    }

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
    const MIN_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(1);
    const MAX_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(600);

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
        // A literal `api.session.key` is masked in every error, like an interpolated value, and
        // a YAML error is then rendered without its source snippet: the snippet quotes lines
        // around the error, cropped, so a key on a nearby line could show in part.
        let literal_keys = LiteralKeys::of(yaml);
        let mut tree: serde_json::Value = match serde_saphyr::from_str(yaml) {
            Ok(tree) => tree,
            Err(error) if literal_keys.is_empty() => {
                return Err(ConfigError::Parse(error.to_string()));
            }
            Err(error) => {
                let plain = serde_saphyr::options! { with_snippet: false };
                let message = serde_saphyr::from_str_with_options::<serde_json::Value>(yaml, plain)
                    .err()
                    .unwrap_or(error)
                    .to_string();
                return Err(ConfigError::Parse(literal_keys.mask(&message)));
            }
        };
        let written = Written::of_pipelines(&tree);
        let interpolated = std::cell::RefCell::new(Vec::new());
        interpolate_tree(&mut tree, &|name: &str| {
            let value = env(name);
            if let Some(value) = &value {
                interpolated
                    .borrow_mut()
                    .push((name.to_owned(), value.clone()));
            }
            value
        })?;
        let interpolated = Arc::new(Interpolated(interpolated.into_inner()));
        let mut config = Self::from_interpolated(tree, written, &env, &interpolated)
            .map_err(|e| literal_keys.mask_error(interpolated.mask_error(e)))?;
        config.literal_keys = Arc::new(literal_keys);
        Ok(config)
    }

    /// A masker for every log line: the config's interpolated values and literal session keys.
    /// `None` when the config holds nothing to mask, so the plain writer can be used.
    pub fn log_masker(&self) -> Option<LogMasker> {
        let patterns = self.interpolated.patterns();
        let keys = (*self.literal_keys).clone();
        (!patterns.is_empty() || !keys.is_empty()).then_some(LogMasker { patterns, keys })
    }

    /// The rest of [`Self::parse_with_env`], on the interpolated `tree`: every error it returns
    /// is masked by the caller, since any of them can quote an interpolated value.
    fn from_interpolated(
        tree: serde_json::Value,
        written: Vec<Written>,
        env: &impl Fn(&str) -> Option<String>,
        interpolated: &Arc<Interpolated>,
    ) -> Result<Config, ConfigError> {
        let mut config: Config =
            serde_json::from_value(tree).map_err(|e| ConfigError::Parse(e.to_string()))?;
        config.interpolated = Arc::clone(interpolated);
        for (pipeline, written) in config.pipelines.iter_mut().zip(written) {
            pipeline.written = Some(written);
            pipeline.interpolated = Arc::clone(interpolated);
        }
        if let Some(value) = env(SystemDbMigrations::ENV).filter(|v| !v.is_empty()) {
            config.system_db_migrations = match value.as_str() {
                "auto" => SystemDbMigrations::Auto,
                "verify" => SystemDbMigrations::Verify,
                _ => {
                    // The variable is named, its value not echoed.
                    return Err(ConfigError::Invalid(format!(
                        "{} must be auto or verify",
                        SystemDbMigrations::ENV
                    )));
                }
            };
        }
        if let Some(api) = &mut config.api {
            api.apply_env(env)
                .map_err(|e| ConfigError::Invalid(e.to_string()))?;
        }
        config.validate(&default_sink_registry())?;
        Ok(config)
    }

    /// The source of each configured pipeline, by pipeline id: the namespace its consumer group
    /// reads, and the source a `discard: block` limit of it holds (decision N7).
    pub fn pipeline_sources(&self) -> BTreeMap<String, walle_core::SourceId> {
        self.pipelines
            .iter()
            .map(|p| (p.id.clone(), walle_core::SourceId::from(p.source.as_str())))
            .collect()
    }

    /// The limits every group without a configured pipeline gets: `log.backlog`.
    pub fn backlog_limits_default(&self) -> BacklogLimits {
        self.log.backlog.limits()
    }

    /// The effective backlog limits of consumer group `group`: the pipeline of that id's
    /// `backlog` over `log.backlog`; `log.backlog` itself for a group with no pipeline (an
    /// orphan).
    pub fn backlog_limits(&self, group: &str) -> BacklogLimits {
        self.effective_backlog(group).limits()
    }

    /// As [`Config::backlog_limits`], with the pipeline's overrides applied.
    pub fn effective_backlog(&self, group: &str) -> BacklogConfig {
        match self.pipelines.iter().find(|p| p.id == group) {
            Some(pipeline) => self.log.backlog.merged(&pipeline.backlog),
            None => self.log.backlog.clone(),
        }
    }

    /// The system DB's backend, from the scheme of `system_db`.
    pub fn system_backend(&self) -> SystemBackend {
        match SqliteUrl::parse(&self.system_db) {
            Ok(url) => SystemBackend::Sqlite(url),
            // A `sqlite:` URL that does not parse never passes validation.
            Err(_) => SystemBackend::Postgres,
        }
    }

    /// The startup warning for settings a SQLite system DB ignores (`system_db_pool`); `None`
    /// for Postgres or when none is set.
    pub fn ignored_sqlite_settings(&self) -> Option<&'static str> {
        (matches!(self.system_backend(), SystemBackend::Sqlite(_))
            && self.system_db_pool != SystemDbPoolConfig::default())
        .then_some(SQLITE_IGNORES_POOL)
    }

    /// The mode this config runs in; `single` when `cluster` is omitted.
    pub fn cluster_mode(&self) -> ClusterMode {
        self.cluster.map_or(ClusterMode::Single, |c| c.mode)
    }

    /// `cluster` with its defaults filled in.
    pub fn cluster_settings(&self) -> ClusterConfig {
        self.cluster.unwrap_or_default()
    }

    fn validate(&self, registry: &SinkRegistry) -> Result<(), ConfigError> {
        let invalid = |msg: String| Err(ConfigError::Invalid(msg));
        if let Some(why) = self.cluster.and_then(|c| c.validate().err()) {
            return invalid(why);
        }
        if SqliteUrl::is_sqlite(&self.system_db) {
            if let Err(why) = SqliteUrl::parse(&self.system_db) {
                return invalid(why.to_string());
            }
            if self.cluster_mode() == ClusterMode::Distributed {
                return invalid(DISTRIBUTED_NEEDS_POSTGRES.into());
            }
        }
        if self.log.partitions == 0 {
            return invalid("log.partitions must be greater than 0".into());
        }
        if let Err(why) = self.log.validate() {
            return invalid(why);
        }
        if let Err(why) = self.system_db_pool.validate() {
            return invalid(why);
        }
        if let Some(api) = &self.api
            && let Err(why) = api.validate()
        {
            return invalid(why.to_string());
        }
        if let Some(telemetry) = &self.telemetry
            && let Err(why) = telemetry.validate()
        {
            return invalid(why.to_string());
        }
        if !(Self::MIN_SHUTDOWN_TIMEOUT..=Self::MAX_SHUTDOWN_TIMEOUT)
            .contains(&self.shutdown_timeout)
        {
            return invalid("shutdown_timeout must be within 1s and 10min".into());
        }
        if !self.admin.enabled && self.telemetry.as_ref().is_some_and(|t| t.prometheus) {
            return invalid(
                "telemetry.prometheus needs the admin listener (admin.enabled: true)".into(),
            );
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
        let mut pipeline_ids = HashSet::new();
        for pipeline in &self.pipelines {
            if !pipeline_ids.insert(pipeline.id.as_str()) {
                return invalid(format!("duplicate pipeline id {:?}", pipeline.id));
            }
            // Every delivery carries the id in the `walle-pipeline` header, so it must be a valid
            // HTTP and NATS header value: no control characters (CR, LF, tab, NUL, DEL, ...).
            // Non-ASCII letters and spaces are fine.
            if pipeline.id.is_empty() || pipeline.id.chars().any(char::is_control) {
                return invalid(format!(
                    "pipeline id {:?}: must be non-empty and contain no control characters (it is \
                     sent in the walle-pipeline header of every delivery)",
                    pipeline.id
                ));
            }
            // A replay reads the log as consumer group `<pipeline>~<replay id>`.
            if pipeline.id.contains('~') {
                return invalid(format!(
                    "pipeline id {:?}: `~` is reserved for replays",
                    pipeline.id
                ));
            }
            if !source_ids.contains(pipeline.source.as_str()) {
                return invalid(format!(
                    "pipeline {:?}: unknown source {:?}",
                    pipeline.id, pipeline.source
                ));
            }
            match pipeline.sink.validate(registry) {
                Ok(()) => {}
                Err(why @ SinkInvalid::UnknownKind { .. }) => {
                    return invalid(format!("pipeline {:?}: {why}", pipeline.id));
                }
                Err(why) => return invalid(format!("pipeline {}: {why}", pipeline.id)),
            }
            if let Err(why) = pipeline.on_failure.validate() {
                return invalid(format!("pipeline {}: {why}", pipeline.id));
            }
            if let Err(why) = pipeline.backlog.validate() {
                return invalid(format!("pipeline {}: {why}", pipeline.id));
            }
            if let Err(why) = pipeline.compile_transform(registry) {
                return invalid(format!("pipeline {}: {why}", pipeline.id));
            }
            // Never quoted: a `dsn` holds a password.
            for (j, enrich) in pipeline.enrich.iter().enumerate() {
                let dsn = enrich.dsn.as_ref().map(|d| d.expose());
                if dsn.is_some_and(|d| !is_postgres_url(d)) {
                    return invalid(format!(
                        "pipeline {}: enrich[{j}].dsn: must be a postgres:// or postgresql:// URL",
                        pipeline.id
                    ));
                }
            }
        }
        self.validate_replay_targets(registry)?;
        self.validate_functions()
    }

    /// `pipelines[].replay.targets`, each as the pipeline's own sink.
    fn validate_replay_targets(&self, registry: &SinkRegistry) -> Result<(), ConfigError> {
        for (i, pipeline) in self.pipelines.iter().enumerate() {
            for (name, targeted) in pipeline.replay_targets() {
                let invalid = |why: String| {
                    Err(ConfigError::Invalid(format!(
                        "pipelines[{i}].replay.targets.{name}: {why}"
                    )))
                };
                // It is an attribute of metrics and part of what the instances tell each other.
                if name.is_empty() || name.chars().any(char::is_control) {
                    return Err(ConfigError::Invalid(format!(
                        "pipelines[{i}].replay.targets: the name {name:?} must be non-empty and \
                         contain no control characters"
                    )));
                }
                let inherited = pipeline.replay.targets[name].delivery.is_none();
                match targeted.sink.validate(registry) {
                    Ok(()) => {}
                    Err(why @ SinkInvalid::Unsupported { .. }) if inherited => {
                        return invalid(format!(
                            "{why}, the pipeline's delivery; set `delivery` of the target"
                        ));
                    }
                    Err(why) => return invalid(why.to_string()),
                }
                if let Err(why) = targeted.compile_transform(registry) {
                    return invalid(why.to_string());
                }
            }
        }
        Ok(())
    }

    /// `pipelines[].functions` and `python` (plan 16c). Without the `python` feature any
    /// function fails: this binary cannot run Python.
    #[cfg(not(feature = "python"))]
    fn validate_functions(&self) -> Result<(), ConfigError> {
        let needs = |field: &str, i: usize| {
            Err(ConfigError::Invalid(format!(
                "pipelines[{i}].{field} needs the walle python image (walle:{}-python)",
                env!("CARGO_PKG_VERSION")
            )))
        };
        for (i, pipeline) in self.pipelines.iter().enumerate() {
            if !pipeline.functions.is_empty() {
                return needs("functions", i);
            }
            if pipeline.python.is_some() {
                return needs("python", i);
            }
        }
        Ok(())
    }

    /// `pipelines[].functions` and `python` (plan 16c): timeouts in range, a name, and source
    /// ids whose types modules (`walle_types.<source>`, R30) differ.
    #[cfg(feature = "python")]
    fn validate_functions(&self) -> Result<(), ConfigError> {
        let invalid = |msg: String| Err(ConfigError::Invalid(msg));
        if self.python.max_stuck_calls == 0 {
            return invalid("python.max_stuck_calls must be at least 1".into());
        }
        let mut python_sources = BTreeSet::new();
        for (i, pipeline) in self.pipelines.iter().enumerate() {
            if let Some(python) = &pipeline.python {
                if pipeline.functions.is_empty() {
                    return invalid(format!("pipelines[{i}].python needs functions"));
                }
                if let Some(pool) = &python.pool {
                    if python.runtime != PythonRuntime::ProcessPool {
                        return invalid(format!(
                            "pipelines[{i}].python.pool needs runtime: process_pool"
                        ));
                    }
                    if !(PoolConfig::MIN_SIZE..=PoolConfig::MAX_SIZE).contains(&pool.size) {
                        return invalid(format!(
                            "pipelines[{i}].python.pool.size must be within 1 and 64"
                        ));
                    }
                }
            }
            for (j, function) in pipeline.functions.iter().enumerate() {
                if function.function.is_empty() {
                    return invalid(format!("pipelines[{i}].functions[{j}].function is empty"));
                }
                if !(FunctionConfig::MIN_TIMEOUT..=FunctionConfig::MAX_TIMEOUT)
                    .contains(&function.timeout)
                {
                    return invalid(format!(
                        "pipelines[{i}].functions[{j}].timeout must be within 1ms and 60s"
                    ));
                }
            }
            if !pipeline.functions.is_empty() {
                python_sources.insert(pipeline.source.as_str());
            }
        }
        if python_sources.is_empty() {
            return Ok(());
        }
        // Every source's module, not only those with functions: `walle types generate` writes
        // them side by side under `walle_types/`.
        let mut modules: BTreeMap<String, &str> = BTreeMap::new();
        for source in &self.sources {
            let module = walle_python::stubs::module_name(&source.id);
            if let Some(other) = modules.insert(module.clone(), &source.id) {
                return invalid(format!(
                    "sources {other:?} and {:?} both get the Python types module {module}; \
                     rename one",
                    source.id
                ));
            }
        }
        Ok(())
    }
}

/// Whether `url` is a `postgres://` or `postgresql://` URL.
fn is_postgres_url(url: &str) -> bool {
    (url.starts_with("postgres://") || url.starts_with("postgresql://"))
        && url::Url::parse(url).is_ok()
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

// `Debug` of the config never holds a secret: connection strings without their password
// (`redact_url`), no sink config (it holds URLs, headers and passwords), `filter` and `route` as
// written. An interpolated value elsewhere (an id, a path) is not a secret by convention.

impl std::fmt::Debug for Config {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Config")
            .field("system_db", &redact_url(&self.system_db))
            .field("log", &self.log)
            .field("sources", &self.sources)
            .field("pipelines", &self.pipelines)
            .field("telemetry", &self.telemetry)
            .field("admin", &self.admin)
            .field("api", &self.api)
            .field("shutdown_timeout", &self.shutdown_timeout)
            .field("system_db_pool", &self.system_db_pool)
            .field("system_db_migrations", &self.system_db_migrations)
            .field("cluster", &self.cluster)
            .field("python", &self.python)
            .field("interpolated", &self.interpolated)
            .finish()
    }
}

impl std::fmt::Debug for SourceConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SourceConfig")
            .field("id", &self.id)
            .field("kind", &self.kind)
            .field("connection", &redact_url(&self.connection))
            .field("publication", &self.publication)
            .field("memory_backpressure", &self.memory_backpressure)
            .field("batch_max_fill", &self.batch_max_fill)
            .field("max_in_flight_batches", &self.max_in_flight_batches)
            .field("initial_snapshot", &self.initial_snapshot)
            .field("takeover_terminate", &self.takeover_terminate)
            .field("backfill", &self.backfill)
            .finish()
    }
}

impl std::fmt::Debug for PipelineConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PipelineConfig")
            .field("id", &self.id)
            .field("source", &self.source)
            .field("sink", &self.sink)
            .field("on_failure", &self.on_failure)
            .field("backlog", &self.backlog)
            .field("initial_snapshot", &self.initial_snapshot)
            .field("tables", &self.tables)
            .field("ops", &self.ops)
            .field("filter", &self.shown_filter())
            .field("columns", &self.columns)
            .field("route", self.shown_route())
            .field("enrich", &self.enrich)
            .field("functions", &self.functions)
            .field("on_transform_error", &self.on_transform_error)
            .field("python", &self.python)
            .field("replay", &self.replay)
            .finish_non_exhaustive()
    }
}

impl std::fmt::Debug for ReplayTargetConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ReplayTargetConfig")
            .field("kind", &self.kind)
            .field("config", &format_args!("<redacted>"))
            .field("delivery", &self.delivery)
            .finish()
    }
}

impl std::fmt::Debug for SinkConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SinkConfig")
            .field("kind", &self.kind)
            .field("config", &format_args!("<redacted>"))
            .field("delivery", &self.delivery)
            .finish()
    }
}

/// The `${NAME}` values interpolated into a config, as `(name, value)`. An error raised once
/// they are interpolated (parsing a field, validating it, building a sink or transform from it)
/// can quote a value, which can be a secret: [`Interpolated::mask`] shows the reference instead.
/// `Debug` names the references only.
#[derive(Clone, Default, PartialEq)]
pub struct Interpolated(Vec<(String, String)>);

impl std::fmt::Debug for Interpolated {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_list()
            .entries(self.0.iter().map(|(name, _)| name))
            .finish()
    }
}

impl Interpolated {
    /// A value at least this long (in characters) is masked wherever it occurs; a shorter one
    /// wherever it is a whole token (see [`Self::mask`]).
    const MASK_ANYWHERE: usize = 8;

    /// `message` with every interpolated value replaced by its `${NAME}` reference, in one pass
    /// (a reference put in is never matched again; of values matching at one place, the longest
    /// wins). Each value is matched as written, `{:?}`-escaped and percent-encoded (`%20` and
    /// form `+` for a space), since a parser, a `{:?}` or a URL library may echo any of these.
    ///
    /// A value of [`Self::MASK_ANYWHERE`] characters or more is masked wherever it occurs. A
    /// shorter one is masked wherever it is a whole token: not preceded or followed by
    /// `[A-Za-z0-9_]` (a value that starts or ends with another character needs no boundary on
    /// that side), so `abc123` in `http://u:abc123@h` and `5432` in `:5432/` are masked, while
    /// `5432` in `x5432y` is not. Even a 1 to 3 character value is masked this way: a short
    /// secret is still a secret, so this can garble a message (`expected ${ON}`), which is
    /// preferred to showing the value.
    pub fn mask(&self, message: impl Into<String>) -> String {
        let message = message.into();
        let patterns = self.patterns();
        if patterns.is_empty() {
            return message;
        }
        mask_with(&patterns, &message)
    }

    /// Every form of every value, `(form, reference, masked anywhere)`, longest form first.
    fn patterns(&self) -> Vec<Pattern> {
        use percent_encoding::{NON_ALPHANUMERIC, utf8_percent_encode};
        let mut patterns = Vec::new();
        for (name, value) in self.0.iter().filter(|(_, value)| !value.is_empty()) {
            let reference = format!("${{{name}}}");
            let anywhere = value.chars().count() >= Self::MASK_ANYWHERE;
            let quoted = format!("{value:?}");
            let mut forms = vec![
                value.clone(),
                quoted[1..quoted.len() - 1].to_owned(),
                utf8_percent_encode(value, NON_ALPHANUMERIC).to_string(),
                // A URL library may write the escapes in lower case (`%2f`).
                lowercase_escapes(&utf8_percent_encode(value, NON_ALPHANUMERIC).to_string()),
                url::form_urlencoded::byte_serialize(value.as_bytes()).collect(),
                lowercase_escapes(
                    &url::form_urlencoded::byte_serialize(value.as_bytes()).collect::<String>(),
                ),
            ];
            forms.sort();
            forms.dedup();
            patterns.extend(
                forms
                    .into_iter()
                    .map(|form| (form, reference.clone(), anywhere)),
            );
        }
        patterns.sort_by_key(|(form, _, _)| std::cmp::Reverse(form.len()));
        patterns
    }

    /// `error` with its message masked; [`ConfigError::MissingEnv`] names no value.
    fn mask_error(&self, error: ConfigError) -> ConfigError {
        match error {
            ConfigError::Parse(message) => ConfigError::Parse(self.mask(message)),
            ConfigError::Invalid(message) => ConfigError::Invalid(self.mask(message)),
            other => other,
        }
    }
}

/// One masked form of an interpolated value: `(form, reference, masked anywhere)`.
type Pattern = (String, String, bool);

/// `message` with every form in `patterns` (longest first) replaced by its reference, in one pass.
fn mask_with(patterns: &[Pattern], message: &str) -> String {
    let word = |c: char| c.is_ascii_alphanumeric() || c == '_';
    let mut out = String::with_capacity(message.len());
    let mut i = 0;
    'scan: while i < message.len() {
        let rest = &message[i..];
        for (form, reference, anywhere) in patterns {
            if !rest.starts_with(form.as_str()) {
                continue;
            }
            let end = i + form.len();
            if !anywhere {
                let before = message[..i].chars().next_back();
                let after = message[end..].chars().next();
                let starts_word = form.chars().next().is_some_and(word);
                let ends_word = form.chars().next_back().is_some_and(word);
                if (starts_word && before.is_some_and(word))
                    || (ends_word && after.is_some_and(word))
                {
                    continue;
                }
            }
            out.push_str(reference);
            i = end;
            continue 'scan;
        }
        let c = rest.chars().next().expect("i is on a char boundary");
        out.push(c);
        i += c.len_utf8();
    }
    out
}

/// `text` with the hex digits of every `%XX` escape in lower case (`%2F` to `%2f`).
fn lowercase_escapes(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut chars = text.chars();
    while let Some(c) = chars.next() {
        out.push(c);
        if c == '%' {
            for _ in 0..2 {
                if let Some(h) = chars.next() {
                    out.push(h.to_ascii_lowercase());
                }
            }
        }
    }
    out
}

/// Masks every log line: the interpolated values (see [`Interpolated::mask`]) and the literal
/// session keys of a config (see [`LiteralKeys`]). Built once per process by
/// [`Config::log_masker`], so a line costs one scan, not a rebuild of the patterns.
#[derive(Debug)]
pub struct LogMasker {
    patterns: Vec<Pattern>,
    keys: LiteralKeys,
}

impl LogMasker {
    /// `message` with every secret of the config replaced by its reference.
    pub fn mask(&self, message: &str) -> String {
        let masked = match self.patterns.is_empty() {
            true => message.to_owned(),
            false => mask_with(&self.patterns, message),
        };
        match self.keys.is_empty() {
            true => masked,
            false => self.keys.mask(&masked),
        }
    }
}

/// The literal values of `key:` entries in a config's text that look like an `api.session.key`
/// (64 characters or more, not a `${NAME}` reference), masked in the config's errors as
/// `<api.session.key>`. Any long `key:` value is masked, wherever it is: masking too much is
/// harmless, and the text may not even parse.
#[derive(Debug, Default, Clone, PartialEq)]
pub(crate) struct LiteralKeys(Vec<String>);

impl LiteralKeys {
    /// The shortest value masked; a session key is base64 of at least 64 bytes (86 characters).
    const MIN_LEN: usize = 64;

    fn of(yaml: &str) -> Self {
        let mut keys = Vec::new();
        let mut rest = yaml;
        while let Some(at) = rest.find("key:") {
            let before = rest[..at].chars().next_back();
            let after = &rest[at + "key:".len()..];
            rest = after;
            // `key:` itself, not `api_key:` or `monkey:`.
            if before.is_some_and(|c| !(c.is_whitespace() || c == '{' || c == ',')) {
                continue;
            }
            let value = after.trim_start_matches([' ', '\t']);
            let value = match value.chars().next() {
                Some(quote @ ('"' | '\'')) => {
                    let inner = &value[1..];
                    &inner[..inner.find(quote).unwrap_or(inner.len())]
                }
                _ => {
                    let end = value
                        .find(|c: char| c.is_whitespace() || matches!(c, ',' | '}' | '#'))
                        .unwrap_or(value.len());
                    &value[..end]
                }
            };
            if value.chars().count() >= Self::MIN_LEN && !value.starts_with("${") {
                keys.push(value.to_owned());
            }
        }
        keys.sort_by_key(|key| std::cmp::Reverse(key.len()));
        keys.dedup();
        Self(keys)
    }

    fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    fn mask(&self, message: &str) -> String {
        self.0.iter().fold(message.to_owned(), |message, key| {
            message.replace(key.as_str(), "<api.session.key>")
        })
    }

    fn mask_error(&self, error: ConfigError) -> ConfigError {
        match error {
            ConfigError::Parse(message) => ConfigError::Parse(self.mask(&message)),
            ConfigError::Invalid(message) => ConfigError::Invalid(self.mask(&message)),
            other => other,
        }
    }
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

    /// A field that does not parse once `${NAME}` is interpolated: the parser's message quotes
    /// the value as the reference instead (`route` given a string, an unknown variant).
    #[test]
    fn parse_error_never_quotes_an_interpolated_value() {
        for (fields, want) in [
            (
                "    route: \"Bearer ${TOKEN}\"\n",
                "invalid type: string \"Bearer ${TOKEN}\"",
            ),
            (
                "    on_transform_error: \"${TOKEN}\"\n",
                "unknown variant `${TOKEN}`",
            ),
        ] {
            let err = Config::parse_with_env(&with_pipeline_fields(fields), |name| {
                (name == "TOKEN").then(|| "tok-SECRET-\"123".to_owned())
            })
            .unwrap_err();
            assert!(matches!(err, ConfigError::Parse(_)), "{err}");
            let err = err.to_string();
            assert!(!err.contains("SECRET"), "{err}");
            assert!(err.contains(want), "{err}");
        }
    }

    /// A validation error on an interpolated value shows the reference; `Debug` of the config
    /// names the references only.
    #[test]
    fn validate_error_and_debug_never_show_an_interpolated_value() {
        let yaml = MINIMAL.replace("id: main,", "id: \"${TOKEN}\",");
        let err = Config::parse_with_env(&yaml, |name| {
            (name == "TOKEN").then(|| "tok-SECRET-123".to_owned())
        })
        .unwrap_err();
        assert!(matches!(err, ConfigError::Invalid(_)), "{err}");
        let err = err.to_string();
        assert!(!err.contains("SECRET"), "{err}");
        assert!(err.contains("\"${TOKEN}\""), "{err}");

        let yaml = with_pipeline_fields("    filter: \"op != '${TOKEN}'\"\n");
        let config = Config::parse_with_env(&yaml, |name| {
            (name == "TOKEN").then(|| "tok-SECRET-123".to_owned())
        })
        .unwrap();
        assert_eq!(format!("{:?}", config.interpolated), "[\"TOKEN\"]");
        let transform = config.pipelines[0]
            .compile_transform(&default_sink_registry())
            .unwrap();
        let debug = format!("{transform:?}");
        assert!(!debug.contains("SECRET"), "{debug}");
    }

    /// A value of 8 characters or more is masked wherever it occurs; a shorter one wherever it
    /// is a whole token (not inside a longer word), quoted or not.
    #[test]
    fn mask_short_values_as_whole_tokens() {
        let interpolated = Interpolated(vec![
            ("PORT".into(), "5432".into()),
            ("ON".into(), "true".into()),
            ("PW".into(), "abc123".into()),
            ("LONG".into(), "longer-secret".into()),
        ]);
        for (message, want) in [
            ("http://u:abc123@h", "http://u:${PW}@h"),
            ("?k=abc123", "?k=${PW}"),
            ("abc123", "${PW}"),
            ("x5432y and xabc123", "x5432y and xabc123"),
            ("host:5432/db", "host:${PORT}/db"),
            (
                "unknown variant `true`, port \"5432\"",
                "unknown variant `${ON}`, port \"${PORT}\"",
            ),
            ("url x:longer-secretly@h", "url x:${LONG}ly@h"),
        ] {
            assert_eq!(interpolated.mask(message), want, "{message}");
        }
    }

    /// One pass: a reference already put in is never matched again by a later value, and of
    /// overlapping values the longest wins.
    #[test]
    fn mask_is_one_pass() {
        let interpolated = Interpolated(vec![
            ("TOKEN".into(), "abcdefgh12".into()),
            ("X".into(), "TOKEN".into()),
            ("T".into(), "tok-SECRET-123".into()),
            ("S".into(), "SECRET".into()),
        ]);
        assert_eq!(interpolated.mask("abcdefgh12"), "${TOKEN}");
        assert_eq!(
            interpolated.mask("x tok-SECRET-123 y SECRET, TOKEN"),
            "x ${T} y ${S}, ${X}"
        );
    }

    /// The percent-encoded and `{:?}`-escaped forms of a value are masked too.
    #[test]
    fn mask_encoded_forms() {
        let interpolated = Interpolated(vec![("PW".into(), "p@ss/w\"rd x".into())]);
        for message in [
            "p@ss/w\"rd x",
            "\"p@ss/w\\\"rd x\"",
            "postgres://u:p%40ss%2Fw%22rd%20x@h",
            "q=p%40ss%2Fw%22rd+x",
        ] {
            let masked = interpolated.mask(message);
            assert!(!masked.contains("ss"), "{message}: {masked}");
            assert!(masked.contains("${PW}"), "{message}: {masked}");
        }
    }

    /// A URL library may write percent-escapes in lower case.
    #[test]
    fn mask_lowercase_percent_encoding() {
        let interpolated = Interpolated(vec![("PW".into(), "p@ss/word".into())]);
        for message in ["p%40ss%2fword", "p%40ss%2Fword"] {
            let masked = interpolated.mask(message);
            assert_eq!(masked, "${PW}", "{message}");
        }
        // Form encoding, too.
        let form = Interpolated(vec![("PW".into(), "a@b/c d".into())]);
        assert_eq!(form.mask("a%40b%2fc+d"), "${PW}");
    }

    /// `Debug` of a config holds no secret: connection strings without passwords, no sink
    /// config, expressions as written.
    #[test]
    fn debug_redacts_secrets() {
        let yaml = "
system_db: postgres://u:${PW}@db/sys
sources:
  - { id: main, kind: postgres, connection: 'postgres://r:${PW}@src/app', publication: pub }
pipelines:
  - id: p1
    source: main
    sink: { kind: webhook, config: { url: 'http://x/?k=${PW}', headers: { a: 'literal-SECRET' } } }
    filter: \"op != '${PW}'\"
";
        let config = Config::parse_with_env(yaml, |name| {
            (name == "PW").then(|| "tok-SECRET-123".to_owned())
        })
        .unwrap();
        for debug in [format!("{config:?}"), format!("{config:#?}")] {
            assert!(!debug.contains("SECRET"), "{debug}");
            assert!(debug.contains("postgres://u@db/sys"), "{debug}");
            assert!(debug.contains("postgres://r@src/app"), "{debug}");
            assert!(debug.contains("${PW}"), "{debug}");
            assert!(debug.contains("webhook"), "{debug}");
        }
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
  prometheus: true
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
        assert!(telemetry.prometheus);
    }

    #[test]
    fn shutdown_timeout_default_and_bounds() {
        assert_eq!(
            parse(MINIMAL).unwrap().shutdown_timeout,
            Duration::from_secs(25)
        );
        for ok in ["1s", "10min", "90s"] {
            let config = parse(&format!("{MINIMAL}shutdown_timeout: {ok}\n")).unwrap();
            assert_eq!(
                config.shutdown_timeout,
                humantime::parse_duration(ok).unwrap()
            );
        }
        for bad in ["999ms", "0s", "601s", "11min"] {
            let error = parse(&format!("{MINIMAL}shutdown_timeout: {bad}\n")).unwrap_err();
            assert_eq!(
                error.to_string(),
                "invalid config: shutdown_timeout must be within 1s and 10min",
                "{bad}"
            );
        }
    }

    #[test]
    fn admin_defaults() {
        let admin = parse(MINIMAL).unwrap().admin;
        assert!(admin.enabled);
        assert_eq!(admin.listen, "0.0.0.0:9464".parse().unwrap());
    }

    #[test]
    fn admin_listen_parses() {
        let config = parse(&format!(
            "{MINIMAL}admin: {{ listen: \"127.0.0.1:9000\" }}\n"
        ))
        .unwrap();
        assert!(config.admin.enabled);
        assert_eq!(config.admin.listen, "127.0.0.1:9000".parse().unwrap());
    }

    #[test]
    fn admin_disabled() {
        let config = parse(&format!("{MINIMAL}admin: {{ enabled: false }}\n")).unwrap();
        assert!(!config.admin.enabled);
    }

    #[test]
    fn prometheus_needs_admin() {
        let yaml =
            format!("{MINIMAL}admin: {{ enabled: false }}\ntelemetry: {{ prometheus: true }}\n");
        let error = parse(&yaml).unwrap_err();
        assert!(matches!(error, ConfigError::Invalid(_)), "{error}");
        assert_eq!(
            error.to_string(),
            "invalid config: telemetry.prometheus needs the admin listener (admin.enabled: true)"
        );
        let yaml = format!("{MINIMAL}telemetry: {{ prometheus: true }}\n");
        assert!(parse(&yaml).unwrap().telemetry.unwrap().prometheus);
    }

    #[test]
    fn api_section_parses() {
        let config = parse(&format!(
            "{MINIMAL}api: {{ listen: \"127.0.0.1:9000\" }}\nsystem_db_pool: {{ api: 2 }}\n"
        ))
        .unwrap();
        let api = config.api.unwrap();
        assert_eq!(api.listen, "127.0.0.1:9000".parse().unwrap());
        assert_eq!(api.auth.methods, [walle_api::config::AuthMethod::None]);
        assert_eq!(config.system_db_pool.api_size(16), 2);
        // `walle check` reports a section that does not validate.
        let error = parse(&format!("{MINIMAL}api: {{ listen: \"0.0.0.0:8464\" }}\n")).unwrap_err();
        assert!(matches!(error, ConfigError::Invalid(_)), "{error}");
        assert!(error.to_string().contains("api.listen"), "{error}");
        let env = |name: &str| (name == "WALLE_API_AUTH").then(|| "tokens".to_owned());
        let error = Config::parse_with_env(
            &format!("{MINIMAL}api: {{ listen: \"0.0.0.0:8464\" }}\n"),
            env,
        )
        .unwrap_err();
        assert!(error.to_string().contains("api.auth.tokens"), "{error}");
        let (_, hash) = walle_api::auth::tokens::generate("ci").unwrap();
        let config = Config::parse_with_env(
            &format!(
                "{MINIMAL}api: {{ listen: \"0.0.0.0:8464\", auth: {{ tokens: [{{ id: ci, hash: \
                 \"{hash}\", role: viewer }}] }} }}\n"
            ),
            env,
        )
        .unwrap();
        assert_eq!(
            config.api.unwrap().auth.methods,
            [walle_api::config::AuthMethod::Tokens]
        );
    }

    /// A literal `api.session.key` never shows in a config error: not in a validation or
    /// deserialization error, and not in a YAML error's source snippet.
    #[test]
    fn literal_session_key_is_masked_in_errors() {
        let key = walle_api::config::SessionKey::generate().unwrap();
        let leaks = |error: &ConfigError| {
            let text = error.to_string();
            assert!(!text.contains(&key), "{text}");
            // Nor a cropped part of it.
            assert!(!text.contains(&key[10..40]), "{text}");
        };
        // A bad idle_timeout on the line after the key.
        let yaml =
            format!("{MINIMAL}api:\n  session:\n    key: \"{key}\"\n    idle_timeout: soon\n");
        let error = parse(&yaml).unwrap_err();
        assert!(matches!(error, ConfigError::Parse(_)), "{error}");
        leaks(&error);
        // Valid, but failing validation (idle longer than max).
        let yaml = format!(
            "{MINIMAL}api:\n  session:\n    key: {key}\n    idle_timeout: 2h\n    max_age: 1h\n"
        );
        let error = parse(&yaml).unwrap_err();
        assert!(
            error.to_string().contains("api.session.idle_timeout"),
            "{error}"
        );
        leaks(&error);
        // A YAML syntax error right after the key: the error is rendered without a snippet.
        let yaml = format!("{MINIMAL}api:\n  session:\n    key: {key}\n   bad: [\n");
        let error = parse(&yaml).unwrap_err();
        leaks(&error);
        // A flow mapping, and a too-short key echoed by nothing.
        let yaml = format!("{MINIMAL}api: {{ session: {{ key: \"{key}\", nope: 1 }} }}\n");
        let error = parse(&yaml).unwrap_err();
        assert!(error.to_string().contains("nope"), "{error}");
        leaks(&error);
        // A literal key loads.
        let config = parse(&format!("{MINIMAL}api:\n  session:\n    key: {key}\n")).unwrap();
        assert!(config.api.unwrap().session.is_some());
        // Without a literal key, a YAML error keeps its snippet.
        let error = parse(&format!("{MINIMAL}api:\n  bad: [\n")).unwrap_err();
        assert!(error.to_string().contains("-->"), "{error}");
    }

    #[test]
    fn literal_keys_are_found_as_written() {
        let long = "A".repeat(86);
        for yaml in [
            format!("key: {long}"),
            format!("  key: \"{long}\" # c"),
            format!("x: {{ key: '{long}', y: 1 }}"),
            format!("x: {{a: 1,key: {long}}}"),
        ] {
            assert_eq!(
                LiteralKeys::of(&yaml).0,
                std::slice::from_ref(&long),
                "{yaml}"
            );
        }
        for yaml in [
            format!("api_key: {long}"),
            "key: ${WALLE_API_SESSION_KEY}".to_owned(),
            "key: short".to_owned(),
        ] {
            assert!(LiteralKeys::of(&yaml).is_empty(), "{yaml}");
        }
        let keys = LiteralKeys::of(&format!("key: {long}"));
        assert_eq!(keys.mask(&format!("a {long} b")), "a <api.session.key> b");
    }

    #[test]
    fn api_section_absent_is_none() {
        let config = parse(MINIMAL).unwrap();
        assert_eq!(config.api, None);
        assert_eq!(config.system_db_pool.api_size(1), 5);
        assert_eq!(config.system_db_pool.api_size(16), 20);
        assert!(parse(&format!("{MINIMAL}system_db_pool: {{ api: 0 }}\n")).is_err());
    }

    #[test]
    fn old_prometheus_map_is_rejected() {
        let yaml =
            format!("{MINIMAL}telemetry: {{ prometheus: {{ listen: \"0.0.0.0:9464\" }} }}\n");
        assert!(matches!(parse(&yaml).unwrap_err(), ConfigError::Parse(_)));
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
    fn cluster_defaults_to_single() {
        let config = parse(MINIMAL).unwrap();
        assert!(config.cluster.is_none());
        assert_eq!(
            config.cluster_mode(),
            walle_core::cluster::ClusterMode::Single
        );
        let settings = config.cluster_settings();
        assert_eq!(settings.lease_ttl, Duration::from_secs(10));
        assert_eq!(settings.renew_interval, Duration::from_secs(2));
        assert_eq!(settings.safety_margin, Duration::from_secs(2));
        let config = parse(&format!("{MINIMAL}cluster: {{ mode: distributed }}\n")).unwrap();
        assert_eq!(
            config.cluster_mode(),
            walle_core::cluster::ClusterMode::Distributed
        );
    }

    #[test]
    fn cluster_rejects_renew_interval_too_long() {
        // 4s * 3 > 10s
        let err = parse(&format!("{MINIMAL}cluster: {{ renew_interval: 4s }}\n"))
            .unwrap_err()
            .to_string();
        assert!(err.contains("cluster.renew_interval"), "{err}");
        // 3s * 3 <= 10s is fine
        parse(&format!("{MINIMAL}cluster: {{ renew_interval: 3s }}\n")).unwrap();
    }

    #[test]
    fn cluster_rejects_safety_margin_too_large() {
        // lease_ttl - safety_margin must be at least 2 * renew_interval = 4s.
        for margin in ["7s", "10s", "11s"] {
            let err = parse(&format!(
                "{MINIMAL}cluster: {{ safety_margin: {margin} }}\n"
            ))
            .unwrap_err()
            .to_string();
            assert!(err.contains("cluster.safety_margin"), "{err}");
            assert!(err.contains("two renewals"), "{err}");
        }
        parse(&format!("{MINIMAL}cluster: {{ safety_margin: 6s }}\n")).unwrap();
    }

    #[test]
    fn cluster_rejects_safety_margin_too_small() {
        // At least lease_ttl / 10 = 1s.
        let err = parse(&format!("{MINIMAL}cluster: {{ safety_margin: 999ms }}\n"))
            .unwrap_err()
            .to_string();
        assert!(err.contains("a tenth of cluster.lease_ttl"), "{err}");
        parse(&format!("{MINIMAL}cluster: {{ safety_margin: 1s }}\n")).unwrap();
        let err = parse(&format!(
            "{MINIMAL}cluster: {{ lease_ttl: 60s, renew_interval: 5s, safety_margin: 5s }}\n"
        ))
        .unwrap_err()
        .to_string();
        assert!(err.contains("a tenth"), "{err}");
        parse(&format!(
            "{MINIMAL}cluster: {{ lease_ttl: 60s, renew_interval: 5s, safety_margin: 6s }}\n"
        ))
        .unwrap();
    }

    #[test]
    fn cluster_rejects_lease_ttl_out_of_range() {
        for ttl in ["2s", "6min"] {
            let err = parse(&format!(
                "{MINIMAL}cluster: {{ lease_ttl: {ttl}, renew_interval: 500ms, safety_margin: 0s }}\n"
            ))
            .unwrap_err()
            .to_string();
            assert!(err.contains("cluster.lease_ttl"), "{err}");
        }
    }

    #[test]
    fn cluster_rejects_unknown_mode_and_key() {
        assert!(parse(&format!("{MINIMAL}cluster: {{ mode: ring }}\n")).is_err());
        assert!(parse(&format!("{MINIMAL}cluster: {{ nope: 1 }}\n")).is_err());
    }

    #[test]
    fn takeover_terminate_defaults_true() {
        let config = parse(MINIMAL).unwrap();
        assert!(config.sources[0].takeover_terminate);
        let off = MINIMAL.replace(
            "publication: pub",
            "publication: pub, takeover_terminate: false",
        );
        assert!(!parse(&off).unwrap().sources[0].takeover_terminate);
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
            .map(|l| format!("  {}\n", l.get(4..).unwrap_or("")))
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
            .map(|l| format!("  {}\n", l.get(4..).unwrap_or("")))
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

    /// The commented NATS pipelines in `examples/walle.yaml`, uncommented, are valid and every
    /// typed field they show reaches the sink.
    #[test]
    #[cfg(feature = "nats")]
    fn example_nats_pipeline_is_valid() {
        let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../examples/walle.yaml");
        let example = std::fs::read_to_string(path).unwrap();
        let block = |id: &str| -> String {
            example
                .lines()
                .skip_while(|l| *l != format!("  # - id: {id}"))
                .take_while(|l| l.starts_with("  #"))
                .map(|l| format!("  {}\n", l.get(4..).unwrap_or("")))
                .collect()
        };
        let env = |name: &str| (name == "NATS_PASSWORD").then(|| "pw".to_owned());
        let parse_block = |id: &str| {
            let block = block(id);
            assert!(block.contains("kind: nats"), "{block}");
            let yaml = MINIMAL.replace(
                "  - id: p1\n    source: main\n    sink: { kind: stdout }\n",
                &block,
            );
            Config::parse_with_env(&yaml, env).unwrap()
        };

        let config = parse_block("users-to-nats");
        let sink = &config.pipelines[0].sink;
        assert_eq!(sink.kind, "nats");
        assert_eq!(sink.delivery, DeliveryGuarantee::AtLeastOnce);
        let fields: Vec<&str> = sink
            .config
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect();
        assert_eq!(fields.len(), 9, "{fields:?}");
        let nats = walle_sink_nats::NatsConfig::from_value(sink.config.clone()).unwrap();
        assert_eq!(nats.max_in_flight, 1024);
        assert!(nats.auth.is_some() && nats.tls.is_some());

        let config = parse_block("users-to-nats-eos");
        let sink = &config.pipelines[0].sink;
        assert_eq!(sink.delivery, DeliveryGuarantee::ExactlyOnce);
        let nats = walle_sink_nats::NatsConfig::from_value(sink.config.clone()).unwrap();
        assert_eq!(nats.transactions().offsets_prefix, "walle.offsets");
        default_sink_registry()
            .build_transactional("nats", "users-to-nats-eos", sink.config.clone())
            .expect("the example builds");
    }

    /// The commented `block` of pipeline `id` in `examples/walle.yaml`, uncommented, in a config
    /// that holds only it, with `${AWS_EXTERNAL_ID}` and `${REDIS_PASSWORD}` set.
    #[cfg(any(feature = "sqs", feature = "sns", feature = "redis"))]
    fn example_pipeline(id: &str, kind: &str) -> Config {
        let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../examples/walle.yaml");
        let example = std::fs::read_to_string(path).unwrap();
        let block: String = example
            .lines()
            .skip_while(|l| *l != format!("  # - id: {id}"))
            .take_while(|l| l.starts_with("  #"))
            .map(|l| format!("  {}\n", l.get(4..).unwrap_or("")))
            .collect();
        assert!(block.contains(&format!("kind: {kind}")), "{block}");
        let yaml = MINIMAL.replace(
            "  - id: p1\n    source: main\n    sink: { kind: stdout }\n",
            &block,
        );
        let env = |name: &str| match name {
            "AWS_EXTERNAL_ID" => Some("xid".to_owned()),
            "REDIS_PASSWORD" => Some("pw".to_owned()),
            _ => None,
        };
        Config::parse_with_env(&yaml, env).unwrap()
    }

    #[cfg(any(feature = "sqs", feature = "sns", feature = "redis"))]
    fn field_count(sink: &SinkConfig) -> usize {
        sink.config.as_object().unwrap().len()
    }

    /// The commented SQS pipeline in `examples/walle.yaml` is valid and every field it shows
    /// reaches the sink.
    #[test]
    #[cfg(feature = "sqs")]
    fn example_sqs_pipeline_is_valid() {
        let config = example_pipeline("users-to-sqs", "sqs");
        let sink = &config.pipelines[0].sink;
        assert_eq!(sink.kind, "sqs");
        assert_eq!(sink.delivery, DeliveryGuarantee::AtLeastOnce);
        assert_eq!(field_count(sink), 9, "{:?}", sink.config);
        let sqs = walle_sink_aws::SqsConfig::from_value(sink.config.clone()).unwrap();
        assert!(sqs.queue_url.ends_with("/users.fifo"));
        assert_eq!(sqs.max_message_bytes, 1_048_576);
        assert_eq!(sqs.aws.max_in_flight, 16);
        assert_eq!(sqs.aws.region.as_deref(), Some("us-east-1"));
        let role = sqs.aws.auth.unwrap().assume_role.unwrap();
        assert_eq!(role.external_id.as_deref(), Some("xid"));
        assert_eq!(role.duration_s, 3600);
    }

    #[test]
    #[cfg(feature = "sns")]
    fn example_sns_pipeline_is_valid() {
        let config = example_pipeline("users-to-sns", "sns");
        let sink = &config.pipelines[0].sink;
        assert_eq!(sink.kind, "sns");
        assert_eq!(field_count(sink), 2, "{:?}", sink.config);
        let sns = walle_sink_aws::SnsConfig::from_value(sink.config.clone()).unwrap();
        assert!(sns.topic_arn.ends_with(":users.fifo"));
        assert_eq!(sns.max_message_bytes, 262_144);
    }

    #[test]
    #[cfg(feature = "redis")]
    fn example_redis_pipeline_is_valid() {
        let config = example_pipeline("users-to-redis", "redis");
        let sink = &config.pipelines[0].sink;
        assert_eq!(sink.kind, "redis");
        assert_eq!(field_count(sink), 10, "{:?}", sink.config);
        let redis = walle_sink_redis::RedisConfig::from_value(sink.config.clone()).unwrap();
        assert_eq!(redis.max_pipeline, 1000);
        assert_eq!(redis.max_len, Some(1_000_000));
        assert!(redis.auth.is_some() && redis.tls.is_some());
        assert!(redis.wait_aof.is_some_and(|w| w.local));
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
    fn pipeline_id_with_tilde_is_rejected() {
        for bad in ["a~b", "p~rp-1", r#""~""#] {
            let err = parse(&MINIMAL.replace("id: p1", &format!("id: {bad}"))).unwrap_err();
            let id = bad.trim_matches('"');
            assert_eq!(
                err.to_string(),
                format!("invalid config: pipeline id {id:?}: `~` is reserved for replays")
            );
        }
    }

    #[test]
    fn pipeline_ids_must_be_valid_header_values() {
        let with_id = |id: &str| MINIMAL.replace("id: p1", &format!("id: {id}"));
        for bad in [
            r#""a\nb""#,
            r#""a\rb""#,
            r#""a\tb""#,
            r#""a\u0000b""#,
            r#""a\u007fb""#,
            r#""""#,
        ] {
            let err = parse(&with_id(bad)).unwrap_err().to_string();
            assert!(
                err.contains("pipeline id") && err.contains("control characters"),
                "{bad}: {err}"
            );
        }
        for good in ["commandes-é", r#""my orders""#, "注文", "p1"] {
            let config = parse(&with_id(good)).unwrap_or_else(|e| panic!("{good}: {e}"));
            assert!(!config.pipelines[0].id.is_empty());
        }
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
    backfill: { chunk_size: 1000, max_tables: 3, max_pending_chunks: 4, max_rows_per_second: 200, statement_timeout: 90s, parallelism: 4, min_rows_per_range: 5000, max_connections: 6 }
",
        )
        .unwrap();
        let source = &config.sources[0];
        assert!(source.initial_snapshot);
        let backfill = source.backfill_config();
        assert_eq!(backfill.chunk_size, 1000);
        assert_eq!(backfill.chunk_bytes, 8 * 1024 * 1024);
        assert_eq!(backfill.max_tables, 3);
        assert_eq!(backfill.max_pending_chunks, 4);
        assert_eq!(backfill.max_rows_per_second, Some(200));
        assert_eq!(backfill.statement_timeout, Duration::from_secs(90));
        assert_eq!(backfill.parallelism, 4);
        assert_eq!(backfill.min_rows_per_range, 5000);
        assert_eq!(backfill.max_connections, 6);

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
            ("parallelism", ["0", "5"], ["1", "4"]),
            ("max_connections", ["0", "65"], ["4", "64"]),
            (
                "min_rows_per_range",
                ["0", "0"],
                ["1", "18446744073709551615"],
            ),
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
        // Each range reads on a connection of its own: parallelism fits the source's budget.
        parse(&yaml("parallelism", "8, max_connections: 8")).unwrap();
        let err = parse(&yaml("parallelism", "8, max_connections: 4"))
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("sources[1].backfill.parallelism") && err.contains("max_connections"),
            "{err}"
        );
        let sized = |value: &str| {
            parse(&yaml("chunk_bytes", value))
                .map(|config| config.sources[1].backfill_config().chunk_bytes)
        };
        assert_eq!(sized("8MiB").unwrap(), 8 << 20);
        assert_eq!(sized("1048576").unwrap(), 1 << 20);
        assert_eq!(sized("64KiB").unwrap(), 64 << 10);
        assert_eq!(sized("1GiB").unwrap(), 1 << 30);
        for bad in [
            "65535", "64KiB1", "1025MiB", "2GiB", "0", "lots", "-1", "\"\"",
        ] {
            let err = sized(bad).unwrap_err().to_string();
            assert!(err.contains("backfill.chunk_bytes"), "{bad}: {err}");
        }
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
    fn backfill_throttle_parses_and_validates() {
        let yaml = |throttle: &str| {
            format!(
                "
system_db: postgres://sys
sources:
  - {{ id: main, kind: postgres, connection: postgres://src, publication: pub }}
  - {{ id: other, kind: postgres, connection: postgres://src, publication: pub, backfill: {{ throttle: {{ {throttle} }} }} }}
"
            )
        };
        let defaults = parse(MINIMAL).unwrap().sources[0]
            .backfill_config()
            .throttle;
        assert_eq!(defaults, ThrottleConfig::default());
        assert!(defaults.enabled && defaults.yield_to_ddl);
        assert_eq!(defaults.interval, Duration::from_secs(5));
        assert_eq!(defaults.max_slot_lag, Some(1 << 30));
        assert_eq!(defaults.max_lock_waiters, Some(5));
        assert_eq!(defaults.max_log_backlog, Some(0.5));
        assert_eq!(
            (
                defaults.max_active_backends,
                defaults.max_query_age,
                defaults.max_replay_lag
            ),
            (None, None, None)
        );

        let config = parse(&yaml(
            "enabled: true, interval: 2s, max_slot_lag: 256MiB, max_active_backends: 40, \
             max_lock_waiters: null, max_query_age: 5min, max_log_backlog: 0.75, \
             max_replay_lag: 30s, yield_to_ddl: false",
        ))
        .unwrap();
        let throttle = config.sources[1].backfill_config().throttle;
        assert_eq!(
            throttle,
            ThrottleConfig {
                enabled: true,
                interval: Duration::from_secs(2),
                max_slot_lag: Some(256 << 20),
                max_active_backends: Some(40),
                max_lock_waiters: None,
                max_query_age: Some(Duration::from_secs(300)),
                max_log_backlog: Some(0.75),
                max_replay_lag: Some(Duration::from_secs(30)),
                yield_to_ddl: false,
            }
        );
        let off = parse(&yaml("enabled: false")).unwrap().sources[1]
            .backfill_config()
            .throttle;
        assert!(!off.enabled);
        assert!(off.yield_to_ddl, "yielding is a setting of its own");
        let neither = parse(&yaml("enabled: false, yield_to_ddl: false"))
            .unwrap()
            .sources[1]
            .backfill_config()
            .throttle;
        assert!(!neither.enabled && !neither.yield_to_ddl);
        for (bad, field) in [
            ("interval: 50ms", "interval"),
            ("interval: 11min", "interval"),
            ("max_slot_lag: 1KiB", "max_slot_lag"),
            ("max_active_backends: 0", "max_active_backends"),
            ("max_lock_waiters: 0", "max_lock_waiters"),
            ("max_query_age: 0s", "max_query_age"),
            ("max_replay_lag: 0s", "max_replay_lag"),
            ("max_log_backlog: 0", "max_log_backlog"),
            ("max_log_backlog: 1.5", "max_log_backlog"),
        ] {
            let err = parse(&yaml(bad)).unwrap_err().to_string();
            assert!(
                err.contains(&format!("sources[1].backfill.throttle.{field}")),
                "{bad}: {err}"
            );
        }
        let err = parse(&yaml("signals: 3")).unwrap_err().to_string();
        assert!(err.contains("signals"), "{err}");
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

    fn with_pipeline_fields(fields: &str) -> String {
        format!("{MINIMAL}{fields}")
    }

    #[test]
    fn transform_fields_omitted_are_the_identity() {
        let config = parse(MINIMAL).unwrap();
        assert_eq!(
            config.pipelines[0].transform_config(),
            TransformConfig::default()
        );
    }

    #[test]
    fn transform_fields_parse() {
        let config = parse(&with_pipeline_fields(
            "    tables: { include: [public.users, \"sales.*\"], exclude: [\"public.*_audit\"] }
    ops: [insert, update, read]
    filter: \"op == 'read' || after.n > 5\"
    columns:
      - { tables: [public.users], exclude: [secret], rename: { email: email_address } }
    on_transform_error: skip
",
        ))
        .unwrap();
        let transform = config.pipelines[0].transform_config();
        assert_eq!(
            transform.tables.include,
            Some(vec!["public.users".to_owned(), "sales.*".to_owned()])
        );
        assert_eq!(transform.tables.exclude, vec!["public.*_audit".to_owned()]);
        assert_eq!(transform.ops, Some(vec![Op::Insert, Op::Update, Op::Read]));
        assert_eq!(
            transform.filter.as_deref(),
            Some("op == 'read' || after.n > 5")
        );
        assert_eq!(transform.columns.len(), 1);
        assert_eq!(transform.columns[0].exclude, vec!["secret".to_owned()]);
        assert_eq!(transform.columns[0].rename["email"], "email_address");
        assert!(transform.route.is_empty());
        assert_eq!(transform.on_transform_error, OnTransformError::Skip);
    }

    #[cfg(feature = "kafka")]
    const BUILTINS: &str = "    columns:
      - tables: [public.orders]
        name: orders-shape
        compute: { total: \"after.price * after.qty\" }
        cast: { qty: int }
        mask: { card: { keep_last: 4 } }
        hash: { columns: [email], key: \"${HASH_KEY}\" }
        set: { source_system: billing, version: 2 }
        drop_if: \"after.test == true\"
        explode: { expr: \"after.lines\", as: line }
    route: { key: \"string(after.customer_id)\" }
";

    #[cfg(feature = "kafka")]
    fn kafka_builtins(env: impl Fn(&str) -> Option<String>) -> Result<Config, ConfigError> {
        let yaml = with_pipeline_fields(BUILTINS).replace(
            "sink: { kind: stdout }",
            "sink: { kind: kafka, config: { brokers: 'k:9092', topic: cdc } }",
        );
        Config::parse_with_env(&yaml, env)
    }

    #[test]
    #[cfg(feature = "kafka")]
    fn parses_builtins() {
        use walle_transform::{CastType, ExplodeSpec, MaskSpec};
        let config =
            kafka_builtins(|name| (name == "HASH_KEY").then(|| "0123456789abcdef-key".to_owned()))
                .unwrap();
        let transform = config.pipelines[0].transform_config();
        let rule = &transform.columns[0];
        assert_eq!(rule.name.as_deref(), Some("orders-shape"));
        assert_eq!(rule.compute["total"], "after.price * after.qty");
        assert_eq!(rule.cast["qty"], CastType::Int);
        assert_eq!(
            rule.mask["card"],
            MaskSpec {
                keep_first: 0,
                keep_last: 4
            }
        );
        let hash = rule.hash.as_ref().unwrap();
        assert_eq!(hash.columns, vec!["email".to_owned()]);
        assert_eq!(hash.key.expose(), "0123456789abcdef-key");
        assert_eq!(rule.set["source_system"], serde_json::json!("billing"));
        assert_eq!(rule.set["version"], serde_json::json!(2));
        assert_eq!(rule.drop_if.as_deref(), Some("after.test == true"));
        assert_eq!(
            rule.explode,
            Some(ExplodeSpec {
                expr: "after.lines".to_owned(),
                r#as: "line".to_owned()
            })
        );
        assert_eq!(transform.route["key"], "string(after.customer_id)");
        assert!(config.pipelines[0].rekeys());
        // Compiles, too.
        config.pipelines[0]
            .compile_transform(&default_sink_registry())
            .unwrap();
    }

    /// The interpolated hash key must be set: an unset `${HASH_KEY}` stops startup.
    #[test]
    #[cfg(feature = "kafka")]
    fn builtins_need_the_hash_key_set() {
        let err = kafka_builtins(no_env).unwrap_err().to_string();
        assert!(err.contains("HASH_KEY"), "{err}");
    }

    /// Compile errors of `compute`, `drop_if` and `explode` quote the expression as written,
    /// never an interpolated value, even when the value is what breaks it.
    #[test]
    fn column_compile_errors_never_quote_an_interpolated_value() {
        for (rule, field, values) in [
            (
                "compute: { c: \"after.x == '${TOKEN}' &&\" }",
                "columns[0].compute.c",
                &["tok-secret-1"][..],
            ),
            // The value itself breaks the expression.
            (
                "compute: { c: \"after.x == '${TOKEN}'\" }",
                "columns[0].compute.c",
                &["tok'secret-1"][..],
            ),
            (
                "drop_if: \"${TOKEN} == 1\"",
                "columns[0].drop_if",
                &["nope_secret_1"][..],
            ),
            (
                "explode: { expr: \"after.l + '${TOKEN}' +\", as: e }",
                "columns[0].explode.expr",
                &["tok-secret-1"][..],
            ),
        ] {
            for value in values {
                let yaml = with_pipeline_fields(&format!(
                    "    columns: [{{ tables: [public.t], {rule} }}]\n"
                ));
                let err = Config::parse_with_env(&yaml, |name| {
                    (name == "TOKEN").then(|| (*value).to_owned())
                })
                .unwrap_err()
                .to_string();
                assert!(
                    err.starts_with(&format!("invalid config: pipeline p1: {field}: ")),
                    "{err}"
                );
                assert!(err.contains("${TOKEN}"), "{err}");
                assert!(!err.contains("secret"), "{err}");
            }
        }
    }

    /// `PipelineConfig`'s `Debug` includes `columns`: names only.
    #[test]
    fn pipeline_debug_never_prints_column_expressions() {
        let yaml = with_pipeline_fields(
            "    columns:
      - tables: [public.t]
        compute: { c: \"'${TOKEN}'\" }
        set: { s: \"${TOKEN}\" }
        drop_if: \"after.x == '${TOKEN}'\"
        hash: { columns: [h], key: \"${TOKEN}-0123456789abcdef\" }
",
        );
        let config = Config::parse_with_env(&yaml, |name| {
            (name == "TOKEN").then(|| "tok-SECRET-1".to_owned())
        })
        .unwrap();
        let shown = format!("{:?}", config.pipelines[0]);
        assert!(!shown.contains("SECRET"), "{shown}");
        assert!(
            shown.contains("\"c\"") && shown.contains("\"s\""),
            "{shown}"
        );
    }

    const ENRICH: &str = "    enrich:
      - name: customer
        tables: [public.orders, \"sales.*\"]
        query: \"SELECT id, name, plan FROM customers WHERE id = ANY($1::int8[])\"
        key: id
        join_on: \"after != null ? after.customer_id : (before != null ? before.customer_id : null)\"
        required: true
        dsn: \"postgres://reader:${DB_PASS}@replica.internal:5432/app\"
        timeout: 2s
        max_connections: 8
";

    fn db_pass(name: &str) -> Option<String> {
        (name == "DB_PASS").then(|| "pass-for-tests".to_owned())
    }

    /// Every `enrich` field parses; `dsn` is interpolated, and never shown by `Debug`.
    #[test]
    fn parses_enrich() {
        let config = Config::parse_with_env(&with_pipeline_fields(ENRICH), db_pass).unwrap();
        let pipeline = &config.pipelines[0];
        let transform = pipeline.transform_config();
        assert_eq!(transform.enrich, pipeline.enrich);
        let [enrich] = &pipeline.enrich[..] else {
            panic!("{:?}", pipeline.enrich);
        };
        assert_eq!(enrich.name, "customer");
        assert_eq!(enrich.tables, ["public.orders", "sales.*"]);
        assert_eq!(
            enrich.query,
            "SELECT id, name, plan FROM customers WHERE id = ANY($1::int8[])"
        );
        assert_eq!(enrich.key, "id");
        assert_eq!(
            enrich.join_on,
            "after != null ? after.customer_id : (before != null ? before.customer_id : null)"
        );
        assert!(enrich.required);
        assert_eq!(
            enrich.dsn.as_ref().map(|d| d.expose()),
            Some("postgres://reader:pass-for-tests@replica.internal:5432/app")
        );
        assert_eq!(enrich.timeout, Duration::from_secs(2));
        assert_eq!(enrich.max_connections, 8);
        // As written.
        assert_eq!(
            pipeline.shown_enrich(),
            vec![WrittenEnrich {
                query: Some(enrich.query.clone()),
                join_on: Some(enrich.join_on.clone()),
            }]
        );
        pipeline
            .compile_transform(&default_sink_registry())
            .unwrap();
        let shown = format!("{config:?}");
        assert!(!shown.contains("pass-for-tests"), "{shown}");
        assert!(!shown.contains("replica.internal"), "{shown}");
        assert!(shown.contains("customer"), "{shown}");
        // The defaults.
        let minimal = "    enrich:
      - { name: c, tables: [public.o], query: \"SELECT 1 AS id\", key: id, join_on: after.c }
";
        let config = parse(&with_pipeline_fields(minimal)).unwrap();
        let enrich = &config.pipelines[0].enrich[0];
        assert!(!enrich.required);
        assert_eq!(enrich.dsn, None);
        assert_eq!(enrich.timeout, Duration::from_secs(5));
        assert_eq!(enrich.max_connections, 4);
    }

    /// A `dsn` must be a Postgres URL; the error never quotes it.
    #[test]
    fn enrich_dsn_must_be_a_postgres_url() {
        for dsn in [
            "mysql://reader:${DB_PASS}@replica.internal/app",
            "replica.internal ${DB_PASS}",
        ] {
            let yaml = with_pipeline_fields(&ENRICH.replace(
                "postgres://reader:${DB_PASS}@replica.internal:5432/app",
                dsn,
            ));
            let err = Config::parse_with_env(&yaml, db_pass)
                .unwrap_err()
                .to_string();
            assert_eq!(
                err,
                "invalid config: pipeline p1: enrich[0].dsn: must be a postgres:// or \
                 postgresql:// URL"
            );
        }
        let yaml = with_pipeline_fields(&ENRICH.replace("postgres://", "postgresql://"));
        Config::parse_with_env(&yaml, db_pass).unwrap();
    }

    const FUNCTIONS: &str = "    functions:
      - path: functions/orders.py
        function: tag_order
        timeout: 250ms
        undeclared: drop
      - { path: /opt/f/totals.py, function: totals, specials: allow }
";

    /// Every `functions` field parses, with its defaults. Deserialized without validation, so
    /// it runs in every build (a build without `python` refuses functions at validation).
    #[test]
    fn parses_functions() {
        let tree: serde_json::Value =
            serde_saphyr::from_str(&with_pipeline_fields(FUNCTIONS)).unwrap();
        let pipeline: PipelineConfig =
            serde_json::from_value(tree["pipelines"][0].clone()).unwrap();
        assert_eq!(
            pipeline.functions,
            [
                FunctionConfig {
                    path: "functions/orders.py".into(),
                    function: "tag_order".into(),
                    timeout: Duration::from_millis(250),
                    undeclared: Some(UndeclaredConfig::Drop),
                    specials: SpecialsConfig::Reject,
                },
                FunctionConfig {
                    path: "/opt/f/totals.py".into(),
                    function: "totals".into(),
                    timeout: Duration::from_secs(1),
                    undeclared: None,
                    specials: SpecialsConfig::Allow,
                },
            ]
        );
        assert_eq!(
            pipeline.functions[0].shown(),
            "functions/orders.py:tag_order"
        );
        let bad = with_pipeline_fields(&FUNCTIONS.replace("drop", "keep"));
        let tree: serde_json::Value = serde_saphyr::from_str(&bad).unwrap();
        let err = serde_json::from_value::<PipelineConfig>(tree["pipelines"][0].clone())
            .unwrap_err()
            .to_string();
        assert!(err.contains("unknown variant `keep`"), "{err}");
        // `python` parses in every build; omitted, one stuck call halts a pipeline.
        assert_eq!(parse(MINIMAL).unwrap().python.max_stuck_calls, 1);
        let config = parse(&format!("{MINIMAL}python: {{ max_stuck_calls: 3 }}\n")).unwrap();
        assert_eq!(config.python.max_stuck_calls, 3);
    }

    /// A binary built without `python` refuses a pipeline with functions at config load.
    #[cfg(not(feature = "python"))]
    #[test]
    fn functions_need_python_build() {
        let err = parse(&with_pipeline_fields(FUNCTIONS))
            .unwrap_err()
            .to_string();
        assert_eq!(
            err,
            format!(
                "invalid config: pipelines[0].functions needs the walle python image \
                 (walle:{}-python)",
                env!("CARGO_PKG_VERSION")
            )
        );
        // An empty list is no function.
        parse(&with_pipeline_fields("    functions: []\n")).unwrap();
    }

    /// With `python`: functions load (validated), each timeout is within 1ms and 60s, and
    /// `python.max_stuck_calls` is at least 1.
    #[cfg(feature = "python")]
    #[test]
    fn functions_validated() {
        let config = parse(&with_pipeline_fields(FUNCTIONS)).unwrap();
        assert_eq!(config.pipelines[0].functions.len(), 2);
        for (timeout, ok) in [("0s", false), ("1ms", true), ("60s", true), ("61s", false)] {
            let yaml = with_pipeline_fields(&FUNCTIONS.replace("250ms", timeout));
            match parse(&yaml) {
                Ok(_) => assert!(ok, "{timeout}"),
                Err(e) => {
                    assert!(!ok, "{timeout}: {e}");
                    assert_eq!(
                        e.to_string(),
                        "invalid config: pipelines[0].functions[0].timeout must be within 1ms \
                         and 60s"
                    );
                }
            }
        }
        let err = parse(&format!(
            "{}python: {{ max_stuck_calls: 0 }}\n",
            with_pipeline_fields(FUNCTIONS)
        ))
        .unwrap_err();
        assert_eq!(
            err.to_string(),
            "invalid config: python.max_stuck_calls must be at least 1"
        );
    }

    #[cfg(feature = "python")]
    const FN_LINE: &str = "    functions: [{ path: f.py, function: f }]\n";

    /// `pipelines[].python` parses in every build, with its defaults. Deserialized without
    /// validation, like `parses_functions`.
    #[test]
    fn parses_pipeline_python() {
        let pipeline = |fields: &str| -> PipelineConfig {
            let tree: serde_json::Value =
                serde_saphyr::from_str(&with_pipeline_fields(fields)).unwrap();
            serde_json::from_value(tree["pipelines"][0].clone()).unwrap()
        };
        let none = pipeline("");
        assert_eq!(none.python, None);
        assert_eq!(none.python_runtime(), PythonRuntime::InProcess);
        assert_eq!(
            none.pool(),
            PoolConfig {
                size: 2,
                max_memory: None
            }
        );
        let in_process = pipeline("    python: {}\n");
        assert_eq!(in_process.python_runtime(), PythonRuntime::InProcess);
        let pooled = pipeline(
            "    python:\n      runtime: process_pool\n      pool: { size: 4, max_memory: 512MiB }\n",
        );
        assert_eq!(pooled.python_runtime(), PythonRuntime::ProcessPool);
        assert_eq!(
            pooled.pool(),
            PoolConfig {
                size: 4,
                max_memory: Some(ByteSize::mib(512))
            }
        );
        let defaults = pipeline("    python: { runtime: process_pool, pool: {} }\n");
        assert_eq!(
            defaults.pool(),
            PoolConfig {
                size: 2,
                max_memory: None
            }
        );
    }

    /// Without `python`, a pipeline setting `python` is refused like one with functions.
    #[cfg(not(feature = "python"))]
    #[test]
    fn pipeline_python_needs_python_build() {
        let err = parse(&with_pipeline_fields(
            "    python: { runtime: process_pool }\n",
        ))
        .unwrap_err()
        .to_string();
        assert_eq!(
            err,
            format!(
                "invalid config: pipelines[0].python needs the walle python image \
                 (walle:{}-python)",
                env!("CARGO_PKG_VERSION")
            )
        );
    }

    /// With `python`: `pool` needs `process_pool`, `python` needs `functions`, and the pool
    /// size is within 1 and 64.
    #[cfg(feature = "python")]
    #[test]
    fn pipeline_python_validated() {
        let ok = format!(
            "{FN_LINE}    python: {{ runtime: process_pool, pool: {{ size: 4, max_memory: 512MiB }} }}\n"
        );
        let config = parse(&with_pipeline_fields(&ok)).unwrap();
        assert_eq!(config.pipelines[0].pool().size, 4);
        let err = |fields: String| {
            parse(&with_pipeline_fields(&fields))
                .unwrap_err()
                .to_string()
        };
        assert_eq!(
            err(format!("{FN_LINE}    python: {{ pool: {{ size: 4 }} }}\n")),
            "invalid config: pipelines[0].python.pool needs runtime: process_pool"
        );
        assert_eq!(
            err(format!(
                "{FN_LINE}    python: {{ runtime: in_process, pool: {{}} }}\n"
            )),
            "invalid config: pipelines[0].python.pool needs runtime: process_pool"
        );
        assert_eq!(
            err("    python: { runtime: process_pool }\n".into()),
            "invalid config: pipelines[0].python needs functions"
        );
        for size in [0, 65] {
            assert_eq!(
                err(format!(
                    "{FN_LINE}    python: {{ runtime: process_pool, pool: {{ size: {size} }} }}\n"
                )),
                "invalid config: pipelines[0].python.pool.size must be within 1 and 64"
            );
        }
        for size in [1, 64] {
            parse(&with_pipeline_fields(&format!(
                "{FN_LINE}    python: {{ runtime: process_pool, pool: {{ size: {size} }} }}\n"
            )))
            .unwrap();
        }
    }

    /// With `python`: two source ids that give one types module (`walle_types.<source>`, R30)
    /// are refused when a pipeline has functions.
    #[cfg(feature = "python")]
    #[test]
    fn functions_refuse_sources_sharing_a_types_module() {
        let yaml = "
system_db: postgres://sys
sources:
  - { id: import, kind: postgres, connection: postgres://src, publication: pub }
  - { id: import_, kind: postgres, connection: postgres://src, publication: pub }
pipelines:
  - id: p1
    source: import
    sink: { kind: stdout }
    functions: [{ path: f.py, function: f }]
";
        assert_eq!(
            parse(yaml).unwrap_err().to_string(),
            "invalid config: sources \"import\" and \"import_\" both get the Python types \
             module walle_types.import_; rename one"
        );
        // Without functions the ids are fine.
        parse(&yaml.replace("    functions: [{ path: f.py, function: f }]\n", "")).unwrap();
    }

    /// An interpolated value in `query` or `join_on` never appears in a compile error or in an
    /// enrichment's start error, and the `dsn` never does.
    #[test]
    fn enrich_errors_shown_as_written() {
        let env = |name: &str| match name {
            "TENANT" => Some("tenant secret_word".to_owned()),
            "DB_PASS" => Some("pass-for-tests".to_owned()),
            _ => None,
        };
        // A compile error of `join_on` quotes it as written.
        for join_on in [
            "after.customer_id == '${TENANT}' &&",
            "after.customer_id + '${TENANT}' +",
        ] {
            let yaml = with_pipeline_fields(&ENRICH.replace(
                "after != null ? after.customer_id : (before != null ? before.customer_id : null)",
                join_on,
            ));
            let err = Config::parse_with_env(&yaml, env).unwrap_err().to_string();
            assert!(
                err.starts_with("invalid config: pipeline p1: enrich[0].join_on: "),
                "{err}"
            );
            assert!(err.contains("${TENANT}"), "{err}");
            assert!(!err.contains("secret_word"), "{err}");
        }
        // A start error of an interpolated query: Postgres quotes a token of the value.
        let yaml = with_pipeline_fields(
            &ENRICH.replace("WHERE id = ANY", "WHERE tenant = ${TENANT} AND id = ANY"),
        );
        let config = Config::parse_with_env(&yaml, env).unwrap();
        let pipeline = &config.pipelines[0];
        for message in [
            "syntax error at or near \"secret_word\"",
            "column \"tenant secret_word\" does not exist",
        ] {
            let shown = pipeline.shown_enrich_error(0, message);
            assert!(!shown.contains("secret_word"), "{shown}");
            assert!(shown.contains("${TENANT}"), "{shown}");
        }
        // walle's own messages quote nothing of the query, and a message that quotes no word of
        // the value is shown.
        let own = "the query takes exactly one parameter, $1; it has 2";
        assert_eq!(pipeline.shown_enrich_error(0, own), own);
        let refused = "error communicating with database: Connection refused";
        assert_eq!(pipeline.shown_enrich_error(0, refused), refused);
        // The dsn: whole, its password and its host.
        let shown = pipeline.shown_enrich_error(
            0,
            "cannot connect to postgres://reader:pass-for-tests@replica.internal:5432/app \
             (replica.internal: password pass-for-tests rejected)",
        );
        assert!(!shown.contains("pass-for-tests"), "{shown}");
        assert!(!shown.contains("replica.internal"), "{shown}");
        assert!(shown.contains("<redacted>"), "{shown}");
        // A value word under 4 characters does not hide a message (R14); the mask still applies.
        let short = |name: &str| match name {
            "TENANT" => Some("1".to_owned()),
            "DB_PASS" => Some("pass-for-tests".to_owned()),
            _ => None,
        };
        let config = Config::parse_with_env(&yaml, short).unwrap();
        let shown = config.pipelines[0]
            .shown_enrich_error(0, "operator does not exist: integer = text (position 1)");
        assert_eq!(
            shown,
            "operator does not exist: integer = text (position ${TENANT})"
        );
        // A query with nothing interpolated shows the database's message.
        let config = Config::parse_with_env(&with_pipeline_fields(ENRICH), env).unwrap();
        let message = "relation \"customers\" does not exist";
        assert_eq!(config.pipelines[0].shown_enrich_error(0, message), message);
    }

    /// Value words are split on Unicode, not only ASCII, letters and digits: a message quoting
    /// a non-ASCII word of an interpolated value is hidden, with no fragment of it shown.
    #[test]
    fn enrich_errors_hide_non_ascii_value_words() {
        let env = |name: &str| match name {
            "TENANT" => Some("tenant pässwörd".to_owned()),
            "DB_PASS" => Some("pass-for-tests".to_owned()),
            _ => None,
        };
        let yaml = with_pipeline_fields(
            &ENRICH.replace("WHERE id = ANY", "WHERE tenant = ${TENANT} AND id = ANY"),
        );
        let config = Config::parse_with_env(&yaml, env).unwrap();
        let shown =
            config.pipelines[0].shown_enrich_error(0, "syntax error at or near \"pässwörd\"");
        for fragment in ["pässwörd", "ssw", "rd\""] {
            assert!(!shown.contains(fragment), "{shown}");
        }
        assert!(shown.contains("${TENANT}"), "{shown}");
    }

    #[test]
    fn bad_filter_stops_startup_naming_pipeline_and_expression() {
        let err = parse(&with_pipeline_fields("    filter: \"after.n >\"\n"))
            .unwrap_err()
            .to_string();
        assert!(
            err.starts_with("invalid config: pipeline p1: filter: "),
            "{err}"
        );
        assert!(err.contains("after.n >"), "{err}");
        // An unknown variable is caught at load too (R1).
        let err = parse(&with_pipeline_fields("    filter: \"nope == 1\"\n"))
            .unwrap_err()
            .to_string();
        assert!(
            err.starts_with("invalid config: pipeline p1: filter: "),
            "{err}"
        );
        assert!(err.contains("nope == 1"), "{err}");
    }

    /// A compile error quotes the expression as written: `${NAME}` intact, never its value, even
    /// when the value is what breaks the expression.
    #[test]
    fn compile_error_never_quotes_an_interpolated_value() {
        let webhook = |fields: &str| {
            with_pipeline_fields(fields).replace(
                "sink: { kind: stdout }",
                "sink: { kind: webhook, config: { url: 'http://x' } }",
            )
        };
        for (value, fields, field) in [
            (
                "tok-secret-1",
                "    filter: \"op == '${TOKEN}' &&\"\n",
                "filter",
            ),
            (
                "tok-secret-1",
                "    route: { headers: \"{'authorization': 'Bearer ${TOKEN}'} +\" }\n",
                "route.headers",
            ),
            // The value itself breaks the expression.
            (
                "tok'secret-1",
                "    route: { headers: \"{'authorization': 'Bearer ${TOKEN}'}\" }\n",
                "route.headers",
            ),
            ("nope_secret_1", "    filter: \"${TOKEN} == 1\"\n", "filter"),
        ] {
            let err = Config::parse_with_env(&webhook(fields), |name| {
                (name == "TOKEN").then(|| value.to_owned())
            })
            .unwrap_err()
            .to_string();
            assert!(
                err.starts_with(&format!("invalid config: pipeline p1: {field}: ")),
                "{err}"
            );
            assert!(err.contains("${TOKEN}"), "{err}");
            // Every value holds "secret"; no CEL message does.
            assert!(!err.contains("secret"), "{err}");
        }
    }

    /// An expression that compiles once `${TOKEN}` is interpolated but fails on every change:
    /// the evaluation error names types only, never the value.
    #[test]
    fn eval_error_never_quotes_an_interpolated_value() {
        let yaml = with_pipeline_fields(
            "    route: { headers: \"{'authorization': 'Bearer ${TOKEN}' + schema_version}\" }\n",
        )
        .replace(
            "sink: { kind: stdout }",
            "sink: { kind: webhook, config: { url: 'http://x' } }",
        );
        let config = Config::parse_with_env(&yaml, |name| {
            (name == "TOKEN").then(|| "tok-SECRET-123".to_owned())
        })
        .unwrap();
        let transform = config.pipelines[0]
            .compile_transform(&default_sink_registry())
            .unwrap();
        let verdict = std::sync::Arc::new(transform)
            .runner()
            .apply(walle_testkit::change("main", 0, 1));
        let walle_transform::Verdict::Failed(error) = verdict else {
            panic!("expected Failed, got {verdict:?}");
        };
        let error = error.to_string();
        assert!(!error.contains("SECRET"), "{error}");
        assert_eq!(
            error,
            "route: headers: cel: unsupported operator add (string, int)"
        );
    }

    #[test]
    fn route_field_unknown_for_sink() {
        let err = parse(&with_pipeline_fields("    route: { topic: \"table\" }\n"))
            .unwrap_err()
            .to_string();
        assert_eq!(
            err,
            "invalid config: pipeline p1: route.topic: this sink takes no route fields"
        );
        let yaml = with_pipeline_fields("    route: { topic: \"table\" }\n").replace(
            "sink: { kind: stdout }",
            "sink: { kind: webhook, config: { url: 'http://x' } }",
        );
        let err = parse(&yaml).unwrap_err().to_string();
        assert!(
            err.starts_with("invalid config: pipeline p1: route.topic: "),
            "{err}"
        );
        assert!(err.contains("path, headers"), "{err}");
    }

    #[test]
    fn route_field_known_for_sink_accepted() {
        let yaml = with_pipeline_fields("    route: { path: \"'/' + table\" }\n").replace(
            "sink: { kind: stdout }",
            "sink: { kind: webhook, config: { url: 'http://x' } }",
        );
        let config = parse(&yaml).unwrap();
        assert_eq!(
            config.pipelines[0].transform_config().route["path"],
            "'/' + table"
        );
    }

    #[test]
    fn unqualified_table_pattern_rejected() {
        let err = parse(&with_pipeline_fields(
            "    tables: { include: [public.users, users] }\n",
        ))
        .unwrap_err()
        .to_string();
        assert!(
            err.starts_with("invalid config: pipeline p1: tables.include[1]: "),
            "{err}"
        );
        assert!(err.contains("schema-qualified"), "{err}");
        let err = parse(&with_pipeline_fields(
            "    columns: [{ tables: [users], exclude: [x] }]\n",
        ))
        .unwrap_err()
        .to_string();
        assert!(
            err.starts_with("invalid config: pipeline p1: columns[0].tables[0]: "),
            "{err}"
        );
    }

    #[test]
    fn empty_selections_and_unknown_values_rejected() {
        for (fields, field) in [
            ("    ops: []\n", "ops"),
            ("    tables: { include: [] }\n", "tables.include"),
        ] {
            let err = parse(&with_pipeline_fields(fields))
                .unwrap_err()
                .to_string();
            assert!(
                err.starts_with(&format!("invalid config: pipeline p1: {field}: ")),
                "{err}"
            );
        }
        for fields in [
            "    ops: [upsert]\n",
            "    on_transform_error: retry\n",
            "    tables: { only: [public.x] }\n",
        ] {
            assert!(parse(&with_pipeline_fields(fields)).is_err(), "{fields}");
        }
    }

    /// The commented `api` section in `examples/walle.yaml`, uncommented, is valid and sets every
    /// subsection.
    #[test]
    fn example_api_section_is_valid() {
        let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../examples/walle.yaml");
        let example = std::fs::read_to_string(path).unwrap();
        let mut lines = example.lines().skip_while(|l| *l != "# api:");
        let block: String = lines
            .next()
            .into_iter()
            .chain(lines.take_while(|l| l.starts_with("#   ")))
            .map(|l| format!("{}\n", &l[2..]))
            .collect();
        assert!(block.starts_with("api:\n"), "{block}");
        let (_, hash) = walle_api::auth::tokens::generate("ci-bot").unwrap();
        let env = move |name: &str| (name == "WALLE_API_TOKEN_CI_BOT").then(|| hash.clone());
        let config = Config::parse_with_env(&format!("{MINIMAL}{block}"), env).unwrap();
        let api = config.api.unwrap();
        // Apart from the example entries, the values shown are the defaults.
        let mut rest = api.clone();
        rest.auth.tokens.clear();
        rest.auth.proxy = None;
        rest.auth.group_roles.clear();
        rest.auth.group_permissions.clear();
        rest.tls = None;
        assert_eq!(rest, walle_api::config::ApiConfig::default(), "{block}");
        assert_eq!(api.auth.tokens.len(), 1);
        assert!(api.auth.proxy.is_some());
        assert!(!api.auth.group_roles.is_empty());
        assert!(!api.auth.group_permissions.is_empty());
        assert!(api.tls.is_some());
    }

    /// The commented filtered pipeline in `examples/walle.yaml`, uncommented, is valid and sets
    /// every transform field.
    #[test]
    fn example_config_is_valid() {
        let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../examples/walle.yaml");
        Config::load(&path).unwrap();
        let example = std::fs::read_to_string(path).unwrap();
        let block: String = example
            .lines()
            .skip_while(|l| *l != "  # - id: orders-filtered")
            .take_while(|l| l.starts_with("  #"))
            .map(|l| format!("  {}\n", l.get(4..).unwrap_or("")))
            .collect();
        assert!(block.contains("filter:"), "{block}");
        let yaml = MINIMAL.replace(
            "  - id: p1\n    source: main\n    sink: { kind: stdout }\n",
            &block,
        );
        let config = parse(&yaml).unwrap();
        let transform = config.pipelines[0].transform_config();
        assert!(transform.tables.include.is_some());
        assert!(!transform.tables.exclude.is_empty());
        assert!(transform.ops.is_some());
        assert!(transform.filter.is_some());
        assert!(!transform.columns.is_empty());
        assert!(transform.route.contains_key("path"));
        assert!(transform.route.contains_key("headers"));
        assert_eq!(transform.on_transform_error, OnTransformError::Dead);
        let transform = Transform::compile(&transform, walle_sink_webhook_route_fields()).unwrap();
        assert!(!transform.is_identity());
    }

    fn parse_env(yaml: &str, var: Option<&str>) -> Result<Config, ConfigError> {
        Config::parse_with_env(yaml, |name| {
            (name == "WALLE_SYSTEM_DB_MIGRATIONS")
                .then(|| var.map(str::to_owned))
                .flatten()
        })
    }

    #[test]
    fn migrations_default_auto() {
        let config = parse(MINIMAL).unwrap();
        assert_eq!(config.system_db_migrations, SystemDbMigrations::Auto);
    }

    #[test]
    fn migrations_yaml_verify() {
        let config = parse(&format!("{MINIMAL}system_db_migrations: verify\n")).unwrap();
        assert_eq!(config.system_db_migrations, SystemDbMigrations::Verify);
    }

    #[test]
    fn migrations_env_overrides_yaml() {
        let verify = format!("{MINIMAL}system_db_migrations: verify\n");
        let config = parse_env(&verify, Some("auto")).unwrap();
        assert_eq!(config.system_db_migrations, SystemDbMigrations::Auto);
        let auto = format!("{MINIMAL}system_db_migrations: auto\n");
        let config = parse_env(&auto, Some("verify")).unwrap();
        assert_eq!(config.system_db_migrations, SystemDbMigrations::Verify);
    }

    #[test]
    fn migrations_env_empty_is_ignored() {
        let verify = format!("{MINIMAL}system_db_migrations: verify\n");
        let config = parse_env(&verify, Some("")).unwrap();
        assert_eq!(config.system_db_migrations, SystemDbMigrations::Verify);
    }

    #[test]
    fn migrations_env_invalid() {
        let error = parse_env(MINIMAL, Some("always")).unwrap_err();
        assert!(matches!(error, ConfigError::Invalid(_)), "{error}");
        assert_eq!(
            error.to_string(),
            "invalid config: WALLE_SYSTEM_DB_MIGRATIONS must be auto or verify"
        );
        assert!(parse(&format!("{MINIMAL}system_db_migrations: always\n")).is_err());
    }

    fn walle_sink_webhook_route_fields() -> &'static [walle_core::RouteField] {
        default_sink_registry().route_fields("webhook").unwrap()
    }

    fn with_log(log: &str) -> String {
        format!("{MINIMAL}log: {log}\n")
    }

    fn with_backlog(backlog: &str) -> String {
        MINIMAL.replace(
            "    sink: { kind: stdout }\n",
            &format!("    sink: {{ kind: stdout }}\n    backlog: {backlog}\n"),
        )
    }

    #[test]
    fn log_retention_defaults() {
        let config = parse(MINIMAL).unwrap();
        let log = &config.log;
        assert_eq!(log.orphan_grace, Some(Duration::from_secs(24 * 3600)));
        assert_eq!(log.retention.keep, Duration::ZERO);
        assert_eq!(log.retention.interval, Duration::from_secs(1));
        assert_eq!(log.retention.batch, 5000);
        assert_eq!(log.retention.vacuum_every, Duration::from_secs(5));
        assert_eq!(log.backlog.max_messages, None);
        assert_eq!(log.backlog.max_bytes, Some(ByteSize::gib(10)));
        assert_eq!(log.backlog.max_age, None);
        assert_eq!(log.backlog.discard, BacklogDiscard::Block);
        assert_eq!(
            config.backlog_limits("p1"),
            BacklogLimits {
                max_messages: None,
                max_bytes: Some(10 << 30),
                max_age: None,
                discard: BacklogDiscard::Block,
            }
        );
    }

    #[test]
    fn log_retention_values_parse() {
        let config = parse(&with_log(
            "{ orphan_grace: null, retention: { keep: 1h, interval: 250ms, batch: 100, \
             vacuum_every: 10min }, backlog: { max_messages: 1000, max_bytes: 2GiB, \
             max_age: 7d, discard: old } }",
        ))
        .unwrap();
        assert_eq!(config.log.orphan_grace, None);
        assert_eq!(config.log.retention.keep, Duration::from_secs(3600));
        assert_eq!(config.log.retention.interval, Duration::from_millis(250));
        assert_eq!(config.log.retention.batch, 100);
        let limits = config.backlog_limits("whatever");
        assert_eq!(limits.max_messages, Some(1000));
        assert_eq!(limits.max_bytes, Some(2 << 30));
        assert_eq!(limits.max_age, Some(Duration::from_secs(7 * 86_400)));
        assert_eq!(limits.discard, BacklogDiscard::Old);
        // null turns the default byte limit off.
        let config = parse(&with_log("{ backlog: { max_bytes: null } }")).unwrap();
        assert_eq!(config.backlog_limits("p1").max_bytes, None);
    }

    #[test]
    fn pipeline_backlog_overrides_field_by_field() {
        let config = parse(&with_backlog("{ max_bytes: 1GiB, discard: old }")).unwrap();
        let limits = config.backlog_limits("p1");
        assert_eq!(limits.max_bytes, Some(1 << 30));
        assert_eq!(limits.discard, BacklogDiscard::Old);
        assert_eq!(limits.max_messages, None);
        // Another group, configured or orphaned, gets the log default.
        assert_eq!(
            config.backlog_limits("gone"),
            config.backlog_limits_default()
        );
        assert_eq!(config.backlog_limits("gone").discard, BacklogDiscard::Block);
        // The pipeline inherits what it does not set, from a changed log default.
        let yaml = with_backlog("{ discard: old }")
            + "log: { backlog: { max_messages: 50, max_bytes: 5MiB } }\n";
        let limits = parse(&yaml).unwrap().backlog_limits("p1");
        assert_eq!(
            (limits.max_messages, limits.max_bytes),
            (Some(50), Some(5 << 20))
        );
        assert_eq!(limits.discard, BacklogDiscard::Old);
        // An explicit null removes an inherited limit.
        let config = parse(&with_backlog("{ max_bytes: null, max_age: 1h }")).unwrap();
        let limits = config.backlog_limits("p1");
        assert_eq!(limits.max_bytes, None);
        assert_eq!(limits.max_age, Some(Duration::from_secs(3600)));
    }

    #[test]
    fn discard_new_is_rejected() {
        for yaml in [
            with_log("{ backlog: { discard: new } }"),
            with_backlog("{ discard: new }"),
        ] {
            let err = parse(&yaml).unwrap_err().to_string();
            assert!(
                err.contains("discard must be block or old (walle never discards new changes)"),
                "{err}"
            );
        }
    }

    #[test]
    fn log_retention_bounds() {
        for (log, needle) in [
            ("{ orphan_grace: 59s }", "log.orphan_grace"),
            ("{ orphan_grace: 366d }", "log.orphan_grace"),
            ("{ orphan_grace: 365d }", ""),
            ("{ retention: { keep: 366d } }", "log.retention.keep"),
            (
                "{ retention: { interval: 99ms } }",
                "log.retention.interval",
            ),
            ("{ retention: { interval: 61s } }", "log.retention.interval"),
            ("{ retention: { batch: 99 } }", "log.retention.batch"),
            (
                "{ retention: { vacuum_every: 999ms } }",
                "log.retention.vacuum_every",
            ),
            (
                "{ retention: { vacuum_every: 11min } }",
                "log.retention.vacuum_every",
            ),
            ("{ backlog: { max_bytes: 1MiB } }", ""),
            (
                "{ backlog: { max_bytes: 1023KiB } }",
                "log.backlog.max_bytes",
            ),
            (
                "{ backlog: { max_messages: 0 } }",
                "log.backlog.max_messages",
            ),
            ("{ backlog: { max_age: 0s } }", "log.backlog.max_age"),
        ] {
            let result = parse(&with_log(log));
            if needle.is_empty() {
                result.unwrap();
            } else {
                let err = result.unwrap_err().to_string();
                assert!(err.contains(needle), "{log}: {err}");
            }
        }
        parse(&with_log(
            "{ orphan_grace: 1m, retention: { keep: 365d, interval: 100ms, \
             batch: 100, vacuum_every: 1s } }",
        ))
        .unwrap();
        for (backlog, needle) in [
            ("{ max_bytes: 1KiB }", "pipeline p1: backlog.max_bytes"),
            ("{ max_messages: 0 }", "pipeline p1: backlog.max_messages"),
            ("{ max_age: 0s }", "pipeline p1: backlog.max_age"),
        ] {
            let err = parse(&with_backlog(backlog)).unwrap_err().to_string();
            assert!(err.contains(needle), "{backlog}: {err}");
        }
    }

    #[test]
    fn replay_max_backlog_defaults_parses_and_is_bounded() {
        let limits = |log: &str| parse(&with_log(log)).map(|c| c.log.replay.limits());
        let gib = |n: u64| Some(n << 30);
        assert_eq!(
            limits("{}").unwrap(),
            ReplayLimits {
                max_messages: None,
                max_bytes: gib(10)
            }
        );
        // A field left out keeps its default; `null` removes it.
        assert_eq!(
            limits("{ replay: { max_backlog: { max_messages: 5 } } }").unwrap(),
            ReplayLimits {
                max_messages: Some(5),
                max_bytes: gib(10)
            }
        );
        assert_eq!(
            limits("{ replay: { max_backlog: { max_bytes: null } } }").unwrap(),
            ReplayLimits::default()
        );
        for (max, error) in [
            ("max_messages: 0", "log.replay.max_backlog.max_messages"),
            ("max_bytes: 1023KiB", "log.replay.max_backlog.max_bytes"),
            ("max_age: 1h", "max_age"),
            ("discard: old", "discard"),
        ] {
            let log = format!("{{ replay: {{ max_backlog: {{ {max} }} }} }}");
            let refused = limits(&log).unwrap_err().to_string();
            assert!(refused.contains(error), "{max}: {refused}");
        }
    }

    #[test]
    fn replay_parallelism_and_max_running_default_and_are_bounded() {
        let replay = |log: &str| parse(&with_log(log)).map(|c| c.log.replay);
        let defaults = replay("{}").unwrap();
        assert_eq!((defaults.parallelism, defaults.max_running), (4, 1));
        let set = replay("{ replay: { parallelism: 2, max_running: 3 } }").unwrap();
        assert_eq!((set.parallelism, set.max_running), (2, 3));
        assert_eq!(set.max_backlog, defaults.max_backlog);
        for key in ["parallelism", "max_running"] {
            let refused = replay(&format!("{{ replay: {{ {key}: 0 }} }}"));
            assert_eq!(
                refused.unwrap_err().to_string(),
                format!("invalid config: log.replay.{key} must be at least 1")
            );
        }
    }

    /// `MINIMAL`'s pipeline with these `keys`, its replay targets among them.
    fn with_targets(sink: &str, targets: &str, keys: &str) -> String {
        let pipeline = format!("    sink: {sink}\n    replay: {{ targets: {targets} }}\n{keys}");
        MINIMAL.replace("    sink: { kind: stdout }\n", &pipeline)
    }

    const HOOK: &str = "{ kind: webhook, config: { url: 'http://live' } }";

    #[test]
    fn target_config_validated_like_a_sink() {
        let side = "{ side: { kind: webhook, config: { url: 'http://side' } } }";
        let config = parse(&with_targets(HOOK, side, "")).unwrap();
        let target = config.pipelines[0].for_replay(Some("side")).unwrap();
        assert_eq!(target.sink.kind, "webhook");
        assert_eq!(target.sink.config["url"], "http://side");
        assert_eq!(target.id, "p1");

        let at = "invalid config: pipelines[0].replay.targets.side: ";
        for (targets, keys, error) in [
            (
                "{ side: { kind: nope } }",
                "",
                format!("{at}unknown sink kind \"nope\" (known: "),
            ),
            (
                "{ side: { kind: stdout, delivery: exactly_once } }",
                "",
                format!("{at}sink stdout does not support exactly_once"),
            ),
            // The webhook takes `path`, stdout does not.
            (
                "{ side: { kind: stdout } }",
                "    route: { path: \"'/' + table\" }\n",
                format!("{at}route.path: "),
            ),
            (
                "{ '': { kind: stdout } }",
                "",
                "invalid config: pipelines[0].replay.targets: the name \"\" must be".to_owned(),
            ),
            (
                "{ side: { kind: stdout, sink: 1 } }",
                "",
                "unknown field `sink`".to_owned(),
            ),
        ] {
            let refused = parse(&with_targets(HOOK, targets, keys)).unwrap_err();
            let refused = refused.to_string();
            assert!(refused.contains(&error), "{targets}: {refused}");
        }
    }

    /// A pipeline's own sink passes through the same check, under the messages it always had.
    #[test]
    fn a_pipelines_own_sink_is_checked_with_its_messages() {
        let refused = |sink: &str| {
            let yaml = MINIMAL.replace("sink: { kind: stdout }", sink);
            parse(&yaml).unwrap_err().to_string()
        };
        let known = default_sink_registry().kinds().join(", ");
        assert_eq!(
            refused("sink: { kind: nope }"),
            format!("invalid config: pipeline \"p1\": unknown sink kind \"nope\" (known: {known})")
        );
        assert_eq!(
            refused("sink: { kind: stdout, delivery: exactly_once }"),
            "invalid config: pipeline p1: sink stdout does not support exactly_once"
        );
    }

    #[test]
    fn a_target_has_the_pipelines_delivery_unless_it_sets_one() {
        let once = "{ kind: webhook, delivery: at_most_once, config: { url: 'http://live' } }";
        let targets = "{ a: { kind: stdout }, b: { kind: stdout, delivery: at_least_once } }";
        let config = parse(&with_targets(once, targets, "")).unwrap();
        let delivery = |target| {
            let targeted = config.pipelines[0].for_replay(target).unwrap();
            targeted.sink.delivery
        };
        assert_eq!(delivery(None), DeliveryGuarantee::AtMostOnce);
        assert_eq!(delivery(Some("a")), DeliveryGuarantee::AtMostOnce);
        assert_eq!(delivery(Some("b")), DeliveryGuarantee::AtLeastOnce);
    }

    /// The pipeline's own delivery can be one the target's kind lacks: the error says where it is
    /// from.
    #[cfg(feature = "kafka")]
    #[test]
    fn an_inherited_delivery_the_target_lacks_is_explained() {
        let kafka = "{ kind: kafka, delivery: exactly_once, \
                     config: { brokers: 'k:9092', topic: cdc } }";
        let refused = parse(&with_targets(kafka, "{ side: { kind: stdout } }", "")).unwrap_err();
        assert_eq!(
            refused.to_string(),
            "invalid config: pipelines[0].replay.targets.side: sink stdout does not support \
             exactly_once, the pipeline's delivery; set `delivery` of the target"
        );
    }

    #[test]
    fn unknown_target_is_rejected_at_create() {
        let config = parse(&with_targets(HOOK, "{ side: { kind: stdout } }", "")).unwrap();
        let refused = config.pipelines[0].for_replay(Some("nope")).unwrap_err();
        assert!(matches!(refused, ReplayError::UnknownTarget(name) if name == "nope"));
        assert_eq!(
            config.pipelines[0].for_replay(None).unwrap(),
            config.pipelines[0]
        );
    }

    /// A target's strings are interpolated and masked like a sink's.
    #[test]
    fn a_target_never_shows_its_config() {
        let targets = "{ side: { kind: webhook, config: { url: 'http://h/?k=${PW}' } } }";
        let yaml = with_targets(HOOK, targets, "");
        let env = |name: &str| (name == "PW").then(|| "s3cretvalue".to_owned());
        let config = Config::parse_with_env(&yaml, env).unwrap();
        let target = config.pipelines[0].for_replay(Some("side")).unwrap();
        assert_eq!(target.sink.config["url"], "http://h/?k=s3cretvalue");
        let shown = format!("{config:?} {target:?}");
        assert!(!shown.contains("s3cretvalue"), "{shown}");
        assert!(shown.contains("side"), "{shown}");
    }

    #[test]
    fn unknown_retention_and_backlog_fields_are_rejected() {
        assert!(parse(&with_log("{ retention: { nope: 1 } }")).is_err());
        assert!(parse(&with_log("{ backlog: { nope: 1 } }")).is_err());
        assert!(parse(&with_backlog("{ nope: 1 }")).is_err());
    }

    /// The commented `log` block of `examples/walle.yaml`, uncommented, is valid.
    #[test]
    fn example_log_block_is_valid() {
        let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../examples/walle.yaml");
        let example = std::fs::read_to_string(path).unwrap();
        let block: String = example
            .lines()
            .skip_while(|l| *l != "# log:")
            .enumerate()
            .take_while(|(i, l)| *i == 0 || l.starts_with("#  "))
            .map(|(_, l)| format!("{}\n", l.get(2..).unwrap_or("")))
            .collect();
        assert!(
            block.contains("retention:") && block.contains("backlog:"),
            "{block}"
        );
        let yaml = MINIMAL.to_owned() + &block;
        let config = parse(&yaml).unwrap();
        assert_eq!(config.log.partitions, 16);
    }

    /// `MINIMAL` with `system_db` replaced by `url`.
    fn with_system_db(url: &str) -> String {
        MINIMAL.replace(
            "system_db: postgres://sys",
            &format!("system_db: \"{url}\""),
        )
    }

    #[test]
    fn sqlite_system_db_selects_sqlite_backend() {
        for (url, path) in [
            (
                "sqlite:///var/lib/walle/walle.db",
                "/var/lib/walle/walle.db",
            ),
            ("sqlite://data/walle.db", "data/walle.db"),
            ("sqlite:walle.db", "walle.db"),
        ] {
            let config = parse(&with_system_db(url)).unwrap();
            assert_eq!(
                config.system_backend(),
                SystemBackend::Sqlite(walle_log_sqlite::SqliteUrl { path: path.into() }),
                "{url}"
            );
        }
        for url in ["postgres://sys", "postgresql://u@h/db"] {
            let config = parse(&with_system_db(url)).unwrap();
            assert_eq!(config.system_backend(), SystemBackend::Postgres, "{url}");
        }
    }

    #[test]
    fn distributed_with_sqlite_is_refused() {
        let yaml =
            with_system_db("sqlite:///var/lib/walle/walle.db") + "cluster: { mode: distributed }\n";
        let err = parse(&yaml).unwrap_err();
        assert!(
            matches!(&err, ConfigError::Invalid(msg) if msg == "cluster.mode: distributed needs a postgres:// system_db (single-container mode stores the system DB in SQLite)"),
            "{err}"
        );
        // Single mode is fine.
        parse(&(with_system_db("sqlite:///w.db") + "cluster: { mode: single }\n")).unwrap();
    }

    #[test]
    fn sqlite_memory_is_refused() {
        for url in ["sqlite::memory:", "sqlite://:memory:"] {
            let err = parse(&with_system_db(url)).unwrap_err();
            assert!(
                matches!(&err, ConfigError::Invalid(msg) if msg == "system_db: sqlite::memory: is not durable; give a file path"),
                "{url}: {err}"
            );
        }
        let err = parse(&with_system_db("sqlite:///w.db?mode=rwc")).unwrap_err();
        assert!(
            matches!(&err, ConfigError::Invalid(msg) if msg == "system_db: sqlite URLs take no query parameters"),
            "{err}"
        );
    }

    #[test]
    fn system_db_pool_with_sqlite_is_accepted() {
        let yaml = with_system_db("sqlite:///w.db") + "system_db_pool: { reader: 7, worker: 9 }\n";
        let config = parse(&yaml).unwrap();
        assert!(matches!(config.system_backend(), SystemBackend::Sqlite(_)));
        assert!(config.ignored_sqlite_settings().is_some());
        let config = parse(&with_system_db("sqlite:///w.db")).unwrap();
        assert!(config.ignored_sqlite_settings().is_none());
        let config = parse(&(MINIMAL.to_owned() + "system_db_pool: { reader: 7 }\n")).unwrap();
        assert!(config.ignored_sqlite_settings().is_none());
    }
}
