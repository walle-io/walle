//! `walle describe`: what a config would run (sources, pipelines and, with `--connect`, the
//! published tables each pipeline selects).
//!
//! Nothing printed holds a secret: connection URLs lose their password, a sink's config is
//! never shown (kind and delivery only), `filter`, `route` and an enrichment's `query` and
//! `join_on` are shown as written, with their `${NAME}` references uninterpolated, and an
//! enrichment's `dsn` is `<redacted>`. `--connect` reads each source's
//! `pg_publication_tables` and, from the system DB, `walle.log_namespaces` (each source's
//! physical partitions), and nothing else; both reads are read-only.

use std::collections::BTreeMap;
use std::io::Write;

use serde::Serialize;
use sqlx::Connection as _;
use walle_api::catalog::{Catalog, PipelineEntry, ReplayTarget, SourceEntry};
pub use walle_api::catalog::{
    EnrichDescription, FunctionDescription, NamespaceDescription, PipelineDescription,
    SourceDescription,
};
use walle_core::Op;

use crate::config::{
    BacklogConfig, BacklogOverride, Config, DiscardConfig, ExhaustedConfig, OnFailureConfig,
    PipelineConfig, RetentionConfig, SystemBackend, SystemDbMigrations,
};
use crate::redact::{passwords, redact_url};
use crate::registry::default_sink_registry;
use crate::run::build_transform;
use crate::system::{Purpose, SystemDb};

/// Ops a pipeline passes when `ops` is omitted.
const DEFAULT_OPS: [Op; 6] = [
    Op::Insert,
    Op::Update,
    Op::Delete,
    Op::Truncate,
    Op::Message,
    Op::Read,
];

#[derive(Debug, Serialize)]
pub struct Description {
    /// Without its password.
    pub system_db: String,
    pub log_partitions: u32,
    /// `log.orphan_grace`: a duration, or `never`.
    pub log_orphan_grace: String,
    /// `log.retention`, one line.
    pub log_retention: String,
    /// `log.backlog`, the default of every pipeline, one line.
    pub log_backlog: String,
    /// The admin listen address; `None` when the listener is disabled.
    pub admin: Option<String>,
    /// The effective mode, after the environment override: `auto` or `verify`.
    pub system_db_migrations: String,
    pub sources: Vec<SourceDescription>,
    pub pipelines: Vec<PipelineDescription>,
    /// The `cluster` block as written; absent when the config has none, so a `single` user's
    /// digest does not change on upgrade.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cluster: Option<ClusterDescription>,
    /// The replays that have not ended, by pipeline, from the system DB (`--connect` only, so
    /// never part of the config digest).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub running_replays: Option<BTreeMap<String, Vec<RunningReplay>>>,
}

/// A replay that has not ended.
#[derive(Debug, Serialize)]
pub struct RunningReplay {
    pub id: String,
    /// `pending` or `running`.
    pub state: String,
    /// The replay target; `null` for the pipeline's own sink.
    pub target: Option<String>,
}

/// `cluster`, with its defaults filled in, and each source's `takeover_terminate`.
#[derive(Debug, Serialize)]
pub struct ClusterDescription {
    /// `single` or `distributed`.
    pub mode: String,
    pub lease_ttl: String,
    pub renew_interval: String,
    pub safety_margin: String,
    /// By source id; used in `distributed` mode only.
    pub takeover_terminate: BTreeMap<String, bool>,
}

/// Describe `config` and print it to `out`: text, or with `json` one JSON object. With `connect`,
/// each source's published tables are read (read-only) and each pipeline's selection is
/// computed from them.
pub async fn run_describe(
    config: &Config,
    connect: bool,
    json: bool,
    out: &mut dyn Write,
) -> Result<(), String> {
    let mut description = describe(config);
    if connect {
        add_tables(config, &mut description).await?;
        add_namespaces(config, &mut description).await;
        add_replays(config, &mut description).await;
    }
    let printed = if json {
        json_text(&description)
            .map_err(std::io::Error::other)
            .and_then(|text| write!(out, "{text}"))
    } else {
        write!(out, "{}", render(&description))
    };
    printed.map_err(|e| format!("cannot write the description: {e}"))
}

/// The offline part: everything the config says.
pub fn describe(config: &Config) -> Description {
    Description {
        system_db: redact_url(&config.system_db),
        log_partitions: config.log.partitions,
        log_orphan_grace: config.log.orphan_grace.map_or("never".to_owned(), |d| {
            humantime::format_duration(d).to_string()
        }),
        log_retention: retention_line(&config.log.retention),
        log_backlog: backlog_line(&config.log.backlog, None),
        admin: config
            .admin
            .enabled
            .then(|| config.admin.listen.to_string()),
        system_db_migrations: match config.system_db_migrations {
            SystemDbMigrations::Auto => "auto",
            SystemDbMigrations::Verify => "verify",
        }
        .into(),
        sources: config
            .sources
            .iter()
            .map(|source| SourceDescription {
                id: source.id.clone(),
                connection: redact_url(&source.connection),
                publication: source.publication.clone(),
                slot: walle_source_postgres::apply_slot_name(&source.id),
                initial_snapshot: source.initial_snapshot,
                published_tables: None,
                namespace: None,
            })
            .collect(),
        pipelines: config
            .pipelines
            .iter()
            .map(|pipeline| describe_pipeline(config, pipeline))
            .collect(),
        running_replays: None,
        cluster: config.cluster.map(|cluster| ClusterDescription {
            mode: cluster.mode.to_string(),
            lease_ttl: humantime::format_duration(cluster.lease_ttl).to_string(),
            renew_interval: humantime::format_duration(cluster.renew_interval).to_string(),
            safety_margin: humantime::format_duration(cluster.safety_margin).to_string(),
            takeover_terminate: config
                .sources
                .iter()
                .map(|s| (s.id.clone(), s.takeover_terminate))
                .collect(),
        }),
    }
}

/// What `walle describe --json` prints for `description`: pretty JSON and a newline.
fn json_text(description: &Description) -> Result<String, serde_json::Error> {
    serde_json::to_string_pretty(description).map(|text| text + "\n")
}

/// The config digest of `config`: the blake3 hex hash of what offline `walle describe --json`
/// prints for it (see [`walle_api::catalog::digest`]).
pub fn digest(config: &Config) -> Result<String, String> {
    let json =
        json_text(&describe(config)).map_err(|e| format!("cannot encode the description: {e}"))?;
    Ok(walle_api::catalog::digest(json.as_bytes()))
}

/// The digest a worker publishes in its `workers:<pipeline>` membership (D5): the blake3 hex
/// hash of `pipeline`'s description (as `walle describe --json` prints it) and the log's
/// partition count, and, for a pipeline with Python functions, the SHA-256 of each function
/// file's contents ([`function_hashes`]), so members running different code of one function
/// differ. Members of one scope whose digests differ run different configs of it.
pub fn pipeline_digest(config: &Config, pipeline: &PipelineConfig) -> String {
    let description = describe_pipeline(config, pipeline);
    let json = match pipeline.functions.is_empty() {
        // Without functions the digest is what it was before functions existed.
        true => serde_json::to_vec(&(config.log.partitions, description)),
        false => serde_json::to_vec(&(
            config.log.partitions,
            description,
            function_hashes(pipeline),
        )),
    }
    .expect("a description encodes");
    walle_api::catalog::digest(&json)
}

/// Per function of `pipeline`, in order, the SHA-256 hex of its file's contents, or why the
/// file cannot be read (its load fails then).
fn function_hashes(pipeline: &PipelineConfig) -> Vec<String> {
    use sha2::Digest as _;
    pipeline
        .functions
        .iter()
        .map(|f| match std::fs::read(&f.path) {
            Ok(bytes) => walle_core::payload::hex(&sha2::Sha256::digest(&bytes)),
            Err(e) => format!("unreadable: {}", e.kind()),
        })
        .collect()
}

/// The digest a reader publishes in its `readers` membership (D6): the blake3 hex hash of the
/// descriptions of `config`'s sources, each with its `takeover_terminate`.
pub fn readers_digest(config: &Config) -> String {
    let sources: Vec<(SourceDescription, bool)> = describe(config)
        .sources
        .into_iter()
        .zip(config.sources.iter().map(|s| s.takeover_terminate))
        .collect();
    let json = serde_json::to_vec(&sources).expect("a description encodes");
    walle_api::catalog::digest(&json)
}

/// The digest a process publishes in its `replays` membership: the blake3 hex hash of what it can
/// deliver replays to (each pipeline's sink and replay targets by kind and delivery) and of
/// `log.replay`'s limits.
pub fn replays_digest(config: &Config) -> String {
    let mut sinks = Vec::new();
    for pipeline in &config.pipelines {
        let own = &pipeline.sink;
        sinks.push((&pipeline.id, None, own.kind.clone(), own.delivery.as_str()));
        for (name, targeted) in pipeline.replay_targets() {
            let sink = targeted.sink;
            sinks.push((&pipeline.id, Some(name), sink.kind, sink.delivery.as_str()));
        }
    }
    let replay = &config.log.replay;
    let json = serde_json::to_vec(&(sinks, replay.max_running, replay.parallelism));
    walle_api::catalog::digest(&json.expect("a description encodes"))
}

/// The API's view of `config`: the offline description, each pipeline's compiled transform, and
/// the digest of what offline `walle describe --json` prints.
pub fn catalog(config: &Config) -> Result<Catalog, String> {
    let description = describe(config);
    let json =
        json_text(&description).map_err(|e| format!("cannot encode the description: {e}"))?;
    let registry = default_sink_registry();
    let sources = description
        .sources
        .into_iter()
        .map(|description| SourceEntry { description })
        .collect();
    let pipelines = config
        .pipelines
        .iter()
        .zip(description.pipelines)
        .map(|(pipeline, description)| {
            let transform = pipeline.compile_transform(&registry).map_err(|e| {
                pipeline
                    .interpolated
                    .mask(format!("pipeline {}: {e}", pipeline.id))
            })?;
            Ok(PipelineEntry {
                description,
                exhausted_skip: pipeline.on_failure.exhausted == ExhaustedConfig::Skip,
                limits: config.backlog_limits(&pipeline.id),
                transform: std::sync::Arc::new(transform),
                replay_targets: pipeline
                    .replay_targets()
                    .map(|(name, to)| {
                        let target = ReplayTarget {
                            kind: to.sink.kind.clone(),
                            delivery: to.sink.delivery.as_str().to_owned(),
                            routed_by: to.routed_address(&registry),
                        };
                        (name.to_owned(), target)
                    })
                    .collect(),
            })
        })
        .collect::<Result<_, String>>()?;
    Ok(Catalog::new(sources, pipelines, json.as_bytes())
        .with_log_settings(crate::log_cmd::log_settings(config)))
}

fn describe_pipeline(config: &Config, pipeline: &PipelineConfig) -> PipelineDescription {
    let ops = pipeline.ops.as_deref().unwrap_or(&DEFAULT_OPS);
    PipelineDescription {
        id: pipeline.id.clone(),
        source: pipeline.source.clone(),
        sink_kind: pipeline.sink.kind.clone(),
        delivery: pipeline.sink.delivery.as_str().into(),
        tables_include: pipeline.tables.include.clone(),
        tables_exclude: pipeline.tables.exclude.clone(),
        ops: ops.iter().map(|op| op_name(*op).to_owned()).collect(),
        // As written: a `${NAME}` interpolated into an expression may be a secret.
        filter: pipeline.shown_filter().map(str::to_owned),
        route: pipeline.shown_route().clone(),
        columns: pipeline
            .columns
            .iter()
            .zip(pipeline.shown_columns())
            .map(|(rule, shown)| {
                let mut parts = Vec::new();
                if let Some(include) = &rule.include {
                    parts.push(format!("include {}", include.join(", ")));
                }
                if !rule.exclude.is_empty() {
                    parts.push(format!("exclude {}", rule.exclude.join(", ")));
                }
                if !rule.rename.is_empty() {
                    let renames: Vec<String> = rule
                        .rename
                        .iter()
                        .map(|(from, to)| format!("{from}->{to}"))
                        .collect();
                    parts.push(format!("rename {}", renames.join(", ")));
                }
                // Expressions and `set` values as written; a hash key never.
                for (name, expr) in &shown.compute {
                    parts.push(format!("compute {name}={expr}"));
                }
                for (name, to) in &rule.cast {
                    parts.push(format!("cast {name} to {}", to.as_str()));
                }
                for (name, spec) in &rule.mask {
                    parts.push(format!(
                        "mask {name} (keep first {}, last {})",
                        spec.keep_first, spec.keep_last
                    ));
                }
                if let Some(hash) = &rule.hash {
                    parts.push(format!("hash {} (key <redacted>)", hash.columns.join(", ")));
                }
                for (name, value) in &shown.set {
                    let value = value
                        .as_str()
                        .map_or_else(|| value.to_string(), str::to_owned);
                    parts.push(format!("set {name}={value}"));
                }
                if let Some(expr) = &shown.drop_if {
                    parts.push(format!("drop_if {expr}"));
                }
                if let (Some(expr), Some(spec)) = (&shown.explode, &rule.explode) {
                    parts.push(format!("explode {expr} as {}", spec.r#as));
                }
                if parts.is_empty() {
                    parts.push("unchanged".into());
                }
                format!("{}: {}", rule.tables.join(", "), parts.join("; "))
            })
            .collect(),
        // `query` and `join_on` as written; a `dsn` never.
        enrich: pipeline
            .enrich
            .iter()
            .zip(pipeline.shown_enrich())
            .map(|(enrich, shown)| EnrichDescription {
                name: enrich.name.clone(),
                tables: enrich.tables.clone(),
                query: shown.query.unwrap_or_default(),
                key: enrich.key.clone(),
                join_on: shown.join_on.unwrap_or_default(),
                required: enrich.required,
                dsn: EnrichDescription::shown_dsn(enrich.dsn.as_ref().map(|d| d.expose())),
                timeout: humantime::format_duration(enrich.timeout).to_string(),
                max_connections: enrich.max_connections,
            })
            .collect(),
        functions: pipeline
            .functions
            .iter()
            .map(|f| FunctionDescription {
                function: f.shown(),
                timeout: humantime::format_duration(f.timeout).to_string(),
                undeclared: f.undeclared.map(|u| u.as_str().to_owned()),
                specials: f.specials.as_str().to_owned(),
            })
            .collect(),
        on_failure: on_failure_line(&pipeline.on_failure),
        backlog: backlog_line(
            &config.effective_backlog(&pipeline.id),
            Some(&pipeline.backlog),
        ),
        on_transform_error: pipeline.on_transform_error.as_str().into(),
        initial_snapshot: pipeline.initial_snapshot,
        selected_tables: None,
    }
}

fn op_name(op: Op) -> &'static str {
    match op {
        Op::Insert => "insert",
        Op::Update => "update",
        Op::Delete => "delete",
        Op::Truncate => "truncate",
        Op::Message => "message",
        Op::Read => "read",
    }
}

fn retention_line(retention: &RetentionConfig) -> String {
    format!(
        "keep {}, interval {}, batch {}, vacuum_every {}",
        humantime::format_duration(retention.keep),
        humantime::format_duration(retention.interval),
        retention.batch,
        humantime::format_duration(retention.vacuum_every),
    )
}

/// `backlog` as one line. With `over` (a pipeline's overrides) every field it does not set is
/// marked `(default)`.
fn backlog_line(backlog: &BacklogConfig, over: Option<&BacklogOverride>) -> String {
    let mark = |inherited: bool| if inherited { " (default)" } else { "" };
    let inherits = |set: bool| over.is_some_and(|_| !set);
    let over = over.cloned().unwrap_or_default();
    format!(
        "max_messages {}{}, max_bytes {}{}, max_age {}{}, discard {}{}",
        backlog
            .max_messages
            .map_or("none".to_owned(), |n| n.to_string()),
        mark(inherits(over.max_messages.is_some())),
        backlog
            .max_bytes
            .map_or("none".to_owned(), |b| b.to_string()),
        mark(inherits(over.max_bytes.is_some())),
        backlog
            .max_age
            .map_or("none".to_owned(), |d| humantime::format_duration(d)
                .to_string()),
        mark(inherits(over.max_age.is_some())),
        backlog.discard.as_str(),
        mark(inherits(over.discard.is_some())),
    )
}

fn on_failure_line(on_failure: &OnFailureConfig) -> String {
    let retry = &on_failure.retry;
    let attempts = retry
        .max_attempts
        .map_or("unlimited".to_owned(), |n| n.to_string());
    let limits = &on_failure.limits;
    let max_age = limits.max_age.map_or("none".to_owned(), |d| {
        humantime::format_duration(d).to_string()
    });
    format!(
        "retry {}..{} (attempts: {attempts}); exhausted: {}; limits: {} messages, {}, max_age {max_age}; discard: {}",
        humantime::format_duration(retry.initial),
        humantime::format_duration(retry.max),
        match on_failure.exhausted {
            ExhaustedConfig::Block => "block",
            ExhaustedConfig::Skip => "skip",
        },
        limits.max_messages,
        limits.max_bytes,
        match on_failure.discard {
            DiscardConfig::Block => "block",
            DiscardConfig::Old => "old",
        },
    )
}

/// Read each source's published tables and set each pipeline's selection.
async fn add_tables(config: &Config, description: &mut Description) -> Result<(), String> {
    let registry = default_sink_registry();
    for (source, described) in config.sources.iter().zip(&mut description.sources) {
        let secrets = passwords(&source.connection);
        let scrub = |mut message: String| {
            for secret in &secrets {
                message = message.replace(secret.as_str(), "***");
            }
            message
        };
        let tables = walle_source_postgres::preflight::publication_tables(
            &source.connection,
            &source.publication,
        )
        .await
        .map_err(|e| format!("source {}: {}", source.id, scrub(e)))?;
        for (pipeline, described) in config
            .pipelines
            .iter()
            .zip(&mut description.pipelines)
            .filter(|(pipeline, _)| pipeline.source == source.id)
        {
            let transform = build_transform(&registry, pipeline).map_err(|e| {
                // The error may echo the sink's config.
                format!("pipeline {}: cannot compile the transform", pipeline.id)
                    + &format!(" ({})", transform_error_field(&e.to_string()))
            })?;
            described.selected_tables = Some(
                tables
                    .iter()
                    .filter(|(schema, table)| transform.selects_table(schema, table))
                    .map(|(schema, table)| format!("{schema}.{table}"))
                    .collect(),
            );
        }
        described.published_tables = Some(
            tables
                .iter()
                .map(|(schema, table)| format!("{schema}.{table}"))
                .collect(),
        );
    }
    Ok(())
}

/// A replay that has not ended, as read: pipeline, id, state and target.
type ReplayRow = (String, String, String, Option<String>);

/// Set the replays that have not ended, from the system DB's `walle.replays` (read only), in the
/// order they were created. As with [`add_namespaces`], a system DB that cannot be read leaves
/// them unset, with a warning.
async fn add_replays(config: &Config, description: &mut Description) {
    const OPEN: &str = "WHERE state IN ('pending', 'running') ORDER BY seq";
    let read = async {
        if let SystemBackend::Sqlite(url) = config.system_backend() {
            let query = format!("SELECT pipeline, id, state, target FROM replays {OPEN}");
            return sqlite_rows(config, &url.path, "replays", &query).await;
        }
        let mut conn = sqlx::PgConnection::connect(&config.system_db).await?;
        let exists: bool = sqlx::query_scalar("SELECT to_regclass('walle.replays') IS NOT NULL")
            .fetch_one(&mut conn)
            .await?;
        let rows = match exists {
            false => None,
            true => {
                let query = format!("SELECT pipeline, id, state, target FROM walle.replays {OPEN}");
                Some(
                    sqlx::query_as::<_, ReplayRow>(sqlx::AssertSqlSafe(query))
                        .fetch_all(&mut conn)
                        .await?,
                )
            }
        };
        conn.close().await?;
        Ok::<_, sqlx::Error>(rows)
    };
    let Some(Some(rows)) = read_system_db(config, "the replays", read).await else {
        return;
    };
    let mut running: BTreeMap<String, Vec<RunningReplay>> = BTreeMap::new();
    for (pipeline, id, state, target) in rows {
        running
            .entry(pipeline)
            .or_default()
            .push(RunningReplay { id, state, target });
    }
    description.running_replays = Some(running);
}

/// `read`'s answer, bounded and with its error's passwords masked; `None` with a warning when
/// it fails or takes too long.
async fn read_system_db<T>(
    config: &Config,
    what: &str,
    read: impl Future<Output = Result<T, sqlx::Error>>,
) -> Option<T> {
    match tokio::time::timeout(NAMESPACES_TIMEOUT, read).await {
        Ok(Ok(value)) => Some(value),
        Ok(Err(error)) => {
            let mut message = error.to_string();
            for secret in passwords(&config.system_db) {
                message = message.replace(secret.as_str(), "***");
            }
            tracing::warn!(error = %message, "cannot read {what} from the system DB");
            None
        }
        Err(_) => {
            tracing::warn!("timed out reading {what} from the system DB");
            None
        }
    }
}

/// The rows of `query` on the SQLite system DB at `path` (read only); `None` while the file or
/// `table` does not exist.
async fn sqlite_rows<T>(
    config: &Config,
    path: &std::path::Path,
    table: &str,
    query: &str,
) -> Result<Option<Vec<T>>, sqlx::Error>
where
    T: for<'r> sqlx::FromRow<'r, sqlx::sqlite::SqliteRow> + Send + Unpin,
{
    if !path.exists() {
        return Ok(None);
    }
    let SystemDb::Sqlite { db, .. } = SystemDb::connect(config, Purpose::Cli)
        .await
        .map_err(|e| sqlx::Error::Configuration(e.to_string().into()))?
    else {
        unreachable!("a sqlite: system_db opens a SQLite system DB");
    };
    let exists: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?1)",
    )
    .bind(table)
    .fetch_one(db.reader())
    .await?;
    let rows = match exists {
        false => None,
        true => Some(
            sqlx::query_as::<_, T>(sqlx::AssertSqlSafe(query.to_owned()))
                .fetch_all(db.reader())
                .await?,
        ),
    };
    db.writer().close().await;
    db.reader().close().await;
    Ok(rows)
}

/// Upper bound for reading the namespaces from the system DB.
const NAMESPACES_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

/// Set each source's namespace from the system DB's `walle.log_namespaces` (read only). A
/// system DB that cannot be read leaves them unset, with a warning: the sources were described.
async fn add_namespaces(config: &Config, description: &mut Description) {
    let read = async {
        if let SystemBackend::Sqlite(url) = config.system_backend() {
            let query = "SELECT namespace, base, partitions FROM log_namespaces";
            let rows = sqlite_rows(config, &url.path, "log_namespaces", query).await?;
            return Ok(rows.unwrap_or_default());
        }
        let mut conn = sqlx::PgConnection::connect(&config.system_db).await?;
        let exists: bool =
            sqlx::query_scalar("SELECT to_regclass('walle.log_namespaces') IS NOT NULL")
                .fetch_one(&mut conn)
                .await?;
        let rows: Vec<(String, i32, i32)> = match exists {
            false => Vec::new(),
            true => {
                sqlx::query_as("SELECT namespace, base, partitions FROM walle.log_namespaces")
                    .fetch_all(&mut conn)
                    .await?
            }
        };
        conn.close().await?;
        Ok::<_, sqlx::Error>(rows)
    };
    let Some(rows) = read_system_db(config, "the log namespaces", read).await else {
        return;
    };
    for source in &mut description.sources {
        let physical =
            rows.iter()
                .find(|(id, _, _)| *id == source.id)
                .and_then(|&(_, base, partitions)| {
                    let base = u32::try_from(base).ok()?;
                    let partitions = u32::try_from(partitions).ok()?;
                    Some([base, base + partitions.saturating_sub(1)])
                });
        source.namespace = Some(NamespaceDescription {
            id: source.id.clone(),
            physical,
        });
    }
}

/// The part of a compile error that names the field, never more than the first line.
fn transform_error_field(error: &str) -> &str {
    error.lines().next().unwrap_or(error)
}

fn list(items: &[String]) -> String {
    if items.is_empty() {
        "none".into()
    } else {
        items.join(", ")
    }
}

/// `id (state, sink)` of each of `replays`.
fn replay_list(replays: &[RunningReplay]) -> String {
    let one = |r: &RunningReplay| {
        let to = match &r.target {
            None => "own sink".to_owned(),
            Some(name) => format!("to {name}"),
        };
        format!("{} ({}, {to})", r.id, r.state)
    };
    list(&replays.iter().map(one).collect::<Vec<_>>())
}

/// The text form: top-level `key: value` lines, then a block per source and per pipeline with
/// two-space indented `key: value` lines in the field order of the structs.
fn render(d: &Description) -> String {
    let mut out = String::new();
    let mut line = |indent: &str, key: &str, value: &str| {
        out.push_str(&format!("{indent}{key}: {value}\n"));
    };
    line("", "system_db", &d.system_db);
    line("", "log_partitions", &d.log_partitions.to_string());
    line("", "log_orphan_grace", &d.log_orphan_grace);
    line("", "log_retention", &d.log_retention);
    line("", "log_backlog", &d.log_backlog);
    line("", "admin", d.admin.as_deref().unwrap_or("disabled"));
    line("", "system_db_migrations", &d.system_db_migrations);
    if let Some(cluster) = &d.cluster {
        line("", "cluster", &cluster.mode);
        line("  ", "lease_ttl", &cluster.lease_ttl);
        line("  ", "renew_interval", &cluster.renew_interval);
        line("  ", "safety_margin", &cluster.safety_margin);
        let takeover: Vec<String> = cluster
            .takeover_terminate
            .iter()
            .map(|(source, on)| format!("{source}={on}"))
            .collect();
        line("  ", "takeover_terminate", &list(&takeover));
    }
    for source in &d.sources {
        line("", "source", &source.id);
        line("  ", "connection", &source.connection);
        line("  ", "publication", &source.publication);
        line("  ", "slot", &source.slot);
        line(
            "  ",
            "initial_snapshot",
            &source.initial_snapshot.to_string(),
        );
        if let Some(tables) = &source.published_tables {
            line("  ", "published_tables", &list(tables));
        }
        // Decision N1: a source's namespace is its id.
        let namespace = match &source.namespace {
            None => source.id.clone(),
            Some(NamespaceDescription {
                id,
                physical: Some([first, last]),
            }) => format!("{id} (physical partitions {first}-{last})"),
            Some(NamespaceDescription { id, physical: None }) => {
                format!("{id} (not created yet: its reader creates it at its first start)")
            }
        };
        line("  ", "namespace", &namespace);
    }
    for p in &d.pipelines {
        line("", "pipeline", &p.id);
        line("  ", "source", &p.source);
        line("  ", "sink_kind", &p.sink_kind);
        line("  ", "delivery", &p.delivery);
        line(
            "  ",
            "tables_include",
            &p.tables_include.as_deref().map_or("all".to_owned(), list),
        );
        line("  ", "tables_exclude", &list(&p.tables_exclude));
        line("  ", "ops", &list(&p.ops));
        line("  ", "filter", p.filter.as_deref().unwrap_or("none"));
        let route: Vec<String> = p.route.iter().map(|(k, v)| format!("{k}={v}")).collect();
        line("  ", "route", &list(&route));
        if p.columns.is_empty() {
            line("  ", "columns", "none");
        } else {
            line("  ", "columns", "");
            for column in &p.columns {
                line("    ", "-", column);
            }
        }
        if !p.enrich.is_empty() {
            line("  ", "enrich", "");
            for e in &p.enrich {
                line("    ", "-", &e.name);
                line("      ", "tables", &list(&e.tables));
                line("      ", "query", &e.query);
                line("      ", "key", &e.key);
                line("      ", "join_on", &e.join_on);
                line("      ", "required", &e.required.to_string());
                line("      ", "dsn", &e.dsn);
                line("      ", "timeout", &e.timeout);
                line("      ", "max_connections", &e.max_connections.to_string());
            }
        }
        if !p.functions.is_empty() {
            line("  ", "functions", "");
            for f in &p.functions {
                line("    ", "-", &f.function);
                line("      ", "timeout", &f.timeout);
                line(
                    "      ",
                    "undeclared",
                    f.undeclared.as_deref().unwrap_or("none"),
                );
                line("      ", "specials", &f.specials);
            }
        }
        line("  ", "on_failure", &p.on_failure);
        line("  ", "backlog", &p.backlog);
        line("  ", "on_transform_error", &p.on_transform_error);
        line("  ", "initial_snapshot", &p.initial_snapshot.to_string());
        if let Some(tables) = &p.selected_tables {
            line("  ", "selected_tables", &list(tables));
        }
        if let Some(replays) = d.running_replays.as_ref().and_then(|r| r.get(&p.id)) {
            line("  ", "replays", &replay_list(replays));
        }
    }
    // A replay outlives its pipeline's removal until the janitor ends it.
    let running = d.running_replays.iter().flatten();
    for (id, replays) in running.filter(|(id, _)| d.pipelines.iter().all(|p| p.id != **id)) {
        line("", "pipeline", &format!("{id} (not in the config)"));
        line("  ", "replays", &replay_list(replays));
    }
    out
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use super::*;

    fn load(yaml: &str) -> Config {
        use std::sync::atomic::{AtomicUsize, Ordering};
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let path = std::env::temp_dir().join(format!(
            "walle-describe-{}-{}.yaml",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::write(&path, yaml).unwrap();
        let config = Config::load(&path);
        std::fs::remove_file(&path).unwrap();
        config.unwrap()
    }

    async fn text(config: &Config, json: bool) -> String {
        let mut out = Vec::new();
        run_describe(config, false, json, &mut out).await.unwrap();
        String::from_utf8(out).unwrap()
    }

    #[tokio::test]
    async fn describe_example_offline() {
        let path = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../../examples/walle.yaml");
        let config = Config::load(&path).unwrap();
        let expected = "\
system_db: postgres://walle@localhost:5432/walle
log_partitions: 16
log_orphan_grace: 1day
log_retention: keep 0s, interval 1s, batch 5000, vacuum_every 5s
log_backlog: max_messages none, max_bytes 10.0 GiB, max_age none, discard block
admin: 0.0.0.0:9464
system_db_migrations: auto
source: main
  connection: postgres://replicator@localhost:5433/app
  publication: walle_pub
  slot: supabase_etl_apply_main
  initial_snapshot: false
  namespace: main
pipeline: users-to-hook
  source: main
  sink_kind: webhook
  delivery: at_least_once
  tables_include: all
  tables_exclude: none
  ops: insert, update, delete, truncate, message, read
  filter: none
  route: none
  columns: none
  on_failure: retry 1s..10m (attempts: unlimited); exhausted: block; limits: 100000 messages, 256.0 MiB, max_age none; discard: block
  backlog: max_messages none (default), max_bytes 10.0 GiB (default), max_age none (default), discard block (default)
  on_transform_error: dead
  initial_snapshot: false
";
        assert_eq!(text(&config, false).await, expected);
    }

    const SECRET_YAML: &str = "\
system_db: postgres://u:dbpass-1234@db:5432/walle?sslpassword=keypass-5678
sources:
  - { id: s, kind: postgres, connection: 'postgres://r:srcpass-9999@src:5432/app', publication: p }
pipelines:
  - id: p1
    source: s
    sink: { kind: webhook, config: { url: 'http://hook.example/path-tok-abcdef', headers: { authorization: 'Bearer hdr-token-4321' } } }
";

    #[tokio::test]
    async fn describe_never_prints_sink_config_or_password() {
        let config = load(SECRET_YAML);
        for json in [false, true] {
            let out = text(&config, json).await;
            for secret in [
                "dbpass-1234",
                "keypass-5678",
                "srcpass-9999",
                "hook.example",
                "path-tok-abcdef",
                "hdr-token-4321",
                "Bearer",
            ] {
                assert!(!out.contains(secret), "{secret} in {out}");
            }
            assert!(out.contains("webhook"));
            assert!(out.contains("postgres://u@db:5432/walle"));
        }
    }

    #[tokio::test]
    async fn describe_json_round_trips() {
        let config = load(SECRET_YAML);
        let value: serde_json::Value = serde_json::from_str(&text(&config, true).await).unwrap();
        for key in [
            "system_db",
            "log_partitions",
            "log_orphan_grace",
            "log_retention",
            "log_backlog",
            "admin",
            "system_db_migrations",
            "sources",
            "pipelines",
        ] {
            assert!(value.get(key).is_some(), "{key}");
        }
        let source = &value["sources"][0];
        assert_eq!(source["id"], "s");
        assert_eq!(source["published_tables"], serde_json::Value::Null);
        let pipeline = &value["pipelines"][0];
        assert_eq!(pipeline["sink_kind"], "webhook");
        assert_eq!(pipeline["delivery"], "at_least_once");
        assert_eq!(pipeline["tables_include"], serde_json::Value::Null);
        assert_eq!(pipeline["ops"].as_array().unwrap().len(), 6);
        assert_eq!(pipeline["selected_tables"], serde_json::Value::Null);
    }

    /// A pipeline whose filter and route header interpolate `${SECRET_X}`.
    const INTERPOLATED_YAML: &str = "\
system_db: postgres://u@db:5432/walle
sources:
  - { id: s, kind: postgres, connection: 'postgres://r@src:5432/app', publication: p }
pipelines:
  - id: p1
    source: s
    sink: { kind: webhook, config: { url: 'http://x' } }
    filter: \"op != '${SECRET_X}'\"
    route: { headers: \"{'authorization': 'Bearer ${SECRET_X}'}\" }
";

    #[tokio::test]
    async fn describe_marks_inherited_backlog_limits() {
        let yaml = SECRET_YAML.replace(
            "    sink:",
            "    backlog: { max_bytes: 1GiB, max_age: null, discard: old }\n    sink:",
        ) + "log: { orphan_grace: null, backlog: { max_age: 1h } }\n";
        let config = load(&yaml);
        let out = text(&config, false).await;
        assert!(out.contains("log_orphan_grace: never\n"), "{out}");
        assert!(
            out.contains("  backlog: max_messages none (default), max_bytes 1.0 GiB, max_age none, discard old\n"),
            "{out}"
        );
        let value: serde_json::Value = serde_json::from_str(&text(&config, true).await).unwrap();
        assert_eq!(
            value["log_backlog"],
            "max_messages none, max_bytes 10.0 GiB, max_age 1h, discard block"
        );
        assert_eq!(
            value["pipelines"][0]["backlog"],
            "max_messages none (default), max_bytes 1.0 GiB, max_age none, discard old"
        );
    }

    const SECRET_VALUE: &str = "s3cr3t-value";

    fn load_interpolated(yaml: &str) -> Config {
        Config::parse_with_env(yaml, |name| {
            (name == "SECRET_X").then(|| SECRET_VALUE.to_owned())
        })
        .unwrap()
    }

    /// A transform that no longer compiles when the catalog is built (here: the filter text
    /// replaced after load): the error shows the reference, never the value.
    #[test]
    fn catalog_error_never_quotes_an_interpolated_value() {
        let mut config = load_interpolated(INTERPOLATED_YAML);
        let broken = format!("op != '{SECRET_VALUE}' &&");
        config.pipelines[0].filter = Some(broken.clone());
        config.pipelines[0].written.as_mut().unwrap().filter = Some(broken);
        let Err(err) = catalog(&config) else {
            panic!("expected a compile error");
        };
        assert!(!err.contains(SECRET_VALUE), "{err}");
        assert!(err.contains("${SECRET_X}"), "{err}");
    }

    /// `filter` and `route` are shown as written: `walle describe` (text and JSON) and the
    /// digest's input keep `${SECRET_X}` and never hold its value.
    #[tokio::test]
    async fn describe_shows_expressions_uninterpolated() {
        let config = load_interpolated(INTERPOLATED_YAML);
        let digest_input = json_text(&describe(&config)).unwrap();
        for out in [
            text(&config, false).await,
            text(&config, true).await,
            digest_input,
        ] {
            assert!(!out.contains(SECRET_VALUE), "{out}");
            assert!(out.contains("op != '${SECRET_X}'"), "{out}");
            assert!(out.contains("Bearer ${SECRET_X}"), "{out}");
        }
        assert_eq!(
            catalog(&config).unwrap().digest,
            blake3::hash(text(&config, true).await.as_bytes())
                .to_hex()
                .to_string()
        );
    }

    const BUILTINS_YAML: &str = "\
system_db: postgres://u@db:5432/walle
sources:
  - { id: s, kind: postgres, connection: 'postgres://r@src:5432/app', publication: p }
pipelines:
  - id: p1
    source: s
    sink: { kind: webhook, config: { url: 'http://x' } }
    columns:
      - tables: [public.t]
        compute: { c: \"after.x + '${SECRET_X}'\" }
        hash: { columns: [email], key: \"${SECRET_X}-hash-key-0123\" }
        set: { label: \"${SECRET_X}\" }
        drop_if: \"after.x == '${SECRET_X}'\"
        explode: { expr: \"after.l + ['${SECRET_X}']\", as: e }
";

    /// `walle describe` (text and JSON) and the catalog show `hash.key` as `<redacted>`, always:
    /// no part of the key.
    #[tokio::test]
    async fn hash_key_redacted() {
        let config = load_interpolated(BUILTINS_YAML);
        let built = catalog(&config).unwrap();
        let served = serde_json::to_string(&built.pipelines[0].description).unwrap();
        for out in [
            text(&config, false).await,
            text(&config, true).await,
            served,
        ] {
            assert!(!out.contains("hash-key"), "{out}");
            assert!(!out.contains(SECRET_VALUE), "{out}");
            assert!(out.contains("<redacted>"), "{out}");
        }
        // A key that is not interpolated is hidden, too.
        let literal = BUILTINS_YAML.replace("${SECRET_X}-hash-key-0123", "literal-key-0123456789");
        let config = load_interpolated(&literal);
        let out = text(&config, true).await;
        assert!(!out.contains("literal-key"), "{out}");
        assert!(out.contains("<redacted>"), "{out}");
    }

    /// `compute`, `set`, `drop_if` and `explode` are shown as written: `${SECRET_X}` intact, in
    /// `walle describe`, the catalog and a compile error.
    #[tokio::test]
    async fn compute_shown_as_written() {
        let config = load_interpolated(BUILTINS_YAML);
        let built = catalog(&config).unwrap();
        let served = serde_json::to_string(&built.pipelines[0].description).unwrap();
        for out in [
            text(&config, false).await,
            text(&config, true).await,
            served,
        ] {
            assert!(!out.contains(SECRET_VALUE), "{out}");
            assert!(out.contains("c=after.x + '${SECRET_X}'"), "{out}");
            assert!(out.contains("label=${SECRET_X}"), "{out}");
            assert!(out.contains("drop_if after.x == '${SECRET_X}'"), "{out}");
            assert!(out.contains("explode after.l + ['${SECRET_X}']"), "{out}");
        }
        // A compile error (here after the rule's text changed) never quotes the value.
        let mut config = load_interpolated(BUILTINS_YAML);
        let broken = format!("after.x == '{SECRET_VALUE}' &&");
        config.pipelines[0].columns[0]
            .compute
            .insert("c".into(), broken.clone());
        config.pipelines[0].written.as_mut().unwrap().columns[0]
            .compute
            .insert("c".into(), broken);
        let Err(err) = catalog(&config) else {
            panic!("expected a compile error");
        };
        assert!(!err.contains(SECRET_VALUE), "{err}");
        assert!(err.contains("columns[0].compute.c"), "{err}");
    }

    const ENRICH_YAML: &str = "\
system_db: postgres://u@db:5432/walle
sources:
  - { id: s, kind: postgres, connection: 'postgres://r@src:5432/app', publication: p }
pipelines:
  - id: p1
    source: s
    sink: { kind: webhook, config: { url: 'http://x' } }
    enrich:
      - name: customer
        tables: [public.orders]
        query: \"SELECT id, name FROM customers WHERE tenant = '${SECRET_X}' AND id = ANY($1::int8[])\"
        key: id
        join_on: \"after != null ? after.customer_id : (before != null ? before.customer_id : null)\"
        dsn: \"postgres://reader:${SECRET_X}@replica.internal:5432/app\"
      - name: plan
        tables: [public.orders]
        query: \"SELECT code FROM plans WHERE code = ANY($1)\"
        key: code
        join_on: \"after.plan\"
";

    /// `walle describe` (text and JSON) and the catalog show an enrichment's `dsn` as
    /// `<redacted>`: no part of its password or host. `query` is shown as written.
    #[tokio::test]
    async fn enrich_dsn_redacted() {
        let config = load_interpolated(ENRICH_YAML);
        let built = catalog(&config).unwrap();
        let served = serde_json::to_string(&built.pipelines[0].description).unwrap();
        for out in [
            text(&config, false).await,
            text(&config, true).await,
            served,
        ] {
            assert!(!out.contains(SECRET_VALUE), "{out}");
            assert!(!out.contains("replica.internal"), "{out}");
            assert!(!out.contains("reader"), "{out}");
            assert!(out.contains("<redacted>"), "{out}");
            assert!(out.contains("tenant = '${SECRET_X}'"), "{out}");
            assert!(
                out.contains("after != null ? after.customer_id : (before != null ? before.customer_id : null)"),
                "{out}"
            );
        }
        let text = text(&config, false).await;
        assert!(text.contains("      dsn: <redacted>\n"), "{text}");
        // The second enrichment runs on the source connection.
        assert!(text.contains("      dsn: source\n"), "{text}");
        // A literal dsn is hidden, too.
        let literal = ENRICH_YAML.replace("${SECRET_X}@", "literal-pass@");
        let out = text_of(&load_interpolated(&literal)).await;
        assert!(!out.contains("literal-pass"), "{out}");
        assert!(!out.contains("replica.internal"), "{out}");
    }

    /// A pipeline without enrichments has no `enrich` key, so its digest is unchanged.
    #[tokio::test]
    async fn no_enrich_key_without_enrichments() {
        let config = load(SECRET_YAML);
        let value: serde_json::Value = serde_json::from_str(&text(&config, true).await).unwrap();
        assert!(value["pipelines"][0].get("enrich").is_none(), "{value}");
    }

    /// `walle describe` (text and JSON) and the catalog list a pipeline's Python functions as
    /// `path:function`, in order. The functions are set after load, so this runs in a build
    /// without `python` too (whose config load refuses them).
    #[tokio::test]
    async fn describe_lists_functions() {
        use crate::config::{FunctionConfig, SpecialsConfig, UndeclaredConfig};
        let mut config = load(SECRET_YAML);
        config.pipelines[0].functions = vec![
            FunctionConfig {
                path: "/etc/walle/functions/orders.py".into(),
                function: "tag_order".into(),
                timeout: std::time::Duration::from_millis(250),
                undeclared: Some(UndeclaredConfig::Pass),
                specials: SpecialsConfig::Reject,
            },
            FunctionConfig {
                path: "totals.py".into(),
                function: "totals".into(),
                timeout: std::time::Duration::from_secs(1),
                undeclared: None,
                specials: SpecialsConfig::Allow,
            },
        ];
        let text = text(&config, false).await;
        assert!(
            text.contains(
                "  functions: \n    -: /etc/walle/functions/orders.py:tag_order\n      timeout: \
                 250ms\n      undeclared: pass\n      specials: reject\n    -: totals.py:totals\n      \
                 timeout: 1s\n      undeclared: none\n      specials: allow\n"
            ),
            "{text}"
        );
        let json: serde_json::Value =
            serde_json::from_str(&self::text(&config, true).await).unwrap();
        assert_eq!(
            json["pipelines"][0]["functions"],
            serde_json::json!([
                { "function": "/etc/walle/functions/orders.py:tag_order", "timeout": "250ms",
                  "undeclared": "pass", "specials": "reject" },
                { "function": "totals.py:totals", "timeout": "1s", "undeclared": null,
                  "specials": "allow" },
            ])
        );
        let built = catalog(&config).unwrap();
        assert_eq!(built.pipelines[0].description.functions.len(), 2);
        // Without functions the key is left out, so the digest does not change.
        let plain: serde_json::Value =
            serde_json::from_str(&self::text(&load(SECRET_YAML), true).await).unwrap();
        assert!(plain["pipelines"][0].get("functions").is_none(), "{plain}");
    }

    async fn text_of(config: &Config) -> String {
        text(config, true).await + &text(config, false).await
    }

    /// The worker's transform is compiled from the interpolated text: the change carries the
    /// real header value.
    #[test]
    fn compiled_transform_uses_interpolated_value() {
        let config = load_interpolated(INTERPOLATED_YAML);
        let transform = std::sync::Arc::new(
            config.pipelines[0]
                .compile_transform(&default_sink_registry())
                .unwrap(),
        );
        let out = match transform.runner().apply(walle_testkit::change("s", 1, 1)) {
            walle_transform::Verdict::Deliver(walle_transform::Outputs::One(change)) => change,
            other => panic!("{other:?}"),
        };
        let route = &out.route.as_deref().expect("routed").0;
        assert_eq!(
            route["headers"],
            walle_core::RouteValue::Map(
                [("authorization".to_owned(), format!("Bearer {SECRET_VALUE}"))].into()
            )
        );
    }

    /// The API's status routes serve the catalog built from a config with secrets in it, some
    /// interpolated into CEL text.
    #[tokio::test]
    async fn responses_never_contain_secrets() {
        use opentelemetry::metrics::MeterProvider as _;
        let config = load_interpolated(
            "\
system_db: postgres://u@db:5432/walle
sources:
  - { id: s, kind: postgres, connection: 'postgres://r:pw-456@src:5432/app', publication: p }
pipelines:
  - id: p1
    source: s
    sink: { kind: webhook, config: { url: 'http://hook.example/x', headers: { authorization: 'Bearer secret-token-123' } } }
    route: { headers: \"{'authorization': 'Bearer ${SECRET_X}'}\" }
",
        );
        let log = std::sync::Arc::new(walle_testkit::MemoryLog::new(1));
        let state = walle_api::state::ApiState::new(
            &walle_api::config::ApiConfig::default(),
            catalog(&config).unwrap(),
            walle_api::state::InstanceInfo::new("test", vec!["api".into()]),
            opentelemetry::metrics::noop::NoopMeterProvider::new().meter("walle"),
            walle_api::state::Stores {
                audit: std::sync::Arc::new(walle_testkit::MemoryAudit::new()),
                instances: std::sync::Arc::new(walle_testkit::MemoryInstances::new()),
                logs: walle_api::state::Stores::log_of("s", log.clone()),
                retention: log,
                parking: std::sync::Arc::new(walle_testkit::MemoryParking::new()),
                backfills: std::sync::Arc::new(walle_testkit::MemoryBackfills::new()),
                schemas: std::sync::Arc::new(walle_testkit::MemorySchemaRegistry::new()),
                controls: std::sync::Arc::new(walle_testkit::MemoryControls::new()),
                replays: std::sync::Arc::new(walle_testkit::MemoryReplays::new(
                    std::sync::Arc::new(walle_testkit::MemoryLog::new(1)),
                )),
                cluster: None,
                sessions: None,
            },
        )
        .unwrap();
        let bound = walle_api::server::bind("127.0.0.1:0".parse().unwrap())
            .await
            .unwrap();
        let server = walle_api::server::serve(bound, state);
        for path in [
            "/api/v1/sources",
            "/api/v1/sources/s",
            "/api/v1/pipelines",
            "/api/v1/pipelines/p1",
        ] {
            let response = reqwest::get(format!("http://{}{path}", server.addr()))
                .await
                .unwrap();
            assert_eq!(response.status(), 200, "{path}");
            let body = response.text().await.unwrap();
            for secret in ["secret-token-123", "pw-456", "hook.example", SECRET_VALUE] {
                assert!(!body.contains(secret), "{secret} in {path}: {body}");
            }
            // What is served: the connection without its password, the sink's kind.
            if path.contains("sources") {
                assert!(body.contains("postgres://r@src:5432/app"), "{path}: {body}");
            } else {
                assert!(body.contains("\"kind\":\"webhook\""), "{path}: {body}");
                assert!(body.contains("Bearer ${SECRET_X}"), "{path}: {body}");
            }
        }
        server.stop().await;
    }

    /// An operator reproduces the digest with `walle describe --json | b3sum`.
    #[tokio::test]
    async fn catalog_digest_hashes_describe_json_output() {
        let config = load(SECRET_YAML);
        let printed = text(&config, true).await;
        assert!(printed.ends_with("}\n"), "{printed}");
        let expected = blake3::hash(printed.as_bytes()).to_hex().to_string();
        assert_eq!(catalog(&config).unwrap().digest, expected);
    }

    const GOLDEN_YAML: &str = "
system_db: postgres://walle:pw@localhost:5432/walle
sources:
  - id: main
    kind: postgres
    connection: postgres://r:pw@localhost:5433/app
    publication: walle_pub
pipelines:
  - id: orders
    source: main
    sink: { kind: stdout, delivery: at_least_once }
";

    /// A pipeline's membership digest covers its function files' contents (SHA-256), not only
    /// `path:function`: two members whose file differs at one path have different digests, and
    /// the same contents give the same digest. A pipeline without functions hashes as before.
    #[test]
    fn pipeline_digest_hashes_function_files() {
        use crate::config::{FunctionConfig, SpecialsConfig};
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("orders.py");
        let mut config = load(SECRET_YAML);
        let plain = pipeline_digest(&config, &config.pipelines[0]);
        let scoped = (
            config.log.partitions,
            describe_pipeline(&config, &config.pipelines[0]),
        );
        assert_eq!(
            plain,
            walle_api::catalog::digest(&serde_json::to_vec(&scoped).unwrap()),
            "unchanged without functions"
        );
        config.pipelines[0].functions = vec![FunctionConfig {
            path: path.clone(),
            function: "tag_order".into(),
            timeout: std::time::Duration::from_secs(1),
            undeclared: None,
            specials: SpecialsConfig::Reject,
        }];
        let with = |source: &str| {
            std::fs::write(&path, source).unwrap();
            pipeline_digest(&config, &config.pipelines[0])
        };
        let a = with("def tag_order(c):\n    return [c]\n");
        let b = with("def tag_order(c):\n    return []\n");
        assert_ne!(a, b, "different contents, one path");
        assert_eq!(a, with("def tag_order(c):\n    return [c]\n"));
        assert_ne!(a, plain);
    }

    /// A config without `cluster` hashes exactly as it did before the key existed.
    #[test]
    fn config_digest_unchanged_without_cluster() {
        let config = load(GOLDEN_YAML);
        assert_eq!(
            digest(&config).unwrap(),
            "b56db4378e023ee7ae2fd770d74144d53d49f2b88bd4e4409b9b30348553fc55"
        );
    }

    /// A `cluster` block is described, with its defaults and each source's `takeover_terminate`,
    /// and changes the digest; a config without one prints no `cluster` key at all.
    #[tokio::test]
    async fn describe_shows_the_cluster_block_only_when_configured() {
        let without = load(GOLDEN_YAML);
        assert!(!text(&without, true).await.contains("cluster"));
        assert!(!text(&without, false).await.contains("cluster"));
        let with = load(&format!("{GOLDEN_YAML}cluster: {{ mode: distributed }}\n"));
        let json: serde_json::Value = serde_json::from_str(&text(&with, true).await).unwrap();
        assert_eq!(json["cluster"]["mode"], "distributed");
        assert_eq!(json["cluster"]["lease_ttl"], "10s");
        assert_eq!(json["cluster"]["takeover_terminate"]["main"], true);
        assert!(
            text(&with, false)
                .await
                .contains("cluster: distributed\n  lease_ttl: 10s")
        );
        assert_ne!(digest(&with).unwrap(), digest(&without).unwrap());
    }

    /// With `--connect`, each pipeline shows its replays that have not ended, read from the
    /// system DB; ended ones are not shown, and the digest's input holds none.
    #[tokio::test]
    async fn describe_shows_running_replays() {
        use walle_core::log::WriterLease;
        use walle_core::replay::{ReplayRange, ReplaySpec, Selection};

        let dir = std::env::temp_dir().join(format!("walle-describe-{}", uuid::Uuid::now_v7()));
        std::fs::create_dir_all(&dir).unwrap();
        let yaml = format!(
            "
system_db: \"sqlite://{}\"
sources:
  - {{ id: main, kind: postgres, connection: 'postgres://u@h/app', publication: p }}
pipelines:
  - {{ id: orders, source: main, sink: {{ kind: stdout }},
      replay: {{ targets: {{ side: {{ kind: stdout }} }} }} }}
  - {{ id: quiet, source: main, sink: {{ kind: stdout }} }}
",
            dir.join("walle.db").display()
        );
        let config = Config::parse_with_env(&yaml, |_| None).unwrap();

        // No system DB yet: nothing to show, and none is created.
        let mut before = describe(&config);
        add_replays(&config, &mut before).await;
        assert!(before.running_replays.is_none());
        assert!(!dir.join("walle.db").exists());

        crate::migrate::run_migrate(&config, false, false, false, &mut Vec::new())
            .await
            .unwrap();
        let system = SystemDb::connect(&config, Purpose::Cli).await.unwrap();
        let namespaces = system
            .log_namespaces(crate::system::PoolRole::Api)
            .await
            .unwrap();
        let source = walle_core::SourceId::from("main");
        let log = namespaces.open(&source).await.unwrap();
        let lease = WriterLease {
            writer: "reader:main".into(),
            epoch: 1,
        };
        log.append(&lease, 0, vec![walle_testkit::change("main", 1, 1)])
            .await
            .unwrap();
        let replays = system.replays(crate::system::PoolRole::Api).await.unwrap();
        let spec = |target: Option<&str>| ReplaySpec {
            pipeline: "orders".into(),
            target: target.map(str::to_owned),
            selection: Selection::Offsets,
            ranges: vec![ReplayRange {
                partition: 0,
                from: walle_core::log::Offset(0),
                to: walle_core::log::Offset(1),
                cursor: None,
            }],
            tables: Vec::new(),
            keys: Vec::new(),
            rate: None,
            from_log_start: false,
        };
        let first = replays.create(&source, spec(None), None).await.unwrap();
        let second = replays
            .create(&source, spec(Some("side")), None)
            .await
            .unwrap();
        let ended = replays.create(&source, spec(None), None).await.unwrap();
        replays.cancel(&ended.id).await.unwrap();
        let mut gone = spec(None);
        gone.pipeline = "removed".into();
        let gone = replays.create(&source, gone, None).await.unwrap();
        system.close().await;

        let mut described = describe(&config);
        add_replays(&config, &mut described).await;
        let out = render(&described);
        let expected = format!(
            "  replays: {} (pending, own sink), {} (pending, to side)\n",
            first.id, second.id
        );
        assert!(out.contains(&expected), "{out}");
        // An open replay of a pipeline the config lost is shown too.
        let removed = format!(
            "pipeline: removed (not in the config)\n  replays: {} (pending, own sink)\n",
            gone.id
        );
        assert!(out.contains(&removed), "{out}");
        assert_eq!(out.matches("  replays: ").count(), 2, "{out}");
        assert!(!out.contains(&ended.id.0), "{out}");
        assert!(
            !json_text(&describe(&config))
                .unwrap()
                .contains("running_replays")
        );
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
