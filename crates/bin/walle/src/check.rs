//! `walle check`: validate the config, every pipeline's transform and sink, and with `--connect`
//! look read-only at the system DB (including its migrations) and every source. A binary built
//! with the `python` feature also loads every pipeline's Python functions as `walle run` does.
//!
//! Nothing is created anywhere: the catalog queries behind `--connect` only read.

use std::io::Write;
use std::path::Path;

use walle_core::migrations::MigrationStatus;
use walle_core::preflight::{Finding, Severity};
use walle_core::replay::{ReplayId, replay_scope};
use walle_core::retention::{
    BacklogDiscard, LimitKind, LogUsage, ReplayHold, evaluate_backlogs, evaluate_unconsumed,
    is_replay_group,
};
use walle_core::sink::{DeliveryGuarantee, SinkCheck, SinkRegistry};
use walle_source_postgres::preflight::{SourceTarget, check_source};
use walle_source_postgres::{EnrichStartError, PgEnricher};

use crate::config::{Config, PipelineConfig, ReplayConfig, SystemBackend, SystemDbMigrations};
use crate::migrate::{pending_list, status_all};
use crate::redact::passwords;
use crate::registry::default_sink_registry;
use crate::run::{ROUTE_REKEYS, ROUTE_SPLITS_KEYS, build_sink, build_transform, enrich_slots};
use crate::system::{PoolRole, Purpose, SystemDb};

const SYSTEM_DB: &str = "system_db";
/// Upper bound for one pipeline's sink check (connect and lookups).
const SINK_CHECK_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);
/// Upper bound for preparing one enrichment query (connect and describes); entries run at once.
const ENRICH_CHECK_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);
/// Why an enrichment is only a warning when its database cannot be reached: the start retries.
const ENRICH_UNREACHABLE: &str = "cannot reach the enrichment database";
/// Upper bound for reading the migration status (connect and queries of both sets).
const MIGRATIONS_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

/// Run the checks and print the findings to `out`: one line each (`{severity:<5} {subject}:
/// {check}: {message}`), or with `json` one JSON array. `true` when none is a `Fail`.
pub async fn run_check(path: &Path, connect: bool, json: bool, out: &mut dyn Write) -> bool {
    let mut findings = Vec::new();
    let mut secrets = Vec::new();
    match Config::load(path) {
        Err(e) => findings.push(Finding::new(
            "config",
            "config",
            Severity::Fail,
            e.to_string(),
        )),
        Ok(config) => {
            secrets.extend(passwords(&config.system_db));
            for source in &config.sources {
                secrets.extend(passwords(&source.connection));
            }
            for pipeline in &config.pipelines {
                for enrich in &pipeline.enrich {
                    if let Some(dsn) = &enrich.dsn {
                        secrets.extend(passwords(dsn.expose()));
                    }
                }
            }
            findings.push(Finding::new(
                "config",
                "config",
                Severity::Ok,
                format!(
                    "{} sources, {} pipelines, cluster mode {}",
                    config.sources.len(),
                    config.pipelines.len(),
                    config.cluster_mode()
                ),
            ));
            findings.extend(offline_findings(&config));
            if connect {
                findings.extend(connected_findings(&config).await);
            }
            // The functions load as at start (types, import, dry run): with `--connect` against
            // the schema registry and the source's catalog.
            #[cfg(feature = "python")]
            findings.extend(crate::python::findings(&config, connect).await);
        }
    }
    for finding in &mut findings {
        for secret in &secrets {
            finding.message = finding.message.replace(secret.as_str(), "***");
        }
    }
    let printed = if json {
        serde_json::to_string_pretty(&findings)
            .map_err(std::io::Error::other)
            .and_then(|text| writeln!(out, "{text}"))
    } else {
        findings.iter().try_for_each(|f| {
            writeln!(
                out,
                "{:<5} {}: {}: {}",
                f.severity.as_str(),
                f.subject,
                f.check,
                f.message
            )
        })
    };
    printed.is_ok() && findings.iter().all(|f| f.severity != Severity::Fail)
}

/// Per pipeline: the transform compiles and the sink builds (no network use).
fn offline_findings(config: &Config) -> Vec<Finding> {
    let registry = default_sink_registry();
    let mut findings = Vec::new();
    if config.log.orphan_grace.is_none() {
        findings.push(Finding::new(
            "log",
            "orphan_grace",
            Severity::Warn,
            "log.orphan_grace is null: the consumer group of a removed pipeline is never \
             forgotten automatically and holds retention \
             until `walle log forget-group <id>` is run",
        ));
    }
    findings.extend(replay_config_findings(config, &registry));
    // Decision N8: a source no pipeline reads has a namespace nothing consumes.
    for source in &config.sources {
        if config.pipelines.iter().any(|p| p.source == source.id) {
            continue;
        }
        findings.push(Finding::new(
            &format!("source {}", source.id),
            "pipelines",
            Severity::Warn,
            format!(
                "no pipeline reads it: its reader fills a namespace nothing consumes, held to \
                 log.backlog ({}): under discard: old trimmed from its front, under discard: \
                 block its reader waits at the limit; add a pipeline or remove the source",
                crate::log_cmd::limits_line(&walle_api::ops::log::limits_view(
                    &config.backlog_limits_default()
                ))
            ),
        ));
    }
    for (subject, pipeline) in &deliveries(config) {
        // Error texts may echo the sink config (a webhook URL, say): drop its strings.
        let mut leaves = Vec::new();
        string_leaves(&pipeline.sink.config, &mut leaves);
        match build_transform(&registry, pipeline) {
            Ok(transform) if transform.route_may_split_keys() => findings.push(Finding::new(
                subject,
                "transform",
                Severity::Warn,
                ROUTE_SPLITS_KEYS,
            )),
            Ok(_) => findings.push(Finding::new(subject, "transform", Severity::Ok, "compiles")),
            Err(e) => findings.push(Finding::new(
                subject,
                "transform",
                Severity::Fail,
                scrub_leaves(e.to_string(), &leaves),
            )),
        }
        if pipeline.rekeys() {
            findings.push(Finding::new(
                subject,
                "transform",
                Severity::Warn,
                ROUTE_REKEYS,
            ));
        }
        // Never print the sink's config: only its kind and delivery.
        findings.push(match build_sink(&registry, pipeline) {
            Ok(_) => Finding::new(
                subject,
                "sink",
                Severity::Ok,
                format!(
                    "{}, {}",
                    pipeline.sink.kind,
                    pipeline.sink.delivery.as_str()
                ),
            ),
            Err(e) => Finding::new(
                subject,
                "sink",
                Severity::Fail,
                scrub_leaves(e.to_string(), &leaves),
            ),
        });
    }
    findings
}

/// What the config alone says of replays: a `log.replay.max_backlog` limit above its
/// `log.backlog` one, if it has replay targets or a `log.replay` other than the default, replay
/// targets while nothing is retained, and targets whose address the pipeline's `route` replaces.
fn replay_config_findings(config: &Config, registry: &SinkRegistry) -> Vec<Finding> {
    let mut findings = Vec::new();
    let backlog = &config.log.backlog;
    let replay = &config.log.replay.max_backlog;
    // Nobody who has not set up replays has to think about their limits.
    let set_up = config.log.replay != ReplayConfig::default()
        || (config.pipelines.iter()).any(|p| p.replay_targets().next().is_some());
    // An unset `max_bytes` is no limit, above any set one. `max_messages` is unset by default,
    // with `max_bytes` bounding a replay all the same, so only a set one is compared.
    let above = [
        (
            "max_bytes",
            backlog
                .max_bytes
                .is_some_and(|b| replay.max_bytes.is_none_or(|r| r > b)),
        ),
        (
            "max_messages",
            backlog
                .max_messages
                .is_some_and(|b| replay.max_messages.is_some_and(|r| r > b)),
        ),
    ];
    for (field, _) in above.iter().filter(|(_, above)| set_up && *above) {
        findings.push(Finding::new(
            "log",
            "replay_max_backlog",
            Severity::Warn,
            format!(
                "log.replay.max_backlog.{field} is above log.backlog.{field}: a replay may hold \
                 more of the log than a pipeline may fall behind"
            ),
        ));
    }
    if config.log.retention.keep.is_zero() {
        for pipeline in &config.pipelines {
            if pipeline.replay_targets().next().is_none() {
                continue;
            }
            findings.push(Finding::new(
                &format!("pipeline {}", pipeline.id),
                "replay",
                Severity::Warn,
                "it has replay targets, but log.retention.keep is 0: delivered entries are \
                 deleted at once, so there would be nothing to replay",
            ));
        }
    }
    for pipeline in &config.pipelines {
        // Between two kinds, one's address is no other's.
        let same = |(_, to): &(&str, PipelineConfig)| to.sink.kind == pipeline.sink.kind;
        let targets: Vec<&str> = (pipeline.replay_targets().filter(same))
            .map(|(name, _)| name)
            .collect();
        let routed = pipeline.routed_address(registry);
        if targets.is_empty() || routed.is_empty() {
            continue;
        }
        findings.push(Finding::new(
            &format!("pipeline {}", pipeline.id),
            "replay",
            Severity::Warn,
            format!(
                "its route sets {}, which takes the place of the address of its replay targets \
                 too ({}): changes replayed to them may go to the same place as live ones",
                routed.join(", "),
                targets.join(", ")
            ),
        ));
    }
    findings
}

/// What each pipeline delivers to: its own sink, then each of its replay targets (the pipeline with
/// the target as its sink), with the subject of its findings.
fn deliveries(config: &Config) -> Vec<(String, PipelineConfig)> {
    let mut all = Vec::new();
    for pipeline in &config.pipelines {
        let subject = format!("pipeline {}", pipeline.id);
        all.push((subject.clone(), pipeline.clone()));
        for (name, targeted) in pipeline.replay_targets() {
            all.push((format!("{subject} replay target {name}"), targeted));
        }
    }
    all
}

/// Every string of at least 4 characters inside `value`, nested ones included.
pub(crate) fn string_leaves(value: &serde_json::Value, out: &mut Vec<String>) {
    match value {
        serde_json::Value::String(s) if s.chars().count() >= 4 => out.push(s.clone()),
        serde_json::Value::Array(items) => items.iter().for_each(|v| string_leaves(v, out)),
        serde_json::Value::Object(map) => map.values().for_each(|v| string_leaves(v, out)),
        _ => {}
    }
}

/// `message` with each of `leaves` (longest first) replaced by `<redacted>`.
pub(crate) fn scrub_leaves(mut message: String, leaves: &[String]) -> String {
    let mut sorted: Vec<&String> = leaves.iter().collect();
    sorted.sort_by_key(|l| std::cmp::Reverse(l.len()));
    for leaf in sorted {
        message = message.replace(leaf.as_str(), "<redacted>");
        // Debug-quoted echoes (`{:?}`) escape some characters.
        let quoted = format!("{leaf:?}");
        let inner = &quoted[1..quoted.len() - 1];
        if inner != leaf {
            message = message.replace(inner, "<redacted>");
        }
    }
    message
}

/// The system DB (with its migrations), then every source.
async fn connected_findings(config: &Config) -> Vec<Finding> {
    let mut findings = Vec::new();
    let (reachable, system_identifier) = match config.system_backend() {
        SystemBackend::Postgres => {
            let system = walle_log_sql::preflight::check_system_db(&config.system_db).await;
            findings.extend(system.findings.iter().cloned());
            (!system.failed_to_connect(), system.system_identifier)
        }
        SystemBackend::Sqlite(url) => {
            let finding = sqlite_file_finding(&url.path);
            let reachable = finding.severity != Severity::Fail;
            findings.push(finding);
            (reachable, None)
        }
    };
    if reachable {
        let finding =
            |severity, message: String| Finding::new(SYSTEM_DB, "migrations", severity, message);
        match tokio::time::timeout(MIGRATIONS_TIMEOUT, status_all(&config.system_db)).await {
            Err(_) => findings.push(finding(
                Severity::Fail,
                format!("timed out after {MIGRATIONS_TIMEOUT:?} reading the migration status"),
            )),
            Ok(Ok(statuses)) => {
                findings.extend(migration_findings(&statuses, config.system_db_migrations));
                // The log's tables are only there, and only read here, once every migration is
                // applied.
                if statuses
                    .iter()
                    .all(|s| s.guard().is_ok() && s.pending.is_empty())
                {
                    findings.extend(log_findings(config).await);
                    findings.extend(cluster_findings(config).await);
                }
            }
            Ok(Err(e)) => findings.push(finding(Severity::Fail, e.to_string())),
        }
    }
    for source in &config.sources {
        let needs_select = source.initial_snapshot
            || config
                .pipelines
                .iter()
                .any(|p| p.source == source.id && p.initial_snapshot);
        let slot = walle_source_postgres::apply_slot_name(&source.id);
        let report = check_source(&SourceTarget {
            source_id: &source.id,
            connection_url: &source.connection,
            publication: &source.publication,
            slot: &slot,
            needs_select,
        })
        .await;
        findings.extend(report.findings);
        if let (Some(ours), Some(theirs)) = (&report.system_identifier, &system_identifier)
            && ours == theirs
        {
            findings.push(Finding::new(
                &format!("source {}", source.id),
                "shared_cluster",
                Severity::Warn,
                "the system DB is in the same cluster: walle's log writes are decoded by this \
                 source's walsender (see https://walle-io.github.io/walle/sources/postgres/#the-system-db)",
            ));
        }
    }
    findings.extend(enrich_findings(config).await);
    findings.extend(sink_findings(config).await);
    findings
}

/// Each enrichment's query, prepared (described, never run) on a read-only session as the start
/// does: an invalid query fails, an unreachable database only warns (the start does not stop
/// for it, R4).
async fn enrich_findings(config: &Config) -> Vec<Finding> {
    let slots = enrich_slots(config);
    if slots.is_empty() {
        return Vec::new();
    }
    let enricher = PgEnricher::new(slots.iter().map(|s| s.spec.clone()).collect());
    // Bounded per entry, so one unreachable DSN never hides another entry's result.
    let results: std::collections::HashMap<String, Result<(), EnrichStartError>> = enricher
        .prepare_each(ENRICH_CHECK_TIMEOUT)
        .await
        .into_iter()
        .collect();
    slots
        .iter()
        .map(|slot| {
            let pipeline = &config.pipelines[slot.pipeline];
            let name = &pipeline.enrich[slot.index].name;
            let subject = format!("pipeline {}", pipeline.id);
            let at = format!("{} ({name})", slot.path());
            let shown = |message: &str| pipeline.shown_enrich_error(slot.index, message);
            match results.get(&slot.spec.name) {
                Some(Ok(())) => Finding::new(
                    &subject,
                    "enrich",
                    Severity::Ok,
                    format!("{at}: query prepared"),
                ),
                Some(Err(EnrichStartError::Invalid { message, .. })) => Finding::new(
                    &subject,
                    "enrich",
                    Severity::Fail,
                    format!("{at}: invalid query: {}", shown(message)),
                ),
                Some(Err(EnrichStartError::Unreachable { message, .. })) => Finding::new(
                    &subject,
                    "enrich",
                    Severity::Warn,
                    format!("{at}: {ENRICH_UNREACHABLE}: {}", shown(message)),
                ),
                None => Finding::new(
                    &subject,
                    "enrich",
                    Severity::Warn,
                    format!("{at}: {ENRICH_UNREACHABLE}: timed out after {ENRICH_CHECK_TIMEOUT:?}"),
                ),
            }
        })
        .collect()
}

/// The `connect` finding of a SQLite system DB: its file, which a missing one is not (the first
/// start or `walle migrate` creates it). Only looks at the path.
fn sqlite_file_finding(path: &Path) -> Finding {
    let finding = |severity, message: String| Finding::new(SYSTEM_DB, "connect", severity, message);
    let shown = path.display();
    match std::fs::metadata(path) {
        Ok(meta) if meta.is_file() => finding(Severity::Ok, format!("SQLite file {shown}")),
        Ok(_) => finding(
            Severity::Fail,
            format!("{shown} is not a file; point system_db at a SQLite file"),
        ),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => finding(
            Severity::Ok,
            format!(
                "SQLite file {shown} does not exist yet; the first start (system_db_migrations: \
                 auto) or `walle migrate` creates it"
            ),
        ),
        Err(e) => finding(Severity::Fail, format!("cannot read {shown}: {e}")),
    }
}

/// The connected check of each pipeline's sink and replay targets, for the kinds that have one
/// (`SinkFactory::check`), with the values `${NAME}` interpolated into the config masked as in every sink error.
async fn sink_findings(config: &Config) -> Vec<Finding> {
    let registry = default_sink_registry();
    let mut findings = Vec::new();
    for (subject, pipeline) in &deliveries(config) {
        let routed: Vec<&str> = pipeline.route.keys().map(String::as_str).collect();
        let own = format!("pipeline {}", pipeline.id);
        // An `exactly_once` replay keeps its position under a name of its own, which the sink must
        // take too: checked with that of an example.
        let example = replay_scope(&pipeline.id, &ReplayId::of(0, 0));
        let replayed = *subject != own && pipeline.sink.delivery == DeliveryGuarantee::ExactlyOnce;
        let target = SinkCheck {
            pipeline: if replayed { &example } else { &pipeline.id },
            delivery: pipeline.sink.delivery,
            config: pipeline.sink.config.clone(),
            routed_fields: &routed,
            retry_max: pipeline.on_failure.retry.max,
        };
        let Some(check) = registry.check(&pipeline.sink.kind, target) else {
            continue;
        };
        let mut found = match tokio::time::timeout(SINK_CHECK_TIMEOUT, check).await {
            Ok(found) => found,
            Err(_) => vec![Finding::new(
                subject,
                "connect",
                Severity::Fail,
                format!(
                    "{}: timed out after {SINK_CHECK_TIMEOUT:?}",
                    pipeline.sink.kind
                ),
            )],
        };
        for finding in &mut found {
            finding.subject.clone_from(subject);
            finding.message = pipeline
                .interpolated
                .mask(std::mem::take(&mut finding.message));
        }
        findings.extend(found);
    }
    findings
}

/// One `migrations` finding per set of `statuses`, as the start would treat it under `mode`.
fn migration_findings(statuses: &[MigrationStatus], mode: SystemDbMigrations) -> Vec<Finding> {
    statuses
        .iter()
        .map(|status| {
            let set = status.set;
            let finding = |severity, message: String| {
                Finding::new(
                    SYSTEM_DB,
                    "migrations",
                    severity,
                    format!("{set}: {message}"),
                )
            };
            if let Err(e) = status.guard() {
                return finding(Severity::Fail, e.to_string());
            }
            if status.pending.is_empty() {
                return finding(Severity::Ok, format!("up to date ({})", status.applied));
            }
            let pending = format!(
                "{} pending: {}",
                status.pending.len(),
                pending_list(std::slice::from_ref(status), false)
            );
            match mode {
                SystemDbMigrations::Auto => finding(
                    Severity::Warn,
                    format!("{pending}; applied at the next start"),
                ),
                SystemDbMigrations::Verify => {
                    finding(Severity::Fail, format!("{pending}; run `walle migrate`"))
                }
            }
        })
        .collect()
}

/// A backlog at or above this share of a limit is a warning.
const NEAR_LIMIT_PERCENT: u128 = 80;
/// Upper bound for reading the log's usage (connect and queries).
const LOG_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

/// What the log holds against each group's limits, and the orphaned groups. Only read: a system
/// DB whose log was never started (no `walle.log_meta` row) has nothing to report.
async fn log_findings(config: &Config) -> Vec<Finding> {
    let finding = |severity, message: String| Finding::new("log", "backlog", severity, message);
    let read = async {
        let system = SystemDb::connect(config, Purpose::Cli)
            .await
            .map_err(|e| e.to_string())?;
        if !system
            .log_started(PoolRole::Api)
            .await
            .map_err(|e| e.to_string())?
        {
            system.close().await;
            return Ok(None);
        }
        // The pipelines of every running instance's config, and of this one.
        let instances = system
            .instances(PoolRole::Api)
            .await
            .map_err(|e| e.to_string())?;
        let listing = instances.list().await.map_err(|e| e.to_string())?;
        let configured = walle_api::ops::log::configured_pipelines(
            &listing,
            &config.pipelines.iter().map(|p| p.id.clone()).collect(),
        );
        // The log exists and the migrations are current, so connecting changes nothing.
        let log = system
            .retention(PoolRole::Api)
            .await
            .map_err(|e| e.to_string())?;
        let usage = log.usage().await.map_err(|e| e.to_string())?;
        let holds =
            walle_api::ops::log::replay_holds(log.as_ref(), &usage, config.log.retention.keep)
                .await
                .map_err(|e| e.to_string())?;
        let orphans = log.orphans().await.map_err(|e| e.to_string())?;
        Ok::<_, String>(Some((usage, holds, orphans, configured)))
    };
    match tokio::time::timeout(LOG_TIMEOUT, read).await {
        Err(_) => vec![finding(
            Severity::Fail,
            format!("timed out after {LOG_TIMEOUT:?} reading the log"),
        )],
        Ok(Err(e)) => vec![finding(Severity::Fail, e)],
        Ok(Ok(None)) => Vec::new(),
        Ok(Ok(Some((usage, holds, orphans, configured)))) => {
            let mut findings = namespace_findings(config, &usage);
            findings.extend(backlog_findings(config, &usage, &holds, &configured));
            findings.extend(orphan_findings(config, &orphans));
            findings
        }
    }
}

/// Upper bound for reading the instance registry and the cluster tables.
const CLUSTER_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

/// The `cluster` finding: a live instance doing work in the other mode than this config is a
/// Fail (this config could not start beside it); in `distributed`, items no member has held for
/// two `lease_ttl`s are a Warn. Only reads.
async fn cluster_findings(config: &Config) -> Vec<Finding> {
    // A SQLite system DB runs one `single` process and has no cluster tables.
    if matches!(config.system_backend(), SystemBackend::Sqlite(_)) {
        return Vec::new();
    }
    let read = async {
        let pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(1)
            .connect(&config.system_db)
            .await
            .map_err(|e| e.to_string())?;
        // The migrations are current, so this changes nothing.
        let instances = walle_log_sql::PgInstances::from_pool(pool.clone())
            .await
            .map_err(|e| e.to_string())?;
        let listing = walle_core::instances::InstanceRegistry::list(&instances)
            .await
            .map_err(|e| e.to_string())?;
        let view = walle_log_sql::cluster_view(&pool)
            .await
            .map_err(|e| e.to_string())?;
        pool.close().await;
        Ok::<_, String>((listing, view))
    };
    let finding = |severity, message: String| Finding::new("cluster", "status", severity, message);
    match tokio::time::timeout(CLUSTER_TIMEOUT, read).await {
        Err(_) => vec![finding(
            Severity::Fail,
            format!("timed out after {CLUSTER_TIMEOUT:?} reading the cluster"),
        )],
        Ok(Err(e)) => vec![finding(Severity::Fail, e)],
        Ok(Ok((listing, view))) => vec![cluster_finding(config, &listing, &view)],
    }
}

/// [`cluster_findings`] on what was read.
fn cluster_finding(
    config: &Config,
    listing: &walle_core::instances::InstanceListing,
    view: &walle_core::cluster::ClusterView,
) -> Finding {
    let ours = config.cluster_mode();
    let finding = |severity, message: String| Finding::new("cluster", "status", severity, message);
    // Our own id is not registered: nothing here is this config's process.
    if let Some(other) = walle_core::instances::mode_conflict(ours, uuid::Uuid::nil(), listing) {
        return finding(
            Severity::Fail,
            format!(
                "instance {} on {} runs in {} mode; this config ({ours}) cannot start beside it \
                 (see Upgrades -> single to distributed)",
                other.id,
                other.hostname,
                other.cluster_mode()
            ),
        );
    }
    if ours == walle_core::cluster::ClusterMode::Single {
        return finding(
            Severity::Ok,
            "single mode; no instance runs distributed".into(),
        );
    }
    let unheld = crate::cluster_cmd::unheld(view, config.cluster_settings().lease_ttl);
    if !unheld.is_empty() {
        let items: Vec<String> = unheld
            .iter()
            .map(|(name, since)| {
                format!(
                    "{name} ({})",
                    humantime::format_duration(std::time::Duration::from_secs(since.as_secs()))
                )
            })
            .collect();
        return finding(
            Severity::Warn,
            format!(
                "{} items have had no holder for over two lease_ttls: {}",
                unheld.len(),
                items.join(", ")
            ),
        );
    }
    let live: std::collections::BTreeSet<_> = view
        .members
        .iter()
        .filter(|m| m.expires_at >= view.now)
        .map(|m| m.member)
        .collect();
    let held = view
        .leases
        .iter()
        .filter(|l| l.holder.is_some() && l.expires_at >= view.now)
        .count();
    finding(
        Severity::Ok,
        format!(
            "distributed mode; {} live members, {held} leases held",
            live.len()
        ),
    )
}

/// One finding per consumer group in the log, with its backlog: at a `block` limit (Fail), at
/// a `discard: old` limit or at or above 80 % of a limit (Warn), Ok otherwise. A group in no
/// running instance's config nor in this one (`configured`) is a Warn whatever its backlog: it
/// holds retention until forgotten, and never blocks (D4). A replay's group is judged on what
/// it alone holds (`holds`) against `log.replay.max_backlog` instead ([`replay_finding`]).
fn backlog_findings(
    config: &Config,
    usage: &LogUsage,
    holds: &[ReplayHold],
    configured: &std::collections::BTreeSet<String>,
) -> Vec<Finding> {
    let mut findings = Vec::new();
    let groups = walle_api::ops::log::group_backlogs(usage, holds, configured);
    let sources = config.pipeline_sources();
    for state in evaluate_backlogs(usage, &|group| config.backlog_limits(group), &|group| {
        sources.get(group).cloned()
    }) {
        if let Some(replay) = groups
            .iter()
            .find(|g| g.group == state.group)
            .and_then(|g| g.replay.as_ref())
        {
            findings.push(replay_finding(config, replay));
            continue;
        }
        let limits = config.backlog_limits(&state.group);
        let configured = configured.contains(&state.group);
        let subject = match configured {
            true => format!("pipeline {}", state.group),
            false => format!("group {}", state.group),
        };
        let held = groups
            .iter()
            .find(|g| g.group == state.group)
            .map_or_else(String::new, |g| {
                let oldest = g.oldest_age_secs.map_or_else(
                    || "nothing pending".to_owned(),
                    |age| {
                        format!(
                            "oldest {}",
                            humantime::format_duration(std::time::Duration::from_secs(age as u64))
                        )
                    },
                );
                format!(
                    "{} entries, {}, {oldest}",
                    g.entries,
                    bytesize::ByteSize(g.bytes)
                )
            });
        if !configured {
            let over = if state.over.is_empty() {
                String::new()
            } else {
                format!(
                    "; over {} but it never blocks a reader, so the log grows until it is \
                     forgotten",
                    state
                        .over
                        .iter()
                        .map(|k| k.as_str())
                        .collect::<Vec<_>>()
                        .join(", ")
                )
            };
            findings.push(Finding::new(
                &subject,
                "backlog",
                Severity::Warn,
                format!(
                    "{held}: in no running instance's config nor this one; it holds retention \
                     until forgotten (after log.orphan_grace, or now with `walle log \
                     forget-group {}`){over}",
                    state.group
                ),
            ));
            continue;
        }
        // Each limit with the values it was judged on: the namespace part for a block
        // (decision N7), the whole backlog otherwise.
        let describe = |kind: LimitKind,
                        entries: u64,
                        bytes: u64,
                        age: Option<std::time::Duration>| match kind {
            LimitKind::Messages => format!(
                "max_messages: {} of {} entries",
                entries,
                limits.max_messages.unwrap_or_default()
            ),
            LimitKind::Bytes => format!(
                "max_bytes: {} of {}",
                bytesize::ByteSize(bytes),
                bytesize::ByteSize(limits.max_bytes.unwrap_or_default())
            ),
            LimitKind::Age => format!(
                "max_age: {} of {}",
                humantime::format_duration(age.unwrap_or_default()),
                humantime::format_duration(limits.max_age.unwrap_or_default())
            ),
        };
        if !state.over.is_empty() {
            let (over, entries, bytes, age) = if state.blocks() {
                (
                    &state.block_over,
                    state.block_entries,
                    state.block_bytes,
                    state.block_age,
                )
            } else {
                (&state.over, state.entries, state.bytes, state.age)
            };
            let reached = over
                .iter()
                .map(|k| describe(*k, entries, bytes, age))
                .collect::<Vec<_>>()
                .join(", ");
            let source = state
                .source
                .as_ref()
                .map_or_else(|| "its source".to_owned(), |s| format!("source {s}"));
            findings.push(match state.discard {
                BacklogDiscard::Block if state.blocks() => Finding::new(
                    &subject,
                    "backlog",
                    Severity::Fail,
                    format!(
                        "blocked, discard is block ({reached}): {source}'s reader is held until the backlog is under its limits"
                    ),
                ),
                // Over only with the shared remainder, which stopping a source cannot shrink
                // (decision N7).
                BacklogDiscard::Block => Finding::new(
                    &subject,
                    "backlog",
                    Severity::Warn,
                    format!(
                        "at a limit, discard is block ({reached}), but its changes in {source}'s namespace are under the limits: the rest was written before the upgrade to namespaces and does not hold the reader"
                    ),
                ),
                BacklogDiscard::Old => Finding::new(
                    &subject,
                    "backlog",
                    Severity::Warn,
                    format!(
                        "at a limit, discard is old ({reached}): its oldest changes are being dropped"
                    ),
                ),
            });
            continue;
        }
        let near = |value: u128, limit: Option<u128>| {
            limit
                .filter(|limit| *limit > 0 && value * 100 >= limit * NEAR_LIMIT_PERCENT)
                .map(|limit| value * 100 / limit)
        };
        let nearness = [
            (
                LimitKind::Messages,
                near(
                    u128::from(state.entries),
                    limits.max_messages.map(u128::from),
                ),
            ),
            (
                LimitKind::Bytes,
                near(u128::from(state.bytes), limits.max_bytes.map(u128::from)),
            ),
            (
                LimitKind::Age,
                near(
                    state.age.map_or(0, |a| a.as_micros()),
                    limits.max_age.map(|a| a.as_micros()),
                ),
            ),
        ];
        let near_limits: Vec<String> = nearness
            .iter()
            .filter_map(|(kind, percent)| {
                percent.map(|p| {
                    format!(
                        "{p} % of {} ({})",
                        kind.as_str(),
                        describe(*kind, state.entries, state.bytes, state.age)
                    )
                })
            })
            .collect();
        if !near_limits.is_empty() {
            findings.push(Finding::new(
                &subject,
                "backlog",
                Severity::Warn,
                format!("backlog is at {} ({held})", near_limits.join(", ")),
            ));
        } else {
            findings.push(Finding::new(
                &subject,
                "backlog",
                Severity::Ok,
                format!("{held}, under its limits"),
            ));
        }
    }
    findings
}

/// The finding of a replay's group: a Warn at or above 80 % of a `log.replay.max_backlog` limit
/// (above it the replay fails), Ok otherwise. It never blocks a reader and is never an orphan.
fn replay_finding(config: &Config, replay: &walle_api::dto::ReplayGroupView) -> Finding {
    let limits = config.log.replay.limits();
    let near = |value: u64, max: Option<u64>| {
        max.is_some_and(|max| u128::from(value) * 100 >= u128::from(max) * NEAR_LIMIT_PERCENT)
    };
    let severity = match near(replay.held_bytes, limits.max_bytes)
        || near(replay.held_entries, limits.max_messages)
    {
        true => Severity::Warn,
        false => Severity::Ok,
    };
    let limit = match (limits.max_bytes, limits.max_messages) {
        (None, None) => "with no limit".to_owned(),
        (bytes, messages) => {
            let bytes = bytes.map(|max| bytesize::ByteSize(max).to_string());
            let messages = messages.map(|max| format!("{max} entries"));
            let limits: Vec<String> = bytes.into_iter().chain(messages).collect();
            format!("and fails above {}", limits.join(" or "))
        }
    };
    Finding::new(
        &format!("replay {}", replay.id),
        "backlog",
        severity,
        format!(
            "of pipeline {}: it alone holds {} entries, {} of the log, {limit} \
             (log.replay.max_backlog)",
            replay.pipeline,
            replay.held_entries,
            bytesize::ByteSize(replay.held_bytes),
        ),
    )
}

/// The namespaces of the log against this config (decisions N8, N9): a Fail per pipeline whose
/// consumer group records another source's namespace (its workers refuse it,
/// `NamespaceMismatch`), and a finding per namespace no group reads, held to `log.backlog`: a
/// Fail while that holds its reader, a Warn otherwise.
fn namespace_findings(config: &Config, usage: &LogUsage) -> Vec<Finding> {
    let mut findings = Vec::new();
    for pipeline in &config.pipelines {
        let stored: std::collections::BTreeSet<&str> = usage
            .groups
            .iter()
            .filter(|g| g.group == pipeline.id)
            .filter_map(|g| g.namespace.as_deref())
            .filter(|ns| *ns != pipeline.source)
            .collect();
        for namespace in stored {
            findings.push(Finding::new(
                &format!("pipeline {}", pipeline.id),
                "namespace",
                Severity::Fail,
                format!(
                    "its consumer group records source {namespace}'s namespace, but the pipeline \
                     reads source {source}: its workers refuse to start (namespace mismatch). To \
                     restart it at {source}'s log start, remove it from the config, run `walle \
                     log forget-group {id}` and add it back; or give the pipeline a new id",
                    source = pipeline.source,
                    id = pipeline.id,
                ),
            ));
        }
    }
    let limits = config.backlog_limits_default();
    let line = crate::log_cmd::limits_line(&walle_api::ops::log::limits_view(&limits));
    for state in evaluate_unconsumed(usage, &limits) {
        let Some(source) = &state.source else {
            continue;
        };
        let held = format!(
            "no pipeline reads its namespace ({} entries, {}); it is held to log.backlog ({line})",
            state.entries,
            bytesize::ByteSize(state.bytes)
        );
        let (severity, consequence) = match limits.discard {
            BacklogDiscard::Block if state.blocks() => {
                (Severity::Fail, "at the limit: its reader is held")
            }
            BacklogDiscard::Block => (
                Severity::Warn,
                "its reader will wait at the limit until a pipeline reads it",
            ),
            BacklogDiscard::Old if !state.over.is_empty() => (
                Severity::Warn,
                "at the limit: its oldest entries are being trimmed",
            ),
            BacklogDiscard::Old => (
                Severity::Warn,
                "its oldest entries are trimmed at the limit, so a pipeline added later misses them",
            ),
        };
        findings.push(Finding::new(
            &format!("source {source}"),
            "namespace",
            severity,
            format!("{held}: {consequence}"),
        ));
    }
    findings
}

/// One Warn per orphaned group: when it is forgotten and how to forget it now.
fn orphan_findings(config: &Config, orphans: &[(String, i64)]) -> Vec<Finding> {
    orphans
        .iter()
        // A replay's group is never an orphan, whatever an older walle recorded.
        .filter(|(group, _)| is_replay_group(group).is_none())
        .map(|(group, first_seen)| {
            let at = |micros: i64| {
                let at = std::time::UNIX_EPOCH
                    + std::time::Duration::from_micros(u64::try_from(micros).unwrap_or(0));
                humantime::format_rfc3339_seconds(at).to_string()
            };
            let when = match config.log.orphan_grace {
                Some(grace) => format!(
                    "forgotten automatically at {}",
                    at(first_seen
                        .saturating_add(i64::try_from(grace.as_micros()).unwrap_or(i64::MAX)))
                ),
                None => "never forgotten automatically (log.orphan_grace is null)".to_owned(),
            };
            Finding::new(
                &format!("group {group}"),
                "orphan",
                Severity::Warn,
                format!(
                    "its pipeline is not configured on any running instance (first seen {}); \
                     {when}; to forget it now run `walle log forget-group {group}`",
                    at(*first_seen)
                ),
            )
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::{Duration, Instant};

    use walle_core::migrations::Migration;

    use super::*;

    static NEXT: AtomicUsize = AtomicUsize::new(0);

    /// Writes `yaml` to a fresh file and runs the offline check on it.
    async fn check_yaml(yaml: &str, connect: bool, json: bool) -> (bool, String) {
        let path = std::env::temp_dir().join(format!(
            "walle-check-{}-{}.yaml",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::write(&path, yaml).unwrap();
        let mut out = Vec::new();
        let ok = run_check(&path, connect, json, &mut out).await;
        std::fs::remove_file(&path).unwrap();
        (ok, String::from_utf8(out).unwrap())
    }

    const MINIMAL: &str = "
system_db: postgres://u:pw4321@127.0.0.1:1/walle
sources:
  - { id: main, kind: postgres, connection: 'postgres://u:pw4321@127.0.0.1:1/app', publication: pub }
pipelines:
  - { id: p1, source: main, sink: { kind: stdout } }
";

    #[tokio::test]
    async fn check_bad_config_fails() {
        let (ok, out) = check_yaml(
            "system_db: postgres://u:pw4321@h/db\nlog: { partitions: 0 }\n",
            false,
            false,
        )
        .await;
        assert!(!ok);
        assert!(out.contains("fail  config:"), "{out}");
        assert!(out.contains("log.partitions"), "{out}");
    }

    #[tokio::test]
    async fn check_missing_env_names_var() {
        let (ok, out) = check_yaml(
            "system_db: ${WALLE_CHECK_TEST_SURELY_UNSET}\n",
            false,
            false,
        )
        .await;
        assert!(!ok);
        assert!(out.contains("WALLE_CHECK_TEST_SURELY_UNSET"), "{out}");
    }

    #[tokio::test]
    async fn check_example_config_ok() {
        let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../examples/walle.yaml");
        let mut out = Vec::new();
        let ok = run_check(&path, false, false, &mut out).await;
        let out = String::from_utf8(out).unwrap();
        assert!(ok, "{out}");
        assert!(
            out.contains("ok    config: config: 1 sources, 1 pipelines"),
            "{out}"
        );
        assert!(
            out.contains("ok    pipeline users-to-hook: sink: webhook, at_least_once"),
            "{out}"
        );
    }

    #[tokio::test]
    async fn check_json_is_array() {
        let (ok, out) = check_yaml(MINIMAL, false, true).await;
        assert!(ok, "{out}");
        let findings: serde_json::Value = serde_json::from_str(&out).unwrap();
        let findings = findings.as_array().expect("an array");
        assert_eq!(findings.len(), 3, "{out}");
        assert_eq!(findings[0]["subject"], "config");
        assert_eq!(findings[0]["severity"], "ok");
        assert_eq!(findings[2]["check"], "sink");
    }

    #[tokio::test]
    async fn check_route_split_warns() {
        let yaml = "
system_db: postgres://u:pw4321@h/db
sources:
  - { id: main, kind: postgres, connection: 'postgres://u:pw4321@h/app', publication: pub }
pipelines:
  - id: p1
    source: main
    sink: { kind: webhook, config: { url: 'http://x' } }
    route: { path: \"'/' + string(after.region)\" }
";
        let (ok, out) = check_yaml(yaml, false, false).await;
        assert!(ok, "a warning does not fail the check: {out}");
        assert!(
            out.contains("warn  pipeline p1: transform: route depends on row values"),
            "{out}"
        );
    }

    #[tokio::test]
    async fn sink_error_does_not_echo_config_secrets() {
        let yaml = "
system_db: postgres://u:pw4321@h/db
sources:
  - { id: main, kind: postgres, connection: 'postgres://u:pw4321@h/app', publication: pub }
pipelines:
  - { id: p1, source: main, sink: { kind: webhook, config: { url: 'ht!tp://user:s3cr3tTok@x/hook?token=abcd1234' } } }
";
        let (ok, out) = check_yaml(yaml, false, false).await;
        assert!(!ok, "{out}");
        assert!(out.contains("fail  pipeline p1: sink:"), "{out}");
        assert!(!out.contains("s3cr3tTok"), "{out}");
        assert!(!out.contains("abcd1234"), "{out}");
    }

    /// A replay may hold more than `log.backlog` lets a pipeline fall behind: a warning, per
    /// limit.
    #[tokio::test]
    async fn check_warns_on_a_replay_limit_above_the_backlog() {
        for (backlog, replay, warned) in [
            (
                "{ max_bytes: 1GiB }",
                "{ max_bytes: 2GiB }",
                Some("max_bytes"),
            ),
            (
                "{ max_bytes: 1GiB }",
                "{ max_bytes: null }",
                Some("max_bytes"),
            ),
            (
                "{ max_messages: 10 }",
                "{ max_messages: 11 }",
                Some("max_messages"),
            ),
            ("{ max_bytes: 1GiB }", "{ max_bytes: 1GiB }", None),
            ("{ max_bytes: null }", "{ max_bytes: 2GiB }", None),
            ("{ max_messages: 10 }", "{ max_messages: null }", None),
        ] {
            let yaml = MINIMAL.replace(
                "sources:",
                &format!(
                    "log: {{ backlog: {backlog}, replay: {{ max_backlog: {replay} }} }}\nsources:"
                ),
            );
            let (ok, out) = check_yaml(&yaml, false, false).await;
            assert!(ok, "{out}");
            let found = out
                .lines()
                .find(|l| l.starts_with("warn  log: replay_max_backlog: "));
            match warned {
                None => assert_eq!(found, None, "{backlog} {replay}: {out}"),
                Some(field) => assert!(
                    found.is_some_and(|l| l.contains(field) && l.contains("log.backlog")),
                    "{backlog} {replay}: {out}"
                ),
            }
        }
    }

    /// Without replays in the config its default limit is no news, whatever `log.backlog` is; with
    /// a replay target it is.
    #[tokio::test]
    async fn check_says_nothing_of_replay_limits_without_replays() {
        let yaml = MINIMAL.replace(
            "sources:",
            "log: { backlog: { max_bytes: 1GiB } }\nsources:",
        );
        let (ok, out) = check_yaml(&yaml, false, false).await;
        assert!(ok && !out.contains("replay_max_backlog"), "{out}");
        let yaml = yaml.replace(
            "sink: { kind: stdout }",
            "sink: { kind: stdout }, replay: { targets: { side: { kind: stdout } } }",
        );
        let (ok, out) = check_yaml(&yaml, false, false).await;
        assert!(ok && out.contains("replay_max_backlog"), "{out}");
    }

    /// With `log.retention.keep: 0` a replay target has nothing to replay: a hint, not a
    /// failure.
    #[tokio::test]
    async fn check_hints_at_replay_targets_with_nothing_kept() {
        let targets = "sink: { kind: stdout }, replay: { targets: { side: { kind: stdout } } }";
        let with_targets = MINIMAL.replace("sink: { kind: stdout }", targets);
        let hint = "warn  pipeline p1: replay: it has replay targets, but log.retention.keep is 0";
        let (ok, out) = check_yaml(&with_targets, false, false).await;
        assert!(ok, "{out}");
        assert!(out.contains(hint), "{out}");
        let kept = with_targets.replace("sources:", "log: { retention: { keep: 1h } }\nsources:");
        let (_, out) = check_yaml(&kept, false, false).await;
        assert!(!out.contains(hint), "{out}");
        let (_, out) = check_yaml(MINIMAL, false, false).await;
        assert!(!out.contains(hint), "{out}");
    }

    /// A route that names the topic names it for a replay target of the same kind too: a hint. One
    /// that sets headers or the key does not, nor is there one without targets or for another kind.
    #[cfg(feature = "kafka")]
    #[tokio::test]
    async fn check_hints_at_a_route_that_replaces_a_targets_address() {
        let yaml = |route: &str, target: &str| {
            let sink = "kind: kafka, config: { brokers: 'b:9092', topic: live }";
            let sink = format!(
                "sink: {{ {sink} }}, route: {{ {route} }}, \
                 replay: {{ targets: {{ side: {{ {target} }} }} }}"
            );
            let kept = MINIMAL.replace("sources:", "log: { retention: { keep: 1h } }\nsources:");
            kept.replace("sink: { kind: stdout }", &sink)
        };
        let side = "kind: kafka, config: { brokers: 'b:9092', topic: side }";
        let hint = "warn  pipeline p1: replay: its route sets topic, which takes the place of the \
                    address of its replay targets too (side)";
        let (ok, out) = check_yaml(&yaml("topic: \"'live'\"", side), false, false).await;
        assert!(ok, "{out}");
        assert!(out.contains(hint), "{out}");
        let harmless = "key: \"'k'\", headers: \"{'a': 'b'}\"";
        let (_, out) = check_yaml(&yaml(harmless, side), false, false).await;
        assert!(out.contains("replay target side: sink"), "{out}");
        assert!(!out.contains("its route sets"), "{out}");
    }

    /// A replay target is checked like a pipeline's sink, under its own name.
    #[tokio::test]
    async fn replay_targets_are_checked() {
        let with = |target: &str| {
            let replay =
                format!("sink: {{ kind: stdout }}, replay: {{ targets: {{ side: {target} }} }}");
            MINIMAL.replace("sink: { kind: stdout }", &replay)
        };
        let (ok, out) = check_yaml(
            &with("{ kind: webhook, config: { url: 'http://h/x' } }"),
            false,
            false,
        )
        .await;
        assert!(ok, "{out}");
        assert!(
            out.contains("ok    pipeline p1 replay target side: sink: webhook, at_least_once"),
            "{out}"
        );
        let (ok, out) = check_yaml(
            &with("{ kind: webhook, config: { url: 'nope://s3cretpart' } }"),
            false,
            false,
        )
        .await;
        assert!(!ok, "{out}");
        assert!(
            out.contains("fail  pipeline p1 replay target side: sink: "),
            "{out}"
        );
        assert!(!out.contains("s3cretpart"), "{out}");
    }

    #[test]
    fn scrub_leaves_walks_nested_strings() {
        let config = serde_json::json!({"a": "secret-1", "b": {"c": ["tok-2", "ab"]}, "d": 12345});
        let mut leaves = Vec::new();
        string_leaves(&config, &mut leaves);
        leaves.sort();
        assert_eq!(leaves, ["secret-1", "tok-2"]);
        assert_eq!(
            scrub_leaves("bad secret-1 and tok-2 ab".into(), &leaves),
            "bad <redacted> and <redacted> ab"
        );
    }

    #[tokio::test]
    async fn stalled_system_db_does_not_hang_check() {
        // Accepts connections and never answers.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let _held = tokio::spawn(async move {
            let mut conns = Vec::new();
            while let Ok((conn, _)) = listener.accept().await {
                conns.push(conn);
            }
        });
        let yaml = format!("system_db: postgres://u:pw4321@127.0.0.1:{port}/walle\n");
        let started = Instant::now();
        let (ok, out) = check_yaml(&yaml, true, false).await;
        assert!(!ok, "{out}");
        assert!(
            started.elapsed() < Duration::from_secs(15),
            "{:?}",
            started.elapsed()
        );
    }

    fn status(pending: usize, unknown: Vec<i64>) -> MigrationStatus {
        MigrationStatus {
            set: "walle",
            applied: 13,
            pending: (0..pending)
                .map(|i| Migration {
                    version: 14 + i as i64,
                    description: "next".into(),
                })
                .collect(),
            unknown,
            modified: vec![],
        }
    }

    #[test]
    fn migration_findings_by_mode() {
        let severity = |s: MigrationStatus, mode| migration_findings(&[s], mode)[0].severity;
        assert_eq!(
            severity(status(0, vec![]), SystemDbMigrations::Verify),
            Severity::Ok
        );
        assert_eq!(
            severity(status(1, vec![]), SystemDbMigrations::Auto),
            Severity::Warn
        );
        assert_eq!(
            severity(status(1, vec![]), SystemDbMigrations::Verify),
            Severity::Fail
        );
        for mode in [SystemDbMigrations::Auto, SystemDbMigrations::Verify] {
            assert_eq!(severity(status(0, vec![99]), mode), Severity::Fail);
        }
        let warn = &migration_findings(&[status(1, vec![])], SystemDbMigrations::Auto)[0];
        assert_eq!(
            warn.message,
            "walle: 1 pending: 0014 next; applied at the next start"
        );
        let fail = &migration_findings(&[status(1, vec![])], SystemDbMigrations::Verify)[0];
        assert_eq!(
            fail.message,
            "walle: 1 pending: 0014 next; run `walle migrate`"
        );
        let ok = &migration_findings(&[status(0, vec![])], SystemDbMigrations::Auto)[0];
        assert_eq!(ok.message, "walle: up to date (13)");
    }

    #[tokio::test]
    async fn unreachable_source_fails_fast_without_password() {
        let yaml = "
system_db: postgres://u:s3cret@127.0.0.1:1/walle
sources:
  - { id: main, kind: postgres, connection: 'postgres://u:s3cret@127.0.0.1:1/db', publication: pub }
";
        let started = Instant::now();
        let (ok, out) = check_yaml(yaml, true, false).await;
        assert!(
            started.elapsed() < Duration::from_secs(15),
            "{:?}",
            started.elapsed()
        );
        assert!(!ok);
        assert!(out.contains("fail"), "{out}");
        assert!(out.contains("connect"), "{out}");
        assert!(!out.contains("s3cret"), "{out}");
    }

    /// An enrichment whose database cannot be reached is a warning, not a failure (the start
    /// does not stop for it, R4), and its `dsn` is never shown.
    #[tokio::test]
    async fn unreachable_enrich_db_warns() {
        let yaml = "
system_db: postgres://u:pw4321@127.0.0.1:1/walle
sources:
  - { id: main, kind: postgres, connection: 'postgres://u:pw4321@127.0.0.1:1/app', publication: pub }
pipelines:
  - id: p1
    source: main
    sink: { kind: stdout }
    enrich:
      - name: customer
        tables: [public.orders]
        query: \"SELECT id FROM customers WHERE id = ANY($1::int8[])\"
        key: id
        join_on: after.customer_id
        dsn: 'postgres://reader:enrich-pass@127.0.0.1:1/app'
";
        let (_, out) = check_yaml(yaml, true, false).await;
        let line = out
            .lines()
            .find(|l| l.contains("pipeline p1: enrich: "))
            .unwrap_or_else(|| panic!("no enrich finding: {out}"));
        assert!(
            line.starts_with(
                "warn  pipeline p1: enrich: pipelines[0].enrich[0] (customer): cannot reach the \
                 enrichment database"
            ),
            "{line}"
        );
        assert!(!out.contains("enrich-pass"), "{out}");
        // Offline, nothing connects: no enrich finding.
        let (_, out) = check_yaml(yaml, false, false).await;
        assert!(!out.contains("pipeline p1: enrich: "), "{out}");
    }

    /// Ruling P11: `walle check --connect` prepares every pipeline's enrichment queries, the
    /// same `enrich_slots` the API's dry runs look up through (`run::devloop_enricher`), so an
    /// invalid one an api-only process would show only at its first dry run fails the check.
    /// No Docker: a key holding a NUL character is invalid before any connection.
    #[tokio::test]
    async fn check_prepares_every_pipelines_enrichments() {
        let yaml = "
system_db: postgres://u:pw4321@127.0.0.1:1/walle
sources:
  - { id: main, kind: postgres, connection: 'postgres://u:pw4321@127.0.0.1:1/app', publication: pub }
pipelines:
  - id: p1
    source: main
    sink: { kind: stdout }
    enrich:
      - { name: customer, tables: [public.orders], query: \"SELECT 1 AS id\", key: \"i\\0d\", join_on: after.c }
  - id: p2
    source: main
    sink: { kind: stdout }
    enrich:
      - { name: plan, tables: [public.orders], query: \"SELECT 1 AS id\", key: id, join_on: after.p }
      - { name: region, tables: [public.orders], query: \"SELECT 1 AS id\", key: id, join_on: after.r }
";
        let (ok, out) = check_yaml(yaml, true, false).await;
        assert!(!ok, "{out}");
        let enrich: Vec<&str> = out.lines().filter(|l| l.contains(": enrich: ")).collect();
        assert_eq!(enrich.len(), 3, "{out}");
        assert!(
            enrich[0].starts_with(
                "fail  pipeline p1: enrich: pipelines[0].enrich[0] (customer): invalid query: key \
                 holds a NUL character"
            ),
            "{out}"
        );
        assert!(
            enrich[1].starts_with("warn  pipeline p2: enrich: pipelines[1].enrich[0] (plan): "),
            "{out}"
        );
        assert!(
            enrich[2].starts_with("warn  pipeline p2: enrich: pipelines[1].enrich[1] (region): "),
            "{out}"
        );
    }

    #[tokio::test]
    #[cfg(feature = "nats")]
    async fn check_reports_unreachable_nats_as_fail() {
        let yaml = "
system_db: postgres://u:pw4321@127.0.0.1:1/walle
sources:
  - { id: main, kind: postgres, connection: 'postgres://u:pw4321@127.0.0.1:1/app', publication: pub }
pipelines:
  - id: p1
    source: main
    sink:
      kind: nats
      config:
        servers: 'nats://walle:nats-s3cret@127.0.0.1:1'
        subject: 'cdc.{table}'
        auth: { token: '${NATS_TOKEN}' }
";
        let config = Config::parse_with_env(yaml, |n| {
            (n == "NATS_TOKEN").then(|| "tok-s3cret-value".to_owned())
        })
        .unwrap();
        let findings = sink_findings(&config).await;
        assert_eq!(findings.len(), 1, "{findings:?}");
        let f = &findings[0];
        assert_eq!(
            (f.subject.as_str(), f.check, f.severity),
            ("pipeline p1", "connect", Severity::Fail)
        );
        assert!(f.message.contains("***@127.0.0.1:1"), "{}", f.message);
        let shown = format!("{findings:?}");
        assert!(
            !shown.contains("nats-s3cret") && !shown.contains("tok-s3cret-value"),
            "{shown}"
        );
    }

    /// `--connect` looks at a replay target's server too.
    #[tokio::test]
    #[cfg(feature = "nats")]
    async fn check_connects_to_replay_targets() {
        let target = "{ kind: nats, delivery: exactly_once, \
                      config: { servers: 'nats://127.0.0.1:1', subject: 'cdc.{table}' } }";
        let replay =
            format!("sink: {{ kind: stdout }}, replay: {{ targets: {{ side: {target} }} }}");
        let yaml = MINIMAL.replace("sink: { kind: stdout }", &replay);
        let config = Config::parse_with_env(&yaml, |_| None).unwrap();
        let findings = sink_findings(&config).await;
        assert_eq!(findings.len(), 1, "{findings:?}");
        assert_eq!(findings[0].subject, "pipeline p1 replay target side");
        assert_eq!(findings[0].severity, Severity::Fail);
    }

    #[tokio::test]
    #[cfg(feature = "redis")]
    async fn check_reports_unreachable_redis_as_fail() {
        let yaml = "
system_db: postgres://u:pw4321@127.0.0.1:1/walle
sources:
  - { id: main, kind: postgres, connection: 'postgres://u:pw4321@127.0.0.1:1/app', publication: pub }
pipelines:
  - id: p1
    source: main
    sink:
      kind: redis
      config:
        url: 'redis://walle:redis-s3cret@127.0.0.1:1'
        stream: 'cdc'
        connect_timeout_ms: 500
  - id: p2
    source: main
    sink:
      kind: redis
      config:
        url: 'redis://127.0.0.1:1'
        stream: 'cdc'
        connect_timeout_ms: 500
        auth: { username: walle, password: '${REDIS_PASSWORD}' }
";
        let config = Config::parse_with_env(yaml, |n| {
            (n == "REDIS_PASSWORD").then(|| "pw-s3cret-value".to_owned())
        })
        .unwrap();
        let findings = sink_findings(&config).await;
        assert_eq!(findings.len(), 2, "{findings:?}");
        for (f, pipeline) in findings.iter().zip(["pipeline p1", "pipeline p2"]) {
            assert_eq!(
                (f.subject.as_str(), f.check, f.severity),
                (pipeline, "connect", Severity::Fail)
            );
        }
        assert!(
            findings[0].message.contains("***@127.0.0.1:1"),
            "{}",
            findings[0].message
        );
        let shown = format!("{findings:?}");
        assert!(
            !shown.contains("redis-s3cret") && !shown.contains("pw-s3cret-value"),
            "{shown}"
        );
    }

    /// A named profile satisfies the build's region check (the profile files are read at first
    /// use); one that names no region is a `connect` failure naming `region`, and the external id
    /// never shows. Not asserted when the environment sets a region itself.
    #[tokio::test]
    #[cfg(feature = "sqs")]
    async fn check_reports_missing_aws_region_as_fail() {
        if ["AWS_REGION", "AWS_DEFAULT_REGION"]
            .iter()
            .any(|v| std::env::var_os(v).is_some())
        {
            return;
        }
        let yaml = "
system_db: postgres://u:pw4321@127.0.0.1:1/walle
sources:
  - { id: main, kind: postgres, connection: 'postgres://u:pw4321@127.0.0.1:1/app', publication: pub }
pipelines:
  - id: p1
    source: main
    sink:
      kind: sqs
      config:
        queue_url: 'http://127.0.0.1:1/123456789012/q'
        request_timeout_ms: 2000
        auth:
          profile: walle-no-such-profile
          assume_role: { role_arn: 'arn:aws:iam::123456789012:role/r', external_id: '${AWS_EXTERNAL_ID}' }
";
        let config = Config::parse_with_env(yaml, |n| {
            (n == "AWS_EXTERNAL_ID").then(|| "xid-s3cret-value".to_owned())
        })
        .unwrap();
        let findings = sink_findings(&config).await;
        assert_eq!(findings.len(), 1, "{findings:?}");
        let f = &findings[0];
        assert_eq!(
            (f.subject.as_str(), f.check, f.severity),
            ("pipeline p1", "connect", Severity::Fail)
        );
        assert!(f.message.contains("region"), "{}", f.message);
        assert!(!format!("{findings:?}").contains("xid-s3cret-value"));
    }

    fn load(yaml: &str) -> Config {
        let path = std::env::temp_dir().join(format!(
            "walle-check-cfg-{}-{}.yaml",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::write(&path, yaml).unwrap();
        let config = Config::load(&path).unwrap();
        std::fs::remove_file(&path).unwrap();
        config
    }

    /// The findings of a log without replays.
    fn backlog_findings(
        config: &Config,
        usage: &LogUsage,
        configured: &std::collections::BTreeSet<String>,
    ) -> Vec<Finding> {
        super::backlog_findings(config, usage, &[], configured)
    }

    /// A replay's group is judged on what it alone holds against `log.replay.max_backlog`: over
    /// every `log.backlog` limit and in no config, it is neither a block nor an orphan.
    #[test]
    fn check_shows_a_replay_group_as_a_replay() {
        let config = load(&format!(
            "{MINIMAL}log: {{ backlog: {{ max_messages: 1 }}, \
             replay: {{ max_backlog: {{ max_messages: 10 }} }} }}\n"
        ));
        let usage = usage(&[("gone~rp-7", 50, 5_000, 0)]);
        for (entries, severity) in [(7, Severity::Ok), (8, Severity::Warn)] {
            let hold = ReplayHold {
                group: "gone~rp-7".into(),
                namespace: "main".into(),
                partition: 0,
                entries,
                bytes: 700,
            };
            let findings = super::backlog_findings(&config, &usage, &[hold], &ids(&config));
            let [f] = &findings[..] else {
                panic!("{findings:?}")
            };
            assert_eq!((f.subject.as_str(), f.severity), ("replay rp-7", severity));
            assert!(
                f.message.contains(&format!(
                    "of pipeline gone: it alone holds {entries} entries"
                )) && f.message.contains("fails above 10.0 GiB or 10 entries"),
                "{}",
                f.message
            );
            assert!(!f.message.contains("forget"), "{}", f.message);
        }
        assert!(orphan_findings(&config, &[("gone~rp-7".to_owned(), 0)]).is_empty());
    }

    fn usage(groups: &[(&str, u64, u64, i64)]) -> LogUsage {
        use walle_core::log::Offset;
        use walle_core::retention::{GroupUsage, PartitionUsage};
        LogUsage {
            now: 10_000_000_000,
            partitions: vec![PartitionUsage {
                namespace: "main".into(),
                partition: 0,
                physical: 1,
                start: Offset(0),
                end: Offset(1000),
                bytes: 0,
                oldest: None,
            }],
            groups: groups
                .iter()
                .map(|&(group, entries, bytes, oldest)| GroupUsage {
                    group: group.to_owned(),
                    namespace: Some("main".into()),
                    partition: 0,
                    committed: Offset(0),
                    floor: None,
                    entries,
                    shared_entries: 0,
                    bytes,
                    oldest: Some(oldest),
                })
                .collect(),
        }
    }

    #[test]
    fn check_warns_when_orphan_grace_is_null() {
        let config = load(&format!("{MINIMAL}log: {{ orphan_grace: null }}\n"));
        let findings = offline_findings(&config);
        let finding = findings
            .iter()
            .find(|f| f.check == "orphan_grace")
            .expect("a finding");
        assert_eq!(finding.severity, Severity::Warn);
        assert!(finding.message.contains("forget-group"), "{finding:?}");
        let default = offline_findings(&load(MINIMAL));
        assert!(default.iter().all(|f| f.check != "orphan_grace"));
    }

    #[test]
    fn check_warns_near_limit_and_fails_when_blocked() {
        // p1: max_bytes 1MiB (block); p2: max_messages 100 (old); p3: no limits of its own.
        let yaml = "
system_db: postgres://u:pw4321@127.0.0.1:1/walle
log: { backlog: { max_bytes: null } }
sources:
  - { id: main, kind: postgres, connection: 'postgres://u:pw4321@127.0.0.1:1/app', publication: pub }
pipelines:
  - { id: p1, source: main, sink: { kind: stdout }, backlog: { max_bytes: 1MiB } }
  - { id: p2, source: main, sink: { kind: stdout }, backlog: { max_messages: 100, discard: old } }
  - { id: p3, source: main, sink: { kind: stdout } }
";
        let config = load(yaml);
        let findings = backlog_findings(
            &config,
            &usage(&[
                ("p1", 5, 900_000, 9_000_000_000),
                ("p2", 100, 1, 9_000_000_000),
                ("p3", 5, 5, 9_000_000_000),
            ]),
            &ids(&config),
        );
        let of = |subject: &str| -> Vec<&Finding> {
            findings.iter().filter(|f| f.subject == subject).collect()
        };
        // 900000 of 1048576 bytes (85 %): a warning, naming the limit and the percentage.
        let p1 = of("pipeline p1");
        assert_eq!(p1.len(), 1, "{findings:?}");
        assert_eq!(p1[0].severity, Severity::Warn);
        assert!(
            p1[0].message.contains("max_bytes") && p1[0].message.contains("85"),
            "{p1:?}"
        );
        // At 100 of 100 messages with discard old: dropping its oldest changes.
        let p2 = of("pipeline p2");
        assert_eq!(p2[0].severity, Severity::Warn, "{p2:?}");
        assert!(p2[0].message.contains("discard"), "{p2:?}");
        // Under every limit: ok.
        assert_eq!(of("pipeline p3")[0].severity, Severity::Ok);

        // At the limit under block: a failure.
        let findings = backlog_findings(
            &config,
            &usage(&[("p1", 5, 1_048_576, 9_000_000_000)]),
            &ids(&config),
        );
        let p1 = findings
            .iter()
            .find(|f| f.subject == "pipeline p1")
            .unwrap();
        assert_eq!(p1.severity, Severity::Fail, "{p1:?}");
        assert!(
            p1.message.contains("max_bytes") && p1.message.contains("block"),
            "{p1:?}"
        );

        // Age counts too: 9s of a 10s limit is 90 %.
        let yaml = yaml.replace("backlog: { max_bytes: 1MiB }", "backlog: { max_age: 10s }");
        let config = load(&yaml);
        let findings = backlog_findings(
            &config,
            &usage(&[("p1", 5, 1, 9_991_000_000)]),
            &ids(&config),
        );
        let p1 = findings
            .iter()
            .find(|f| f.subject == "pipeline p1")
            .unwrap();
        assert_eq!(p1.severity, Severity::Warn, "{p1:?}");
        assert!(p1.message.contains("max_age"), "{p1:?}");
    }

    /// N7: `block` is judged on the namespace part. A backlog over its limit only through the
    /// shared remainder is a warning; one whose namespace part is over fails, quoting the
    /// namespace part's values, not the whole backlog's.
    #[test]
    fn check_judges_block_on_the_namespace_part() {
        let yaml = "
system_db: postgres://u:pw4321@127.0.0.1:1/walle
log: { backlog: { max_bytes: null } }
sources:
  - { id: main, kind: postgres, connection: 'postgres://u:pw4321@127.0.0.1:1/app', publication: pub }
pipelines:
  - { id: p1, source: main, sink: { kind: stdout }, backlog: { max_bytes: 1MiB } }
";
        let config = load(yaml);
        // 3 MB backlog, 400 of its 500 entries shared; main's partition holds `ns_bytes`.
        let with_namespace = |ns_bytes: u64| {
            let mut u = usage(&[("p1", 500, 3_000_000, 9_000_000_000)]);
            u.groups[0].shared_entries = 400;
            u.partitions[0].bytes = ns_bytes;
            u
        };
        let p1 = |u: &LogUsage| {
            backlog_findings(&config, u, &ids(&config))
                .into_iter()
                .find(|f| f.subject == "pipeline p1")
                .unwrap()
        };
        let under = p1(&with_namespace(1_000));
        assert_eq!(under.severity, Severity::Warn, "{under:?}");
        assert!(
            under.message.contains("does not hold the reader"),
            "{under:?}"
        );
        let over = p1(&with_namespace(1_100_000));
        assert_eq!(over.severity, Severity::Fail, "{over:?}");
        assert!(
            over.message
                .contains(&bytesize::ByteSize(1_100_000).to_string())
                && !over
                    .message
                    .contains(&bytesize::ByteSize(3_000_000).to_string())
                && over.message.contains("source main's reader is held"),
            "{over:?}"
        );
    }

    #[test]
    fn check_lists_orphans() {
        let config = load(MINIMAL);
        let findings = orphan_findings(&config, &[("gone".to_owned(), 1_800_000_000_000_000)]);
        assert_eq!(findings.len(), 1, "{findings:?}");
        let f = &findings[0];
        assert_eq!(f.severity, Severity::Warn);
        assert_eq!(f.subject, "group gone");
        // first seen + the default 24h grace.
        assert!(f.message.contains("2027-01-16T08:00:00"), "{f:?}");
        assert!(f.message.contains("walle log forget-group gone"), "{f:?}");
        let never = load(&format!("{MINIMAL}log: {{ orphan_grace: null }}\n"));
        let f = &orphan_findings(&never, &[("gone".to_owned(), 0)])[0];
        assert!(f.message.contains("never"), "{f:?}");
        // A group in no config over its limit under `block`: a warning, never a block (D4).
        let config = config_with_limit();
        let findings = backlog_findings(
            &config,
            &usage(&[("gone", 5, 2_000_000, 9_000_000_000)]),
            &ids(&config),
        );
        assert_eq!(findings[0].severity, Severity::Warn, "{findings:?}");
        assert_eq!(findings[0].subject, "group gone");
        assert!(
            findings[0].message.contains("never blocks")
                && findings[0].message.contains("walle log forget-group gone"),
            "{findings:?}"
        );
    }

    /// Every group is listed with its backlog, including one in no config that is under every
    /// limit and was never judged an orphan; a pipeline another running instance has is
    /// configured.
    #[test]
    fn check_lists_every_group_with_its_backlog() {
        let config = load(MINIMAL);
        let groups = usage(&[
            ("gone", 7, 2048, 9_000_000_000),
            ("elsewhere", 3, 10, 9_000_000_000),
        ]);
        let mut configured = ids(&config);
        configured.insert("elsewhere".to_owned());
        let findings = backlog_findings(&config, &groups, &configured);
        let gone = findings.iter().find(|f| f.subject == "group gone").unwrap();
        assert_eq!(gone.severity, Severity::Warn, "{gone:?}");
        assert!(
            gone.message.contains("7 entries")
                && gone.message.contains("2.0 KiB")
                && gone.message.contains("oldest 16m 40s")
                && gone.message.contains("in no running instance's config"),
            "{gone:?}"
        );
        let elsewhere = findings
            .iter()
            .find(|f| f.subject == "pipeline elsewhere")
            .unwrap();
        assert_eq!(elsewhere.severity, Severity::Ok, "{elsewhere:?}");
        assert!(elsewhere.message.contains("3 entries"), "{elsewhere:?}");
    }

    /// The pipelines of `config`, as if no other instance ran.
    fn ids(config: &Config) -> std::collections::BTreeSet<String> {
        config.pipelines.iter().map(|p| p.id.clone()).collect()
    }

    fn config_with_limit() -> Config {
        load(&format!(
            "{MINIMAL}log: {{ backlog: {{ max_bytes: 1MiB }} }}\n"
        ))
    }

    mod cluster {
        use std::collections::BTreeMap;

        use walle_core::cluster::{ChangeSignal, ClusterMode, ClusterView, MemberId, MemberRow};
        use walle_core::health::Readiness;
        use walle_core::instances::{
            ClusterReport, Instance, InstanceListing, InstanceReport, Totals,
        };

        use super::*;

        const S: i64 = 1_000_000;
        const NOW: i64 = 1_000_000 * S;

        fn config(cluster: &str) -> Config {
            Config::parse_with_env(&format!("{MINIMAL}{cluster}"), |_| None).unwrap()
        }

        fn listing(modes: &[Option<ClusterMode>]) -> InstanceListing {
            let instances = modes
                .iter()
                .enumerate()
                .map(|(n, mode)| Instance {
                    id: uuid::Uuid::from_u128(n as u128 + 1),
                    hostname: format!("h{n}"),
                    version: "0".into(),
                    roles: vec!["worker".into()],
                    started_at: 0,
                    last_seen: NOW - S,
                    config_digest: String::new(),
                    report: InstanceReport {
                        readiness: Readiness::new().report(),
                        totals: Totals::default(),
                        slots: Vec::new(),
                        paused: BTreeMap::new(),
                        pipelines: Vec::new(),
                        blocked: None,
                        log: None,
                        cluster: mode.map(|mode| ClusterReport {
                            mode,
                            ..ClusterReport::default()
                        }),
                    },
                })
                .collect();
            InstanceListing {
                now: NOW,
                instances,
            }
        }

        fn view(members: Vec<MemberRow>) -> ClusterView {
            ClusterView {
                token: ChangeSignal::new().token(),
                members,
                leases: Vec::new(),
                now: NOW,
            }
        }

        #[test]
        fn mode_conflict_fails() {
            let distributed = config("cluster: { mode: distributed }\n");
            let f = cluster_finding(&distributed, &listing(&[None]), &view(Vec::new()));
            assert_eq!(f.severity, Severity::Fail, "{f:?}");
            // Printed as `fail  cluster: status: ...`.
            assert_eq!((f.subject.as_str(), f.check), ("cluster", "status"));
            assert!(
                f.message.contains("runs in single mode")
                    && f.message.contains("this config (distributed)"),
                "{f:?}"
            );
            let single = config("");
            let f = cluster_finding(
                &single,
                &listing(&[Some(ClusterMode::Distributed)]),
                &view(Vec::new()),
            );
            assert_eq!(f.severity, Severity::Fail, "{f:?}");
            let f = cluster_finding(&single, &listing(&[None]), &view(Vec::new()));
            assert_eq!(f.severity, Severity::Ok, "{f:?}");
        }

        #[test]
        fn unheld_items_warn() {
            let distributed = config("cluster: { mode: distributed, lease_ttl: 10s }\n");
            let member = MemberRow {
                scope: "workers:p1".into(),
                member: MemberId(uuid::Uuid::from_u128(1)),
                joined_at: NOW - 60 * S,
                expires_at: NOW + 10 * S,
                items: vec!["0".into()],
                digest: "d".into(),
            };
            let live = listing(&[Some(ClusterMode::Distributed)]);
            let f = cluster_finding(&distributed, &live, &view(vec![member.clone()]));
            assert_eq!(f.severity, Severity::Warn, "{f:?}");
            assert!(f.message.contains("partition:p1:0 (1m)"), "{f:?}");
            let fresh = MemberRow {
                joined_at: NOW - 5 * S,
                ..member
            };
            let f = cluster_finding(&distributed, &live, &view(vec![fresh]));
            assert_eq!(f.severity, Severity::Ok, "{f:?}");
            assert!(f.message.contains("1 live members, 0 leases held"), "{f:?}");
        }
    }
}
