//! `walle describe`: what a config would run (sources, pipelines and, with `--connect`, the
//! published tables each pipeline selects).
//!
//! Nothing printed holds a secret: connection URLs lose their password and a sink's config is
//! never shown (kind and delivery only). `--connect` reads `pg_publication_tables` and nothing
//! else.

use std::collections::BTreeMap;
use std::io::Write;

use serde::Serialize;
use walle_core::Op;

use crate::config::{
    Config, DiscardConfig, ExhaustedConfig, OnFailureConfig, PipelineConfig, SystemDbMigrations,
};
use crate::redact::{passwords, redact_url};
use crate::registry::default_sink_registry;
use crate::run::build_transform;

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
    /// The admin listen address; `None` when the listener is disabled.
    pub admin: Option<String>,
    /// The effective mode, after the environment override: `auto` or `verify`.
    pub system_db_migrations: String,
    pub sources: Vec<SourceDescription>,
    pub pipelines: Vec<PipelineDescription>,
}

#[derive(Debug, Serialize)]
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

#[derive(Debug, Serialize)]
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
    }
    let printed = if json {
        serde_json::to_string_pretty(&description)
            .map_err(std::io::Error::other)
            .and_then(|text| writeln!(out, "{text}"))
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
            })
            .collect(),
        pipelines: config.pipelines.iter().map(describe_pipeline).collect(),
    }
}

fn describe_pipeline(pipeline: &PipelineConfig) -> PipelineDescription {
    let ops = pipeline.ops.as_deref().unwrap_or(&DEFAULT_OPS);
    PipelineDescription {
        id: pipeline.id.clone(),
        source: pipeline.source.clone(),
        sink_kind: pipeline.sink.kind.clone(),
        delivery: pipeline.sink.delivery.as_str().into(),
        tables_include: pipeline.tables.include.clone(),
        tables_exclude: pipeline.tables.exclude.clone(),
        ops: ops.iter().map(|op| op_name(*op).to_owned()).collect(),
        filter: pipeline.filter.clone(),
        route: pipeline.route.clone(),
        columns: pipeline
            .columns
            .iter()
            .map(|rule| {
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
                if parts.is_empty() {
                    parts.push("unchanged".into());
                }
                format!("{}: {}", rule.tables.join(", "), parts.join("; "))
            })
            .collect(),
        on_failure: on_failure_line(&pipeline.on_failure),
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

/// The text form: top-level `key: value` lines, then a block per source and per pipeline with
/// two-space indented `key: value` lines in the field order of the structs.
fn render(d: &Description) -> String {
    let mut out = String::new();
    let mut line = |indent: &str, key: &str, value: &str| {
        out.push_str(&format!("{indent}{key}: {value}\n"));
    };
    line("", "system_db", &d.system_db);
    line("", "log_partitions", &d.log_partitions.to_string());
    line("", "admin", d.admin.as_deref().unwrap_or("disabled"));
    line("", "system_db_migrations", &d.system_db_migrations);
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
        line("  ", "on_failure", &p.on_failure);
        line("  ", "on_transform_error", &p.on_transform_error);
        line("  ", "initial_snapshot", &p.initial_snapshot.to_string());
        if let Some(tables) = &p.selected_tables {
            line("  ", "selected_tables", &list(tables));
        }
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
admin: 0.0.0.0:9464
system_db_migrations: auto
source: main
  connection: postgres://replicator@localhost:5433/app
  publication: walle_pub
  slot: supabase_etl_apply_main
  initial_snapshot: false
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
}
