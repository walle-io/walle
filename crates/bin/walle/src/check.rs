//! `walle check`: validate the config, every pipeline's transform and sink, and with `--connect`
//! look read-only at the system DB (including its migrations) and every source.
//!
//! Nothing is created anywhere: the catalog queries behind `--connect` only read.

use std::io::Write;
use std::path::Path;

use walle_core::migrations::MigrationStatus;
use walle_core::preflight::{Finding, Severity};
use walle_core::sink::SinkCheck;
use walle_source_postgres::preflight::{SourceTarget, check_source};

use crate::config::{Config, SystemDbMigrations};
use crate::migrate::{pending_list, status_all};
use crate::redact::passwords;
use crate::registry::default_sink_registry;
use crate::run::{ROUTE_SPLITS_KEYS, build_sink, build_transform};

const SYSTEM_DB: &str = "system_db";
/// Upper bound for one pipeline's sink check (connect and lookups).
const SINK_CHECK_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);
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
            findings.push(Finding::new(
                "config",
                "config",
                Severity::Ok,
                format!(
                    "{} sources, {} pipelines",
                    config.sources.len(),
                    config.pipelines.len()
                ),
            ));
            findings.extend(offline_findings(&config));
            if connect {
                findings.extend(connected_findings(&config).await);
            }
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
    for pipeline in &config.pipelines {
        let subject = format!("pipeline {}", pipeline.id);
        // Error texts may echo the sink config (a webhook URL, say): drop its strings.
        let mut leaves = Vec::new();
        string_leaves(&pipeline.sink.config, &mut leaves);
        match build_transform(&registry, pipeline) {
            Ok(transform) if transform.route_may_split_keys() => findings.push(Finding::new(
                &subject,
                "transform",
                Severity::Warn,
                ROUTE_SPLITS_KEYS,
            )),
            Ok(_) => findings.push(Finding::new(
                &subject,
                "transform",
                Severity::Ok,
                "compiles",
            )),
            Err(e) => findings.push(Finding::new(
                &subject,
                "transform",
                Severity::Fail,
                scrub_leaves(e.to_string(), &leaves),
            )),
        }
        // Never print the sink's config: only its kind and delivery.
        findings.push(match build_sink(&registry, pipeline) {
            Ok(_) => Finding::new(
                &subject,
                "sink",
                Severity::Ok,
                format!(
                    "{}, {}",
                    pipeline.sink.kind,
                    pipeline.sink.delivery.as_str()
                ),
            ),
            Err(e) => Finding::new(
                &subject,
                "sink",
                Severity::Fail,
                scrub_leaves(e.to_string(), &leaves),
            ),
        });
    }
    findings
}

/// Every string of at least 4 characters inside `value`, nested ones included.
fn string_leaves(value: &serde_json::Value, out: &mut Vec<String>) {
    match value {
        serde_json::Value::String(s) if s.chars().count() >= 4 => out.push(s.clone()),
        serde_json::Value::Array(items) => items.iter().for_each(|v| string_leaves(v, out)),
        serde_json::Value::Object(map) => map.values().for_each(|v| string_leaves(v, out)),
        _ => {}
    }
}

/// `message` with each of `leaves` (longest first) replaced by `<redacted>`.
fn scrub_leaves(mut message: String, leaves: &[String]) -> String {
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
    let system = walle_log_sql::preflight::check_system_db(&config.system_db).await;
    let reachable = !system.failed_to_connect();
    findings.extend(system.findings.iter().cloned());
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
        if let (Some(ours), Some(theirs)) = (&report.system_identifier, &system.system_identifier)
            && ours == theirs
        {
            findings.push(Finding::new(
                &format!("source {}", source.id),
                "shared_cluster",
                Severity::Warn,
                "the system DB is in the same cluster: walle's log writes are decoded by this \
                 source's walsender (see README, Deployment)",
            ));
        }
    }
    findings.extend(sink_findings(config).await);
    findings
}

/// Each pipeline's connected sink check, for the kinds that have one (`SinkFactory::check`),
/// with the values `${NAME}` interpolated into the config masked as in every sink error.
async fn sink_findings(config: &Config) -> Vec<Finding> {
    let registry = default_sink_registry();
    let mut findings = Vec::new();
    for pipeline in &config.pipelines {
        let routed: Vec<&str> = pipeline.route.keys().map(String::as_str).collect();
        let target = SinkCheck {
            pipeline: &pipeline.id,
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
                &format!("pipeline {}", pipeline.id),
                "connect",
                Severity::Fail,
                format!(
                    "{}: timed out after {SINK_CHECK_TIMEOUT:?}",
                    pipeline.sink.kind
                ),
            )],
        };
        for finding in &mut found {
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
}
