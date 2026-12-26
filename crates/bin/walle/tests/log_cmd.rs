//! `walle log` and the log findings of `walle check --connect` against a real Postgres
//! (`WALLE_TEST_PG`, default 17). Run with `cargo test -p walle --test log_cmd -- --ignored`.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use sqlx::{Connection, PgConnection};
use walle::check::run_check;
use walle::config::Config;
use walle::log_cmd::{LogAction, LogCmdError, connect_and_run_log};
use walle_core::log::{ConsumerGroup, ConsumerLease, LogNamespaces, LogStore, Offset, WriterLease};
use walle_core::retention::LogRetention;
use walle_log_sql::PgLog;
use walle_testkit::pg::PgContainer;

static NEXT: AtomicUsize = AtomicUsize::new(0);

fn config_text(system_db: &str, extra: &str) -> String {
    format!(
        "system_db: {system_db}\n{extra}\nsources:\n  - {{ id: src, kind: postgres, \
         connection: '{system_db}', publication: pub }}\n\
         pipelines:\n  - {{ id: p1, source: src, sink: {{ kind: stdout }} }}\n"
    )
}

/// `src`'s physical partition `i`.
async fn src_physical(log: &PgLog, i: u32) -> u32 {
    log.namespaces()
        .await
        .unwrap()
        .into_iter()
        .find(|ns| ns.id == "src")
        .expect("src exists")
        .physical(i)
}

/// The payload bytes retained in `src`'s partition 0.
async fn src_bytes(log: &PgLog) -> u64 {
    let physical = src_physical(log, 0).await;
    log.usage()
        .await
        .unwrap()
        .partitions
        .into_iter()
        .find(|p| p.physical == physical)
        .expect("listed")
        .bytes
}

fn config(system_db: &str, extra: &str) -> Config {
    Config::parse_with_env(&config_text(system_db, extra), |_| None).unwrap()
}

/// A migrated system DB `sys` whose log has groups `p1` and `gone` and 3 batches, all in
/// namespace `src`: its URL, the log (its retention), and `src`'s view.
async fn system_db(pg: &PgContainer) -> (String, Arc<PgLog>, Arc<dyn LogStore>) {
    pg.create_db("sys").await;
    let url = pg.url("sys");
    walle_log_sql::migrations::apply(&url, Duration::from_secs(60))
        .await
        .expect("apply");
    walle_source_postgres::etl_store::apply(&url, Duration::from_secs(60))
        .await
        .expect("apply etl");
    // The "source" of `config_text` is this database too.
    let mut conn = PgConnection::connect(&url).await.unwrap();
    sqlx::raw_sql(
        "create table users(id int primary key); create publication pub for table users;",
    )
    .execute(&mut conn)
    .await
    .unwrap();
    let log = Arc::new(PgLog::connect(&url, 16).await.expect("log"));
    let src = walle_core::SourceId::from("src");
    let view = log.open(&src).await.expect("open src");
    let writer = WriterLease {
        writer: "reader:src".into(),
        epoch: 1,
    };
    for lsn in 1..=3 {
        view.append(&writer, 0, vec![walle_testkit::change("src", lsn, 1)])
            .await
            .unwrap();
    }
    let lease = ConsumerLease {
        member: "m".into(),
        epoch: 1,
    };
    for group in ["p1", "gone"] {
        let group = ConsumerGroup(group.to_owned());
        assert_eq!(view.join(&group, &lease, 0).await.unwrap(), Offset(0));
    }
    (url, log, view)
}

async fn run(config: &Config, action: LogAction) -> (Result<(), LogCmdError>, String) {
    let mut out = Vec::new();
    let result = connect_and_run_log(config, action, &mut out).await;
    (result, String::from_utf8(out).unwrap())
}

async fn check(yaml: &str) -> (bool, String) {
    let path = std::env::temp_dir().join(format!(
        "walle-log-cmd-{}-{}.yaml",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::write(&path, yaml).unwrap();
    let mut out = Vec::new();
    let ok = run_check(&path, true, false, &mut out).await;
    std::fs::remove_file(&path).unwrap();
    (ok, String::from_utf8(out).unwrap())
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn log_status_json_matches_api_shape() {
    let pg = PgContainer::start().await;
    let (url, log, _) = system_db(&pg).await;
    let (result, out) = run(&config(&url, ""), LogAction::Status { json: true }).await;
    result.unwrap();
    let json: serde_json::Value = serde_json::from_str(&out).unwrap();
    let usage = log.usage().await.unwrap();
    let listing = walle_log_sql::PgInstances::from_pool(
        sqlx::postgres::PgPoolOptions::new()
            .connect(&url)
            .await
            .unwrap(),
    )
    .await
    .unwrap();
    let listing = walle_core::instances::InstanceRegistry::list(&listing)
        .await
        .unwrap();
    let api = walle_api::ops::log::log_status(
        &usage,
        &[],
        log.physical_bytes().await.unwrap(),
        log.orphans().await.unwrap(),
        &listing,
        &walle::log_cmd::log_settings(&config(&url, "")),
        &["p1".to_owned()].into(),
    );
    let api = serde_json::to_value(api).unwrap();
    let keys =
        |v: &serde_json::Value| -> Vec<String> { v.as_object().unwrap().keys().cloned().collect() };
    assert_eq!(keys(&json), keys(&api));
    assert_eq!(json["entries"], 3);
    // Every namespace's partitions: the shared range's 16, then `src`'s (slot 1), each by its
    // logical index with its physical number.
    assert_eq!(json["partitions"].as_array().unwrap().len(), 32);
    assert_eq!(json["partitions"][16]["end"], 3);
    assert_eq!(json["partitions"][16]["namespace"], "src");
    assert_eq!(json["partitions"][16]["partition"], 0);
    assert_eq!(json["partitions"][16]["physical"], 16);
    assert_eq!(json["blocked"], serde_json::Value::Null);
}

/// N12 against Postgres: the text groups the partitions by namespace, by logical index, and
/// shows a source whose namespace no pipeline reads as unconsumed; `--json` the same grouping.
#[tokio::test]
#[ignore = "needs Docker"]
async fn log_status_groups_partitions_by_namespace() {
    let pg = PgContainer::start().await;
    let (url, log, _) = system_db(&pg).await;
    // A second source that wrote 2 entries and has no pipeline.
    let idle = log.open(&walle_core::SourceId::from("idle")).await.unwrap();
    let writer = WriterLease {
        writer: "reader:idle".into(),
        epoch: 1,
    };
    idle.append(
        &writer,
        3,
        vec![
            walle_testkit::change("idle", 1, 1),
            walle_testkit::change("idle", 2, 1),
        ],
    )
    .await
    .unwrap();
    let (result, text) = run(&config(&url, ""), LogAction::Status { json: false }).await;
    result.unwrap();
    let section = |name: &str| -> Vec<&str> {
        text.lines()
            .skip_while(|l| !l.starts_with(&format!("namespace {name}:")))
            .take_while(|l| !l.starts_with("GROUP"))
            .skip(1)
            .take_while(|l| l.starts_with("  "))
            .collect()
    };
    assert!(text.contains("namespace shared: 0 entries"), "{text}");
    assert!(text.contains("namespace src: 3 entries"), "{text}");
    assert!(text.contains("namespace idle: 2 entries"), "{text}");
    let src = section("src");
    assert_eq!(src.len(), 17, "a header and 16 partitions: {text}");
    let first: Vec<&str> = src[1].split_whitespace().collect();
    assert_eq!(first[..3], ["0", "0", "3"], "logical partition 0: {text}");
    let idle_lines = section("idle");
    assert!(
        idle_lines[0].starts_with("  unconsumed: no pipeline reads it")
            && idle_lines[0].contains("its reader waits at log.backlog"),
        "{text}"
    );
    assert!(section("shared").iter().all(|l| !l.contains("unconsumed")));

    let (result, out) = run(&config(&url, ""), LogAction::Status { json: true }).await;
    result.unwrap();
    let json: serde_json::Value = serde_json::from_str(&out).unwrap();
    let ids: Vec<&str> = json["namespaces"]
        .as_array()
        .unwrap()
        .iter()
        .map(|n| n["id"].as_str().unwrap())
        .collect();
    assert_eq!(ids, ["shared", "src", "idle"]);
    let idle = &json["namespaces"][2];
    assert_eq!(idle["partitions"][3]["partition"], 3);
    assert_eq!(idle["partitions"][3]["physical"], 35);
    assert_eq!(idle["partitions"][3]["end"], 2);
    assert_eq!(idle["unconsumed"]["limits"]["discard"], "block");
    assert_eq!(json["namespaces"][1]["unconsumed"], serde_json::Value::Null);
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn forget_group_refuses_configured_pipeline() {
    let pg = PgContainer::start().await;
    let (url, log, _) = system_db(&pg).await;
    let action = LogAction::ForgetGroup {
        id: "p1".into(),
        yes: true,
    };
    let (result, _) = run(&config(&url, ""), action).await;
    assert_eq!(
        result.unwrap_err().to_string(),
        "pipeline p1 is configured; remove it from the config first"
    );
    let usage = log.usage().await.unwrap();
    assert!(usage.groups.iter().any(|g| g.group == "p1"));
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn forget_group_releases_retention() {
    let pg = PgContainer::start().await;
    let (url, log, _) = system_db(&pg).await;
    let action = LogAction::ForgetGroup {
        id: "gone".into(),
        yes: true,
    };
    let (result, out) = run(&config(&url, ""), action).await;
    result.unwrap();
    assert!(out.contains("group gone holds 3 entries"), "{out}");
    let usage = log.usage().await.unwrap();
    assert!(usage.groups.iter().all(|g| g.group != "gone"));
    let mut conn = PgConnection::connect(&url).await.unwrap();
    let (actor, kind, resource): (String, String, String) = sqlx::query_as(
        "select actor, actor_kind, resource from walle.audit where action = 'log.forget_group'",
    )
    .fetch_one(&mut conn)
    .await
    .expect("one audit row");
    assert_eq!(kind, "cli");
    assert!(!actor.is_empty());
    assert_eq!(resource, "pipeline:gone");
    // Retention no longer waits for it: p1 alone is the floor.
    let trimmed = log
        .trim(src_physical(&log, 0).await, Duration::ZERO, 100, None)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(trimmed.entries, 0);
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn check_lists_orphans() {
    let pg = PgContainer::start().await;
    let (url, log, _) = system_db(&pg).await;
    log.mark_orphans(&["gone".to_owned()].into(), &["p1".to_owned()].into())
        .await
        .unwrap();
    // The source is the system DB itself: it only has to be reachable for this test.
    let (_, out) = check(&config_text(&url, "")).await;
    assert!(
        out.contains("warn  group gone: orphan:") && out.contains("walle log forget-group gone"),
        "{out}"
    );
    assert!(out.contains("ok    pipeline p1: backlog:"), "{out}");
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn check_warns_near_limit_and_fails_when_blocked() {
    let pg = PgContainer::start().await;
    let (url, log, view) = system_db(&pg).await;
    // Limits cannot go below 1 MiB: append until the backlog is a known share of it.
    let limit = "log: { backlog: { max_bytes: 1MiB } }";
    let writer = WriterLease {
        writer: "reader:src".into(),
        epoch: 2,
    };
    view.append(&writer, 0, vec![walle_testkit::change("src", 100, 1)])
        .await
        .unwrap();
    let mut lsn = 101;
    let target = (1u64 << 20) * 85 / 100;
    while src_bytes(&log).await < target {
        view.append(&writer, 0, vec![walle_testkit::change("src", lsn, 1)])
            .await
            .unwrap();
        lsn += 1;
    }
    let (ok, out) = check(&config_text(&url, limit)).await;
    assert!(ok, "a warning does not fail: {out}");
    assert!(
        out.contains("warn  pipeline p1: backlog:") && out.contains("max_bytes"),
        "{out}"
    );
    // At the limit under the default `discard: block`: blocked.
    while src_bytes(&log).await < (1u64 << 20) {
        view.append(&writer, 0, vec![walle_testkit::change("src", lsn, 1)])
            .await
            .unwrap();
        lsn += 1;
    }
    let (ok, out) = check(&config_text(&url, limit)).await;
    assert!(!ok, "{out}");
    assert!(out.contains("fail  pipeline p1: backlog:"), "{out}");
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn log_status_on_a_never_started_log_writes_nothing() {
    let pg = PgContainer::start().await;
    pg.create_db("sys").await;
    let url = pg.url("sys");
    walle_log_sql::migrations::apply(&url, Duration::from_secs(60))
        .await
        .expect("apply");
    let config = config(&url, "");
    let count = |sql: &'static str| {
        let url = url.clone();
        async move {
            let mut conn = PgConnection::connect(&url).await.unwrap();
            sqlx::query_scalar::<_, i64>(sql)
                .fetch_one(&mut conn)
                .await
                .unwrap()
        }
    };
    for json in [false, true] {
        let (result, out) = run(&config, LogAction::Status { json }).await;
        result.unwrap();
        match json {
            true => assert_eq!(out.trim(), r#"{"started":false}"#),
            false => assert!(out.contains("log has not started yet"), "{out}"),
        }
    }
    let action = LogAction::ForgetGroup {
        id: "gone".into(),
        yes: true,
    };
    let (result, _) = run(&config, action).await;
    assert!(matches!(result, Err(LogCmdError::UnknownGroup(_))));
    assert_eq!(count("select count(*) from walle.log_meta").await, 0);
    assert_eq!(count("select count(*) from walle.log_heads").await, 0);
}

/// `walle <args>` on the config at `config`: (exit success, stdout, stderr).
fn walle(config: &std::path::Path, args: &[&str]) -> (bool, String, String) {
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_walle"))
        .arg("--config")
        .arg(config)
        .args(args)
        .output()
        .expect("run walle");
    (
        output.status.success(),
        String::from_utf8_lossy(&output.stdout).into_owned(),
        String::from_utf8_lossy(&output.stderr).into_owned(),
    )
}

/// `walle migrate` then `walle log status` through the binary on a SQLite system DB: no Docker.
#[tokio::test]
async fn log_status_on_sqlite() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("walle.db");
    let config = dir.path().join("walle.yaml");
    std::fs::write(
        &config,
        format!(
            "system_db: \"sqlite://{}\"\nlog: {{ partitions: 4 }}\n{}",
            db.display(),
            config_text("postgres://u@127.0.0.1:1/src", "")
                .split_once('\n')
                .unwrap()
                .1
        ),
    )
    .unwrap();

    // Not migrated yet: refused, and nothing is created.
    let (ok, _, stderr) = walle(&config, &["log", "status"]);
    assert!(!ok);
    assert!(stderr.contains("run `walle migrate`"), "{stderr}");
    assert!(!db.exists());

    let (ok, stdout, stderr) = walle(&config, &["migrate"]);
    assert!(ok, "{stdout}{stderr}");
    assert!(stdout.starts_with("walle: applied "), "{stdout}");

    // Migrated, but no process ran yet: the log is not created by a read.
    let (ok, stdout, stderr) = walle(&config, &["log", "status"]);
    assert!(ok, "{stderr}");
    assert!(stdout.contains("log has not started yet"), "{stdout}");
    let (ok, stdout, _) = walle(&config, &["log", "status", "--json"]);
    assert!(ok);
    assert_eq!(stdout.trim(), r#"{"started":false}"#);

    // A started log with namespace `src`.
    let url = walle_log_sqlite::SqliteUrl { path: db.clone() };
    let sqlite = walle_log_sqlite::SqliteDb::open(
        &url,
        walle_log_sqlite::OpenOptions {
            create: false,
            readers: 1,
        },
    )
    .await
    .unwrap();
    let log = walle_log_sqlite::SqliteLog::open(sqlite.clone(), 4)
        .await
        .unwrap();
    log.view(&walle_core::SourceId::from("src")).await.unwrap();
    sqlite.writer().close().await;
    sqlite.reader().close().await;

    let (ok, stdout, stderr) = walle(&config, &["log", "status"]);
    assert!(ok, "{stderr}");
    assert!(stdout.contains("namespace src: 0 entries"), "{stdout}");
    assert!(stdout.contains("PARTITION"), "{stdout}");
    let (ok, stdout, stderr) = walle(&config, &["log", "status", "--json"]);
    assert!(ok, "{stderr}");
    let status: serde_json::Value = serde_json::from_str(&stdout).unwrap();
    let src = status["namespaces"]
        .as_array()
        .unwrap()
        .iter()
        .find(|ns| ns["id"] == "src")
        .expect("src listed");
    assert_eq!(src["partitions"].as_array().unwrap().len(), 4, "{stdout}");
}
