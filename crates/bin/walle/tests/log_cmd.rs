//! `walle log` and the log findings of `walle check --connect` against a real Postgres
//! (`WALLE_TEST_PG`, default 17). Run with `cargo test -p walle --test log_cmd -- --ignored`.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use sqlx::{Connection, PgConnection};
use walle::check::run_check;
use walle::config::Config;
use walle::log_cmd::{LogAction, LogCmdError, connect_and_run_log};
use walle_core::log::{ConsumerGroup, ConsumerLease, LogStore, Offset, WriterLease};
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

fn config(system_db: &str, extra: &str) -> Config {
    Config::parse_with_env(&config_text(system_db, extra), |_| None).unwrap()
}

/// A migrated system DB `sys` whose log has groups `p1` and `gone` and 3 batches.
async fn system_db(pg: &PgContainer) -> (String, PgLog) {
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
    let log = PgLog::connect(&url, 16).await.expect("log");
    let writer = WriterLease {
        writer: "reader:src".into(),
        epoch: 1,
    };
    for lsn in 1..=3 {
        log.append(&writer, 0, vec![walle_testkit::change("src", lsn, 1)])
            .await
            .unwrap();
    }
    let lease = ConsumerLease {
        member: "m".into(),
        epoch: 1,
    };
    for group in ["p1", "gone"] {
        let group = ConsumerGroup(group.to_owned());
        assert_eq!(log.join(&group, &lease, 0).await.unwrap(), Offset(0));
    }
    (url, log)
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
    let (url, log) = system_db(&pg).await;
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
    assert_eq!(json["partitions"].as_array().unwrap().len(), 16);
    assert_eq!(json["partitions"][0]["end"], 3);
    assert_eq!(json["blocked"], serde_json::Value::Null);
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn forget_group_refuses_configured_pipeline() {
    let pg = PgContainer::start().await;
    let (url, log) = system_db(&pg).await;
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
    let (url, log) = system_db(&pg).await;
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
    let trimmed = log.trim(0, Duration::ZERO, 100).await.unwrap().unwrap();
    assert_eq!(trimmed.entries, 0);
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn check_lists_orphans() {
    let pg = PgContainer::start().await;
    let (url, log) = system_db(&pg).await;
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
    let (url, log) = system_db(&pg).await;
    // Limits cannot go below 1 MiB: append until the backlog is a known share of it.
    let limit = "log: { backlog: { max_bytes: 1MiB } }";
    let writer = WriterLease {
        writer: "reader:src".into(),
        epoch: 2,
    };
    log.append(&writer, 0, vec![walle_testkit::change("src", 100, 1)])
        .await
        .unwrap();
    let mut lsn = 101;
    let target = (1u64 << 20) * 85 / 100;
    while log.usage().await.unwrap().partitions[0].bytes < target {
        log.append(&writer, 0, vec![walle_testkit::change("src", lsn, 1)])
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
    while log.usage().await.unwrap().partitions[0].bytes < (1u64 << 20) {
        log.append(&writer, 0, vec![walle_testkit::change("src", lsn, 1)])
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
