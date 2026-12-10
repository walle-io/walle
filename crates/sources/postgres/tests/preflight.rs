//! `check_source` against a real Postgres (`WALLE_TEST_PG`, default 17). Run with
//! `cargo test -p walle-source-postgres --test preflight -- --ignored`.

use std::sync::Arc;
use std::time::{Duration, Instant};

use sqlx::{Connection, PgConnection};
use tokio_util::sync::CancellationToken;
use walle_core::SourceId;
use walle_core::emit::LogEmitter;
use walle_core::log::{LogNamespaces, WriterLease};
use walle_core::preflight::{PreflightReport, Severity};
use walle_core::source::Source;
use walle_log_sql::{PgLog, PgSchemaRegistry};
use walle_source_postgres::preflight::{SourceTarget, check_source};
use walle_source_postgres::{
    PostgresSource, PostgresSourceConfig, StateStoreConfig, apply_slot_name,
};
use walle_testkit::pg::PgContainer;

async fn exec(url: &str, sql: &'static str) {
    let mut conn = PgConnection::connect(url).await.expect("connect");
    sqlx::raw_sql(sql)
        .execute(&mut conn)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
}

/// Database `src` with table `users` (primary key) and publication `pub` over it.
async fn source_db(pg: &PgContainer) -> String {
    pg.create_db("src").await;
    let url = pg.url("src");
    exec(
        &url,
        "create table users(id int primary key, name text); create publication pub for table users;",
    )
    .await;
    url
}

/// `url` with the superuser replaced by `user`.
fn as_user(url: &str, user: &str) -> String {
    url.replacen("postgres:postgres@", &format!("{user}:pw@"), 1)
}

async fn check(url: &str, needs_select: bool) -> PreflightReport {
    let slot = apply_slot_name("src");
    check_source(&SourceTarget {
        source_id: "src",
        connection_url: url,
        publication: "pub",
        slot: &slot,
        needs_select,
    })
    .await
}

fn severity(report: &PreflightReport, check: &str) -> Severity {
    report
        .findings
        .iter()
        .find(|f| f.check == check)
        .unwrap_or_else(|| panic!("no {check} finding in {:?}", report.findings))
        .severity
}

fn message<'a>(report: &'a PreflightReport, check: &str) -> &'a str {
    &report
        .findings
        .iter()
        .find(|f| f.check == check)
        .unwrap()
        .message
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn healthy_source_all_ok() {
    let pg = PgContainer::start().await;
    let url = source_db(&pg).await;
    exec(
        &url,
        "create role repl login replication password 'pw'; grant select on users to repl;",
    )
    .await;
    let report = check(&as_user(&url, "repl"), true).await;
    for finding in &report.findings {
        assert_eq!(finding.severity, Severity::Ok, "{finding:?}");
        assert_eq!(finding.subject, "source src");
    }
    let checks: Vec<_> = report.findings.iter().map(|f| f.check).collect();
    assert_eq!(
        checks,
        [
            "connect",
            "server_version",
            "wal_level",
            "replication_role",
            "publication",
            "primary_keys",
            "select_privilege",
            "slot",
            "slot_capacity",
            "wal_senders"
        ]
    );
    assert!(message(&report, "slot").contains("will be created at first start"));
    assert!(message(&report, "publication").contains("1 tables"));
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn missing_publication_fails() {
    let pg = PgContainer::start().await;
    let url = source_db(&pg).await;
    exec(&url, "drop publication pub").await;
    let report = check(&url, false).await;
    assert_eq!(severity(&report, "publication"), Severity::Fail);
    assert!(message(&report, "publication").contains("CREATE PUBLICATION pub"));
    assert!(report.findings.iter().all(|f| f.check != "primary_keys"));
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn publication_over_walle_schema_fails() {
    let pg = PgContainer::start().await;
    let url = source_db(&pg).await;
    exec(
        &url,
        "create schema walle; create table walle.log(id int primary key); \
         alter publication pub add table walle.log;",
    )
    .await;
    let report = check(&url, false).await;
    assert_eq!(severity(&report, "publication"), Severity::Fail);
    assert!(message(&report, "publication").contains("schema walle"));
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn role_without_replication_fails() {
    let pg = PgContainer::start().await;
    let url = source_db(&pg).await;
    exec(&url, "create role plain login password 'pw'").await;
    let report = check(&as_user(&url, "plain"), false).await;
    assert_eq!(severity(&report, "replication_role"), Severity::Fail);
    assert!(message(&report, "replication_role").contains("ALTER ROLE plain REPLICATION"));
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn rds_replication_member_is_ok() {
    let pg = PgContainer::start().await;
    let url = source_db(&pg).await;
    exec(
        &url,
        "create role rds_replication; create role managed login password 'pw'; \
         grant rds_replication to managed;",
    )
    .await;
    let report = check(&as_user(&url, "managed"), false).await;
    assert_eq!(severity(&report, "replication_role"), Severity::Ok);
    assert!(message(&report, "replication_role").contains("rds_replication"));
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn table_without_pk_warns() {
    let pg = PgContainer::start().await;
    let url = source_db(&pg).await;
    exec(
        &url,
        "create table log(msg text); alter publication pub add table log;",
    )
    .await;
    let report = check(&url, false).await;
    assert_eq!(severity(&report, "primary_keys"), Severity::Warn);
    assert!(message(&report, "primary_keys").contains("public.log"));
    assert!(!message(&report, "primary_keys").contains("public.users"));
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn no_select_fails_only_with_snapshot() {
    let pg = PgContainer::start().await;
    let url = source_db(&pg).await;
    exec(&url, "create role repl login replication password 'pw'").await;
    let repl = as_user(&url, "repl");
    let with_snapshot = check(&repl, true).await;
    assert_eq!(severity(&with_snapshot, "select_privilege"), Severity::Fail);
    assert!(message(&with_snapshot, "select_privilege").contains("public.users"));
    let without = check(&repl, false).await;
    assert_eq!(severity(&without, "select_privilege"), Severity::Warn);
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn full_slot_capacity_fails() {
    // One slot of one: the apply slot would not fit.
    let pg = PgContainer::start_with(&[("max_replication_slots", "1")]).await;
    let url = source_db(&pg).await;
    exec(
        &url,
        "select pg_create_logical_replication_slot('other', 'pgoutput')",
    )
    .await;
    let report = check(&url, false).await;
    assert_eq!(severity(&report, "slot"), Severity::Ok);
    assert_eq!(severity(&report, "slot_capacity"), Severity::Fail);
    assert!(message(&report, "slot_capacity").contains("max_replication_slots"));
}

/// A running reader holds the apply slot's walsender: the check sees the slot in use.
#[tokio::test]
#[ignore = "needs Docker"]
async fn active_slot_warns() {
    let pg = PgContainer::start().await;
    let src = source_db(&pg).await;
    pg.create_db("sys").await;
    let sys = pg.url("sys");
    let root = PgLog::connect(&sys, 4).await.expect("connect log");
    let log = root
        .open(&SourceId::from("src"))
        .await
        .expect("open the source's log view");
    let schemas = Arc::new(
        PgSchemaRegistry::from_pool(root.read_pool().clone())
            .await
            .expect("schema registry"),
    );
    let emitter = Arc::new(LogEmitter::new(
        log,
        WriterLease {
            writer: "reader:src".into(),
            epoch: 1,
        },
    ));
    let source = PostgresSource::new(
        PostgresSourceConfig {
            source_id: SourceId::from("src"),
            connection_url: src.clone(),
            publication: "pub".into(),
            state_store: StateStoreConfig::Postgres(sys),
            pipeline_id: "src".into(),
            batch_max_fill_ms: PostgresSourceConfig::DEFAULT_BATCH_MAX_FILL_MS,
            max_in_flight: PostgresSourceConfig::DEFAULT_MAX_IN_FLIGHT,
            memory_backpressure: None,
        },
        schemas,
    );
    let shutdown = CancellationToken::new();
    let run = tokio::spawn({
        let shutdown = shutdown.clone();
        async move { source.run(emitter, shutdown).await }
    });
    let deadline = Instant::now() + Duration::from_secs(60);
    let report = loop {
        let report = check(&src, false).await;
        if severity(&report, "slot") == Severity::Warn || Instant::now() >= deadline {
            break report;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    };
    shutdown.cancel();
    let _ = run.await;
    assert_eq!(
        severity(&report, "slot"),
        Severity::Warn,
        "{:?}",
        report.findings
    );
    assert!(message(&report, "slot").contains("in use by pid"));
    assert!(report.system_identifier.is_some());
}

/// Lists of everything a check could have created.
async fn catalog(url: &str) -> Vec<String> {
    let mut conn = PgConnection::connect(url).await.expect("connect");
    sqlx::query_scalar::<_, String>(
        "select 'slot ' || slot_name from pg_replication_slots
         union all select 'publication ' || pubname from pg_publication
         union all select 'publication table ' || pubname || ' ' || schemaname || '.' || tablename
                   from pg_publication_tables
         union all select 'schema ' || nspname from pg_namespace
         union all select 'table ' || schemaname || '.' || tablename from pg_tables
         union all select 'role ' || rolname from pg_roles
         order by 1",
    )
    .fetch_all(&mut conn)
    .await
    .expect("catalog")
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn check_never_writes() {
    let pg = PgContainer::start().await;
    let url = source_db(&pg).await;
    let before = catalog(&url).await;
    let report = check(&url, true).await;
    assert!(!report.failed(), "{:?}", report.findings);
    assert_eq!(catalog(&url).await, before);
    // A check of a missing publication and an absent slot creates neither.
    exec(&url, "drop publication pub").await;
    let before = catalog(&url).await;
    check(&url, true).await;
    assert_eq!(catalog(&url).await, before);
}
