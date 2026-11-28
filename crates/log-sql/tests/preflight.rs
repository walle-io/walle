//! `check_system_db` against a real Postgres (`WALLE_TEST_PG`, default 17). Run with
//! `cargo test -p walle-log-sql --test preflight -- --ignored`.

use sqlx::{Connection, PgConnection};
use walle_core::preflight::{PreflightReport, Severity};
use walle_log_sql::migrations::apply;
use walle_log_sql::preflight::check_system_db;
use walle_testkit::pg::PgContainer;

async fn exec(url: &str, sql: &'static str) {
    let mut conn = PgConnection::connect(url).await.expect("connect");
    sqlx::raw_sql(sql)
        .execute(&mut conn)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
}

fn severity(report: &PreflightReport, check: &str) -> Severity {
    report
        .findings
        .iter()
        .find(|f| f.check == check)
        .unwrap_or_else(|| panic!("no {check} finding in {:?}", report.findings))
        .severity
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn empty_db_with_create_ok() {
    let pg = PgContainer::start().await;
    pg.create_db("sys").await;
    let report = check_system_db(&pg.url("sys")).await;
    for finding in &report.findings {
        assert_eq!(finding.severity, Severity::Ok, "{finding:?}");
        assert_eq!(finding.subject, "system_db");
    }
    assert_eq!(severity(&report, "create_privilege"), Severity::Ok);
    assert!(report.findings.iter().all(|f| f.check != "schema"));
    assert!(report.system_identifier.is_some());
    // Read-only: the schema is still absent.
    let mut conn = PgConnection::connect(&pg.url("sys")).await.unwrap();
    let schemas: i64 =
        sqlx::query_scalar("select count(*) from pg_namespace where nspname = 'walle'")
            .fetch_one(&mut conn)
            .await
            .unwrap();
    assert_eq!(schemas, 0);
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn role_without_create_fails() {
    let pg = PgContainer::start().await;
    pg.create_db("sys").await;
    let url = pg.url("sys");
    exec(
        &url,
        "create role plain login password 'pw'; revoke create on database sys from public;",
    )
    .await;
    let report = check_system_db(&url.replacen("postgres:postgres@", "plain:pw@", 1)).await;
    assert_eq!(severity(&report, "create_privilege"), Severity::Fail);
    let message = &report
        .findings
        .iter()
        .find(|f| f.check == "create_privilege")
        .unwrap()
        .message;
    assert!(message.contains("GRANT CREATE ON DATABASE"), "{message}");
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn migrated_db_reports_schema() {
    let pg = PgContainer::start().await;
    pg.create_db("sys").await;
    let url = pg.url("sys");
    apply(&url, std::time::Duration::from_secs(60))
        .await
        .expect("apply");
    let report = check_system_db(&url).await;
    assert_eq!(severity(&report, "schema"), Severity::Ok);
    assert!(
        report
            .findings
            .iter()
            .all(|f| f.check != "create_privilege")
    );
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn unreachable_fails_at_connect() {
    let report = check_system_db("postgres://u:pw@127.0.0.1:1/db").await;
    assert_eq!(report.findings.len(), 1);
    assert_eq!(severity(&report, "connect"), Severity::Fail);
    assert!(report.failed_to_connect());
}
