//! Read-only checks of the system DB for `walle check --connect`. Nothing is created: the
//! first migration creates the `walle` schema, so only the privilege to do so is checked.

use std::time::Duration;

use sqlx::{Connection, PgConnection};
use walle_core::preflight::{Finding, MIN_SERVER_VERSION_NUM, PreflightReport, Severity};

const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
const STATEMENT_TIMEOUT: Duration = Duration::from_secs(5);
const SUBJECT: &str = "system_db";

/// Run every check; stops after a failed `connect`. `url` carries the password: never printed.
pub async fn check_system_db(url: &str) -> PreflightReport {
    let mut report = PreflightReport::default();
    let finding =
        |check, severity, message: String| Finding::new(SUBJECT, check, severity, message);
    let mut conn = match tokio::time::timeout(CONNECT_TIMEOUT, PgConnection::connect(url)).await {
        Ok(Ok(conn)) => conn,
        Ok(Err(e)) => {
            report.findings.push(finding(
                "connect",
                Severity::Fail,
                format!("cannot connect: {e}; check system_db, network and credentials"),
            ));
            return report;
        }
        Err(_) => {
            report.findings.push(finding(
                "connect",
                Severity::Fail,
                format!(
                    "no connection within {CONNECT_TIMEOUT:?}; check the host, port and network"
                ),
            ));
            return report;
        }
    };
    let out = &mut report.findings;
    out.push(finding("connect", Severity::Ok, "connected".into()));

    let version = step(
        sqlx::query_scalar::<_, i32>(
            "select pg_catalog.current_setting('server_version_num')::int4",
        )
        .fetch_one(&mut conn),
    )
    .await;
    out.push(match version {
        Ok(v) if v >= MIN_SERVER_VERSION_NUM => finding(
            "server_version",
            Severity::Ok,
            format!("server_version_num {v}"),
        ),
        Ok(v) => finding(
            "server_version",
            Severity::Fail,
            format!(
                "server_version_num is {v}; walle needs Postgres 15 or newer, upgrade the server"
            ),
        ),
        Err(e) => finding(
            "server_version",
            Severity::Fail,
            format!("cannot read server_version_num: {e}"),
        ),
    });

    let present = step(
        sqlx::query_scalar::<_, bool>(
            "select exists (select 1 from pg_catalog.pg_namespace where nspname = 'walle')",
        )
        .fetch_one(&mut conn),
    )
    .await;
    match present {
        Ok(true) => out.push(finding(
            "schema",
            Severity::Ok,
            "schema walle is present".into(),
        )),
        Ok(false) => {
            let create = step(
                sqlx::query_scalar::<_, bool>(
                    "select pg_catalog.has_database_privilege(current_database(), 'CREATE')",
                )
                .fetch_one(&mut conn),
            )
            .await;
            out.push(match create {
                Ok(true) => finding(
                    "create_privilege",
                    Severity::Ok,
                    "schema walle is absent and the role may create it (the first migration does)".into(),
                ),
                Ok(false) => finding(
                    "create_privilege",
                    Severity::Fail,
                    "the role may not CREATE in this database, so the first migration cannot create schema walle; \
                     run GRANT CREATE ON DATABASE <db> TO <role>"
                        .into(),
                ),
                Err(e) => finding(
                    "create_privilege",
                    Severity::Fail,
                    format!("cannot read the CREATE privilege: {e}"),
                ),
            });
        }
        Err(e) => out.push(finding(
            "schema",
            Severity::Fail,
            format!("cannot read pg_namespace: {e}"),
        )),
    }

    report.system_identifier = step(
        sqlx::query_scalar::<_, String>(
            "select system_identifier::text from pg_catalog.pg_control_system()",
        )
        .fetch_one(&mut conn),
    )
    .await
    .ok();
    report
}

async fn step<T>(fut: impl Future<Output = Result<T, sqlx::Error>>) -> Result<T, String> {
    match tokio::time::timeout(STATEMENT_TIMEOUT, fut).await {
        Ok(Ok(value)) => Ok(value),
        Ok(Err(e)) => Err(e.to_string()),
        Err(_) => Err(format!("no answer within {STATEMENT_TIMEOUT:?}")),
    }
}
