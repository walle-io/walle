//! Read-only checks of a source database for `walle check --connect`.
//!
//! Only `pg_catalog` / `pg_settings` / `pg_replication_slots` / `pg_publication_tables` are read.
//! Nothing is created: not the slot, not the publication, not a schema.

use std::time::Duration;

use sqlx::{Connection, PgConnection};
use walle_core::preflight::{Finding, MIN_SERVER_VERSION_NUM, PreflightReport, Severity};

/// Upper bound for connecting.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
/// Upper bound for each statement.
const STATEMENT_TIMEOUT: Duration = Duration::from_secs(5);
/// Schemas of walle's own tables; a publication covering them is refused at start.
const INTERNAL_SCHEMAS: [&str; 2] = ["walle", "etl"];

/// What to check about one source.
#[derive(Clone, Copy, Debug)]
pub struct SourceTarget<'a> {
    pub source_id: &'a str,
    /// Carries the password: never printed.
    pub connection_url: &'a str,
    pub publication: &'a str,
    /// The apply slot the reader uses; see [`crate::apply_slot_name`].
    pub slot: &'a str,
    /// The source or one of its pipelines sets `initial_snapshot`, which reads the published
    /// tables.
    pub needs_select: bool,
}

/// Run every check; stops after a failed `connect`.
pub async fn check_source(target: &SourceTarget<'_>) -> PreflightReport {
    let subject = format!("source {}", target.source_id);
    let mut report = PreflightReport::default();
    let finding =
        |check, severity, message: String| Finding::new(&subject, check, severity, message);
    let mut conn = match tokio::time::timeout(
        CONNECT_TIMEOUT,
        PgConnection::connect(target.connection_url),
    )
    .await
    {
        Ok(Ok(conn)) => conn,
        Ok(Err(e)) => {
            report.findings.push(finding(
                "connect",
                Severity::Fail,
                format!("cannot connect: {e}; check the connection URL, network and credentials"),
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
    report
        .findings
        .push(finding("connect", Severity::Ok, "connected".into()));
    let conn = &mut conn;
    let found = &mut report.findings;
    server_version(conn, &finding, found).await;
    wal_level(conn, &finding, found).await;
    replication_role(conn, &finding, found).await;
    let tables = publication(conn, target.publication, &finding, found).await;
    if let Some(tables) = &tables {
        primary_keys(conn, target.publication, &finding, found).await;
        select_privilege(conn, target, tables.len(), &finding, found).await;
    }
    slot(conn, target.slot, &finding, found).await;
    report.system_identifier = system_identifier(conn).await;
    report
}

/// The `(schema, table)` pairs `publication` publishes, sorted; read-only. An error is its text
/// (cannot connect, publication missing, query failed); `connection_url` is not part of it.
pub async fn publication_tables(
    connection_url: &str,
    publication: &str,
) -> Result<Vec<(String, String)>, String> {
    let mut conn =
        match tokio::time::timeout(CONNECT_TIMEOUT, PgConnection::connect(connection_url)).await {
            Ok(Ok(conn)) => conn,
            Ok(Err(e)) => return Err(format!("cannot connect: {e}")),
            Err(_) => return Err(format!("no connection within {CONNECT_TIMEOUT:?}")),
        };
    let exists = step(
        sqlx::query_scalar::<_, bool>(
            "select exists (select 1 from pg_catalog.pg_publication where pubname = $1)",
        )
        .bind(publication)
        .fetch_one(&mut conn),
    )
    .await?;
    if !exists {
        return Err(format!("publication {publication} does not exist"));
    }
    step(
        sqlx::query_as::<_, (String, String)>(
            "select schemaname::text, tablename::text
             from pg_catalog.pg_publication_tables where pubname = $1
             order by 1, 2",
        )
        .bind(publication)
        .fetch_all(&mut conn),
    )
    .await
}

type Mk<'a> = &'a dyn Fn(&'static str, Severity, String) -> Finding;

/// Run one statement under [`STATEMENT_TIMEOUT`]; an error is its text.
async fn step<T>(fut: impl Future<Output = Result<T, sqlx::Error>>) -> Result<T, String> {
    match tokio::time::timeout(STATEMENT_TIMEOUT, fut).await {
        Ok(Ok(value)) => Ok(value),
        Ok(Err(e)) => Err(e.to_string()),
        Err(_) => Err(format!("no answer within {STATEMENT_TIMEOUT:?}")),
    }
}

fn unreadable(mk: Mk<'_>, check: &'static str, what: &str, error: &str) -> Finding {
    mk(
        check,
        Severity::Fail,
        format!("cannot read {what}: {error}"),
    )
}

async fn server_version(conn: &mut PgConnection, mk: Mk<'_>, out: &mut Vec<Finding>) {
    let version = step(
        sqlx::query_scalar::<_, i32>(
            "select pg_catalog.current_setting('server_version_num')::int4",
        )
        .fetch_one(conn),
    )
    .await;
    out.push(match version {
        Ok(v) if v >= MIN_SERVER_VERSION_NUM => mk(
            "server_version",
            Severity::Ok,
            format!("server_version_num {v}"),
        ),
        Ok(v) => mk(
            "server_version",
            Severity::Fail,
            format!(
                "server_version_num is {v}; walle needs Postgres 15 or newer, upgrade the server"
            ),
        ),
        Err(e) => unreadable(mk, "server_version", "server_version_num", &e),
    });
}

async fn wal_level(conn: &mut PgConnection, mk: Mk<'_>, out: &mut Vec<Finding>) {
    let level = step(
        sqlx::query_scalar::<_, String>("select pg_catalog.current_setting('wal_level')")
            .fetch_one(conn),
    )
    .await;
    out.push(match level {
        Ok(l) if l == "logical" => mk("wal_level", Severity::Ok, "logical".into()),
        Ok(l) => mk(
            "wal_level",
            Severity::Fail,
            format!("wal_level is {l}; set wal_level = logical and restart Postgres"),
        ),
        Err(e) => unreadable(mk, "wal_level", "wal_level", &e),
    });
}

async fn replication_role(conn: &mut PgConnection, mk: Mk<'_>, out: &mut Vec<Finding>) {
    let role = step(
        sqlx::query_as::<_, (String, bool, bool, bool)>(
            "select rolname::text, rolreplication, rolsuper,
                    coalesce((select pg_catalog.pg_has_role(current_user, r.oid, 'member')
                              from pg_catalog.pg_roles r where r.rolname = 'rds_replication'),
                             false)
             from pg_catalog.pg_roles where rolname = current_user",
        )
        .fetch_one(conn),
    )
    .await;
    out.push(match role {
        Ok((name, true, _, _)) => mk(
            "replication_role",
            Severity::Ok,
            format!("role {name} has REPLICATION"),
        ),
        Ok((name, _, true, _)) => mk(
            "replication_role",
            Severity::Ok,
            format!("role {name} is a superuser"),
        ),
        Ok((name, _, _, true)) => mk(
            "replication_role",
            Severity::Ok,
            format!("role {name} is a member of rds_replication"),
        ),
        Ok((name, _, _, _)) => mk(
            "replication_role",
            Severity::Fail,
            format!("role {name} has neither REPLICATION nor SUPERUSER; run ALTER ROLE {name} REPLICATION (on a managed service: GRANT rds_replication TO {name})"),
        ),
        Err(e) => unreadable(mk, "replication_role", "the connecting role", &e),
    });
}

/// The published `(schema, table)` pairs, or `None` when the publication is missing or unreadable
/// (its finding is already pushed).
async fn publication(
    conn: &mut PgConnection,
    publication: &str,
    mk: Mk<'_>,
    out: &mut Vec<Finding>,
) -> Option<Vec<(String, String)>> {
    let exists = step(
        sqlx::query_scalar::<_, bool>(
            "select exists (select 1 from pg_catalog.pg_publication where pubname = $1)",
        )
        .bind(publication)
        .fetch_one(&mut *conn),
    )
    .await;
    match exists {
        Err(e) => {
            out.push(unreadable(mk, "publication", "pg_publication", &e));
            return None;
        }
        Ok(false) => {
            out.push(mk(
                "publication",
                Severity::Fail,
                format!(
                    "publication {publication} does not exist; run CREATE PUBLICATION {publication} FOR TABLE ... in the source database"
                ),
            ));
            return None;
        }
        Ok(true) => {}
    }
    let tables = step(
        sqlx::query_as::<_, (String, String)>(
            "select schemaname::text, tablename::text
             from pg_catalog.pg_publication_tables where pubname = $1
             order by 1, 2",
        )
        .bind(publication)
        .fetch_all(&mut *conn),
    )
    .await;
    let tables = match tables {
        Ok(tables) => tables,
        Err(e) => {
            out.push(unreadable(mk, "publication", "pg_publication_tables", &e));
            return None;
        }
    };
    let internal: Vec<&str> = INTERNAL_SCHEMAS
        .into_iter()
        .filter(|schema| tables.iter().any(|(s, _)| s == schema))
        .collect();
    out.push(if internal.is_empty() {
        mk(
            "publication",
            Severity::Ok,
            format!("publication {publication} covers {} tables", tables.len()),
        )
    } else {
        mk(
            "publication",
            Severity::Fail,
            format!(
                "publication {publication} covers schema {}, which holds walle's own tables and is refused at start; \
                 publish explicit tables instead of FOR ALL TABLES",
                internal.join(" and ")
            ),
        )
    });
    Some(tables)
}

async fn primary_keys(
    conn: &mut PgConnection,
    publication: &str,
    mk: Mk<'_>,
    out: &mut Vec<Finding>,
) {
    let without = step(
        sqlx::query_scalar::<_, String>(
            "select quote_ident(n.nspname) || '.' || quote_ident(c.relname)
             from pg_catalog.pg_publication_tables p
             join pg_catalog.pg_namespace n on n.nspname = p.schemaname
             join pg_catalog.pg_class c on c.relnamespace = n.oid and c.relname = p.tablename
             where p.pubname = $1
               and not exists (
                   select 1 from pg_catalog.pg_index i
                   where i.indrelid = c.oid and i.indisprimary)
             order by 1",
        )
        .bind(publication)
        .fetch_all(conn),
    )
    .await;
    out.push(match without {
        Ok(tables) if tables.is_empty() => mk(
            "primary_keys",
            Severity::Ok,
            "every published table has a primary key".into(),
        ),
        Ok(tables) => mk(
            "primary_keys",
            Severity::Warn,
            format!(
                "no primary key on {}; backfills of these tables fail, add a primary key",
                tables.join(", ")
            ),
        ),
        Err(e) => unreadable(mk, "primary_keys", "primary keys", &e),
    });
}

async fn select_privilege(
    conn: &mut PgConnection,
    target: &SourceTarget<'_>,
    published: usize,
    mk: Mk<'_>,
    out: &mut Vec<Finding>,
) {
    let denied = step(
        sqlx::query_scalar::<_, String>(
            "select quote_ident(n.nspname) || '.' || quote_ident(c.relname)
             from pg_catalog.pg_publication_tables p
             join pg_catalog.pg_namespace n on n.nspname = p.schemaname
             join pg_catalog.pg_class c on c.relnamespace = n.oid and c.relname = p.tablename
             where p.pubname = $1
               and not pg_catalog.has_table_privilege(current_user, c.oid, 'SELECT')
             order by 1",
        )
        .bind(target.publication)
        .fetch_all(conn),
    )
    .await;
    out.push(match denied {
        Ok(tables) if tables.is_empty() => mk(
            "select_privilege",
            Severity::Ok,
            format!("SELECT on all {published} published tables"),
        ),
        Ok(tables) => {
            let (severity, why) = match target.needs_select {
                true => (Severity::Fail, "initial_snapshot and backfills read them"),
                false => (Severity::Warn, "backfills read them"),
            };
            mk(
                "select_privilege",
                severity,
                format!(
                    "no SELECT on {}; {why}, run GRANT SELECT ON ... TO <role>",
                    tables.join(", ")
                ),
            )
        }
        Err(e) => unreadable(mk, "select_privilege", "table privileges", &e),
    });
}

async fn slot(conn: &mut PgConnection, slot: &str, mk: Mk<'_>, out: &mut Vec<Finding>) {
    let row = step(
        sqlx::query_as::<_, (Option<i32>, Option<String>)>(
            "select active_pid, wal_status from pg_catalog.pg_replication_slots
             where slot_name = $1 and database = pg_catalog.current_database()",
        )
        .bind(slot)
        .fetch_optional(&mut *conn),
    )
    .await;
    let row = match row {
        Ok(row) => row,
        Err(e) => {
            out.push(unreadable(mk, "slot", "pg_replication_slots", &e));
            return;
        }
    };
    let exists = row.is_some();
    out.push(match &row {
        None => mk(
            "slot",
            Severity::Ok,
            format!("slot {slot} will be created at first start"),
        ),
        Some((_, Some(status))) if status == "lost" => mk(
            "slot",
            Severity::Fail,
            format!(
                "slot {slot} is lost (its WAL was removed); drop it with pg_drop_replication_slot('{slot}') and re-seed the source"
            ),
        ),
        Some((Some(pid), _)) => mk(
            "slot",
            Severity::Warn,
            format!("slot {slot} is in use by pid {pid} (another reader?)"),
        ),
        Some(_) => mk("slot", Severity::Ok, format!("slot {slot} exists and is idle")),
    });

    let capacity = step(
        sqlx::query_as::<_, (i64, i32, i64, i32)>(
            "select (select count(*) from pg_catalog.pg_replication_slots),
                    pg_catalog.current_setting('max_replication_slots')::int4,
                    (select count(*) from pg_catalog.pg_stat_replication),
                    pg_catalog.current_setting('max_wal_senders')::int4",
        )
        .fetch_one(&mut *conn),
    )
    .await;
    let (slots, max_slots, senders, max_senders) = match capacity {
        Ok(c) => c,
        Err(e) => {
            out.push(unreadable(
                mk,
                "slot_capacity",
                "slot and walsender counts",
                &e,
            ));
            return;
        }
    };
    out.push(match (exists, slots >= i64::from(max_slots)) {
        (false, true) => mk(
            "slot_capacity",
            Severity::Fail,
            format!(
                "all {max_slots} replication slots are in use; raise max_replication_slots and restart Postgres, or drop an unused slot"
            ),
        ),
        (false, false) => mk(
            "slot_capacity",
            Severity::Ok,
            format!("{slots} of {max_slots} replication slots in use"),
        ),
        (true, _) => mk("slot_capacity", Severity::Ok, "the slot exists already".into()),
    });
    let active = matches!(row, Some((Some(_), _)));
    out.push(if senders >= i64::from(max_senders) && !active {
        mk(
            "wal_senders",
            Severity::Fail,
            format!(
                "all {max_senders} WAL senders are in use; raise max_wal_senders and restart Postgres"
            ),
        )
    } else {
        mk(
            "wal_senders",
            Severity::Ok,
            format!("{senders} of {max_senders} WAL senders in use"),
        )
    });
}

/// `None` when `pg_control_system()` is not permitted or fails.
async fn system_identifier(conn: &mut PgConnection) -> Option<String> {
    step(
        sqlx::query_scalar::<_, String>(
            "select system_identifier::text from pg_catalog.pg_control_system()",
        )
        .fetch_one(conn),
    )
    .await
    .ok()
}
