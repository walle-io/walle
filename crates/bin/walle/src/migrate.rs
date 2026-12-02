//! System DB migrations: walle's set and etl's state-store set, the startup gate
//! (`system_db_migrations`) and `walle migrate`.

use std::io::Write;
use std::time::Duration;

use sqlx::{AssertSqlSafe, Connection, PgConnection};
use walle_core::instances::STALE_AFTER;
use walle_core::migrations::{MigrationError, MigrationStatus};

use crate::config::{Config, SystemDbMigrations};
use crate::run::RunError;

/// How long an apply waits for a migration lock another process holds.
const MIGRATION_LOCK_WAIT: Duration = Duration::from_secs(120);

/// Both sets' status in the system DB at `url`: walle's, then etl's. Read-only.
pub async fn status_all(url: &str) -> Result<Vec<MigrationStatus>, MigrationError> {
    Ok(vec![
        walle_log_sql::migrations::status(url).await?,
        walle_source_postgres::etl_store::status(url).await?,
    ])
}

/// Session advisory lock that serializes walle processes applying migrations to one system DB.
/// sqlx's own migration lock (taken by both sets) would do, but etl's migration connection waits
/// only 10s for it; queueing on this one first, with [`MIGRATION_LOCK_WAIT`], leaves etl's only
/// briefly contended.
const MIGRATE_LOCK_KEY: i64 = 0x7761_6c6c_655f_6d67; // "walle_mg"

/// Apply both sets (walle's, then etl's) holding [`MIGRATE_LOCK_KEY`], waiting at most
/// [`MIGRATION_LOCK_WAIT`] for it; returns the status afterwards.
async fn apply_all(url: &str) -> Result<Vec<MigrationStatus>, MigrationError> {
    apply_all_waiting(url, MIGRATION_LOCK_WAIT).await
}

async fn apply_all_waiting(
    url: &str,
    lock_wait: Duration,
) -> Result<Vec<MigrationStatus>, MigrationError> {
    let backend = |e: sqlx::Error| MigrationError::Backend(e.to_string());
    let mut lock = PgConnection::connect(url).await.map_err(backend)?;
    sqlx::query(AssertSqlSafe(format!(
        "SET lock_timeout = '{}ms'",
        lock_wait.as_millis().max(1)
    )))
    .execute(&mut lock)
    .await
    .map_err(backend)?;
    sqlx::query("SELECT pg_advisory_lock($1)")
        .bind(MIGRATE_LOCK_KEY)
        .execute(&mut lock)
        .await
        .map_err(|e| match e.as_database_error().and_then(|e| e.code()) {
            Some(code) if code == "55P03" => MigrationError::LockTimeout(lock_wait),
            _ => backend(e),
        })?;
    let applied = async {
        Ok(vec![
            walle_log_sql::migrations::apply(url, lock_wait).await?,
            walle_source_postgres::etl_store::apply(url, lock_wait).await?,
        ])
    }
    .await;
    // Closing the session releases the lock, on success and on error alike.
    let closed = lock.close().await.map_err(backend);
    let applied = applied?;
    closed?;
    Ok(applied)
}

/// The startup gate, before any store is built: refuse a system DB this binary must not run on;
/// then with `verify` refuse pending migrations, with `auto` apply them.
pub async fn prepare(config: &Config) -> Result<(), RunError> {
    let statuses = status_all(&config.system_db)
        .await
        .map_err(RunError::Migrations)?;
    for status in &statuses {
        status.guard().map_err(RunError::Migrations)?;
    }
    if statuses.iter().all(|s| s.pending.is_empty()) {
        return Ok(());
    }
    match config.system_db_migrations {
        SystemDbMigrations::Verify => Err(RunError::Config(format!(
            "system DB has pending migrations: {}; run `walle migrate` with this version, or set \
             system_db_migrations: auto",
            pending_list(&statuses, true)
        ))),
        SystemDbMigrations::Auto => {
            apply_all(&config.system_db)
                .await
                .map_err(RunError::Migrations)?;
            tracing::info!(
                applied = %pending_list(&statuses, true),
                "applied system DB migrations"
            );
            Ok(())
        }
    }
}

/// Upper bound for [`require_current`] reading the migration status.
const STATUS_TIMEOUT: Duration = Duration::from_secs(10);

/// The gate of the operator commands that open walle's stores (`dlq`, `backfill`, `schemas`):
/// refuse a system DB this binary must not run on or one with pending migrations. Check only:
/// it never applies a migration, whatever `system_db_migrations` says.
pub async fn require_current(config: &Config) -> Result<(), RunError> {
    let statuses = tokio::time::timeout(STATUS_TIMEOUT, status_all(&config.system_db))
        .await
        .map_err(|_| {
            RunError::Config(format!(
                "timed out after {STATUS_TIMEOUT:?} reading the system DB migration status"
            ))
        })?
        .map_err(RunError::Migrations)?;
    for status in &statuses {
        status.guard().map_err(RunError::Migrations)?;
    }
    if statuses.iter().all(|s| s.pending.is_empty()) {
        return Ok(());
    }
    Err(RunError::Config(format!(
        "system DB has pending migrations: {}; run `walle migrate`",
        pending_list(&statuses, true)
    )))
}

/// `walle migrate`: apply both sets (or with `dry_run` only report them) and print the result,
/// as text or with `json` as the statuses. `Ok(true)` when both sets are current afterwards (for a
/// dry run: already). With `require_stopped`, pending migrations and a live walle instance (a
/// heartbeat within [`STALE_AFTER`]) apply nothing and fail with
/// [`MigrationError::LiveInstances`].
pub async fn run_migrate(
    config: &Config,
    dry_run: bool,
    json: bool,
    require_stopped: bool,
    out: &mut dyn Write,
) -> Result<bool, MigrationError> {
    let before = status_all(&config.system_db).await?;
    for status in &before {
        status.guard()?;
    }
    if require_stopped && !dry_run && before.iter().any(|s| !s.pending.is_empty()) {
        require_no_live_instances(&config.system_db).await?;
    }
    let after = match dry_run {
        true => before.clone(),
        false => apply_all(&config.system_db).await?,
    };
    let print = |out: &mut dyn Write| -> std::io::Result<()> {
        if json {
            let text = serde_json::to_string_pretty(&after).map_err(std::io::Error::other)?;
            return writeln!(out, "{text}");
        }
        for (before, after) in before.iter().zip(&after) {
            let set = before.set;
            match (dry_run, before.pending.is_empty()) {
                (_, true) => writeln!(out, "{set}: up to date ({})", before.applied)?,
                (true, false) => writeln!(
                    out,
                    "{set}: {} applied, {} pending: {}",
                    before.applied,
                    before.pending.len(),
                    pending_list(std::slice::from_ref(before), false)
                )?,
                (false, false) => writeln!(
                    out,
                    "{set}: applied {}",
                    pending_list(std::slice::from_ref(before), false)
                )?,
            }
            if !dry_run && !after.is_current() {
                writeln!(
                    out,
                    "{set}: not current afterwards: {} pending, unknown {:?}, modified {:?}",
                    after.pending.len(),
                    after.unknown,
                    after.modified
                )?;
            }
        }
        Ok(())
    };
    print(out).map_err(|e| MigrationError::Backend(format!("cannot write the output: {e}")))?;
    Ok(after.iter().all(MigrationStatus::is_current))
}

/// Fail with [`MigrationError::LiveInstances`] when any walle instance in the system DB at `url`
/// is not stale: the mode guard's test (`last_seen` within [`STALE_AFTER`] of the database's
/// clock), asked in SQL so a `report` written by another walle version is never parsed. Read-only;
/// no instances table yet means none runs.
async fn require_no_live_instances(url: &str) -> Result<(), MigrationError> {
    let backend = |e: sqlx::Error| MigrationError::Backend(e.to_string());
    let mut conn = PgConnection::connect(url).await.map_err(backend)?;
    let exists: bool = sqlx::query_scalar("SELECT to_regclass('walle.instances') IS NOT NULL")
        .fetch_one(&mut conn)
        .await
        .map_err(backend)?;
    let hostnames: Vec<String> = match exists {
        false => Vec::new(),
        true => sqlx::query_scalar(
            "SELECT hostname FROM walle.instances \
             WHERE last_seen >= clock_timestamp() - $1 * interval '1 microsecond' \
             ORDER BY hostname",
        )
        .bind(i64::try_from(STALE_AFTER.as_micros()).unwrap_or(i64::MAX))
        .fetch_all(&mut conn)
        .await
        .map_err(backend)?,
    };
    conn.close().await.map_err(backend)?;
    if hostnames.is_empty() {
        return Ok(());
    }
    Err(MigrationError::LiveInstances {
        count: hostnames.len(),
        hostnames: hostnames.join(", "),
    })
}

/// The pending migrations of `statuses`, comma-separated: `0010 <description>`, prefixed with the
/// set's name when `with_set`.
pub(crate) fn pending_list(statuses: &[MigrationStatus], with_set: bool) -> String {
    statuses
        .iter()
        .flat_map(|status| {
            status.pending.iter().map(move |m| match with_set {
                true => format!("{} {:04} {}", status.set, m.version, m.description),
                false => format!("{:04} {}", m.version, m.description),
            })
        })
        .collect::<Vec<_>>()
        .join(", ")
}

#[cfg(test)]
mod tests {
    use walle_core::migrations::Migration;

    use super::*;

    fn status(set: &'static str, pending: &[(i64, &str)]) -> MigrationStatus {
        MigrationStatus {
            set,
            applied: 13,
            pending: pending
                .iter()
                .map(|(version, description)| Migration {
                    version: *version,
                    description: (*description).into(),
                })
                .collect(),
            unknown: vec![],
            modified: vec![],
        }
    }

    #[test]
    fn pending_list_formats_versions() {
        let statuses = [
            status("walle", &[(14, "next"), (15, "after")]),
            status("etl", &[(20261201000000, "store change")]),
        ];
        assert_eq!(
            pending_list(&statuses, true),
            "walle 0014 next, walle 0015 after, etl 20261201000000 store change"
        );
        assert_eq!(pending_list(&statuses[..1], false), "0014 next, 0015 after");
    }
}

/// Against a real Postgres (`WALLE_TEST_PG`, default 17); every test gets its own container.
#[cfg(test)]
mod postgres {
    use std::time::Instant;

    use walle_testkit::pg::PgContainer;

    use super::*;

    const WAIT: Duration = Duration::from_secs(60);
    const FUTURE: i64 = 99_991_231_000_000;

    async fn fresh_db(pg: &PgContainer) -> String {
        pg.create_db("sys").await;
        pg.url("sys")
    }

    fn config(url: &str, mode: &str) -> Config {
        let yaml = format!(
            "system_db: \"{url}\"\nsystem_db_migrations: {mode}\nsources:\n  \
             - {{ id: main, kind: postgres, connection: postgres://src/db, publication: pub }}\n\
             pipelines:\n  - {{ id: p1, source: main, sink: {{ kind: stdout }} }}\n"
        );
        Config::parse_with_env(&yaml, |_| None).expect("valid config")
    }

    async fn exec(url: &str, sql: &'static str) {
        let mut conn = PgConnection::connect(url).await.expect("connect");
        sqlx::raw_sql(sql)
            .execute(&mut conn)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }

    /// `(distinct versions, rows)` of `table`.
    async fn versions(url: &str, table: &'static str) -> (i64, i64) {
        let mut conn = PgConnection::connect(url).await.expect("connect");
        sqlx::query_as(AssertSqlSafe(format!(
            "SELECT count(DISTINCT version), count(*) FROM {table}"
        )))
        .fetch_one(&mut conn)
        .await
        .expect("query")
    }

    #[tokio::test]
    #[ignore = "needs Docker"]
    async fn concurrent_apply_all_is_safe() {
        let pg = PgContainer::start().await;
        let url = fresh_db(&pg).await;
        let mut applies = tokio::task::JoinSet::new();
        for _ in 0..8 {
            let url = url.clone();
            applies.spawn(async move { apply_all(&url).await });
        }
        let results = tokio::time::timeout(WAIT, applies.join_all())
            .await
            .expect("concurrent applies finish within 60 s");
        for result in results {
            let statuses = result.expect("apply_all");
            assert!(
                statuses.iter().all(MigrationStatus::is_current),
                "{statuses:?}"
            );
        }
        let walle = walle_log_sql::migrations::status(&url)
            .await
            .expect("status");
        let etl = walle_source_postgres::etl_store::status(&url)
            .await
            .expect("status");
        let walle_known = i64::try_from(walle.applied).unwrap();
        let etl_known = i64::try_from(etl.applied).unwrap();
        assert_eq!(
            versions(&url, "walle._sqlx_migrations").await,
            (walle_known, walle_known)
        );
        assert_eq!(
            versions(&url, "etl._sqlx_migrations").await,
            (etl_known, etl_known)
        );
        assert_eq!(
            etl_known,
            i64::try_from(walle_source_postgres::etl_store::ETL_STORE_MIGRATIONS.len()).unwrap()
        );
    }

    #[tokio::test]
    #[ignore = "needs Docker"]
    async fn apply_all_lock_wait_is_bounded() {
        let pg = PgContainer::start().await;
        let url = fresh_db(&pg).await;
        let mut holder = PgConnection::connect(&url).await.expect("connect");
        sqlx::query("SELECT pg_advisory_lock($1)")
            .bind(MIGRATE_LOCK_KEY)
            .execute(&mut holder)
            .await
            .expect("hold the lock");
        let started = Instant::now();
        let error = apply_all_waiting(&url, Duration::from_secs(1))
            .await
            .unwrap_err();
        assert!(
            matches!(error, MigrationError::LockTimeout(wait) if wait == Duration::from_secs(1)),
            "{error}"
        );
        assert!(started.elapsed() < Duration::from_secs(3));
        assert!(
            walle_log_sql::migrations::status(&url)
                .await
                .expect("status")
                .applied
                == 0,
            "applied without the lock"
        );
    }

    /// The schemas walle's and etl's migrations create in the system DB.
    async fn migrated_schemas(url: &str) -> i64 {
        let mut conn = PgConnection::connect(url).await.expect("connect");
        sqlx::query_scalar("SELECT count(*) FROM pg_namespace WHERE nspname IN ('walle', 'etl')")
            .fetch_one(&mut conn)
            .await
            .expect("query")
    }

    #[tokio::test]
    #[ignore = "needs Docker"]
    async fn require_current_refuses_pending_and_creates_nothing() {
        let pg = PgContainer::start().await;
        let url = fresh_db(&pg).await;
        for mode in ["auto", "verify"] {
            let error = require_current(&config(&url, mode)).await.unwrap_err();
            let message = error.to_string();
            assert!(
                message.starts_with("system DB has pending migrations: walle 0001")
                    && message.ends_with("; run `walle migrate`"),
                "{mode}: {message}"
            );
        }
        assert_eq!(migrated_schemas(&url).await, 0, "the gate migrated");

        apply_all(&url).await.expect("apply_all");
        require_current(&config(&url, "verify"))
            .await
            .expect("current system DB passes");
    }

    /// Insert an instance row whose heartbeat is `age_secs` old and whose `report` is `{}`: not
    /// an `InstanceReport`, as a row of another walle version may be; the check must not parse it.
    async fn insert_instance(url: &str, hostname: &str, age_secs: i64) {
        let mut conn = PgConnection::connect(url).await.expect("connect");
        sqlx::query(
            "INSERT INTO walle.instances \
             (id, hostname, version, roles, started_at, last_seen, config_digest, report) \
             SELECT gen_random_uuid(), $1, 'test', ARRAY['reader', 'worker'], now(), \
                    now() - $2 * interval '1 second', 'digest', \
                    '{}'::jsonb",
        )
        .bind(hostname)
        .bind(age_secs)
        .execute(&mut conn)
        .await
        .expect("insert instance");
    }

    /// Make etl's whole set pending again. (Deleting a walle row would not do: a migration
    /// is not idempotent, so it could not be applied a second time.)
    async fn unapply_etl(url: &str) {
        exec(url, "DROP SCHEMA etl CASCADE").await;
    }

    async fn etl_pending(url: &str) -> usize {
        walle_source_postgres::etl_store::status(url)
            .await
            .expect("status")
            .pending
            .len()
    }

    async fn migrate_with(url: &str, require_stopped: bool) -> Result<bool, MigrationError> {
        let mut out = Vec::new();
        run_migrate(
            &config(url, "verify"),
            false,
            false,
            require_stopped,
            &mut out,
        )
        .await
    }

    #[tokio::test]
    #[ignore = "needs Docker"]
    async fn migrate_require_stopped_refuses_pending_with_live_instance() {
        let pg = PgContainer::start().await;
        let url = fresh_db(&pg).await;
        apply_all(&url).await.expect("apply_all");
        insert_instance(&url, "old-pod", 0).await;
        unapply_etl(&url).await;
        let error = migrate_with(&url, true).await.unwrap_err();
        let message = error.to_string();
        assert!(
            message.contains("still running (old-pod)") && message.contains("suspend=true"),
            "{message}"
        );
        assert!(etl_pending(&url).await > 0, "applied despite the refusal");
    }

    #[tokio::test]
    #[ignore = "needs Docker"]
    async fn migrate_require_stopped_allows_no_pending_with_live_instance() {
        let pg = PgContainer::start().await;
        let url = fresh_db(&pg).await;
        apply_all(&url).await.expect("apply_all");
        insert_instance(&url, "old-pod", 0).await;
        assert!(migrate_with(&url, true).await.expect("migrate"));
    }

    #[tokio::test]
    #[ignore = "needs Docker"]
    async fn migrate_require_stopped_ignores_stale_instance() {
        let pg = PgContainer::start().await;
        let url = fresh_db(&pg).await;
        apply_all(&url).await.expect("apply_all");
        let stale = i64::try_from(walle_core::instances::STALE_AFTER.as_secs()).unwrap() + 5;
        insert_instance(&url, "gone-pod", stale).await;
        unapply_etl(&url).await;
        assert!(migrate_with(&url, true).await.expect("migrate"));
        assert_eq!(etl_pending(&url).await, 0);
    }

    #[tokio::test]
    #[ignore = "needs Docker"]
    async fn migrate_require_stopped_on_fresh_db() {
        let pg = PgContainer::start().await;
        let url = fresh_db(&pg).await;
        assert!(migrate_with(&url, true).await.expect("migrate"));
        assert_eq!(etl_pending(&url).await, 0);
    }

    async fn assert_prepare_refuses(url: &str, set: &'static str) {
        let expected = MigrationError::NewerThanBinary {
            set,
            versions: vec![FUTURE],
        }
        .to_string();
        for mode in ["auto", "verify"] {
            match prepare(&config(url, mode)).await {
                Err(RunError::Migrations(error @ MigrationError::NewerThanBinary { .. })) => {
                    assert_eq!(error.to_string(), expected, "{mode}");
                }
                other => panic!("{mode}: prepare did not refuse: {other:?}"),
            }
        }
    }

    #[tokio::test]
    #[ignore = "needs Docker"]
    async fn prepare_refuses_newer_walle_set() {
        let pg = PgContainer::start().await;
        let url = fresh_db(&pg).await;
        prepare(&config(&url, "auto")).await.expect("prepare");
        exec(
            &url,
            "INSERT INTO walle._sqlx_migrations \
             (version, description, success, checksum, execution_time) \
             VALUES (99991231000000, 'from the future', true, '\\x00', 0)",
        )
        .await;
        assert_prepare_refuses(&url, "walle").await;
    }

    #[tokio::test]
    #[ignore = "needs Docker"]
    async fn prepare_refuses_newer_etl_set() {
        let pg = PgContainer::start().await;
        let url = fresh_db(&pg).await;
        prepare(&config(&url, "auto")).await.expect("prepare");
        exec(
            &url,
            "INSERT INTO etl._sqlx_migrations \
             (version, description, success, checksum, execution_time) \
             VALUES (99991231000000, 'from the future', true, '\\x00', 0)",
        )
        .await;
        assert_prepare_refuses(&url, "etl").await;
    }
}
