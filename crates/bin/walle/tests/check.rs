//! `walle check --connect` against a real Postgres (`WALLE_TEST_PG`, default 17). Run with
//! `cargo test -p walle --test check -- --ignored`.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use sqlx::{Connection, PgConnection};
use walle::check::run_check;
use walle_testkit::pg::PgContainer;

static NEXT: AtomicUsize = AtomicUsize::new(0);

async fn exec(url: &str, sql: &'static str) {
    let mut conn = PgConnection::connect(url).await.expect("connect");
    sqlx::raw_sql(sql)
        .execute(&mut conn)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
}

/// Config with one source `src` (publication `pub` over `users`) and one pipeline.
fn config(system_db: &str, source: &str, extra: &str) -> String {
    format!(
        "system_db: {system_db}\n{extra}\nsources:\n  - {{ id: src, kind: postgres, connection: '{source}', publication: pub }}\n\
         pipelines:\n  - {{ id: p1, source: src, sink: {{ kind: stdout }} }}\n"
    )
}

async fn check(yaml: &str) -> (bool, String) {
    let path = std::env::temp_dir().join(format!(
        "walle-check-it-{}-{}.yaml",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::write(&path, yaml).unwrap();
    let mut out = Vec::new();
    let ok = run_check(&path, true, false, &mut out).await;
    std::fs::remove_file(&path).unwrap();
    (ok, String::from_utf8(out).unwrap())
}

/// Databases `src` (with `users` and publication `pub`) and `sys`, in one cluster.
async fn databases(pg: &PgContainer) -> (String, String) {
    pg.create_db("src").await;
    pg.create_db("sys").await;
    let src = pg.url("src");
    exec(
        &src,
        "create table users(id int primary key); create publication pub for table users;",
    )
    .await;
    (src, pg.url("sys"))
}

/// Everything a check could have created, in database `url`.
async fn catalog(url: &str) -> Vec<String> {
    let mut conn = PgConnection::connect(url).await.expect("connect");
    sqlx::query_scalar::<_, String>(
        "select 'slot ' || slot_name from pg_replication_slots
         union all select 'publication ' || pubname from pg_publication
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
    let (src, sys) = databases(&pg).await;
    let (src_before, sys_before) = (catalog(&src).await, catalog(&sys).await);
    let (ok, out) = check(&config(&sys, &src, "")).await;
    assert!(ok, "{out}");
    assert_eq!(catalog(&src).await, src_before);
    assert_eq!(catalog(&sys).await, sys_before);
    for schema in ["walle", "etl"] {
        assert!(!sys_before.contains(&format!("schema {schema}")));
        assert!(
            !catalog(&sys).await.contains(&format!("schema {schema}")),
            "{schema}"
        );
    }
    // A fresh system DB has everything pending: a warning under `auto`.
    assert!(out.contains("warn  system_db: migrations: walle:"), "{out}");
    assert!(out.contains("warn  system_db: migrations: etl:"), "{out}");
    // Same cluster as the source.
    assert!(out.contains("warn  source src: shared_cluster:"), "{out}");
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn pending_migration_reported() {
    let pg = PgContainer::start().await;
    let (src, sys) = databases(&pg).await;
    let mut conn = PgConnection::connect(&sys).await.unwrap();
    walle_log_sql::migrations::apply(&sys, Duration::from_secs(60))
        .await
        .expect("apply");
    walle_source_postgres::etl_store::apply(&sys, Duration::from_secs(60))
        .await
        .expect("apply etl");
    let (ok, out) = check(&config(&sys, &src, "")).await;
    assert!(ok, "{out}");
    assert!(
        out.contains("ok    system_db: migrations: walle: up to date"),
        "{out}"
    );
    assert!(
        out.contains("ok    system_db: migrations: etl: up to date"),
        "{out}"
    );
    // With current migrations the cluster is read too: no instance runs, nothing to report.
    assert!(
        out.contains("ok    cluster: status: single mode; no instance runs distributed"),
        "{out}"
    );
    let (ok, out) = check(&config(&sys, &src, "cluster: { mode: distributed }")).await;
    assert!(ok, "{out}");
    assert!(
        out.contains("ok    cluster: status: distributed mode; 0 live members, 0 leases held"),
        "{out}"
    );

    sqlx::raw_sql(
        "delete from walle._sqlx_migrations
         where version = (select max(version) from walle._sqlx_migrations)",
    )
    .execute(&mut conn)
    .await
    .expect("delete the last migration row");
    let (ok, out) = check(&config(&sys, &src, "")).await;
    assert!(ok, "pending is a warning under auto: {out}");
    assert!(
        out.contains("warn  system_db: migrations: walle: 1 pending:")
            && out.contains("applied at the next start"),
        "{out}"
    );
    let (ok, out) = check(&config(&sys, &src, "system_db_migrations: verify")).await;
    assert!(!ok, "{out}");
    assert!(
        out.contains("fail  system_db: migrations: walle: 1 pending:"),
        "{out}"
    );
    assert!(out.contains("run `walle migrate`"), "{out}");
}

/// N9, N8, N12: `walle check --connect` fails a pipeline whose consumer group belongs to another
/// source's namespace, warns about a namespace no pipeline reads (with the `log.backlog` it is
/// held to), and, offline, about a source with no pipeline.
#[tokio::test]
#[ignore = "needs Docker"]
async fn check_reports_namespace_mismatch_and_unconsumed_namespaces() {
    use walle_core::log::{ConsumerGroup, ConsumerLease, LogNamespaces as _, WriterLease};
    let pg = PgContainer::start().await;
    let (src, sys) = databases(&pg).await;
    walle_log_sql::migrations::apply(&sys, Duration::from_secs(60))
        .await
        .expect("apply");
    walle_source_postgres::etl_store::apply(&sys, Duration::from_secs(60))
        .await
        .expect("apply etl");
    let log = walle_log_sql::PgLog::connect(&sys, 16).await.expect("log");
    // `p1` joined while it read source `old`; it now reads `src`.
    let old = log.open(&"old".into()).await.unwrap();
    let lease = ConsumerLease {
        member: "m".into(),
        epoch: 1,
    };
    old.join(&ConsumerGroup("p1".into()), &lease, 0)
        .await
        .unwrap();
    // `idle` wrote and nobody reads it.
    let idle = log.open(&"idle".into()).await.unwrap();
    idle.append(
        &WriterLease {
            writer: "reader:idle".into(),
            epoch: 1,
        },
        0,
        vec![walle_testkit::change("idle", 1, 1)],
    )
    .await
    .unwrap();
    let spare =
        format!("  - {{ id: spare, kind: postgres, connection: '{src}', publication: pub }}\n");
    let yaml = config(&sys, &src, "").replace("pipelines:", &format!("{spare}pipelines:"));
    let (ok, out) = check(&yaml).await;
    assert!(!ok, "a namespace mismatch fails: {out}");
    assert!(
        out.contains("fail  pipeline p1: namespace: ")
            && out.contains("source old's namespace")
            && out.contains("reads source src")
            && out.contains("walle log forget-group p1"),
        "{out}"
    );
    assert!(
        out.contains("warn  source idle: namespace: no pipeline reads its namespace")
            && out.contains("log.backlog (max_bytes 10.0 GiB; discard: block)"),
        "{out}"
    );
    // `old` is read by p1's group: not unconsumed, however wrong.
    assert!(!out.contains("source old: namespace"), "{out}");
    assert!(
        out.contains("warn  source spare: pipelines: no pipeline reads it"),
        "{out}"
    );
    assert!(!out.contains("source src: pipelines"), "{out}");
}

/// `walle check --connect` on a SQLite system DB (no sources, so no Docker): the file is
/// reported, a missing one is not created, and the migrations and the log are read.
#[tokio::test]
async fn check_connect_on_sqlite() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("walle.db");
    let yaml = format!("system_db: \"sqlite://{}\"\n", db.display());

    let (ok, out) = check(&yaml).await;
    assert!(ok, "{out}");
    assert!(out.contains("system_db: connect:"), "{out}");
    assert!(
        out.contains("warn  system_db: migrations: walle: ")
            && out.contains("applied at the next start"),
        "{out}"
    );
    assert!(!db.exists(), "check created the file");

    let (ok, out) = check(&format!("{yaml}system_db_migrations: verify\n")).await;
    assert!(!ok, "{out}");
    assert!(out.contains("run `walle migrate`"), "{out}");

    let url = walle_log_sqlite::SqliteUrl { path: db.clone() };
    let sqlite = walle_log_sqlite::SqliteDb::open(
        &url,
        walle_log_sqlite::OpenOptions {
            create: true,
            readers: 1,
        },
    )
    .await
    .unwrap();
    walle_log_sqlite::migrations::apply(&sqlite).await.unwrap();
    sqlite.writer().close().await;
    sqlite.reader().close().await;
    let (ok, out) = check(&yaml).await;
    assert!(ok, "{out}");
    assert!(
        out.contains("ok    system_db: migrations: walle: up to date"),
        "{out}"
    );
    // The log never started: nothing is created by the check.
    let sqlite = walle_log_sqlite::SqliteDb::open(
        &url,
        walle_log_sqlite::OpenOptions {
            create: false,
            readers: 1,
        },
    )
    .await
    .unwrap();
    let metas: i64 = sqlx::query_scalar("SELECT count(*) FROM log_meta")
        .fetch_one(sqlite.reader())
        .await
        .unwrap();
    assert_eq!(metas, 0);
}
