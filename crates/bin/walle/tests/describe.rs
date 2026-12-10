//! `walle describe --connect` against a real Postgres (`WALLE_TEST_PG`, default 17). Run with
//! `cargo test -p walle --test describe -- --ignored`.

use sqlx::{Connection, PgConnection};
use walle::config::Config;
use walle::describe::run_describe;
use walle_testkit::pg::PgContainer;

#[tokio::test]
#[ignore = "needs Docker"]
async fn describe_connect_lists_selected_tables() {
    let pg = PgContainer::start().await;
    pg.create_db("src").await;
    let src = pg.url("src");
    let mut conn = PgConnection::connect(&src).await.expect("connect");
    sqlx::raw_sql(
        "create schema sales;
         create table public.a(id int primary key);
         create table public.a_audit(id int primary key);
         create table sales.b(id int primary key);
         create publication pub for table public.a, public.a_audit, sales.b;",
    )
    .execute(&mut conn)
    .await
    .expect("setup");
    let yaml = format!(
        "system_db: {sys}\n\
         sources:\n  - {{ id: src, kind: postgres, connection: '{src}', publication: pub }}\n\
         pipelines:\n  - id: p1\n    source: src\n    sink: {{ kind: stdout }}\n    \
         tables: {{ include: ['public.*'], exclude: ['public.*_audit'] }}\n",
        sys = pg.url("sys")
    );
    let path = std::env::temp_dir().join(format!("walle-describe-it-{}.yaml", std::process::id()));
    std::fs::write(&path, yaml).unwrap();
    let config = Config::load(&path).unwrap();
    std::fs::remove_file(&path).unwrap();

    let mut out = Vec::new();
    run_describe(&config, true, true, &mut out)
        .await
        .expect("describe");
    let value: serde_json::Value = serde_json::from_slice(&out).unwrap();
    assert_eq!(
        value["sources"][0]["published_tables"],
        serde_json::json!(["public.a", "public.a_audit", "sales.b"])
    );
    assert_eq!(
        value["pipelines"][0]["selected_tables"],
        serde_json::json!(["public.a"])
    );
}

/// N12: `walle describe` prints each source's log namespace; with `--connect` its physical
/// partitions as the system DB records them (read only), or that it is not created yet. The
/// offline JSON, which the config digest hashes, does not change.
#[tokio::test]
#[ignore = "needs Docker"]
async fn describe_prints_each_sources_namespace() {
    use walle_core::log::LogNamespaces as _;
    let pg = PgContainer::start().await;
    pg.create_db("src").await;
    pg.create_db("sys").await;
    let (src, sys) = (pg.url("src"), pg.url("sys"));
    let mut conn = PgConnection::connect(&src).await.expect("connect");
    sqlx::raw_sql("create table a(id int primary key); create publication pub for table a;")
        .execute(&mut conn)
        .await
        .expect("setup");
    walle_log_sql::migrations::apply(&sys, std::time::Duration::from_secs(60))
        .await
        .expect("apply");
    let log = walle_log_sql::PgLog::connect(&sys, 16).await.expect("log");
    log.open(&"main".into()).await.expect("open main");
    let yaml = format!(
        "system_db: {sys}\n\
         sources:\n  - {{ id: main, kind: postgres, connection: '{src}', publication: pub }}\n  \
         - {{ id: later, kind: postgres, connection: '{src}', publication: pub }}\n\
         pipelines:\n  - {{ id: p1, source: main, sink: {{ kind: stdout }} }}\n"
    );
    let path = std::env::temp_dir().join(format!("walle-describe-ns-{}.yaml", std::process::id()));
    std::fs::write(&path, yaml).unwrap();
    let config = Config::load(&path).unwrap();
    std::fs::remove_file(&path).unwrap();
    let describe = async |connect: bool, json: bool| {
        let mut out = Vec::new();
        run_describe(&config, connect, json, &mut out)
            .await
            .expect("describe");
        String::from_utf8(out).unwrap()
    };

    let value: serde_json::Value = serde_json::from_str(&describe(true, true).await).unwrap();
    assert_eq!(
        value["sources"][0]["namespace"],
        serde_json::json!({ "id": "main", "physical": [16, 31] })
    );
    assert_eq!(
        value["sources"][1]["namespace"],
        serde_json::json!({ "id": "later", "physical": null })
    );
    let text = describe(true, false).await;
    assert!(
        text.contains("  namespace: main (physical partitions 16-31)\n"),
        "{text}"
    );
    assert!(
        text.contains(
            "  namespace: later (not created yet: its reader creates it at its first start)\n"
        ),
        "{text}"
    );

    // Offline: the namespace is the source id; the JSON has no namespace field.
    let text = describe(false, false).await;
    assert!(text.contains("  namespace: main\n"), "{text}");
    let value: serde_json::Value = serde_json::from_str(&describe(false, true).await).unwrap();
    assert!(value["sources"][0].get("namespace").is_none(), "{value}");
}

/// [`describe_prints_each_sources_namespace`] with a SQLite system DB (the source is Postgres).
#[tokio::test]
#[ignore = "needs Docker"]
async fn describe_prints_each_sources_namespace_on_sqlite() {
    use walle_core::log::LogNamespaces as _;
    let pg = PgContainer::start().await;
    pg.create_db("src").await;
    let src = pg.url("src");
    let mut conn = PgConnection::connect(&src).await.expect("connect");
    sqlx::raw_sql("create table a(id int primary key); create publication pub for table a;")
        .execute(&mut conn)
        .await
        .expect("setup");
    let dir = tempfile::tempdir().unwrap();
    let url = walle_log_sqlite::SqliteUrl {
        path: dir.path().join("walle.db"),
    };
    let options = walle_log_sqlite::OpenOptions {
        create: true,
        readers: 1,
    };
    let sqlite = walle_log_sqlite::SqliteDb::open(&url, options)
        .await
        .unwrap();
    walle_log_sqlite::migrations::apply(&sqlite).await.unwrap();
    let log = walle_log_sqlite::SqliteLog::open(sqlite, 16).await.unwrap();
    log.open(&"main".into()).await.expect("open main");
    let yaml = format!(
        "system_db: \"sqlite://{}\"\n\
         sources:\n  - {{ id: main, kind: postgres, connection: '{src}', publication: pub }}\n  \
         - {{ id: later, kind: postgres, connection: '{src}', publication: pub }}\n\
         pipelines:\n  - {{ id: p1, source: main, sink: {{ kind: stdout }} }}\n",
        url.path.display()
    );
    let path = dir.path().join("walle.yaml");
    std::fs::write(&path, yaml).unwrap();
    let config = Config::load(&path).unwrap();
    let mut out = Vec::new();
    run_describe(&config, true, true, &mut out)
        .await
        .expect("describe");
    let value: serde_json::Value = serde_json::from_slice(&out).unwrap();
    assert_eq!(
        value["sources"][0]["namespace"],
        serde_json::json!({ "id": "main", "physical": [16, 31] })
    );
    assert_eq!(
        value["sources"][1]["namespace"],
        serde_json::json!({ "id": "later", "physical": null })
    );
}
