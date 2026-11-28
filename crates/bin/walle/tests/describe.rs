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
