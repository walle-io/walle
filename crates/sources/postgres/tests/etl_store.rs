//! etl's state-store migration set in the system DB against a real Postgres (`WALLE_TEST_PG`,
//! default 17). Run with `cargo test -p walle-source-postgres --test etl_store -- --ignored`.

use std::time::Duration;

use sqlx::{Connection, PgConnection};
use walle_source_postgres::etl_store::{ETL_STORE_MIGRATIONS, apply, status};
use walle_testkit::pg::PgContainer;

const WAIT: Duration = Duration::from_secs(60);

/// `apply` opens etl's `PostgresStore`, which runs etl's store migrations: the versions it
/// records are exactly [`ETL_STORE_MIGRATIONS`]. Fails when the etl pin moves without updating
/// the list.
#[tokio::test]
#[ignore = "needs Docker"]
async fn etl_store_versions_match_pinned_etl() {
    let pg = PgContainer::start().await;
    pg.create_db("sys").await;
    let url = pg.url("sys");
    apply(&url, WAIT).await.expect("apply");
    let mut conn = PgConnection::connect(&url).await.expect("connect");
    let applied: Vec<(i64, String)> =
        sqlx::query_as("SELECT version, description FROM etl._sqlx_migrations ORDER BY version")
            .fetch_all(&mut conn)
            .await
            .expect("query");
    let expected: Vec<(i64, String)> = ETL_STORE_MIGRATIONS
        .iter()
        .map(|(version, description)| (*version, (*description).to_owned()))
        .collect();
    assert_eq!(applied, expected);
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn etl_status_then_apply() {
    let pg = PgContainer::start().await;
    pg.create_db("src").await;
    pg.create_db("sys").await;
    let url = pg.url("sys");

    let before = status(&url).await.expect("status");
    assert_eq!(before.set, "etl");
    assert_eq!(before.applied, 0);
    assert_eq!(before.pending.len(), ETL_STORE_MIGRATIONS.len());
    assert!(!before.blocks_start());
    let mut sys = PgConnection::connect(&url).await.expect("connect");
    let etl_schemas = "SELECT count(*) FROM pg_namespace WHERE nspname = 'etl'";
    let count: i64 = sqlx::query_scalar(etl_schemas)
        .fetch_one(&mut sys)
        .await
        .expect("query");
    assert_eq!(count, 0, "status created schema etl");

    let after = apply(&url, WAIT).await.expect("apply");
    assert!(after.is_current(), "{after:?}");
    assert_eq!(after.applied, ETL_STORE_MIGRATIONS.len());
    assert_eq!(status(&url).await.expect("status"), after);

    // Nothing was created in the source database.
    let mut src = PgConnection::connect(&pg.url("src"))
        .await
        .expect("connect");
    let count: i64 = sqlx::query_scalar(etl_schemas)
        .fetch_one(&mut src)
        .await
        .expect("query");
    assert_eq!(count, 0, "schema etl in the source");
    let slots: i64 = sqlx::query_scalar("SELECT count(*) FROM pg_replication_slots")
        .fetch_one(&mut src)
        .await
        .expect("query");
    assert_eq!(slots, 0, "replication slot created");
}
