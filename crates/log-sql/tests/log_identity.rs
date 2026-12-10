//! The durable log identity (plan 15, decisions L1-L3) of the Postgres system DB against a real
//! Postgres (`WALLE_TEST_PG`, default 17). Run with
//! `cargo test -p walle-log-sql --test log_identity -- --ignored`.
//!
//! Every log gets its own freshly created database.

use std::sync::atomic::{AtomicUsize, Ordering};

use sqlx::postgres::PgPoolOptions;
use walle_core::SourceId;
use walle_core::log::{ConsumerGroup, LogId, LogNamespaces};
use walle_log_sql::PgLog;
use walle_log_sql::testing::migrate_up_to;
use walle_testkit::pg::PgContainer;

static NEXT_DB: AtomicUsize = AtomicUsize::new(0);

async fn fresh_db(pg: &PgContainer) -> String {
    let name = format!("identity_{}", NEXT_DB.fetch_add(1, Ordering::Relaxed));
    pg.create_db(&name).await;
    pg.url(&name)
}

fn group(name: &str) -> ConsumerGroup {
    ConsumerGroup(name.into())
}

async fn identity_of(log: &PgLog, name: &str) -> walle_core::log::LogIdentity {
    log.open(&SourceId::from("a"))
        .await
        .expect("open a namespace")
        .identity(&group(name))
        .await
        .expect("identity")
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn fresh_log_has_an_identity_and_no_legacy_groups() {
    let pg = PgContainer::start().await;
    let log = PgLog::connect(&fresh_db(&pg).await, 2)
        .await
        .expect("connect");
    let identity = identity_of(&log, "p").await;
    let parsed: LogId = identity.id.to_string().parse().expect("a parseable id");
    assert_eq!(parsed, identity.id);
    assert!(!identity.accepts_legacy);
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn identity_is_stable_across_reconnects() {
    let pg = PgContainer::start().await;
    let url = fresh_db(&pg).await;
    let first = identity_of(&PgLog::connect(&url, 2).await.expect("connect"), "p").await;
    let second = identity_of(&PgLog::connect(&url, 2).await.expect("reconnect"), "p").await;
    assert_eq!(first.id, second.id);
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn concurrent_connects_agree_on_the_identity() {
    let pg = PgContainer::start().await;
    let url = fresh_db(&pg).await;
    let (a, b) = tokio::join!(
        tokio::spawn({
            let url = url.clone();
            async move { PgLog::connect(&url, 2).await }
        }),
        tokio::spawn({
            let url = url.clone();
            async move { PgLog::connect(&url, 2).await }
        }),
    );
    let a = a.expect("join").expect("connect a");
    let b = b.expect("join").expect("connect b");
    assert_eq!(identity_of(&a, "p").await.id, identity_of(&b, "p").await.id);
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn namespace_views_share_the_log_identity() {
    let pg = PgContainer::start().await;
    let log = PgLog::connect(&fresh_db(&pg).await, 2)
        .await
        .expect("connect");
    let a = log.open(&SourceId::from("a")).await.expect("open a");
    let b = log.open(&SourceId::from("b")).await.expect("open b");
    let a = a.identity(&group("p")).await.expect("identity a");
    let b = b.identity(&group("p")).await.expect("identity b");
    assert_eq!(a.id, b.id);
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn upgrade_records_existing_groups_as_legacy() {
    let pg = PgContainer::start().await;
    let url = fresh_db(&pg).await;
    let pool = PgPoolOptions::new().connect(&url).await.expect("pool");
    migrate_up_to(&pool, 19).await.expect("migrate to 0019");
    sqlx::query("INSERT INTO walle.log_meta (partitions) VALUES (2)")
        .execute(&pool)
        .await
        .expect("log_meta");
    // What `PgLog::connect` writes for a new log, so a namespace opens on this one.
    sqlx::raw_sql(
        "INSERT INTO walle.log_heads (partition, next_offset) VALUES (0, 0), (1, 0); \
         INSERT INTO walle.log_starts (partition, start_offset) VALUES (0, 0), (1, 0); \
         INSERT INTO walle.log_namespaces (namespace, slot, base, partitions) \
             VALUES ('', 0, 0, 2); \
         INSERT INTO walle.log_legacy (partition, end_offset, end_byte) VALUES (0, 0, 0), (1, 0, 0)",
    )
    .execute(&pool)
    .await
    .expect("log rows");
    sqlx::query(
        "INSERT INTO walle.consumer_offsets (grp, partition, next_offset, epoch, member) \
         VALUES ('old', 0, 5, 1, 'm')",
    )
    .execute(&pool)
    .await
    .expect("consumer_offsets");
    pool.close().await;

    let log = PgLog::connect(&url, 2).await.expect("connect upgrades");
    let old = identity_of(&log, "old").await;
    let new = identity_of(&log, "new").await;
    assert!(old.accepts_legacy);
    assert!(!new.accepts_legacy);
    assert_eq!(old.id, new.id);
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn two_databases_have_different_identities() {
    let pg = PgContainer::start().await;
    let one = PgLog::connect(&fresh_db(&pg).await, 2)
        .await
        .expect("connect one");
    let two = PgLog::connect(&fresh_db(&pg).await, 2)
        .await
        .expect("connect two");
    assert_ne!(
        identity_of(&one, "p").await.id,
        identity_of(&two, "p").await.id
    );
}
