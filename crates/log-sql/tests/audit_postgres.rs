//! `PgAudit` against a real Postgres (`WALLE_TEST_PG`, default 17). Run with
//! `cargo test -p walle-log-sql --test audit_postgres -- --ignored`.
//!
//! Every store `make` builds gets its own freshly created database, so checks never see each
//! other's data.

use std::sync::atomic::{AtomicUsize, Ordering};

use sqlx::PgPool;
use sqlx::postgres::PgPoolOptions;
use walle_log_sql::PgAudit;
use walle_testkit::audit_conformance as c;
use walle_testkit::pg::PgContainer;

static NEXT_DB: AtomicUsize = AtomicUsize::new(0);

async fn fresh_pool(pg: &PgContainer) -> PgPool {
    let name = format!("audit_{}", NEXT_DB.fetch_add(1, Ordering::Relaxed));
    pg.create_db(&name).await;
    PgPoolOptions::new()
        .connect(&pg.url(&name))
        .await
        .expect("connect")
}

async fn fresh_store(pg: &PgContainer) -> PgAudit {
    PgAudit::from_pool(fresh_pool(pg).await)
        .await
        .expect("PgAudit::from_pool")
}

macro_rules! conformance {
    ($($check:ident),+ $(,)?) => {$(
        #[tokio::test]
        #[ignore = "needs Docker"]
        async fn $check() {
            let pg = PgContainer::start().await;
            c::$check(async || fresh_store(&pg).await).await;
        }
    )+};
}

conformance!(
    begin_then_finish_ok,
    finish_unknown_id_errors,
    record_denied_is_one_row,
    list_newest_first_with_cursor,
    list_filters_actor_and_action,
    prune_deletes_only_older,
    params_round_trip_json,
);

/// A missing table (a bad deploy) is an error from `begin`, never a silent success.
#[tokio::test]
#[ignore = "needs Docker"]
async fn begin_fails_without_the_table() {
    use walle_core::audit::{AuditError, AuditStore, NewAuditEvent};
    let pg = PgContainer::start().await;
    let pool = fresh_pool(&pg).await;
    let store = PgAudit::from_pool(pool.clone()).await.expect("from_pool");
    sqlx::query("DROP TABLE walle.audit")
        .execute(&pool)
        .await
        .expect("drop");
    let result = store
        .begin(NewAuditEvent {
            actor: "a".into(),
            actor_kind: "token".into(),
            action: "skip_dlq".into(),
            resource: "global".into(),
            request_id: "r".into(),
            source_addr: "127.0.0.1".parse().unwrap(),
            params: serde_json::json!({}),
        })
        .await;
    assert!(matches!(result, Err(AuditError::Backend(_))), "{result:?}");
}
