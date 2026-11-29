//! `PgInstances` against a real Postgres (`WALLE_TEST_PG`, default 17). Run with
//! `cargo test -p walle-log-sql --test instances_postgres -- --ignored`.
//!
//! Every registry `make` builds gets its own freshly created database, so checks never see each
//! other's data.

use std::sync::atomic::{AtomicUsize, Ordering};

use sqlx::postgres::PgPoolOptions;
use walle_log_sql::PgInstances;
use walle_testkit::instances_conformance as c;
use walle_testkit::pg::PgContainer;

static NEXT_DB: AtomicUsize = AtomicUsize::new(0);

async fn fresh_registry(pg: &PgContainer) -> PgInstances {
    let name = format!("instances_{}", NEXT_DB.fetch_add(1, Ordering::Relaxed));
    pg.create_db(&name).await;
    let pool = PgPoolOptions::new()
        .connect(&pg.url(&name))
        .await
        .expect("connect");
    PgInstances::from_pool(pool)
        .await
        .expect("PgInstances::from_pool")
}

macro_rules! conformance {
    ($($check:ident),+ $(,)?) => {$(
        #[tokio::test]
        #[ignore = "needs Docker"]
        async fn $check() {
            let pg = PgContainer::start().await;
            c::$check(async || fresh_registry(&pg).await).await;
        }
    )+};
}

conformance!(
    heartbeat_upserts,
    list_returns_report_round_trip,
    remove_deletes,
    prune_only_stale,
    list_reports_registry_clock,
);
