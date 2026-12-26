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

/// `register_exclusive` writes the row unless the closure finds a conflict, and the writes of
/// concurrent registrations are serialized: of two that each conflict with the other's row,
/// exactly one wins.
#[tokio::test]
#[ignore = "needs Docker"]
async fn register_exclusive_admits_exactly_one_of_two_conflicting() {
    use walle_core::instances::InstanceRegistry as _;
    let pg = PgContainer::start().await;
    let registry = std::sync::Arc::new(fresh_registry(&pg).await);
    let (a, b) = (c::instance(1), c::instance(2));
    let conflicts = |me: uuid::Uuid| {
        move |listing: &walle_core::instances::InstanceListing| {
            listing.instances.iter().any(|i| i.id != me).then_some(())
        }
    };
    let (ra, rb) = tokio::join!(
        registry.register_exclusive(&a, conflicts(a.id)),
        registry.register_exclusive(&b, conflicts(b.id)),
    );
    let refused = [ra.unwrap(), rb.unwrap()]
        .iter()
        .filter(|r| r.is_some())
        .count();
    assert_eq!(refused, 1);
    assert_eq!(registry.list().await.unwrap().instances.len(), 1);
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn max_recorded_epoch_is_zero_when_empty() {
    let pg = PgContainer::start().await;
    let name = "epochs_empty";
    pg.create_db(name).await;
    let pool = PgPoolOptions::new().connect(&pg.url(name)).await.unwrap();
    PgInstances::from_pool(pool.clone()).await.unwrap();
    assert_eq!(walle_log_sql::max_recorded_epoch(&pool).await.unwrap(), 0);
    sqlx::query("INSERT INTO walle.writer_epochs (writer, epoch) VALUES ('w', 41)")
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(walle_log_sql::max_recorded_epoch(&pool).await.unwrap(), 41);
    // A runner that died between its claim of the replay and its first partition's.
    sqlx::query(
        "INSERT INTO walle.replays \
             (seq, id, pipeline, namespace, selection, ranges, state, epoch, created_at, updated_at) \
         VALUES (1, 'rp-1-00000001', 'g', 'src', '\"offsets\"', '[]', 'running', 73, 0, 0)",
    )
    .execute(&pool)
    .await
    .unwrap();
    assert_eq!(walle_log_sql::max_recorded_epoch(&pool).await.unwrap(), 73);
}
