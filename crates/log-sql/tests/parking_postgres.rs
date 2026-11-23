//! `PgParking` against a real Postgres (`WALLE_TEST_PG`, default 17). Run with
//! `cargo test -p walle-log-sql --test parking_postgres -- --ignored`.
//!
//! Every store `make` builds gets its own freshly created database, so checks never see each
//! other's data.

use std::sync::atomic::{AtomicUsize, Ordering};

use bytes::Bytes;
use walle_core::log::Offset;
use walle_core::parking::{NewParked, ParkedFilter, ParkedStatus, ParkingStore};
use walle_log_sql::{PgLog, PgParking};
use walle_testkit::parking_conformance as c;
use walle_testkit::pg::PgContainer;

static NEXT_DB: AtomicUsize = AtomicUsize::new(0);

async fn fresh_db(pg: &PgContainer) -> String {
    let name = format!("parking_{}", NEXT_DB.fetch_add(1, Ordering::Relaxed));
    pg.create_db(&name).await;
    pg.url(&name)
}

async fn fresh_store(pg: &PgContainer) -> PgParking {
    PgParking::connect(&fresh_db(pg).await)
        .await
        .expect("connect PgParking")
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
    park_is_idempotent_on_offset,
    blocked_keys_reflects_retrying_entries,
    dead_blocks_under_deadblocks_only,
    due_returns_runs_in_head_order,
    due_run_stops_at_dead_or_not_due,
    due_run_len_caps_each_run,
    due_respects_next_attempt_at,
    failed_updates_attempts_and_schedule,
    usage_counts_messages_and_bytes,
    stats_split_by_status,
    purge_oldest_tombstones_and_fits_limits,
    expire_dead_only_touches_old_dead,
    expire_dead_counts_from_death_not_park,
    retry_now_revives_dead,
    remove_tombstones_with_reason,
    tombstone_is_listed,
    pipelines_are_isolated,
    partitions_are_isolated,
    due_limit_applies_after_head_selection,
    due_respects_total_budget,
    failed_to_dead_keeps_key_blocked_under_deadblocks,
    retry_now_on_non_head_does_not_make_it_due,
    any_parked_reflects_entries,
);

#[tokio::test]
#[ignore = "needs Docker"]
async fn run_all() {
    let pg = PgContainer::start().await;
    c::run_all(async || fresh_store(&pg).await).await;
}

fn entry(partition: u32, offset: u64) -> NewParked {
    NewParked {
        partition,
        log_offset: Offset(offset),
        group_key: Bytes::from_static(b"k"),
        change: walle_testkit::change("src", offset, offset as i64),
        status: ParkedStatus::Retrying,
        attempts: 1,
        next_attempt_at: None,
        last_error: None,
    }
}

fn everything() -> ParkedFilter {
    ParkedFilter {
        status: None,
        partition: None,
        limit: usize::MAX,
    }
}

/// A batch the database rejects part-way (the second entry's partition does not fit the `int`
/// column) stores nothing.
#[tokio::test]
#[ignore = "needs Docker"]
async fn park_is_all_or_nothing() {
    let pg = PgContainer::start().await;
    let store = fresh_store(&pg).await;
    let result = store
        .park("p", vec![entry(0, 1), entry(u32::MAX, 2), entry(0, 3)], 0)
        .await;
    let err = result.expect_err("partition beyond int must fail the batch");
    assert!(err.to_string().contains("out of range"), "{err}");
    assert!(store.list("p", everything()).await.unwrap().is_empty());
    assert_eq!(store.usage("p").await.unwrap().messages, 0);

    // The store still works afterwards.
    store.park("p", vec![entry(0, 1)], 0).await.unwrap();
    assert_eq!(store.list("p", everything()).await.unwrap().len(), 1);
}

/// `PgParking` and `PgLog` share one schema and migration history: whichever connects first
/// applies every migration, and the other finds them applied.
#[tokio::test]
#[ignore = "needs Docker"]
async fn shares_migrations_with_pg_log() {
    let pg = PgContainer::start().await;

    let url = fresh_db(&pg).await;
    let parking = PgParking::connect(&url).await.expect("parking first");
    let log = PgLog::connect(&url, 2).await.expect("log second");
    parking.park("p", vec![entry(0, 1)], 0).await.unwrap();
    assert_eq!(parking.usage("p").await.unwrap().messages, 1);
    drop(log);

    let url = fresh_db(&pg).await;
    let log = PgLog::connect(&url, 2).await.expect("log first");
    let parking = PgParking::from_pool(log.read_pool().clone())
        .await
        .expect("parking from the log's pool");
    parking.park("p", vec![entry(0, 1)], 0).await.unwrap();
    assert_eq!(parking.usage("p").await.unwrap().messages, 1);
    // The pool's connections keep their default search_path.
    let path: String = sqlx::query_scalar("SHOW search_path")
        .fetch_one(log.read_pool())
        .await
        .unwrap();
    assert!(!path.split(',').any(|p| p.trim() == "walle"), "{path}");
}

/// Two `purge_oldest` racing on one pipeline (e.g. from two partition tasks) delete exactly
/// what one would have: purges of a pipeline are serialised.
#[tokio::test]
#[ignore = "needs Docker"]
async fn concurrent_purges_do_not_over_delete() {
    const N: u64 = 40;
    let pg = PgContainer::start().await;
    let store = fresh_store(&pg).await;
    // Several rounds, each on its own pipeline, so a lost race shows up reliably.
    for round in 0..10 {
        let pipeline = format!("p{round}");
        let batch = (0..N).map(|o| entry((o % 4) as u32, o)).collect();
        store.park(&pipeline, batch, 0).await.unwrap();

        let (a, b) = tokio::join!(
            store.purge_oldest(&pipeline, N - 3, u64::MAX, "discarded_old", 1),
            store.purge_oldest(&pipeline, N - 3, u64::MAX, "discarded_old", 1),
        );
        assert_eq!(a.unwrap() + b.unwrap(), 3, "round {round}");
        assert_eq!(store.usage(&pipeline).await.unwrap().messages, N - 3);
        assert_eq!(store.tombstones(&pipeline, 100).await.unwrap().len(), 3);
    }
}

/// An entry revived (`dead` → `retrying`) by a transaction that commits while `expire_dead` waits
/// on its row lock is re-checked, not expired.
#[tokio::test]
#[ignore = "needs Docker"]
async fn expire_dead_rechecks_rows_revived_meanwhile() {
    use sqlx::{Connection, PgConnection};

    let pg = PgContainer::start().await;
    let url = fresh_db(&pg).await;
    let store = PgParking::connect(&url).await.expect("connect PgParking");
    let dead = NewParked {
        status: ParkedStatus::Dead,
        ..entry(0, 1)
    };
    store.park("p", vec![dead], 0).await.unwrap();
    let id = store.list("p", everything()).await.unwrap()[0].id;

    // An operator's revive, held open so expire_dead has to wait on the row.
    let mut operator = PgConnection::connect(&url).await.unwrap();
    let mut revive = operator.begin().await.unwrap();
    sqlx::query("UPDATE walle.parked SET status = 'retrying', attempts = 0 WHERE id = $1")
        .bind(id)
        .execute(&mut *revive)
        .await
        .unwrap();

    let mut observer = PgConnection::connect(&url).await.unwrap();
    let (expired, ()) = tokio::join!(store.expire_dead("p", i64::MAX, 10), async {
        // Commit only once expire_dead is blocked on the revive's row lock.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        loop {
            let waiting: i64 = sqlx::query_scalar(
                "SELECT count(*) FROM pg_stat_activity \
                 WHERE datname = current_database() AND wait_event_type = 'Lock'",
            )
            .fetch_one(&mut observer)
            .await
            .unwrap();
            if waiting > 0 {
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "expire_dead never blocked"
            );
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        revive.commit().await.unwrap();
    });

    assert_eq!(expired.unwrap(), 0);
    let left = store.list("p", everything()).await.unwrap();
    assert_eq!(left.len(), 1);
    assert_eq!(left[0].status, ParkedStatus::Retrying);
    assert!(store.tombstones("p", 10).await.unwrap().is_empty());
}
