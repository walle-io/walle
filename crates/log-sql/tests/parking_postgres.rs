//! `PgParking` against a real Postgres (`WALLE_TEST_PG`, default 17). Run with
//! `cargo test -p walle-log-sql --test parking_postgres -- --ignored`.
//!
//! Every store `make` builds gets its own freshly created database, so checks never see each
//! other's data.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use bytes::Bytes;
use walle_core::SourceId;
use walle_core::log::{LogNamespaces, LogStore, Offset};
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

/// The view of namespace `src` of `log`.
async fn src_view(log: &PgLog) -> Arc<dyn LogStore> {
    log.open(&SourceId::from("src")).await.expect("open src")
}

/// A `PgLog` (two partitions), as namespace `src`'s view, and a `PgParking` on one fresh
/// database.
async fn fresh_pair(pg: &PgContainer) -> (Arc<dyn LogStore>, PgParking) {
    let log = PgLog::connect(&fresh_db(pg).await, 2)
        .await
        .expect("connect PgLog");
    let parking = PgParking::from_pool(log.read_pool().clone())
        .await
        .expect("parking from the log's pool");
    (src_view(&log).await, parking)
}

macro_rules! fenced {
    ($($check:ident),+ $(,)?) => {$(
        #[tokio::test]
        #[ignore = "needs Docker"]
        async fn $check() {
            let pg = PgContainer::start().await;
            c::$check(async || fresh_pair(&pg).await).await;
        }
    )+};
}

fenced!(
    fenced_park_is_rejected_and_writes_nothing,
    fenced_writes_are_rejected_and_change_nothing,
    fenced_redelivery_begin_is_rejected,
    unfenced_operator_calls_still_work,
    stale_park_after_takeover_is_fenced,
    run_fenced,
);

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
    remove_where_tombstones_by_status,
    tombstone_is_listed,
    pipelines_are_isolated,
    partitions_are_isolated,
    due_limit_applies_after_head_selection,
    due_respects_total_budget,
    failed_to_dead_keeps_key_blocked_under_deadblocks,
    retry_now_on_non_head_does_not_make_it_due,
    any_parked_reflects_entries,
    begin_and_pending_redelivery_round_trip,
    second_begin_is_rejected,
    finish_redelivery_deletes_ids_and_record,
    finish_redelivery_ignores_removed_ids,
    finish_redelivery_with_other_seq_is_noop,
    finish_redelivery_with_other_epoch_is_noop,
    abandon_redelivery_keeps_entries,
    get_returns_entry_of_pipeline_only,
    list_after_cursor,
    error_kind_and_status_round_trip,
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
        error_info: Default::default(),
    }
}

fn everything() -> ParkedFilter {
    ParkedFilter {
        status: None,
        partition: None,
        after: None,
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
        .park(
            "p",
            vec![entry(0, 1), entry(u32::MAX, 2), entry(0, 3)],
            0,
            None,
        )
        .await;
    let err = result.expect_err("partition beyond int must fail the batch");
    assert!(err.to_string().contains("out of range"), "{err}");
    assert!(store.list("p", everything()).await.unwrap().is_empty());
    assert_eq!(store.usage("p").await.unwrap().messages, 0);

    // The store still works afterwards.
    store.park("p", vec![entry(0, 1)], 0, None).await.unwrap();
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
    parking.park("p", vec![entry(0, 1)], 0, None).await.unwrap();
    assert_eq!(parking.usage("p").await.unwrap().messages, 1);
    drop(log);

    let url = fresh_db(&pg).await;
    let log = PgLog::connect(&url, 2).await.expect("log first");
    let parking = PgParking::from_pool(log.read_pool().clone())
        .await
        .expect("parking from the log's pool");
    parking.park("p", vec![entry(0, 1)], 0, None).await.unwrap();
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
        store.park(&pipeline, batch, 0, None).await.unwrap();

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
    store.park("p", vec![dead], 0, None).await.unwrap();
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

/// `finish_redelivery` racing an operator's `remove` of the same ids never errors and always
/// leaves neither the record nor the ids behind.
#[tokio::test]
#[ignore = "needs Docker"]
async fn finish_redelivery_is_one_statement_atomic() {
    let pg = PgContainer::start().await;
    let store = fresh_store(&pg).await;
    for round in 0..20u64 {
        let pipeline = format!("p{round}");
        let batch = (0..5).map(|o| entry(0, o)).collect();
        store.park(&pipeline, batch, 0, None).await.unwrap();
        let ids: Vec<_> = store
            .list(&pipeline, everything())
            .await
            .unwrap()
            .iter()
            .map(|e| e.id)
            .collect();
        store
            .begin_redelivery(&pipeline, 0, 3, 9, &ids, None)
            .await
            .unwrap();

        let (finished, removed) = tokio::join!(
            store.finish_redelivery(&pipeline, 0, 3, 9, None),
            store.remove(&pipeline, &ids, "skipped", 1, None),
        );
        let (finished, removed) = (finished.unwrap(), removed.unwrap());
        assert_eq!(finished + removed, 5, "round {round}: each id deleted once");
        assert_eq!(store.pending_redelivery(&pipeline, 0).await.unwrap(), None);
        assert!(
            store
                .list(&pipeline, everything())
                .await
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            store.tombstones(&pipeline, 100).await.unwrap().len() as u64,
            removed,
            "round {round}: only the operator's deletes are tombstoned"
        );
    }
}

/// Two concurrent `begin_redelivery` of one partition: exactly one wins, the other is told the
/// winner's seq, and the stored record is the winner's.
#[tokio::test]
#[ignore = "needs Docker"]
async fn concurrent_begins_record_exactly_one() {
    use std::sync::Arc;

    use walle_core::parking::{ParkError, PendingRedelivery};

    let pg = PgContainer::start().await;
    let store = Arc::new(fresh_store(&pg).await);
    for round in 0..20u32 {
        let pipeline = format!("p{round}");
        let begin = |seq: u64| {
            let store = store.clone();
            let pipeline = pipeline.clone();
            tokio::spawn(async move {
                store
                    .begin_redelivery(&pipeline, 0, seq, 10 + seq, &[seq as i64], None)
                    .await
            })
        };
        let (a, b) = (begin(1), begin(2));
        let (a, b) = (a.await.unwrap(), b.await.unwrap());
        let (winner, loser) = match (a, b) {
            (Ok(()), Err(e)) => (1, e),
            (Err(e), Ok(())) => (2, e),
            other => panic!("round {round}: expected one winner, got {other:?}"),
        };
        match loser {
            ParkError::RedeliveryPending { seq, .. } => assert_eq!(seq, winner),
            other => panic!("round {round}: {other:?}"),
        }
        assert_eq!(
            store.pending_redelivery(&pipeline, 0).await.unwrap(),
            Some(PendingRedelivery {
                partition: 0,
                seq: winner,
                epoch: 10 + winner,
                ids: vec![winner as i64]
            })
        );
    }
}

/// Waits until some statement of the database waits on a lock (a minute at most).
async fn until_lock_wait(url: &str) {
    use sqlx::{Connection, PgConnection};
    let mut observer = PgConnection::connect(url).await.unwrap();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    loop {
        let waiting: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM pg_stat_activity \
             WHERE datname = current_database() AND wait_event_type = 'Lock'",
        )
        .fetch_one(&mut observer)
        .await
        .unwrap();
        if waiting > 0 {
            return;
        }
        assert!(std::time::Instant::now() < deadline, "nothing blocked");
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
}

fn owner(epoch: u64) -> walle_core::log::ConsumerLease {
    walle_core::log::ConsumerLease {
        member: format!("m{epoch}"),
        epoch,
    }
}

fn fence(epoch: u64) -> walle_core::parking::OwnerFence {
    walle_core::parking::OwnerFence {
        group: walle_core::log::ConsumerGroup("p".into()),
        partition: 0,
        epoch,
    }
}

/// A claim racing an in-flight fenced write waits for it: the write's lock on the fence row
/// (emulated by an open transaction holding it `FOR SHARE`, as the fenced statement does until
/// it commits) blocks the claim until the write's transaction ends. Afterwards a park with the
/// old epoch is `Fenced`.
#[tokio::test]
#[ignore = "needs Docker"]
async fn claim_waits_for_an_in_flight_fenced_write() {
    use sqlx::{Connection, PgConnection};
    use walle_core::log::ConsumerGroup;
    use walle_core::parking::ParkError;

    let pg = PgContainer::start().await;
    let url = fresh_db(&pg).await;
    let root = PgLog::connect(&url, 1).await.unwrap();
    let parking = PgParking::from_pool(root.read_pool().clone())
        .await
        .unwrap();
    let log = src_view(&root).await;
    let group = ConsumerGroup("p".into());
    log.claim(&group, &owner(5), 0).await.unwrap();

    let mut writer = PgConnection::connect(&url).await.unwrap();
    let mut write = writer.begin().await.unwrap();
    let held: i64 = sqlx::query_scalar(
        "SELECT epoch FROM walle.consumer_offsets WHERE grp = 'p' AND partition = 0 FOR SHARE",
    )
    .fetch_one(&mut *write)
    .await
    .unwrap();
    assert_eq!(held, 5);

    let claim = tokio::spawn({
        let log = log.clone();
        async move { log.claim(&ConsumerGroup("p".into()), &owner(6), 0).await }
    });
    until_lock_wait(&url).await;
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    assert!(!claim.is_finished(), "the claim waits for the write");
    write.commit().await.unwrap();
    claim.await.unwrap().unwrap();

    match parking
        .park("p", vec![entry(0, 1)], 0, Some(&fence(5)))
        .await
    {
        Err(ParkError::Fenced {
            epoch: 5,
            current: 6,
            ..
        }) => {}
        other => panic!("expected Fenced, got {other:?}"),
    }
    assert!(parking.list("p", everything()).await.unwrap().is_empty());
}

/// A fenced park racing an in-flight claim (emulated by an open transaction that has recorded
/// the new epoch on the row, as the claim's upsert does) waits for it, then sees the new epoch:
/// `Fenced`, nothing stored. Had the claim rolled back, the park would go through.
#[tokio::test]
#[ignore = "needs Docker"]
async fn fenced_park_waits_for_an_in_flight_claim_and_sees_it() {
    use sqlx::{Connection, PgConnection};
    use walle_core::log::ConsumerGroup;
    use walle_core::parking::ParkError;

    let pg = PgContainer::start().await;
    let url = fresh_db(&pg).await;
    let root = PgLog::connect(&url, 1).await.unwrap();
    let parking = Arc::new(
        PgParking::from_pool(root.read_pool().clone())
            .await
            .unwrap(),
    );
    let log = src_view(&root).await;
    log.claim(&ConsumerGroup("p".into()), &owner(5), 0)
        .await
        .unwrap();

    for commit in [false, true] {
        let mut claimer = PgConnection::connect(&url).await.unwrap();
        let mut claim = claimer.begin().await.unwrap();
        sqlx::query(
            "UPDATE walle.consumer_offsets SET epoch = 6, member = 'm6' \
             WHERE grp = 'p' AND partition = 0",
        )
        .execute(&mut *claim)
        .await
        .unwrap();
        let offset = if commit { 2 } else { 1 };
        let park = tokio::spawn({
            let parking = parking.clone();
            async move {
                parking
                    .park("p", vec![entry(0, offset)], 0, Some(&fence(5)))
                    .await
            }
        });
        until_lock_wait(&url).await;
        assert!(!park.is_finished(), "the park waits for the claim");
        if commit {
            claim.commit().await.unwrap();
            match park.await.unwrap() {
                Err(ParkError::Fenced {
                    epoch: 5,
                    current: 6,
                    ..
                }) => {}
                other => panic!("expected Fenced, got {other:?}"),
            }
        } else {
            claim.rollback().await.unwrap();
            park.await.unwrap().unwrap();
        }
    }
    let stored = parking.list("p", everything()).await.unwrap();
    assert_eq!(stored.len(), 1, "only the park after the rolled-back claim");
    assert_eq!(stored[0].log_offset, Offset(1));
}
