//! `PgLog` against a real Postgres (`WALLE_TEST_PG`, default 17). Run with
//! `cargo test -p walle-log-sql -- --ignored`.
//!
//! Every store `make` builds gets its own freshly created database, so checks never see each
//! other's data. The checks run on the view of namespace `src`; raw SQL maps its physical
//! partitions (`base + i`) back to logical ones.

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use sqlx::postgres::{PgPool, PgPoolOptions};
use walle_core::SourceId;
use walle_core::log::{
    AppendObserver, AppendPhase, LogError, LogNamespaces, LogStore, Offset, OffsetRange,
    WriterLease,
};
use walle_log_sql::{PgLog, PgLogPools};
use walle_testkit::log_conformance as c;
use walle_testkit::pg::PgContainer;
use walle_testkit::resolve_conformance;

static NEXT_DB: AtomicUsize = AtomicUsize::new(0);

async fn fresh_db(pg: &PgContainer) -> String {
    fresh_db_named(pg).await.1
}

/// A fresh database: its name (to drop it later) and its URL.
async fn fresh_db_named(pg: &PgContainer) -> (String, String) {
    let name = format!("log_{}", NEXT_DB.fetch_add(1, Ordering::Relaxed));
    pg.create_db(&name).await;
    let url = pg.url(&name);
    (name, url)
}

async fn fresh_log(pg: &PgContainer, partitions: u32) -> PgLog {
    PgLog::connect(&fresh_db(pg).await, partitions)
        .await
        .expect("connect PgLog")
}

/// The namespace the checks use.
const SRC: &str = "src";

/// `log`'s view of [`SRC`].
async fn open(log: &PgLog) -> Arc<dyn LogStore> {
    log.open(&SourceId::from(SRC)).await.expect("open src")
}

/// A fresh log's view of [`SRC`].
async fn view(pg: &PgContainer, partitions: u32) -> Arc<dyn LogStore> {
    open(&fresh_log(pg, partitions).await).await
}

/// A fresh log (its retention), and its view of [`SRC`].
async fn rooted(pg: &PgContainer, partitions: u32) -> (Arc<PgLog>, Arc<dyn LogStore>) {
    let log = Arc::new(fresh_log(pg, partitions).await);
    let view = open(&log).await;
    (log, view)
}

macro_rules! conformance {
    ($make:ident: $($check:ident),+ $(,)?) => {$(
        #[tokio::test]
        #[ignore = "needs Docker"]
        async fn $check() {
            let pg = PgContainer::start().await;
            c::$check(async |n| $make(&pg, n).await).await;
        }
    )+};
}

conformance!(
    view:
    append_assigns_contiguous_offsets,
    empty_append_consumes_nothing,
    empty_append_fences_lower_epochs,
    read_returns_in_order_and_respects_max,
    read_past_end_errors,
    partitions_are_independent,
    bad_partition_errors,
    stale_epoch_is_fenced,
    fencing_spans_partitions,
    writers_fence_independently,
    commit_roundtrip,
    end_tracks_appends,
    wait_for_returns_true_when_data_exists,
    wait_for_wakes_on_append,
    wait_for_times_out,
    stale_consumer_is_fenced,
    commit_cannot_regress,
    commit_past_end_errors,
    read_empty_partition_from_zero_is_empty,
    read_max_zero_is_empty,
    reappending_same_batch_appends_nothing,
    partial_replay_appends_only_new,
    same_position_distinct_keys_are_kept,
    dedupe_is_per_writer,
    dedupe_is_per_partition,
    join_returns_existing_commit,
    join_fresh_group_on_untrimmed_log_starts_at_zero,
    join_is_fenced_like_commit,
    claim_records_epoch_for_committed_group,
    claim_with_lower_epoch_is_fenced_and_records_nothing,
    floor_is_none_until_raised,
    claim_existing_without_a_row_writes_nothing,
    commit_existing_is_a_commit_on_a_row,
);

conformance!(
    rooted:
    join_fresh_group_starts_at_log_start,
    claim_fresh_group_starts_at_log_start,
    read_below_start_is_truncated,
    read_of_fully_trimmed_partition_is_truncated,
    join_at_holds_from,
    join_at_below_start_is_truncated_and_writes_nothing,
    join_at_returns_an_existing_commit,
    join_at_races_trim,
    commit_existing_without_a_row_writes_nothing,
);

/// Set the append time of the batch of physical partition `physical` starting at `start`.
async fn set_append_time(log: &PgLog, physical: u32, start: Offset, at: i64) {
    let set = sqlx::query(
        "UPDATE walle.log_batches \
         SET created_at = 'epoch'::timestamptz + $3 * interval '1 microsecond' \
         WHERE partition = $1 AND start_offset = $2",
    )
    .bind(physical as i32)
    .bind(start.0 as i64)
    .bind(at)
    .execute(log.read_pool())
    .await
    .unwrap();
    assert_eq!(set.rows_affected(), 1);
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn first_offset_at_finds_batch_by_append_time() {
    let pg = PgContainer::start().await;
    c::first_offset_at_finds_batch_by_append_time(async |n| rooted(&pg, n).await, set_append_time)
        .await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn oldest_is_the_log_start_and_its_append_time() {
    let pg = PgContainer::start().await;
    c::oldest_is_the_log_start_and_its_append_time(async |n| rooted(&pg, n).await, set_append_time)
        .await;
}

/// `walle_core::replay::resolve` over this log.
macro_rules! resolve {
    ($($check:ident),+ $(,)?) => {$(
        #[tokio::test]
        #[ignore = "needs Docker"]
        async fn $check() {
            let pg = PgContainer::start().await;
            resolve_conformance::$check(async |n| rooted(&pg, n).await, set_append_time).await;
        }
    )+};
}

resolve!(
    resolve_time_range_per_partition,
    resolve_time_range_edges_follow_offset_order,
    resolve_offsets_defaults_to_end,
    resolve_rejects_unknown_partition_and_reversed_range,
    resolve_empty_selection_names_oldest_entry,
    resolve_time_refuses_trimmed_partitions,
    resolve_time_sees_a_trim_between_its_reads,
    resolve_time_accepts_a_quiet_partition,
    resolve_time_keeps_the_newest_trimmed_time,
    resolve_time_allows_a_trim_before_the_range,
    from_log_start_clamps,
);

/// A trim as walle ran it before it recorded what it trims: the delete and the start.
async fn old_trim(log: &PgLog, physical: u32, to: Offset) {
    let mut tx = log.read_pool().begin().await.unwrap();
    for sql in [
        "DELETE FROM walle.log_batches WHERE partition = $1 AND end_offset <= $2",
        "UPDATE walle.log_starts SET start_offset = $2 WHERE partition = $1",
    ] {
        let bound = sqlx::query(sql).bind(physical as i32).bind(to.0 as i64);
        bound.execute(&mut *tx).await.unwrap();
    }
    tx.commit().await.unwrap();
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn resolve_time_falls_back_without_a_record() {
    let pg = PgContainer::start().await;
    resolve_conformance::resolve_time_falls_back_without_a_record(
        async |n| rooted(&pg, n).await,
        set_append_time,
        old_trim,
    )
    .await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn the_unrecorded_time_never_moves_back() {
    let pg = PgContainer::start().await;
    resolve_conformance::the_unrecorded_time_never_moves_back(
        async |n| rooted(&pg, n).await,
        set_append_time,
        old_trim,
    )
    .await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn run_trimmed() {
    let pg = PgContainer::start().await;
    c::run_trimmed(async |n| rooted(&pg, n).await).await;
}

/// A partition whose `log_starts` row is missing (a damaged system DB) fails a join instead of
/// retrying forever.
#[tokio::test]
#[ignore = "needs Docker"]
async fn join_without_a_log_start_fails() {
    let pg = PgContainer::start().await;
    let root = fresh_log(&pg, 2).await;
    let log = open(&root).await;
    sqlx::query("DELETE FROM walle.log_starts WHERE partition = 1")
        .execute(root.read_pool())
        .await
        .unwrap();
    let lease = walle_core::log::ConsumerLease {
        member: "m".into(),
        epoch: 1,
    };
    let group = walle_core::log::ConsumerGroup("g".into());
    let joined = tokio::time::timeout(Duration::from_secs(30), log.join(&group, &lease, 1))
        .await
        .expect("join returns");
    match joined {
        Err(LogError::Backend(e)) => {
            assert_eq!(e.to_string(), "partition 1 has no log start")
        }
        other => panic!("expected Backend, got {other:?}"),
    }
    // `join_at` cannot tell what is retained either: it fails and writes nothing.
    match log.join_at(&group, &lease, 1, Offset(0)).await {
        Err(LogError::Backend(e)) => {
            assert_eq!(e.to_string(), "partition 1 has no log start")
        }
        other => panic!("expected Backend, got {other:?}"),
    }
    assert!(log.first_offset_at(1, 0).await.is_err());
    assert!(log.oldest(1).await.is_err());
    assert_eq!(log.committed(&group, 1).await.unwrap(), None);
    assert_eq!(log.join(&group, &lease, 0).await.unwrap(), Offset(0));
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn run_all() {
    let pg = PgContainer::start().await;
    c::run_all(async |n| view(&pg, n).await).await;
}

fn writer(name: &str) -> WriterLease {
    WriterLease {
        writer: name.into(),
        epoch: 1,
    }
}

#[derive(Default)]
struct Recording(Mutex<Vec<AppendPhase>>);

impl AppendObserver for Recording {
    fn phase(&self, phase: AppendPhase, _elapsed: Duration) {
        self.0.lock().unwrap().push(phase);
    }
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn pg_append_reports_every_phase() {
    let pg = PgContainer::start().await;
    let recording = Arc::new(Recording::default());
    let root = fresh_log(&pg, 1)
        .await
        .with_observer(Arc::clone(&recording) as Arc<dyn AppendObserver>);
    let log = open(&root).await;
    log.append(
        &writer("reader:src"),
        0,
        vec![walle_testkit::change("src", 1, 1)],
    )
    .await
    .unwrap();
    let mut seen = recording.0.lock().unwrap().clone();
    // Each phase once, in the order the append runs them.
    assert_eq!(seen, AppendPhase::ALL.to_vec());
    seen.dedup();
    // The wakeup NOTIFY is sent after the commit, outside the append: no `notify` phase.
    assert_eq!(seen.len(), 6);
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn concurrent_writers_get_disjoint_offsets() {
    let pg = PgContainer::start().await;
    let log = view(&pg, 1).await;
    let mut appends = Vec::new();
    for w in ["reader:src", "backfill:bf-1"] {
        for i in 0..50 {
            let log = Arc::clone(&log);
            // One position with a distinct table per append: the appends commit in any order,
            // and replay dedupe would skip a lower position committing after a higher one.
            let mut change = walle_testkit::change(w, 1, i as i64);
            change.table = format!("t{i}");
            appends.push(async move {
                let range = log
                    .append(&writer(w), 0, vec![change.clone()])
                    .await
                    .unwrap();
                (range, change)
            });
        }
    }
    let results = futures::future::join_all(appends).await;

    let mut offsets = BTreeSet::new();
    for (range, _) in &results {
        assert_eq!(range.end.0 - range.start.0, 1, "{range:?}");
        assert!(offsets.insert(range.start.0), "offset {range:?} reused");
    }
    assert_eq!(offsets, (0..100).collect::<BTreeSet<u64>>());

    let entries = log.read(0, Offset(0), 1000).await.unwrap();
    assert_eq!(entries.len(), 100);
    for (range, change) in &results {
        let entry = &entries[range.start.0 as usize];
        assert_eq!(entry.offset, range.start);
        assert_eq!(
            &entry.change, change,
            "entry at {range:?} is not what was appended"
        );
    }
}

/// A reader polling during concurrent appends only ever sees a gap-free prefix of the log,
/// and never less than `end()` reported before the read.
#[tokio::test]
#[ignore = "needs Docker"]
async fn reads_see_a_gap_free_prefix_during_concurrent_appends() {
    let pg = PgContainer::start().await;
    let log = view(&pg, 1).await;
    let writers: Vec<_> = (0..4)
        .map(|w| {
            let log = Arc::clone(&log);
            tokio::spawn(async move {
                let name = format!("writer:{w}");
                for i in 0..25 {
                    let batch = (0..3)
                        .map(|k| walle_testkit::change("src", i * 3 + k, k as i64))
                        .collect();
                    log.append(&writer(&name), 0, batch).await.unwrap();
                }
            })
        })
        .collect();

    let poll = async {
        loop {
            let before = log.end(0).await.unwrap();
            let entries = log.read(0, Offset(0), usize::MAX).await.unwrap();
            for (i, entry) in entries.iter().enumerate() {
                assert_eq!(entry.offset, Offset(i as u64), "gap in read");
            }
            assert!(entries.len() as u64 >= before.0, "read saw less than end()");
            if entries.len() == 300 {
                break;
            }
        }
    };
    tokio::time::timeout(Duration::from_secs(60), poll)
        .await
        .expect("all 300 changes became readable");
    for w in writers {
        w.await.unwrap();
    }
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn reconnect_with_different_partition_count_errors() {
    let pg = PgContainer::start().await;
    let url = fresh_db(&pg).await;
    let first = PgLog::connect(&url, 4).await.unwrap();
    open(&first)
        .await
        .append(
            &writer("reader:src"),
            3,
            vec![walle_testkit::change("src", 1, 1)],
        )
        .await
        .unwrap();
    drop(first);

    let again = PgLog::connect(&url, 4)
        .await
        .expect("same count reconnects");
    assert_eq!(
        open(&again).await.end(3).await.unwrap(),
        Offset(1),
        "data survives reconnect"
    );
    assert!(PgLog::connect(&url, 2).await.is_err());
    assert!(PgLog::connect(&url, 8).await.is_err());
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn zero_partitions_errors() {
    let pg = PgContainer::start().await;
    assert!(PgLog::connect(&fresh_db(&pg).await, 0).await.is_err());
}

/// Two distinct pools of different sizes, the way a deployment sizes readers and workers.
fn separate_pools(url: &str) -> PgLogPools {
    PgLogPools {
        append: PgPoolOptions::new()
            .max_connections(3)
            .connect_lazy(url)
            .expect("append pool"),
        read: PgPoolOptions::new()
            .max_connections(5)
            .connect_lazy(url)
            .expect("read pool"),
    }
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn pg_conformance_with_separate_pools() {
    let pg = PgContainer::start().await;
    c::run_all(async |n| {
        let url = fresh_db(&pg).await;
        let log = PgLog::with_pools(&url, n, separate_pools(&url))
            .await
            .expect("connect PgLog with pools");
        open(&log).await
    })
    .await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn with_pools_keeps_observer_and_pool_roles() {
    let pg = PgContainer::start().await;
    let url = fresh_db(&pg).await;
    let recording = Arc::new(Recording::default());
    let root = PgLog::with_pools(&url, 1, separate_pools(&url))
        .await
        .unwrap()
        .with_observer(Arc::clone(&recording) as Arc<dyn AppendObserver>);
    assert_eq!(root.append_pool().options().get_max_connections(), 3);
    assert_eq!(root.read_pool().options().get_max_connections(), 5);
    let log = open(&root).await;
    log.append(
        &writer("reader:src"),
        0,
        vec![walle_testkit::change("src", 1, 1)],
    )
    .await
    .unwrap();
    assert_eq!(
        recording.0.lock().unwrap().clone(),
        AppendPhase::ALL.to_vec()
    );
    assert_eq!(log.end(0).await.unwrap(), Offset(1));
    // Append touched only its own pool; reads only theirs.
    assert!(root.append_pool().size() > 0);
    assert!(root.read_pool().size() > 0);
}

// ---------------------------------------------------------------------------------------------
// Fencing without a cross-partition lock.
//
// These tests slow down appends to partition 0 with a test-only trigger on `walle.log_batches`
// in the test's own (system) database, created and dropped by the test.

fn lease_at(epoch: u64) -> WriterLease {
    WriterLease {
        writer: "reader:src".into(),
        epoch,
    }
}

/// A small pool for the test's own queries against the system DB.
async fn admin(url: &str) -> PgPool {
    PgPoolOptions::new()
        .max_connections(2)
        .connect(url)
        .await
        .expect("admin pool")
}

/// Make every insert into `src`'s partition 0 of `walle.log_batches` sleep for half a second.
async fn slow_down_partition_zero(admin: &PgPool) {
    sqlx::query(
        "CREATE FUNCTION public.test_sleep_partition_zero() RETURNS trigger LANGUAGE plpgsql \
         AS $$ BEGIN \
             IF NEW.partition = (SELECT base FROM walle.log_namespaces WHERE namespace = 'src') \
             THEN PERFORM pg_sleep(0.5); END IF; \
             RETURN NEW; \
         END $$",
    )
    .execute(admin)
    .await
    .unwrap();
    sqlx::query(
        "CREATE TRIGGER test_sleep_partition_zero BEFORE INSERT ON walle.log_batches \
         FOR EACH ROW EXECUTE FUNCTION public.test_sleep_partition_zero()",
    )
    .execute(admin)
    .await
    .unwrap();
}

async fn drop_slow_down(admin: &PgPool) {
    sqlx::query("DROP TRIGGER test_sleep_partition_zero ON walle.log_batches")
        .execute(admin)
        .await
        .unwrap();
    sqlx::query("DROP FUNCTION public.test_sleep_partition_zero()")
        .execute(admin)
        .await
        .unwrap();
}

/// Wait until some backend of this database sits in `pg_sleep`, i.e. inside the trigger.
async fn wait_until_sleeping(admin: &PgPool) {
    let poll = async {
        loop {
            let sleeping: i64 = sqlx::query_scalar(
                "SELECT count(*) FROM pg_stat_activity \
                 WHERE datname = current_database() AND wait_event = 'PgSleep'",
            )
            .fetch_one(admin)
            .await
            .unwrap();
            if sleeping > 0 {
                return;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(10), poll)
        .await
        .expect("an append reached the sleeping trigger");
}

/// `src`'s batch rows (`partition`, `start_offset`, `end_offset`), by logical partition.
const SRC_BATCHES: &str = "SELECT b.partition - n.base AS partition, b.start_offset, b.end_offset \
     FROM walle.log_batches b JOIN walle.log_namespaces n ON n.namespace = 'src' \
     WHERE b.partition >= n.base AND b.partition < n.base + n.partitions";

/// Everything an append to `src` can write: batch rows and heads (by logical partition) and
/// dedupe state.
async fn log_state(admin: &PgPool) -> (Vec<(i32, i64, i64)>, Vec<(i32, i64)>, Vec<(i32, Vec<u8>)>) {
    let batches = sqlx::query_as(sqlx::AssertSqlSafe(format!("{SRC_BATCHES} ORDER BY 1, 2")))
        .fetch_all(admin)
        .await
        .unwrap();
    let heads = sqlx::query_as(
        "SELECT h.partition - n.base, h.next_offset \
         FROM walle.log_heads h JOIN walle.log_namespaces n ON n.namespace = 'src' \
         WHERE h.partition >= n.base AND h.partition < n.base + n.partitions ORDER BY 1",
    )
    .fetch_all(admin)
    .await
    .unwrap();
    let positions =
        sqlx::query_as("SELECT partition, position FROM walle.writer_positions ORDER BY 1")
            .fetch_all(admin)
            .await
            .unwrap();
    (batches, heads, positions)
}

/// Commit time (unix microseconds, from `track_commit_timestamp`) of the batch starting at
/// `start` in `src`'s `partition`.
async fn committed_at(admin: &PgPool, partition: i32, start: i64) -> i64 {
    sqlx::query_scalar(
        "SELECT (extract(epoch FROM pg_xact_commit_timestamp(xmin)) * 1000000)::bigint \
         FROM walle.log_batches \
         WHERE partition = (SELECT base FROM walle.log_namespaces WHERE namespace = 'src') + $1 \
           AND start_offset = $2",
    )
    .bind(partition)
    .bind(start)
    .fetch_one(admin)
    .await
    .unwrap()
}

fn assert_fenced(result: Result<OffsetRange, LogError>, epoch: u64, current: u64) {
    match result {
        Err(LogError::Fenced {
            epoch: e,
            current: c,
            ..
        }) => assert_eq!((e, c), (epoch, current)),
        other => panic!("expected Fenced {{ epoch: {epoch}, current: {current} }}, got {other:?}"),
    }
}

/// One writer's appends to different partitions run concurrently: nothing but the partition
/// head and the dedupe row serialises them.
#[tokio::test]
#[ignore = "needs Docker"]
async fn one_writers_appends_to_different_partitions_overlap() {
    let pg = PgContainer::start().await;
    let url = fresh_db(&pg).await;
    let admin = admin(&url).await;
    let root = PgLog::connect(&url, 2).await.unwrap();
    let log = open(&root).await;
    // The writer's epoch is recorded before the timed appends.
    log.append(&lease_at(1), 1, vec![walle_testkit::change("src", 1, 1)])
        .await
        .unwrap();
    slow_down_partition_zero(&admin).await;

    let slow = tokio::spawn({
        let log = Arc::clone(&log);
        async move {
            log.append(&lease_at(1), 0, vec![walle_testkit::change("src", 2, 1)])
                .await
        }
    });
    wait_until_sleeping(&admin).await;
    let started = std::time::Instant::now();
    let fast = log
        .append(&lease_at(1), 1, vec![walle_testkit::change("src", 3, 1)])
        .await
        .unwrap();
    let took = started.elapsed();
    assert!(
        took < Duration::from_millis(300),
        "partition 1's append waited {took:?} for partition 0's"
    );
    assert!(
        !slow.is_finished(),
        "partition 0's append finished before partition 1's; the test proves nothing"
    );
    assert_eq!(
        fast,
        OffsetRange {
            start: Offset(1),
            end: Offset(2)
        }
    );
    assert_eq!(
        slow.await.unwrap().unwrap(),
        OffsetRange {
            start: Offset(0),
            end: Offset(1)
        }
    );
    drop_slow_down(&admin).await;
}

/// Failover while an old-epoch append is open: the new epoch's first append completes only after
/// the old one committed, and every later old-epoch append is fenced and writes nothing.
#[tokio::test]
#[ignore = "needs Docker"]
async fn epoch_bump_waits_for_in_flight_appends_then_fences() {
    let pg = PgContainer::start_with(&[("track_commit_timestamp", "on")]).await;
    let url = fresh_db(&pg).await;
    let admin = admin(&url).await;
    let (old_root, new_root) = (
        PgLog::connect(&url, 2).await.unwrap(),
        PgLog::connect(&url, 2).await.unwrap(),
    );
    let (old, new) = (open(&old_root).await, open(&new_root).await);
    old.append(&lease_at(1), 1, vec![walle_testkit::change("src", 1, 1)])
        .await
        .unwrap();
    slow_down_partition_zero(&admin).await;

    let in_flight = tokio::spawn({
        let old = Arc::clone(&old);
        async move {
            old.append(&lease_at(1), 0, vec![walle_testkit::change("src", 2, 1)])
                .await
        }
    });
    wait_until_sleeping(&admin).await;
    let takeover = tokio::spawn({
        let new = Arc::clone(&new);
        async move {
            new.append(&lease_at(2), 1, vec![walle_testkit::change("src", 10, 1)])
                .await
        }
    });
    // Give the new epoch's append ample time to (wrongly) get ahead of the sleeping one.
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert!(
        !in_flight.is_finished(),
        "the epoch-1 append stopped sleeping early"
    );
    assert!(
        !takeover.is_finished(),
        "the epoch-2 append completed while an epoch-1 append was still open"
    );
    let old_range = in_flight
        .await
        .unwrap()
        .expect("in-flight epoch-1 append commits");
    let new_range = takeover.await.unwrap().expect("epoch-2 append commits");
    assert_eq!(
        old_range,
        OffsetRange {
            start: Offset(0),
            end: Offset(1)
        }
    );
    assert_eq!(
        new_range,
        OffsetRange {
            start: Offset(1),
            end: Offset(2)
        }
    );
    let old_at = committed_at(&admin, 0, 0).await;
    let new_at = committed_at(&admin, 1, 1).await;
    assert!(
        old_at < new_at,
        "epoch-1 batch committed at {old_at}, after the epoch-2 batch at {new_at}"
    );
    drop_slow_down(&admin).await;

    let before = log_state(&admin).await;
    for partition in [0, 1] {
        assert_fenced(
            old.append(
                &lease_at(1),
                partition,
                vec![walle_testkit::change("src", 3, 1)],
            )
            .await,
            1,
            2,
        );
        assert_fenced(old.append(&lease_at(1), partition, vec![]).await, 1, 2);
    }
    assert_eq!(
        log_state(&admin).await,
        before,
        "a fenced append wrote something"
    );
}

/// A `PgLog` whose recorded epoch was overtaken by another instance fences, and one whose
/// recorded epoch went missing or backwards in the database records it again.
#[tokio::test]
#[ignore = "needs Docker"]
async fn stale_cache_rebumps() {
    let pg = PgContainer::start().await;
    let url = fresh_db(&pg).await;
    let admin = admin(&url).await;
    let (a_root, b_root) = (
        PgLog::connect(&url, 2).await.unwrap(),
        PgLog::connect(&url, 2).await.unwrap(),
    );
    let (a, b) = (open(&a_root).await, open(&b_root).await);
    a.append(&lease_at(2), 0, vec![walle_testkit::change("src", 1, 1)])
        .await
        .unwrap();
    b.append(&lease_at(3), 0, vec![walle_testkit::change("src", 2, 1)])
        .await
        .unwrap();
    let before = log_state(&admin).await;
    assert_fenced(
        a.append(&lease_at(2), 0, vec![walle_testkit::change("src", 3, 1)])
            .await,
        2,
        3,
    );
    assert_fenced(
        a.append(&lease_at(2), 1, vec![walle_testkit::change("src", 3, 1)])
            .await,
        2,
        3,
    );
    assert_eq!(
        log_state(&admin).await,
        before,
        "a fenced append wrote something"
    );

    let stored = async || -> Option<i64> {
        sqlx::query_scalar("SELECT epoch FROM walle.writer_epochs WHERE writer = 'reader:src'")
            .fetch_optional(&admin)
            .await
            .unwrap()
    };
    // The epoch row vanished (e.g. restored system DB): `b` records its epoch again.
    sqlx::query("DELETE FROM walle.writer_epochs")
        .execute(&admin)
        .await
        .unwrap();
    b.append(&lease_at(3), 1, vec![walle_testkit::change("src", 4, 1)])
        .await
        .unwrap();
    assert_eq!(stored().await, Some(3));
    // The stored epoch went backwards: `b` records its epoch again.
    sqlx::query("UPDATE walle.writer_epochs SET epoch = 1")
        .execute(&admin)
        .await
        .unwrap();
    b.append(&lease_at(3), 1, vec![walle_testkit::change("src", 5, 1)])
        .await
        .unwrap();
    assert_eq!(stored().await, Some(3));
    assert_fenced(
        a.append(&lease_at(2), 1, vec![walle_testkit::change("src", 6, 1)])
            .await,
        2,
        3,
    );
}

/// Log every write to `walle.writer_epochs` with its transaction id, so a test can find when an
/// epoch was first recorded (its commit timestamp) even after later writes of the same epoch.
async fn log_epoch_writes(admin: &PgPool) {
    for sql in [
        "CREATE TABLE public.test_epoch_writes (epoch bigint NOT NULL, writer_xid xid8 NOT NULL)",
        "CREATE FUNCTION public.test_log_epoch_write() RETURNS trigger LANGUAGE plpgsql AS $$ \
         BEGIN INSERT INTO public.test_epoch_writes VALUES (NEW.epoch, pg_current_xact_id()); \
         RETURN NEW; END $$",
        "CREATE TRIGGER test_log_epoch_write AFTER INSERT OR UPDATE ON walle.writer_epochs \
         FOR EACH ROW EXECUTE FUNCTION public.test_log_epoch_write()",
    ] {
        sqlx::query(sql).execute(admin).await.unwrap();
    }
}

async fn drop_epoch_write_log(admin: &PgPool) {
    for sql in [
        "DROP TRIGGER test_log_epoch_write ON walle.writer_epochs",
        "DROP FUNCTION public.test_log_epoch_write()",
        "DROP TABLE public.test_epoch_writes",
    ] {
        sqlx::query(sql).execute(admin).await.unwrap();
    }
}

/// What one append of the race did.
#[derive(Debug)]
struct Attempt {
    epoch: u64,
    partition: u32,
    /// Position of the batch's last change.
    lsn: u64,
    /// Changes in the batch.
    len: u64,
    started: std::time::Instant,
    finished: std::time::Instant,
    result: Result<OffsetRange, (u64, u64)>,
}

/// Failover under load, many times over: an old writer (epoch 1) and a new one (epoch 2, same
/// writer name, another `PgLog`) append to several partitions at once. The old epoch's committed
/// batches all commit before the new epoch's first; old appends that start once the new epoch has
/// committed are fenced; nothing a fenced append tried is in the log; and every partition stays
/// a gap-free sequence of the successful appends.
#[tokio::test]
#[ignore = "needs Docker"]
async fn old_and_new_epoch_appends_race_without_interleaving() {
    const ITERATIONS: usize = 60;
    const PARTITIONS: u32 = 4;
    const PER_PARTITION: u64 = 4;
    // The old writer's appends to partition 0 are large, its others one change: an old-epoch
    // append to partition 0 that has passed its fence check still has milliseconds of work
    // (encoding, insert) left when the new epoch's bump and its one-change appends to the other
    // partitions (which wait only for the old writer's small appends there) could commit. Without
    // the fence's lock that interleaves.
    const OLD_BATCH_PARTITION_ZERO: u64 = 10_000;
    let pg = PgContainer::start_with(&[("track_commit_timestamp", "on")]).await;
    let (mut old_ok_in_race, mut old_fenced) = (0, 0);
    // Iterations in which an old-epoch append committed while the new epoch was taking over: it
    // finished after a new-epoch append had started.
    let mut overlapping = 0;
    for iteration in 0..ITERATIONS {
        let (name, url) = fresh_db_named(&pg).await;
        let admin = admin(&url).await;
        let old_root = PgLog::connect(&url, PARTITIONS).await.unwrap();
        let new_root = PgLog::connect(&url, PARTITIONS).await.unwrap();
        let (old, new) = (open(&old_root).await, open(&new_root).await);
        let attempts = Arc::new(Mutex::new(Vec::<Attempt>::new()));
        log_epoch_writes(&admin).await;
        // Open a connection per partition in both append pools, so connection setup does not
        // decide the race.
        for log in [&old_root, &new_root] {
            let conns =
                futures::future::try_join_all((0..PARTITIONS).map(|_| log.append_pool().acquire()))
                    .await
                    .unwrap();
            drop(conns);
        }

        // The old writer is mid-stream: its epoch is recorded and every partition has data.
        for partition in 0..PARTITIONS {
            let started = std::time::Instant::now();
            let range = old
                .append(
                    &lease_at(1),
                    partition,
                    vec![walle_testkit::change("src", 1, 1)],
                )
                .await
                .unwrap();
            attempts.lock().unwrap().push(Attempt {
                epoch: 1,
                partition,
                lsn: 1,
                len: 1,
                started,
                finished: std::time::Instant::now(),
                result: Ok(range),
            });
        }

        // One task per (side, partition): each side's appends to a partition are sequential, as
        // the dedupe contract requires; everything else runs concurrently. The old side's
        // positions are below the new side's, as after a failover that replays from the last
        // durable position.
        let start = Arc::new(tokio::sync::Barrier::new(2 * PARTITIONS as usize));
        let mut tasks = Vec::new();
        for (log, epoch, base) in [(&old, 1, 100), (&new, 2, 100_000)] {
            for partition in 0..PARTITIONS {
                let len = if epoch == 1 && partition == 0 {
                    OLD_BATCH_PARTITION_ZERO
                } else {
                    1
                };
                let (log, start, attempts) =
                    (Arc::clone(log), Arc::clone(&start), Arc::clone(&attempts));
                tasks.push(tokio::spawn(async move {
                    start.wait().await;
                    // Vary which side gets ahead from one iteration to the next.
                    for _ in 0..(iteration % 4) * usize::from(epoch == 2) {
                        tokio::task::yield_now().await;
                    }
                    for k in 0..PER_PARTITION {
                        let first = base + k * len;
                        let lsn = first + len - 1;
                        let batch = (first..=lsn)
                            .map(|lsn| walle_testkit::change("src", lsn, 1))
                            .collect();
                        let started = std::time::Instant::now();
                        let result = log.append(&lease_at(epoch), partition, batch).await;
                        let finished = std::time::Instant::now();
                        let result = match result {
                            Ok(range) => Ok(range),
                            Err(LogError::Fenced { epoch, current, .. }) => Err((epoch, current)),
                            Err(e) => panic!("iteration {iteration}: append failed: {e}"),
                        };
                        attempts.lock().unwrap().push(Attempt {
                            epoch,
                            partition,
                            lsn,
                            len,
                            started,
                            finished,
                            result,
                        });
                    }
                }));
            }
        }
        for task in tasks {
            task.await.unwrap();
        }
        let attempts = std::mem::take(&mut *attempts.lock().unwrap());

        // The new writer is never fenced, and only ever by epoch 2.
        for a in &attempts {
            match (a.epoch, &a.result) {
                (2, Err(_)) => panic!("iteration {iteration}: new writer fenced: {a:?}"),
                (1, Err(fenced)) => assert_eq!(*fenced, (1, 2), "iteration {iteration}: {a:?}"),
                (_, Ok(range)) => assert_eq!(
                    range.end.0 - range.start.0,
                    a.len,
                    "iteration {iteration}: append skipped its change: {a:?}"
                ),
                _ => unreachable!(),
            }
        }
        // An old append that started after a new-epoch append returned (so after the bump
        // committed) is fenced.
        let first_new_done = attempts
            .iter()
            .filter(|a| a.epoch == 2)
            .map(|a| a.finished)
            .min()
            .unwrap();
        for a in attempts
            .iter()
            .filter(|a| a.epoch == 1 && a.started > first_new_done)
        {
            assert!(
                a.result.is_err(),
                "iteration {iteration}: old append started after the new epoch committed: {a:?}"
            );
        }

        // The log holds exactly the successful appends, gap-free per partition. Commit order:
        // `pg_xact_commit_timestamp(xmin)` is the time each batch's transaction wrote its commit
        // record (`track_commit_timestamp`), unlike `created_at` (transaction start) or `xmin`
        // (xid assignment order). Commit timestamps of transactions that commit concurrently may
        // tie or come out of order by microseconds, but an old batch that commits after the
        // new epoch's first would be after the whole bump transaction (a WAL flush), which is far
        // larger than that.
        let rows: Vec<(i32, i64, i64, i64)> = sqlx::query_as(
            "SELECT b.partition - n.base, b.start_offset, b.end_offset, \
                    (extract(epoch FROM pg_xact_commit_timestamp(b.xmin)) * 1000000)::bigint \
             FROM walle.log_batches b JOIN walle.log_namespaces n ON n.namespace = 'src' \
             WHERE b.partition >= n.base ORDER BY 1, 2",
        )
        .fetch_all(&admin)
        .await
        .unwrap();
        let mut ok: Vec<&Attempt> = attempts.iter().filter(|a| a.result.is_ok()).collect();
        ok.sort_by_key(|a| (a.partition, a.result.as_ref().unwrap().start));
        assert_eq!(
            rows.iter()
                .map(|&(p, s, e, _)| (p as u32, s as u64, e as u64))
                .collect::<Vec<_>>(),
            ok.iter()
                .map(|a| {
                    let r = a.result.as_ref().unwrap();
                    (a.partition, r.start.0, r.end.0)
                })
                .collect::<Vec<_>>(),
            "iteration {iteration}: log batches are not exactly the successful appends"
        );
        let (_, heads, positions) = log_state(&admin).await;
        for partition in 0..PARTITIONS {
            let mut next = 0;
            for &(_, s, e, _) in rows.iter().filter(|r| r.0 as u32 == partition) {
                assert_eq!(
                    s, next,
                    "iteration {iteration}: gap in partition {partition}"
                );
                next = e;
            }
            assert_eq!(heads[partition as usize], (partition as i32, next));
            // Dedupe state is the last committed change of the partition (the new writer's).
            let last = ok.iter().rfind(|a| a.partition == partition).unwrap();
            assert_eq!(
                positions[partition as usize],
                (
                    partition as i32,
                    walle_core::Position::postgres(last.lsn, 0)
                        .as_bytes()
                        .to_vec()
                ),
                "iteration {iteration}: dedupe state of partition {partition}"
            );
        }
        let committed = |epoch: u64| {
            rows.iter()
                .zip(&ok)
                .filter(move |(_, a)| a.epoch == epoch)
                .map(|(r, _)| r.3)
        };
        let last_old = committed(1).max().unwrap();
        let first_new = committed(2).min().unwrap();
        assert!(
            last_old < first_new,
            "iteration {iteration}: an epoch-1 batch committed at {last_old}, after the first \
             epoch-2 batch at {first_new}"
        );
        // The contract's own bound: every old-epoch batch commits before epoch 2 is recorded,
        // i.e. before the first committed write of epoch 2 to `writer_epochs`. Later bumps of
        // the same epoch rewrite the row, so its current `xmin` may be a later one: the trigger
        // logs every write's xid instead, and the earliest committed one is the recording.
        let recorded: i64 = sqlx::query_scalar(
            "SELECT min((extract(epoch FROM pg_xact_commit_timestamp(xid(writer_xid))) \
                         * 1000000)::bigint) \
             FROM public.test_epoch_writes WHERE epoch = 2",
        )
        .fetch_one(&admin)
        .await
        .unwrap();
        assert!(
            last_old < recorded,
            "iteration {iteration}: an epoch-1 batch committed at {last_old}, after epoch 2 was \
             recorded at {recorded}"
        );
        assert!(
            recorded < first_new,
            "iteration {iteration}: epoch 2 recorded after its batch"
        );
        drop_epoch_write_log(&admin).await;

        let first_new_started = attempts
            .iter()
            .filter(|a| a.epoch == 2)
            .map(|a| a.started)
            .min()
            .unwrap();
        if attempts
            .iter()
            .any(|a| a.epoch == 1 && a.result.is_ok() && a.finished > first_new_started)
        {
            overlapping += 1;
        }
        // Each iteration's database is dropped (after its pools are closed), or the container's
        // data directory grows by tens of MB per iteration.
        admin.close().await;
        drop((old, new, old_root, new_root));
        pg.drop_db(&name).await;
        old_ok_in_race += attempts
            .iter()
            .filter(|a| a.epoch == 1 && a.lsn >= 100 && a.result.is_ok())
            .count();
        old_fenced += attempts.iter().filter(|a| a.result.is_err()).count();
    }
    eprintln!(
        "{ITERATIONS} iterations: {old_ok_in_race} old-epoch appends committed during the race, \
         {old_fenced} fenced; {overlapping} iterations committed an old-epoch append while the \
         new epoch was taking over"
    );
    assert!(
        overlapping > 0 && old_fenced > 0,
        "the race never overlapped: {overlapping} overlapping iterations, {old_fenced} fenced"
    );
}

// ---------------------------------------------------------------------------------------------
// Wakeups: a coalescing post-commit NOTIFY on the notifier's own connection, plus direct
// in-process wakeups.

/// `application_name` of a `PgLog`'s notifier connection.
const NOTIFIER: &str = "walle-notifier";

/// Pids of this database's notifier backends.
async fn notifier_pids(admin: &PgPool) -> Vec<i32> {
    sqlx::query_scalar(
        "SELECT pid FROM pg_stat_activity \
         WHERE datname = current_database() AND application_name = $1",
    )
    .bind(NOTIFIER)
    .fetch_all(admin)
    .await
    .unwrap()
}

/// Terminate every notifier backend of this database and wait until they are gone. Returns their
/// pids; fails if there were none.
async fn kill_notifiers(admin: &PgPool) -> Vec<i32> {
    // Two statements: in one, Postgres may evaluate `pg_terminate_backend` before the filter.
    let killed = notifier_pids(admin).await;
    assert!(!killed.is_empty(), "no {NOTIFIER} backend to terminate");
    sqlx::query("SELECT pg_terminate_backend(pid) FROM unnest($1::int[]) AS pid")
        .bind(&killed)
        .execute(admin)
        .await
        .unwrap();
    let gone = async {
        while notifier_pids(admin)
            .await
            .iter()
            .any(|pid| killed.contains(pid))
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(5), gone)
        .await
        .expect("notifier backends exited");
    killed
}

/// Start `log.wait_for(partition, after)` with a generous timeout and give it time to block.
async fn waiting(
    log: &Arc<dyn LogStore>,
    partition: u32,
    after: Offset,
) -> tokio::task::JoinHandle<bool> {
    let log = Arc::clone(log);
    let waiter = tokio::spawn(async move {
        log.wait_for(partition, after, Duration::from_secs(5))
            .await
            .unwrap()
    });
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(!waiter.is_finished(), "nothing appended yet");
    waiter
}

/// Whether `waiter` returns `true` within `within`.
async fn woken_within(waiter: tokio::task::JoinHandle<bool>, within: Duration) -> bool {
    matches!(tokio::time::timeout(within, waiter).await, Ok(Ok(true)))
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn notify_coalesces_and_reaches_other_process() {
    let pg = PgContainer::start().await;
    let url = fresh_db(&pg).await;
    let writer_root = PgLog::connect(&url, 4).await.unwrap();
    let worker_root = PgLog::connect(&url, 4).await.unwrap();
    let (writer_log, worker_log) = (open(&writer_root).await, open(&worker_root).await);
    let mut raw = sqlx::postgres::PgListener::connect(&url).await.unwrap();
    raw.listen("walle_log").await.unwrap();

    for i in 0..20u64 {
        let p = (i % 4) as u32;
        let end = worker_log.end(p).await.unwrap();
        let waiter = waiting(&worker_log, p, end).await;
        writer_log
            .append(
                &writer("reader:src"),
                p,
                vec![walle_testkit::change("src", i + 1, 1)],
            )
            .await
            .unwrap();
        assert!(
            woken_within(waiter, Duration::from_millis(200)).await,
            "append {i} to partition {p} did not wake the other PgLog within 200 ms"
        );
    }

    let mut payloads = Vec::new();
    while let Ok(Ok(notification)) =
        tokio::time::timeout(Duration::from_millis(500), raw.recv()).await
    {
        payloads.push(notification.payload().to_owned());
    }
    assert!(
        (1..=20).contains(&payloads.len()),
        "{} notifications for 20 appends: {payloads:?}",
        payloads.len()
    );
    // Payloads name physical partitions: `src`'s are 4..8 (slot 1).
    let mut seen = BTreeSet::new();
    for payload in &payloads {
        for entry in payload.split(',') {
            let p: u32 = entry
                .parse()
                .unwrap_or_else(|_| panic!("payload {payload:?}"));
            assert!(
                (4..8).contains(&p),
                "payload {payload:?} names partition {p}"
            );
            seen.insert(p);
        }
    }
    assert_eq!(seen, (4..8).collect::<BTreeSet<u32>>());
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn notifier_failure_falls_back_to_polling() {
    let pg = PgContainer::start().await;
    let url = fresh_db(&pg).await;
    let admin = admin(&url).await;
    let writer_root = PgLog::connect(&url, 1).await.unwrap();
    let worker_root = PgLog::connect(&url, 1).await.unwrap();
    let (writer_log, worker_log) = (open(&writer_root).await, open(&worker_root).await);
    let lease = writer("reader:src");
    // Record the writer's epoch first, so the appends below are plain appends.
    writer_log
        .append(&lease, 0, vec![walle_testkit::change("src", 1, 1)])
        .await
        .unwrap();

    let killed = kill_notifiers(&admin).await;

    // The NOTIFY of this append is lost; the other PgLog finds it by its fallback poll.
    let waiter = waiting(&worker_log, 0, Offset(1)).await;
    let started = tokio::time::Instant::now();
    writer_log
        .append(&lease, 0, vec![walle_testkit::change("src", 2, 1)])
        .await
        .expect("append does not depend on the notifier");
    assert!(
        started.elapsed() < Duration::from_millis(500),
        "append slowed down by the notifier: {:?}",
        started.elapsed()
    );
    assert!(
        woken_within(waiter, Duration::from_millis(1500)).await,
        "fallback poll did not find the append within 1.5 s"
    );

    // The notifier reconnects on a new backend ...
    let reconnected = async {
        while !notifier_pids(&admin)
            .await
            .iter()
            .any(|pid| !killed.contains(pid))
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(10), reconnected)
        .await
        .expect("notifier reconnected");

    // ... and the next append wakes the other PgLog by NOTIFY again.
    let waiter = waiting(&worker_log, 0, Offset(2)).await;
    writer_log
        .append(&lease, 0, vec![walle_testkit::change("src", 3, 1)])
        .await
        .unwrap();
    assert!(
        woken_within(waiter, Duration::from_millis(200)).await,
        "append after the reconnect did not wake the other PgLog within 200 ms"
    );
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn append_wakes_same_process_waiter_without_notify() {
    let pg = PgContainer::start().await;
    let url = fresh_db(&pg).await;
    let admin = admin(&url).await;
    let root = PgLog::connect(&url, 1).await.unwrap();
    let log = open(&root).await;
    let lease = writer("reader:src");
    log.append(&lease, 0, vec![walle_testkit::change("src", 1, 1)])
        .await
        .unwrap();

    kill_notifiers(&admin).await;

    let waiter = waiting(&log, 0, Offset(1)).await;
    log.append(&lease, 0, vec![walle_testkit::change("src", 2, 1)])
        .await
        .unwrap();
    assert!(
        woken_within(waiter, Duration::from_millis(50)).await,
        "the append did not wake its own PgLog's waiter within 50 ms"
    );
}

/// `read` is one statement (head and rows together); its bounds are the same as before.
#[tokio::test]
#[ignore = "needs Docker"]
async fn single_statement_read_keeps_bounds() {
    let pg = PgContainer::start().await;
    let log = view(&pg, 2).await;
    let lease = writer("reader:src");
    for first in [1u64, 4, 7] {
        let batch = (first..first + 3)
            .map(|lsn| walle_testkit::change("src", lsn, lsn as i64))
            .collect();
        log.append(&lease, 0, batch).await.unwrap();
    }
    let offsets = |entries: Vec<walle_core::log::LogEntry>| -> Vec<u64> {
        entries.iter().map(|e| e.offset.0).collect()
    };

    // from == end: empty, whatever max is; an empty partition too.
    assert!(log.read(0, Offset(9), 5).await.unwrap().is_empty());
    assert!(log.read(1, Offset(0), 5).await.unwrap().is_empty());
    // from < end: rows in order, honouring max and a from inside a batch.
    assert_eq!(
        offsets(log.read(0, Offset(0), 100).await.unwrap()),
        (0..9).collect::<Vec<_>>()
    );
    assert_eq!(
        offsets(log.read(0, Offset(4), 3).await.unwrap()),
        vec![4, 5, 6]
    );
    assert_eq!(offsets(log.read(0, Offset(8), 5).await.unwrap()), vec![8]);
    assert!(log.read(0, Offset(2), 0).await.unwrap().is_empty());
    // from > end: out of range, with the offending offset.
    assert!(matches!(
        log.read(0, Offset(10), 5).await,
        Err(LogError::OffsetOutOfRange {
            partition: 0,
            offset: 10
        })
    ));
    assert!(matches!(
        log.read(1, Offset(1), 5).await,
        Err(LogError::OffsetOutOfRange {
            partition: 1,
            offset: 1
        })
    ));
    assert!(matches!(
        log.read(2, Offset(0), 5).await,
        Err(LogError::NoSuchPartition(2))
    ));
}

/// A stale reader process's backfill appends against the new process's start fence (an empty
/// append as `backfill:<source>` at the new epoch). Once the fence returns, every old-epoch
/// append is `Fenced`; an old-epoch append in flight during the fence either commits before the
/// new epoch is recorded or is fenced and writes nothing.
#[tokio::test]
#[ignore = "needs Docker"]
async fn stale_backfill_append_after_bump_is_fenced() {
    const ITERATIONS: usize = 50;
    const IN_FLIGHT_BATCH: u64 = 2_000;
    let backfill = |epoch| WriterLease {
        writer: "backfill:s".into(),
        epoch,
    };
    let pg = PgContainer::start_with(&[("track_commit_timestamp", "on")]).await;

    // Sequentially: append at epoch 1, fence at epoch 2, then epoch 1 is fenced anywhere.
    let url = fresh_db(&pg).await;
    let (old_root, new_root) = (
        PgLog::connect(&url, 2).await.unwrap(),
        PgLog::connect(&url, 2).await.unwrap(),
    );
    let (old, new) = (open(&old_root).await, open(&new_root).await);
    old.append(&backfill(1), 0, vec![walle_testkit::change("s", 1, 1)])
        .await
        .unwrap();
    new.append(&backfill(2), 0, vec![]).await.unwrap();
    assert_fenced(
        old.append(&backfill(1), 1, vec![walle_testkit::change("s", 2, 1)])
            .await,
        1,
        2,
    );

    // Raced: the fence lands while an epoch-1 append to another partition is in flight.
    let (mut committed, mut fenced) = (0, 0);
    for iteration in 0..ITERATIONS {
        let url = fresh_db(&pg).await;
        let admin = admin(&url).await;
        let old_root = PgLog::connect(&url, 2).await.unwrap();
        let new_root = PgLog::connect(&url, 2).await.unwrap();
        let (old, new) = (open(&old_root).await, open(&new_root).await);
        log_epoch_writes(&admin).await;
        old.append(&backfill(1), 0, vec![walle_testkit::change("s", 1, 1)])
            .await
            .unwrap();
        drop(old_root.append_pool().acquire().await.unwrap());
        drop(new_root.append_pool().acquire().await.unwrap());
        // Vary which side gets ahead, and by how much, from one iteration to the next.
        let (append_delay, fence_delay) = match iteration % 2 {
            0 => (0, (iteration as u64 / 2) % 5 * 400),
            _ => ((iteration as u64 / 2) % 5 * 400, 0),
        };
        let in_flight = tokio::spawn({
            let old = Arc::clone(&old);
            async move {
                let batch = (100..100 + IN_FLIGHT_BATCH)
                    .map(|lsn| walle_testkit::change("s", lsn, 1))
                    .collect();
                tokio::time::sleep(Duration::from_micros(append_delay)).await;
                old.append(&backfill(1), 1, batch).await
            }
        });
        let fence = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_micros(fence_delay)).await;
            new.append(&backfill(2), 0, vec![]).await
        });
        fence.await.unwrap().unwrap();
        let result = in_flight.await.unwrap();
        let recorded: i64 = sqlx::query_scalar(
            "SELECT min((extract(epoch FROM pg_xact_commit_timestamp(xid(writer_xid))) \
                         * 1000000)::bigint) \
             FROM public.test_epoch_writes WHERE epoch = 2",
        )
        .fetch_one(&admin)
        .await
        .unwrap();
        match result {
            Ok(range) => {
                let at = committed_at(&admin, 1, range.start.0 as i64).await;
                assert!(
                    at < recorded,
                    "iteration {iteration}: an epoch-1 append committed at {at}, after the fence \
                     recorded epoch 2 at {recorded}"
                );
                committed += 1;
            }
            Err(LogError::Fenced { epoch, current, .. }) => {
                assert_eq!((epoch, current), (1, 2), "iteration {iteration}");
                let (batches, _, _) = log_state(&admin).await;
                assert!(
                    batches.iter().all(|&(p, _, _)| p == 0),
                    "iteration {iteration}: a fenced append wrote {batches:?}"
                );
                fenced += 1;
            }
            Err(e) => panic!("iteration {iteration}: append failed: {e}"),
        }
        assert_fenced(
            old.append(&backfill(1), 1, vec![walle_testkit::change("s", 5_000, 1)])
                .await,
            1,
            2,
        );
        drop_epoch_write_log(&admin).await;
    }
    eprintln!(
        "{ITERATIONS} iterations: {committed} in-flight epoch-1 appends committed before the \
         fence, {fenced} fenced"
    );
    assert!(
        committed > 0 && fenced > 0,
        "the race never produced both outcomes: {committed} committed, {fenced} fenced"
    );
}

/// Each batch records the running byte offset of its payload, and the head the partition's total;
/// a new log has a `log_starts` row per partition at 0.
#[tokio::test]
#[ignore = "needs Docker"]
async fn append_accounts_payload_bytes() {
    let pg = PgContainer::start().await;
    let url = fresh_db(&pg).await;
    let root = PgLog::connect(&url, 2).await.unwrap();
    let admin = admin(&url).await;
    let starts: Vec<(i32, i64)> =
        sqlx::query_as("SELECT partition, start_offset FROM walle.log_starts ORDER BY 1")
            .fetch_all(&admin)
            .await
            .unwrap();
    assert_eq!(starts, vec![(0, 0), (1, 0)]);
    // `src` (slot 1) gets physical partitions 2 and 3, at the empty shared range's ends.
    let log = open(&root).await;

    let lease = writer("reader:src");
    for (i, n) in [3u64, 1, 4].into_iter().enumerate() {
        let changes = (0..n)
            .map(|j| walle_testkit::change("src", 10 * i as u64 + j + 1, j as i64))
            .collect();
        log.append(&lease, 1, changes).await.unwrap();
    }
    // Nothing skipped or empty moves the byte head.
    log.append(&lease, 1, vec![]).await.unwrap();
    log.append(&lease, 1, vec![walle_testkit::change("src", 1, 0)])
        .await
        .unwrap();

    let batches: Vec<(i64, i64, i64)> = sqlx::query_as(
        "SELECT start_offset, start_byte, octet_length(payload)::bigint FROM walle.log_batches \
         WHERE partition = 3 ORDER BY start_offset",
    )
    .fetch_all(&admin)
    .await
    .unwrap();
    assert_eq!(batches.len(), 3);
    let mut running = 0;
    for (_, start_byte, length) in &batches {
        assert_eq!(*start_byte, running, "{batches:?}");
        running += length;
    }
    let heads: Vec<(i32, i64)> =
        sqlx::query_as("SELECT partition, next_byte FROM walle.log_heads ORDER BY 1")
            .fetch_all(&admin)
            .await
            .unwrap();
    assert_eq!(heads, vec![(0, 0), (1, 0), (2, 0), (3, running)]);
}
