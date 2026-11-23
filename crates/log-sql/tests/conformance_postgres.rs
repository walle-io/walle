//! `PgLog` against a real Postgres (`WALLE_TEST_PG`, default 17). Run with
//! `cargo test -p walle-log-sql -- --ignored`.
//!
//! Every store `make` builds gets its own freshly created database, so checks never see each
//! other's data.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use walle_core::log::{LogStore, Offset, WriterLease};
use walle_log_sql::PgLog;
use walle_testkit::log_conformance as c;
use walle_testkit::pg::PgContainer;

static NEXT_DB: AtomicUsize = AtomicUsize::new(0);

async fn fresh_db(pg: &PgContainer) -> String {
    let name = format!("log_{}", NEXT_DB.fetch_add(1, Ordering::Relaxed));
    pg.create_db(&name).await;
    pg.url(&name)
}

async fn fresh_log(pg: &PgContainer, partitions: u32) -> PgLog {
    PgLog::connect(&fresh_db(pg).await, partitions)
        .await
        .expect("connect PgLog")
}

macro_rules! conformance {
    ($($check:ident),+ $(,)?) => {$(
        #[tokio::test]
        #[ignore = "needs Docker"]
        async fn $check() {
            let pg = PgContainer::start().await;
            c::$check(async |n| fresh_log(&pg, n).await).await;
        }
    )+};
}

conformance!(
    append_assigns_contiguous_offsets,
    empty_append_consumes_nothing,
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
);

#[tokio::test]
#[ignore = "needs Docker"]
async fn run_all() {
    let pg = PgContainer::start().await;
    c::run_all(async |n| fresh_log(&pg, n).await).await;
}

fn writer(name: &str) -> WriterLease {
    WriterLease {
        writer: name.into(),
        epoch: 1,
    }
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn concurrent_writers_get_disjoint_offsets() {
    let pg = PgContainer::start().await;
    let log = Arc::new(fresh_log(&pg, 1).await);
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
    let log = Arc::new(fresh_log(&pg, 1).await);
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
    first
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
        again.end(3).await.unwrap(),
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
