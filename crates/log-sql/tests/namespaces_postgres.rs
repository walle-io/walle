//! `PgLog`'s namespaces (decisions N1, N2, N4, N13, N14) against a real Postgres
//! (`WALLE_TEST_PG`, default 17). Run with
//! `cargo test -p walle-log-sql --test namespaces_postgres -- --ignored`.
//!
//! Every log gets its own freshly created database.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use sqlx::postgres::PgPoolOptions;
use walle_core::log::{LogNamespaces, Offset, OffsetRange, WriterLease};
use walle_core::{Change, SourceId};
use walle_log_sql::PgLog;
use walle_log_sql::testing::{seed_shared_range, trim_shared_unchecked};
use walle_testkit::pg::PgContainer;
use walle_testkit::{change, log_conformance, namespace_conformance};

static NEXT_DB: AtomicUsize = AtomicUsize::new(0);

async fn fresh_db(pg: &PgContainer) -> String {
    let name = format!("namespaces_{}", NEXT_DB.fetch_add(1, Ordering::Relaxed));
    pg.create_db(&name).await;
    pg.url(&name)
}

async fn fresh_log(pg: &PgContainer, partitions: u32) -> PgLog {
    PgLog::connect(&fresh_db(pg).await, partitions)
        .await
        .expect("connect PgLog")
}

fn src(id: &str) -> SourceId {
    SourceId::from(id)
}

fn reader(source: &str) -> WriterLease {
    WriterLease {
        writer: format!("reader:{source}"),
        epoch: 1,
    }
}

/// A change of `source` at position `(lsn, 0)`, keyed by `lsn`.
fn change_of(source: &str, lsn: u64) -> Change {
    change(source, lsn, lsn as i64)
}

/// A log whose frozen shared range holds `entries`, appended before 0017 by
/// `reader:<source>`, then upgraded by `connect`.
async fn seeded(pg: &PgContainer, partitions: u32, entries: Vec<(u32, Change)>) -> PgLog {
    let url = fresh_db(pg).await;
    let appends: Vec<(String, u32, Vec<Change>)> = entries
        .into_iter()
        .map(|(p, c)| (format!("reader:{}", c.source_id), p, vec![c]))
        .collect();
    seed_shared_range(&url, partitions, &appends)
        .await
        .expect("seed the shared range");
    PgLog::connect(&url, partitions)
        .await
        .expect("connect PgLog")
}

async fn admin(url: &str) -> sqlx::PgPool {
    PgPoolOptions::new()
        .max_connections(2)
        .connect(url)
        .await
        .expect("admin pool")
}

/// Clear the namespace of `group`'s row in `partition`, as 0017 leaves a row written before it.
async fn unadopt(log: &PgLog, group: &str, partition: u32) {
    sqlx::query(
        "UPDATE walle.consumer_offsets SET namespace = NULL WHERE grp = $1 AND partition = $2",
    )
    .bind(group)
    .bind(partition as i32)
    .execute(log.read_pool())
    .await
    .unwrap();
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn namespace_conformance() {
    let pg = PgContainer::start().await;
    namespace_conformance::run_all(async |n| fresh_log(&pg, n).await).await;
    namespace_conformance::run_shared(
        async |n, entries| seeded(&pg, n, entries).await,
        async |log: &PgLog, partition, to| trim_shared_unchecked(log, partition, to).await.unwrap(),
    )
    .await;
    namespace_conformance::run_unadopted(async |n| fresh_log(&pg, n).await, unadopt).await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn commit_adopts_an_unadopted_row() {
    let pg = PgContainer::start().await;
    namespace_conformance::commit_adopts_an_unadopted_row(
        async |n| fresh_log(&pg, n).await,
        unadopt,
    )
    .await;
}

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
async fn join_at_spans_the_shared_end() {
    let pg = PgContainer::start().await;
    namespace_conformance::join_at_spans_the_shared_end(
        async |n, entries| seeded(&pg, n, entries).await,
        async |log: &PgLog, partition, to| trim_shared_unchecked(log, partition, to).await.unwrap(),
    )
    .await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn first_offset_at_spans_the_shared_end() {
    let pg = PgContainer::start().await;
    namespace_conformance::first_offset_at_spans_the_shared_end(
        async |n, entries| seeded(&pg, n, entries).await,
        set_append_time,
    )
    .await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn oldest_spans_the_shared_end() {
    let pg = PgContainer::start().await;
    namespace_conformance::oldest_spans_the_shared_end(
        async |n, entries| seeded(&pg, n, entries).await,
        async |log: &PgLog, partition, to| trim_shared_unchecked(log, partition, to).await.unwrap(),
        set_append_time,
    )
    .await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn deleted_spans_the_shared_end() {
    let pg = PgContainer::start().await;
    namespace_conformance::deleted_spans_the_shared_end(
        async |n, entries| seeded(&pg, n, entries).await,
        async |log: &PgLog, partition, to| trim_shared_unchecked(log, partition, to).await.unwrap(),
        set_append_time,
    )
    .await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn join_skips_a_trimmed_gap_above_the_shared_end() {
    let pg = PgContainer::start().await;
    namespace_conformance::join_skips_a_trimmed_gap_above_the_shared_end(async |n, entries| {
        seeded(&pg, n, entries).await
    })
    .await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn log_conformance_on_views() {
    let pg = PgContainer::start().await;
    log_conformance::run_all(async |n| {
        fresh_log(&pg, n)
            .await
            .open(&src("a"))
            .await
            .expect("open a")
    })
    .await;
}

/// After 0017 the shared range's heads cannot move (a binary that predates namespaces is stopped
/// at its next append), while a namespace appends as usual.
#[tokio::test]
#[ignore = "needs Docker"]
async fn frozen_shared_range_refuses_appends() {
    let pg = PgContainer::start().await;
    let url = fresh_db(&pg).await;
    seed_shared_range(&url, 2, &[("reader:a".into(), 0, vec![change_of("a", 1)])])
        .await
        .unwrap();
    let log = PgLog::connect(&url, 2).await.unwrap();
    let admin = admin(&url).await;
    let refused =
        sqlx::query("UPDATE walle.log_heads SET next_offset = next_offset + 1 WHERE partition = 0")
            .execute(&admin)
            .await
            .expect_err("the shared head is frozen");
    let code = refused
        .as_database_error()
        .and_then(|e| e.code())
        .map(|c| c.into_owned());
    assert_eq!(code.as_deref(), Some("WL001"), "{refused}");
    assert!(
        refused.to_string().contains("frozen shared log range"),
        "{refused}"
    );

    let a = log.open(&src("a")).await.unwrap();
    assert_eq!(
        a.append(&reader("a"), 0, vec![change_of("a", 2)])
            .await
            .unwrap(),
        OffsetRange {
            start: Offset(1),
            end: Offset(2)
        }
    );
}

/// An append of a binary that predates namespaces, in flight when 0017 starts (its head update
/// done, not committed), is waited for: the migration records the shared end after it commits,
/// so the entry it appended is below `E_0` and visible, never lost above the recorded end.
#[tokio::test]
#[ignore = "needs Docker"]
async fn migration_waits_for_an_old_append_in_flight() {
    let pg = PgContainer::start().await;
    let url = fresh_db(&pg).await;
    seed_shared_range(&url, 1, &[("reader:a".into(), 0, vec![change_of("a", 1)])])
        .await
        .unwrap();
    let admin = admin(&url).await;
    // The old binary's append: its head update holds the row until it commits.
    let mut old = admin.begin().await.unwrap();
    sqlx::query(
        "UPDATE walle.log_heads SET next_offset = next_offset + 1, next_byte = next_byte + 10 \
         WHERE partition = 0",
    )
    .execute(&mut *old)
    .await
    .unwrap();
    let migrating = tokio::spawn({
        let url = url.clone();
        async move { PgLog::connect(&url, 1).await }
    });
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(
        !migrating.is_finished(),
        "0017 did not wait for the append in flight"
    );
    old.commit().await.unwrap();
    let log = migrating.await.unwrap().expect("connect PgLog");
    let (end, head): (i64, i64) = sqlx::query_as(
        "SELECT l.end_offset, h.next_offset FROM walle.log_legacy l \
         JOIN walle.log_heads h USING (partition) WHERE partition = 0",
    )
    .fetch_one(&admin)
    .await
    .unwrap();
    assert_eq!((end, head), (2, 2), "E_0 is the head after the old append");
    let a = log.open(&src("a")).await.unwrap();
    assert_eq!(a.shared_end(0).await.unwrap(), Offset(2));
    assert_eq!(a.end(0).await.unwrap(), Offset(2));
}

/// A reader replaying after the upgrade dedupes against what it appended to the shared range:
/// of positions 3..=7, only 6 and 7 are appended, right after the shared end.
#[tokio::test]
#[ignore = "needs Docker"]
async fn replay_after_upgrade_is_deduplicated_across_the_freeze() {
    let pg = PgContainer::start().await;
    let url = fresh_db(&pg).await;
    let shared: Vec<Change> = (1..=5).map(|lsn| change_of("a", lsn)).collect();
    seed_shared_range(&url, 2, &[("reader:a".into(), 0, shared)])
        .await
        .unwrap();
    let log = PgLog::connect(&url, 2).await.unwrap();
    let a = log.open(&src("a")).await.unwrap();
    let e0 = a.shared_end(0).await.unwrap();
    assert_eq!(e0, Offset(5));
    let replayed: Vec<Change> = (3..=7).map(|lsn| change_of("a", lsn)).collect();
    assert_eq!(
        a.append(&reader("a"), 0, replayed).await.unwrap(),
        OffsetRange {
            start: e0,
            end: Offset(e0.0 + 2)
        }
    );
    let read = a.read(0, e0, 10).await.unwrap();
    let got: Vec<(u64, Change)> = read.into_iter().map(|e| (e.offset.0, e.change)).collect();
    assert_eq!(
        got,
        vec![(e0.0, change_of("a", 6)), (e0.0 + 1, change_of("a", 7))]
    );
}

/// A namespace partition's byte head continues from its shared partition's, so backlog bytes
/// that span the shared end are one difference.
#[tokio::test]
#[ignore = "needs Docker"]
async fn namespace_bytes_continue_from_the_shared_range() {
    let pg = PgContainer::start().await;
    let url = fresh_db(&pg).await;
    seed_shared_range(
        &url,
        3,
        &[
            (
                "reader:a".into(),
                0,
                vec![change_of("a", 1), change_of("a", 2)],
            ),
            ("reader:b".into(), 2, vec![change_of("b", 1)]),
        ],
    )
    .await
    .unwrap();
    let log = PgLog::connect(&url, 3).await.unwrap();
    log.open(&src("a")).await.unwrap();
    let admin = admin(&url).await;
    let rows: Vec<(i32, i64, i64, i64, i64)> = sqlx::query_as(
        "SELECT l.partition, l.end_offset, l.end_byte, h.next_offset, h.next_byte \
         FROM walle.log_legacy l \
         JOIN walle.log_namespaces n ON n.namespace = 'a' \
         JOIN walle.log_heads h ON h.partition = n.base + l.partition \
         ORDER BY l.partition",
    )
    .fetch_all(&admin)
    .await
    .unwrap();
    assert_eq!(rows.len(), 3);
    let shared: Vec<(i32, i64, i64)> = sqlx::query_as(
        "SELECT partition, next_offset, next_byte FROM walle.log_heads \
         WHERE partition < 3 ORDER BY partition",
    )
    .fetch_all(&admin)
    .await
    .unwrap();
    for ((p, end_offset, end_byte, next_offset, next_byte), (sp, so, sb)) in
        rows.iter().zip(&shared)
    {
        assert_eq!(p, sp);
        assert_eq!((end_offset, end_byte), (so, sb), "log_legacy of {p}");
        assert_eq!(
            (next_offset, next_byte),
            (end_offset, end_byte),
            "head of {p}"
        );
    }
    assert!(rows[0].2 > 0 && rows[2].2 > 0 && rows[1].2 == 0, "{rows:?}");
}

/// Eight concurrent `open`s of a new namespace create it once.
#[tokio::test]
#[ignore = "needs Docker"]
async fn concurrent_open_allocates_one_slot() {
    let pg = PgContainer::start().await;
    let url = fresh_db(&pg).await;
    let log = Arc::new(PgLog::connect(&url, 4).await.unwrap());
    let opens = (0..8).map(|_| {
        let log = Arc::clone(&log);
        tokio::spawn(async move { log.open(&src("a")).await.map(|_| ()) })
    });
    for open in futures::future::join_all(opens).await {
        open.unwrap().unwrap();
    }
    let admin = admin(&url).await;
    let namespaces: Vec<(String, i32, i32, i32)> = sqlx::query_as(
        "SELECT namespace, slot, base, partitions FROM walle.log_namespaces ORDER BY slot",
    )
    .fetch_all(&admin)
    .await
    .unwrap();
    assert_eq!(
        namespaces,
        vec![("".into(), 0, 0, 4), ("a".into(), 1, 4, 4)]
    );
    for table in ["log_heads", "log_starts"] {
        let partitions: Vec<i32> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT partition FROM walle.{table} ORDER BY 1"
        )))
        .fetch_all(&admin)
        .await
        .unwrap();
        assert_eq!(partitions, (0..8).collect::<Vec<_>>(), "{table}");
    }
    assert_eq!(log.namespaces().await.unwrap().len(), 2, "listed once each");
}

/// A process that opens a namespace another process created is woken by that process's appends.
#[tokio::test]
#[ignore = "needs Docker"]
async fn wakeup_reaches_another_process_for_a_new_namespace() {
    let pg = PgContainer::start().await;
    let url = fresh_db(&pg).await;
    let first = PgLog::connect(&url, 2).await.unwrap();
    let writer = first.open(&src("a")).await.unwrap();
    let second = PgLog::connect(&url, 2).await.unwrap();
    let worker = second.open(&src("a")).await.unwrap();
    let end = worker.end(0).await.unwrap();
    let waiter = {
        let worker = Arc::clone(&worker);
        tokio::spawn(async move {
            worker
                .wait_for(0, end, Duration::from_secs(10))
                .await
                .unwrap()
        })
    };
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(!waiter.is_finished(), "nothing appended yet");
    writer
        .append(&reader("a"), 0, vec![change_of("a", 1)])
        .await
        .unwrap();
    let woken = tokio::time::timeout(Duration::from_secs(2), waiter).await;
    assert!(
        matches!(woken, Ok(Ok(true))),
        "the append in the first process did not wake the second within 2 s: {woken:?}"
    );
}
