//! The conformance suites against SQLite, on temporary files (no Docker): every
//! `log_conformance` check the Postgres suite runs (on a view, and the ones that trim on a
//! retention root), `namespace_conformance::run_all`'s checks one by one, the
//! `retention_conformance` checks the Postgres suite runs that apply, and what only SQLite has
//! (reopening the file, in-process wakeups and their polling fallback, the file's size on disk
//! under retention), and every `parking_conformance` and `backfill_conformance` check the
//! Postgres suites run, with the Postgres-only race tests ported to SQLite's single writer.
//!
//! Each store's file lives in a [`TempDir`] that a test's [`Dirs`] keeps until the test ends, so
//! it outlives every store a check builds.

use std::collections::BTreeSet;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tempfile::TempDir;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use walle_core::audit::{AuditEvent, AuditFilter, AuditStore};
use walle_core::backfill::{
    BackfillError, BackfillState, BackfillStore, ChunkDone, KeySource, NewBackfill, RangeSpec,
    StartPlan,
};
use walle_core::control::{ControlStore, PauseGate};
use walle_core::instances::{InstanceListing, InstanceRegistry};
use walle_core::log::{
    AppendObserver, AppendPhase, ConsumerGroup, ConsumerLease, LogError, LogNamespaces, LogStore,
    Offset, WriterLease,
};
use walle_core::parking::{
    Blocking, NewParked, OwnerFence, ParkError, Parked, ParkedFilter, ParkedStatus, ParkingStore,
    PendingRedelivery,
};
use walle_core::replay::{ReplayError, ReplayId, ReplayState};
use walle_core::retention::{
    FORGET_GROUP_ACTION, FloorRaise, ForgetBy, LimitKind, LogRetention, Trimmed,
};
use walle_core::schema::{Column, NewSchema, SchemaRegistry};
use walle_core::{Change, Position, Row, SourceId, Value};
use walle_log_sqlite::log::{FALLBACK_POLL, SqliteLog, max_recorded_epoch};
use walle_log_sqlite::{
    OpenOptions, SqliteAudit, SqliteBackfills, SqliteControls, SqliteDb, SqliteInstances,
    SqliteParking, SqliteReplays, SqliteSchemaRegistry, SqliteUrl, migrations,
};
use walle_testkit::log_conformance as c;
use walle_testkit::namespace_conformance as ns;
use walle_testkit::replay_conformance::{self as replay_c, ReplayFixture};
use walle_testkit::resolve_conformance;
use walle_testkit::retention_conformance as r;
use walle_testkit::{audit_conformance as audit_c, controls_conformance as controls_c};
use walle_testkit::{backfill_conformance as backfill_c, parking_conformance as park_c};
use walle_testkit::{instances_conformance as instances_c, schema_conformance as schemas_c};

/// The namespace the log checks use.
const SRC: &str = "src";

fn url_in(dir: &TempDir) -> SqliteUrl {
    SqliteUrl {
        path: dir.path().join("walle.db"),
    }
}

async fn open_db(url: &SqliteUrl, create: bool) -> SqliteDb {
    SqliteDb::open(url, OpenOptions { create, readers: 4 })
        .await
        .expect("open the system DB")
}

/// A fresh, migrated system DB in a new temporary directory, and its log of `partitions`
/// partitions. Keep the `TempDir` as long as the log.
async fn fresh(partitions: u32) -> (TempDir, SqliteLog) {
    let dir = tempfile::tempdir().expect("temp dir");
    let db = open_db(&url_in(&dir), true).await;
    migrations::apply(&db).await.expect("migrate");
    let log = SqliteLog::open(db, partitions).await.expect("open the log");
    (dir, log)
}

/// `log`'s view of [`SRC`].
async fn open(log: &SqliteLog) -> Arc<dyn LogStore> {
    log.open(&SourceId::from(SRC)).await.expect("open src")
}

/// The temporary directories of one test's stores, removed when the test ends.
#[derive(Default)]
struct Dirs(Mutex<Vec<TempDir>>);

impl Dirs {
    async fn log(&self, partitions: u32) -> SqliteLog {
        let (dir, log) = fresh(partitions).await;
        self.0.lock().unwrap().push(dir);
        log
    }

    async fn view(&self, partitions: u32) -> Arc<dyn LogStore> {
        open(&self.log(partitions).await).await
    }

    /// A fresh log as a retention root, and its view of [`SRC`].
    async fn rooted(&self, partitions: u32) -> (Arc<SqliteLog>, Arc<dyn LogStore>) {
        let log = Arc::new(self.log(partitions).await);
        let view = open(&log).await;
        (log, view)
    }
}

macro_rules! conformance {
    ($suite:ident, $make:ident: $($check:ident),+ $(,)?) => {$(
        #[tokio::test]
        async fn $check() {
            let dirs = Dirs::default();
            $suite::$check(async |n| dirs.$make(n).await).await;
        }
    )+};
}

conformance!(
    c, view:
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

// The checks that trim (`log_conformance::run_trimmed`), on a retention root.
conformance!(
    c, rooted:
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
async fn set_append_time(log: &SqliteLog, physical: u32, start: Offset, at: i64) {
    let set = sqlx::query(
        "UPDATE log_batches SET created_at = ?3 WHERE partition = ?1 AND start_offset = ?2",
    )
    .bind(physical)
    .bind(start.0 as i64)
    .bind(at)
    .execute(log.db().writer())
    .await
    .unwrap();
    assert_eq!(set.rows_affected(), 1);
}

#[tokio::test]
async fn first_offset_at_finds_batch_by_append_time() {
    let dirs = Dirs::default();
    c::first_offset_at_finds_batch_by_append_time(async |n| dirs.rooted(n).await, set_append_time)
        .await;
}

#[tokio::test]
async fn oldest_is_the_log_start_and_its_append_time() {
    let dirs = Dirs::default();
    c::oldest_is_the_log_start_and_its_append_time(async |n| dirs.rooted(n).await, set_append_time)
        .await;
}

/// `walle_core::replay::resolve` over this log.
macro_rules! resolve {
    ($($check:ident),+ $(,)?) => {$(
        #[tokio::test]
        async fn $check() {
            let dirs = Dirs::default();
            resolve_conformance::$check(async |n| dirs.rooted(n).await, set_append_time).await;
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
async fn old_trim(log: &SqliteLog, physical: u32, to: Offset) {
    let mut tx = log.db().writer().begin().await.unwrap();
    for sql in [
        "DELETE FROM log_batches WHERE partition = ?1 AND end_offset <= ?2",
        "UPDATE log_starts SET start_offset = ?2 WHERE partition = ?1",
    ] {
        let bound = sqlx::query(sql).bind(physical).bind(to.0 as i64);
        bound.execute(&mut *tx).await.unwrap();
    }
    tx.commit().await.unwrap();
}

#[tokio::test]
async fn resolve_time_falls_back_without_a_record() {
    let dirs = Dirs::default();
    resolve_conformance::resolve_time_falls_back_without_a_record(
        async |n| dirs.rooted(n).await,
        set_append_time,
        old_trim,
    )
    .await;
}

#[tokio::test]
async fn the_unrecorded_time_never_moves_back() {
    let dirs = Dirs::default();
    resolve_conformance::the_unrecorded_time_never_moves_back(
        async |n| dirs.rooted(n).await,
        set_append_time,
        old_trim,
    )
    .await;
}

#[tokio::test]
async fn run_trimmed() {
    let dirs = Dirs::default();
    c::run_trimmed(async |n| dirs.rooted(n).await).await;
}

// `namespace_conformance::run_all`'s checks, one test each. `run_shared` and `run_unadopted` do
// not apply (S12): no SQLite log predates namespaces.
conformance!(
    ns, log:
    views_are_isolated,
    open_is_idempotent_and_listed,
    namespace_mismatch_is_refused,
    commit_refuses_a_foreign_namespace,
    views_do_not_wake_each_other,
);

#[tokio::test]
async fn run_all() {
    let dirs = Dirs::default();
    c::run_all(async |n| dirs.view(n).await).await;
}

#[tokio::test]
async fn namespaces_run_all() {
    let dirs = Dirs::default();
    ns::run_all(async |n| dirs.log(n).await).await;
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
async fn append_reports_every_phase() {
    let (_dir, log) = fresh(1).await;
    let recording = Arc::new(Recording::default());
    let root = log.with_observer(Arc::clone(&recording) as Arc<dyn AppendObserver>);
    let view = open(&root).await;
    view.append(
        &writer("reader:src"),
        0,
        vec![walle_testkit::change("src", 1, 1)],
    )
    .await
    .unwrap();
    // Each phase once, in the order the append runs them.
    assert_eq!(
        recording.0.lock().unwrap().clone(),
        AppendPhase::ALL.to_vec()
    );
}

/// Appends of two writers racing on one partition get disjoint, gap-free offsets, and each entry
/// is what its append wrote.
#[tokio::test]
async fn concurrent_writers_get_disjoint_offsets() {
    let (_dir, root) = fresh(1).await;
    let log = open(&root).await;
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

/// A reader polling during concurrent appends only ever sees a gap-free prefix of the log, and
/// never less than `end()` reported before the read.
#[tokio::test]
async fn reads_see_a_gap_free_prefix_during_concurrent_appends() {
    let (_dir, root) = fresh(1).await;
    let log = open(&root).await;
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

/// Reopening with the partition count the log was created with keeps its data; another count is
/// refused.
#[tokio::test]
async fn reopen_with_different_partition_count_errors() {
    let (dir, first) = fresh(4).await;
    open(&first)
        .await
        .append(
            &writer("reader:src"),
            3,
            vec![walle_testkit::change("src", 1, 1)],
        )
        .await
        .unwrap();
    let db = first.db().clone();
    drop(first);

    let again = SqliteLog::open(db.clone(), 4)
        .await
        .expect("same count reopens");
    assert_eq!(open(&again).await.end(3).await.unwrap(), Offset(1));
    for wrong in [2, 8] {
        let err = SqliteLog::open(db.clone(), wrong)
            .await
            .err()
            .expect("refused");
        assert_eq!(
            err.to_string(),
            format!("log was created with 4 partitions, not {wrong}")
        );
    }
    drop(dir);
}

#[tokio::test]
async fn zero_partitions_errors() {
    let dir = tempfile::tempdir().unwrap();
    let db = open_db(&url_in(&dir), true).await;
    migrations::apply(&db).await.unwrap();
    assert!(SqliteLog::open(db, 0).await.is_err());
}

/// A partition whose `log_starts` row is missing (a damaged system DB) fails a join instead of
/// retrying forever.
#[tokio::test]
async fn join_without_a_log_start_fails() {
    let (_dir, root) = fresh(2).await;
    let log = open(&root).await;
    // `src` is slot 1: physical partitions 2 and 3.
    sqlx::query("DELETE FROM log_starts WHERE partition = 3")
        .execute(root.db().writer())
        .await
        .unwrap();
    let lease = ConsumerLease {
        member: "m".into(),
        epoch: 1,
    };
    let group = ConsumerGroup("g".into());
    let joined = tokio::time::timeout(Duration::from_secs(30), log.join(&group, &lease, 1))
        .await
        .expect("join returns");
    match joined {
        Err(LogError::Backend(e)) => assert_eq!(e.to_string(), "partition 1 has no log start"),
        other => panic!("expected Backend, got {other:?}"),
    }
    assert_eq!(log.join(&group, &lease, 0).await.unwrap(), Offset(0));
}

/// A new log has head and start rows at 0 for the shared range; each batch records the bytes
/// before it and the head their running total, as on Postgres.
#[tokio::test]
async fn append_accounts_payload_bytes() {
    let (_dir, root) = fresh(2).await;
    let starts: Vec<(i64, i64)> =
        sqlx::query_as("SELECT partition, start_offset FROM log_starts ORDER BY 1")
            .fetch_all(root.db().reader())
            .await
            .unwrap();
    assert_eq!(starts, vec![(0, 0), (1, 0)]);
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
        "SELECT start_offset, start_byte, length(payload) FROM log_batches \
         WHERE partition = 3 ORDER BY start_offset",
    )
    .fetch_all(root.db().reader())
    .await
    .unwrap();
    assert_eq!(batches.len(), 3);
    let mut running = 0;
    for (_, start_byte, length) in &batches {
        assert_eq!(*start_byte, running, "{batches:?}");
        running += length;
    }
    let heads: Vec<(i64, i64)> =
        sqlx::query_as("SELECT partition, next_byte FROM log_heads ORDER BY 1")
            .fetch_all(root.db().reader())
            .await
            .unwrap();
    assert_eq!(heads, vec![(0, 0), (1, 0), (2, 0), (3, running)]);
}

/// The payload is the serde_json encoding of the batch's changes, as `PgLog` writes it.
#[tokio::test]
async fn payload_is_the_json_of_the_batch() {
    let (_dir, root) = fresh(1).await;
    let log = open(&root).await;
    let batch = vec![
        walle_testkit::change("src", 1, 1),
        walle_testkit::change("src", 2, 2),
    ];
    log.append(&writer("reader:src"), 0, batch.clone())
        .await
        .unwrap();
    let payload: Vec<u8> = sqlx::query_scalar("SELECT payload FROM log_batches")
        .fetch_one(root.db().reader())
        .await
        .unwrap();
    assert_eq!(payload, serde_json::to_vec(&batch).unwrap());
}

#[tokio::test]
async fn max_recorded_epoch_reads_writers_and_consumers() {
    let (_dir, root) = fresh(1).await;
    assert_eq!(max_recorded_epoch(root.db()).await.unwrap(), 0);
    let log = open(&root).await;
    log.append(
        &WriterLease {
            writer: "reader:src".into(),
            epoch: 41,
        },
        0,
        vec![],
    )
    .await
    .unwrap();
    assert_eq!(max_recorded_epoch(root.db()).await.unwrap(), 41);
    let lease = ConsumerLease {
        member: "m".into(),
        epoch: 57,
    };
    log.claim(&ConsumerGroup("g".into()), &lease, 0)
        .await
        .unwrap();
    assert_eq!(max_recorded_epoch(root.db()).await.unwrap(), 57);
    // A runner that died between its claim of the replay and its first partition's.
    sqlx::query(
        "INSERT INTO replays (seq, id, pipeline, namespace, selection, ranges, tables, keys, state, \
             epoch, created_at, updated_at) \
         VALUES (1, 'rp-1-00000001', 'g', 'src', '\"offsets\"', '[]', '[]', '[]', 'running', 73, 0, 0)",
    )
    .execute(root.db().writer())
    .await
    .unwrap();
    assert_eq!(max_recorded_epoch(root.db()).await.unwrap(), 73);
}

/// An append is durable in the file: drop every handle, reopen, and `end` and `read` are as they
/// were.
#[tokio::test]
async fn append_survives_reopen() {
    let (dir, root) = fresh(2).await;
    let log = open(&root).await;
    let batch: Vec<_> = (1..=3)
        .map(|lsn| walle_testkit::change("src", lsn, lsn as i64))
        .collect();
    log.append(&writer("reader:src"), 1, batch).await.unwrap();
    let before = log.read(1, Offset(0), 10).await.unwrap();
    let db = root.db().clone();
    drop((log, root));
    db.writer().close().await;
    db.reader().close().await;
    drop(db);

    let db = open_db(&url_in(&dir), false).await;
    assert!(migrations::apply(&db).await.unwrap().is_current());
    let root = SqliteLog::open(db, 2).await.unwrap();
    let log = open(&root).await;
    assert_eq!(log.end(1).await.unwrap(), Offset(3));
    assert_eq!(log.end(0).await.unwrap(), Offset(0));
    assert_eq!(log.read(1, Offset(0), 10).await.unwrap(), before);
}

/// A `wait_for` started before an append returns `true` within 100 ms of the append's commit.
#[tokio::test]
async fn wakeup_follows_commit() {
    let (_dir, root) = fresh(1).await;
    let log = open(&root).await;
    let waiter = {
        let log = Arc::clone(&log);
        tokio::spawn(async move {
            let woken = log
                .wait_for(0, Offset(0), Duration::from_secs(10))
                .await
                .unwrap();
            (woken, Instant::now())
        })
    };
    tokio::time::sleep(Duration::from_millis(100)).await;
    log.append(
        &writer("reader:src"),
        0,
        vec![walle_testkit::change("src", 1, 1)],
    )
    .await
    .unwrap();
    let appended = Instant::now();
    let (woken, at) = waiter.await.unwrap();
    assert!(woken);
    assert!(
        at.saturating_duration_since(appended) < Duration::from_millis(100),
        "woken {:?} after the append",
        at.saturating_duration_since(appended)
    );
}

/// An append through another `SqliteDb` on the same file (another process, e.g. a CLI command)
/// sends no in-process wakeup: the waiter sees it at its next poll, within [`FALLBACK_POLL`].
#[tokio::test]
async fn wakeup_falls_back_to_polling() {
    let (dir, root) = fresh(1).await;
    let log = open(&root).await;
    let other_db = open_db(&url_in(&dir), false).await;
    let other = SqliteLog::open(other_db, 1).await.unwrap();
    let other = open(&other).await;

    let waiter = {
        let log = Arc::clone(&log);
        tokio::spawn(async move {
            let woken = log
                .wait_for(0, Offset(0), Duration::from_secs(10))
                .await
                .unwrap();
            (woken, Instant::now())
        })
    };
    tokio::time::sleep(Duration::from_millis(100)).await;
    other
        .append(
            &writer("reader:src"),
            0,
            vec![walle_testkit::change("src", 1, 1)],
        )
        .await
        .unwrap();
    let appended = Instant::now();
    let (woken, at) = waiter.await.unwrap();
    assert!(woken);
    let after = at.saturating_duration_since(appended);
    assert!(
        after <= FALLBACK_POLL + Duration::from_millis(250),
        "seen {after:?} after the append"
    );
}

/// `read` is one statement (head and rows together); its bounds are those of the Postgres log.
#[tokio::test]
async fn single_statement_read_keeps_bounds() {
    let (_dir, root) = fresh(2).await;
    let log = open(&root).await;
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

/// Two handles on one file (an old and a new process): once the new one appends at a higher
/// epoch, the old epoch is fenced on every partition, and the fenced append writes nothing.
#[tokio::test]
async fn fence_holds_across_handles_on_one_file() {
    let lease = |epoch| WriterLease {
        writer: "backfill:s".into(),
        epoch,
    };
    let (dir, old_root) = fresh(2).await;
    let new_root = SqliteLog::open(open_db(&url_in(&dir), false).await, 2)
        .await
        .unwrap();
    let (old, new) = (open(&old_root).await, open(&new_root).await);
    old.append(&lease(1), 0, vec![walle_testkit::change("s", 1, 1)])
        .await
        .unwrap();
    new.append(&lease(2), 0, vec![]).await.unwrap();
    match old
        .append(&lease(1), 1, vec![walle_testkit::change("s", 2, 1)])
        .await
    {
        Err(LogError::Fenced {
            epoch: 1,
            current: 2,
            ..
        }) => {}
        other => panic!("expected Fenced, got {other:?}"),
    }
    assert_eq!(new.end(1).await.unwrap(), Offset(0));
    assert_eq!(max_recorded_epoch(new_root.db()).await.unwrap(), 2);
}

// ---------------------------------------------------------------------------------------------
// The audit log, instance registry, pipeline controls and schema registry.
// ---------------------------------------------------------------------------------------------

/// A fresh, migrated system DB and its handle; keep the `TempDir` as long as the stores.
async fn fresh_db() -> (TempDir, SqliteDb) {
    let dir = tempfile::tempdir().expect("temp dir");
    let db = open_db(&url_in(&dir), true).await;
    migrations::apply(&db).await.expect("migrate");
    (dir, db)
}

impl Dirs {
    async fn db(&self) -> SqliteDb {
        let (dir, db) = fresh_db().await;
        self.0.lock().unwrap().push(dir);
        db
    }

    async fn audit(&self) -> SqliteAudit {
        SqliteAudit::new(self.db().await)
    }

    async fn instances(&self) -> SqliteInstances {
        SqliteInstances::new(self.db().await)
    }

    async fn controls(&self) -> SqliteControls {
        SqliteControls::new(self.db().await)
    }

    async fn schemas(&self) -> SqliteSchemaRegistry {
        SqliteSchemaRegistry::new(self.db().await)
    }
}

/// [`conformance!`] for the stores whose `make` takes no partition count.
macro_rules! store_conformance {
    ($suite:ident, $make:ident: $($check:ident),+ $(,)?) => {$(
        #[tokio::test]
        async fn $check() {
            let dirs = Dirs::default();
            $suite::$check(async || dirs.$make().await).await;
        }
    )+};
}

store_conformance!(
    audit_c, audit:
    begin_then_finish_ok,
    finish_unknown_id_errors,
    record_denied_is_one_row,
    list_newest_first_with_cursor,
    list_filters_actor_and_action,
    prune_deletes_only_older,
    params_round_trip_json,
);

store_conformance!(
    instances_c, instances:
    heartbeat_upserts,
    list_returns_report_round_trip,
    remove_deletes,
    prune_only_stale,
    list_reports_registry_clock,
);

store_conformance!(
    controls_c, controls:
    set_and_get,
    set_is_idempotent_and_updates_changed_at,
    all_lists_every_pipeline,
);

store_conformance!(
    schemas_c, schemas:
    first_registration_is_version_1,
    same_columns_same_version,
    new_columns_next_version,
    versions_are_per_table,
    versions_are_per_source,
    get_returns_registered,
    history_orders_by_table_then_version,
    column_order_matters,
    forget_removes_only_that_table,
    register_reports_created,
    reregistration_raises_last_position,
);

#[tokio::test]
async fn audit_run_all() {
    let dirs = Dirs::default();
    audit_c::run_all(async || dirs.audit().await).await;
}

#[tokio::test]
async fn instances_run_all() {
    let dirs = Dirs::default();
    instances_c::run_all(async || dirs.instances().await).await;
}

#[tokio::test]
async fn controls_run_all() {
    let dirs = Dirs::default();
    controls_c::run_all(async || dirs.controls().await).await;
}

#[tokio::test]
async fn schemas_run_all() {
    let dirs = Dirs::default();
    schemas_c::run_all(async || dirs.schemas().await).await;
}

/// A missing table (a bad deploy) is an error from `begin`, never a silent success.
#[tokio::test]
async fn audit_begin_fails_without_the_table() {
    use walle_core::audit::{AuditError, AuditStore, NewAuditEvent};
    let dirs = Dirs::default();
    let db = dirs.db().await;
    let store = SqliteAudit::new(db.clone());
    sqlx::query("DROP TABLE audit")
        .execute(db.writer())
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

/// `register_exclusive` is one transaction: of two registrations that each conflict with the
/// other's row, exactly one wins.
#[tokio::test]
async fn register_exclusive_admits_exactly_one_of_two_conflicting() {
    let dirs = Dirs::default();
    let registry = Arc::new(dirs.instances().await);
    let (a, b) = (instances_c::instance(1), instances_c::instance(2));
    let conflicts = |me: uuid::Uuid| {
        move |listing: &InstanceListing| listing.instances.iter().any(|i| i.id != me).then_some(())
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
async fn register_exclusive_refuses_a_conflict_and_inserts_nothing() {
    let dirs = Dirs::default();
    let registry = dirs.instances().await;
    let (a, b) = (instances_c::instance(1), instances_c::instance(2));
    registry.heartbeat(&a).await.unwrap();
    let found = registry
        .register_exclusive(&b, |listing: &InstanceListing| {
            listing.instances.first().map(|i| i.id)
        })
        .await
        .unwrap();
    assert_eq!(found, Some(a.id));
    let listing = registry.list().await.unwrap();
    assert_eq!(listing.instances.len(), 1, "{listing:?}");
    assert_eq!(listing.instances[0].id, a.id);
    // Without a conflict it inserts.
    assert!(
        registry
            .register_exclusive(&b, |_: &InstanceListing| None::<()>)
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(registry.list().await.unwrap().instances.len(), 2);
}

#[tokio::test]
async fn max_recorded_epoch_is_zero_when_empty() {
    let dirs = Dirs::default();
    let db = dirs.db().await;
    assert_eq!(max_recorded_epoch(&db).await.unwrap(), 0);
    sqlx::query("INSERT INTO writer_epochs (writer, epoch) VALUES ('w', 41)")
        .execute(db.writer())
        .await
        .unwrap();
    assert_eq!(max_recorded_epoch(&db).await.unwrap(), 41);
}

fn pipelines() -> Vec<String> {
    vec!["orders".into(), "audit".into()]
}

/// Polls `gate` every 10 ms until it reads `paused`; how long that took.
async fn until(gate: &PauseGate, paused: bool, within: Duration) -> Duration {
    let started = Instant::now();
    while gate.is_paused() != paused {
        assert!(
            started.elapsed() < within,
            "the gate is not {paused} after {within:?}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    started.elapsed()
}

/// With a long poll, only the in-process notification can apply a change quickly.
#[tokio::test]
async fn control_watcher_sees_a_set_within_100ms() {
    let dirs = Dirs::default();
    let store = dirs.controls().await;
    let shutdown = CancellationToken::new();
    let watcher = store
        .watch(&pipelines(), Duration::from_secs(60), shutdown.clone())
        .await
        .unwrap();
    let (orders, audit) = (watcher.gate("orders"), watcher.gate("audit"));
    assert!(!orders.is_paused() && !audit.is_paused());
    assert_eq!(
        watcher.observed(),
        [("audit".into(), false), ("orders".into(), false)].into()
    );
    // A pipeline it does not watch is never paused.
    assert!(!watcher.gate("elsewhere").is_paused());

    let mut changes = watcher.subscribe();
    store
        .set_paused("orders", true, Some("maintenance"), "alice")
        .await
        .unwrap();
    until(&orders, true, Duration::from_millis(100)).await;
    tokio::time::timeout(Duration::from_millis(100), changes.changed())
        .await
        .expect("subscribers hear of the change")
        .unwrap();
    assert!(changes.borrow_and_update()["orders"]);
    assert!(!audit.is_paused(), "only the paused pipeline");
    assert_eq!(
        watcher.observed(),
        [("audit".into(), false), ("orders".into(), true)].into()
    );

    store
        .set_paused("orders", false, None, "bob")
        .await
        .unwrap();
    until(&orders, false, Duration::from_millis(100)).await;
    shutdown.cancel();
}

/// A change written by another handle on the file (a CLI beside the process) sends no in-process
/// signal; the poll applies it.
#[tokio::test]
async fn control_watcher_sees_another_handles_set_by_polling() {
    let dirs = Dirs::default();
    let db = dirs.db().await;
    let store = SqliteControls::new(db.clone());
    let poll = Duration::from_millis(300);
    let shutdown = CancellationToken::new();
    let watcher = store
        .watch(&pipelines(), poll, shutdown.clone())
        .await
        .unwrap();
    let gate = watcher.gate("orders");
    assert!(!gate.is_paused());

    // A second handle on the same file: its notifier is not the watcher's.
    let other_db = open_db(
        &SqliteUrl {
            path: db.path().to_owned(),
        },
        false,
    )
    .await;
    SqliteControls::new(other_db)
        .set_paused("orders", true, None, "cli")
        .await
        .unwrap();
    until(&gate, true, poll + Duration::from_secs(2)).await;
    shutdown.cancel();
}

#[tokio::test]
async fn paused_before_start_starts_paused() {
    let dirs = Dirs::default();
    let store = dirs.controls().await;
    store
        .set_paused("orders", true, Some("before start"), "alice")
        .await
        .unwrap();
    let shutdown = CancellationToken::new();
    let watcher = store
        .watch(&pipelines(), Duration::from_secs(60), shutdown.clone())
        .await
        .unwrap();
    assert!(
        watcher.gate("orders").is_paused(),
        "paused in its first gate"
    );
    assert!(!watcher.gate("audit").is_paused());
    assert!(watcher.observed()["orders"]);
    shutdown.cancel();
}

/// Dropping the watcher stops it: the gates keep their last state.
#[tokio::test]
async fn dropping_the_watcher_stops_watching() {
    let dirs = Dirs::default();
    let store = dirs.controls().await;
    let watcher = store
        .watch(
            &pipelines(),
            Duration::from_millis(50),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    let gate = watcher.gate("orders");
    drop(watcher);
    store.set_paused("orders", true, None, "a").await.unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(!gate.is_paused());
}

fn col(name: &str) -> Column {
    Column {
        name: name.into(),
        type_name: "int4".into(),
        nullable: false,
        key_ordinal: None,
        source: serde_json::json!({"attnum": 1}),
    }
}

fn schema(columns: Vec<Column>, lsn: u64) -> NewSchema {
    NewSchema {
        source_id: SourceId::from("src"),
        namespace: "public".into(),
        table: "t".into(),
        columns,
        first_position: Position::postgres(lsn, 0),
    }
}

/// Eight different column lists registered at once for one table get exactly versions 1..=8.
#[tokio::test]
async fn concurrent_registrations_get_distinct_versions() {
    let dirs = Dirs::default();
    let registry = Arc::new(dirs.schemas().await);
    let tasks: Vec<_> = (0..8u64)
        .map(|i| {
            let registry = registry.clone();
            tokio::spawn(async move {
                let columns = (0..=i).map(|n| col(&format!("c{n}"))).collect();
                registry.register(schema(columns, i)).await
            })
        })
        .collect();
    let mut versions = Vec::new();
    for task in tasks {
        versions.push(task.await.unwrap().expect("register").version);
    }
    versions.sort_unstable();
    assert_eq!(versions, (1..=8).collect::<Vec<u32>>());
    let history = registry.history(&SourceId::from("src")).await.unwrap();
    assert_eq!(history.len(), 8);
}

/// Eight tasks registering the same column list at once all get version 1 and leave one row.
#[tokio::test]
async fn concurrent_same_columns_same_version() {
    let dirs = Dirs::default();
    let registry = Arc::new(dirs.schemas().await);
    let tasks: Vec<_> = (0..8u64)
        .map(|i| {
            let registry = registry.clone();
            tokio::spawn(
                async move { registry.register(schema(vec![col("a"), col("b")], i)).await },
            )
        })
        .collect();
    let mut created = 0;
    for task in tasks {
        let registered = task.await.unwrap().expect("register");
        assert_eq!(registered.version, 1);
        created += usize::from(registered.created);
    }
    assert_eq!(created, 1, "exactly one registration creates the version");
    let history = registry.history(&SourceId::from("src")).await.unwrap();
    assert_eq!(history.len(), 1);
    assert_eq!(history[0].version, 1);
}

// ---------------------------------------------------------------------------------------------
// Retention.
// ---------------------------------------------------------------------------------------------

conformance!(
    r, rooted:
    trim_keeps_everything_a_group_needs,
    trim_counts_floors,
    trim_with_no_groups_keeps_everything,
    trim_respects_keep,
    trim_is_bounded_by_max_batches,
    floors_only_move_up,
    raise_records_floor_raised_once,
    discards_list_by_pipeline_in_order,
    usage_reports_bytes_entries_and_age,
    forget_group_releases_retention,
    mark_orphans_keeps_first_seen,
    mark_orphans_clears_configured_groups,
    paused_group_holds_retention,
    vacuum_succeeds,
    read_only_views_report_orphans_skips_and_size,
    record_skip_is_owner_fenced,
    replay_group_holds_retention,
    replay_holds_what_it_alone_holds,
    replay_group_gets_no_floor,
);

impl Dirs {
    /// A fresh log for the namespace checks of `retention_conformance`. Only the checks with an
    /// empty frozen shared range apply (S12): no SQLite log predates namespaces, so nothing can
    /// seed one.
    async fn unseeded(&self, partitions: u32, shared: Vec<(u32, Change)>) -> Arc<SqliteLog> {
        assert!(shared.is_empty(), "a SQLite log's shared range is empty");
        Arc::new(self.log(partitions).await)
    }
}

// `shared_trim_waits_for_every_group`, `usage_splits_the_shared_remainder`,
// `replay_holds_span_the_shared_range`, the two `unadopted_group_*` checks and `run_namespaces` seed the frozen shared range or clear a row's
// namespace, as only a log written before namespaces has them: they do not apply (S12).
macro_rules! namespaces {
    ($($check:ident),+ $(,)?) => {$(
        #[tokio::test]
        async fn $check() {
            let dirs = Dirs::default();
            r::$check(async |n, shared| dirs.unseeded(n, shared).await).await;
        }
    )+};
}

namespaces!(
    namespace_trim_is_bounded_by_its_own_groups,
    unconsumed_namespace_trims_to_the_given_bound,
    replay_holds_ignore_other_namespaces,
);

#[tokio::test]
async fn replay_holds_stop_at_keep() {
    let dirs = Dirs::default();
    r::replay_holds_stop_at_keep(async |n| dirs.rooted(n).await, set_append_time).await;
}

#[tokio::test]
async fn replay_holds_find_the_first_young_batch() {
    let dirs = Dirs::default();
    r::replay_holds_find_the_first_young_batch(async |n| dirs.rooted(n).await, set_append_time)
        .await;
}

#[tokio::test]
async fn retention_run_all() {
    let dirs = Dirs::default();
    r::run_all(async |n| dirs.rooted(n).await).await;
}

/// The audit rows of `root`'s system DB, oldest first, read through the audit store.
async fn audit_rows(root: &SqliteLog) -> Vec<AuditEvent> {
    let mut rows = SqliteAudit::new(root.db().clone())
        .list(AuditFilter {
            after: None,
            limit: 100,
            actor: None,
            action: None,
        })
        .await
        .unwrap();
    rows.reverse();
    rows
}

#[tokio::test]
async fn forget_group_writes_one_audit_row() {
    let dirs = Dirs::default();
    r::forget_group_writes_one_audit_row(async |n| dirs.rooted(n).await, audit_rows).await;
}

fn consumer() -> ConsumerLease {
    ConsumerLease {
        member: "m".into(),
        epoch: 1,
    }
}

/// `n` changes of `src` after every earlier call's, each carrying `pad` bytes of text.
fn padded(n: u64, pad: usize, lsn: &mut u64) -> Vec<Change> {
    let text = "x".repeat(pad);
    let changes = (0..n)
        .map(|i| {
            let mut change = walle_testkit::change("src", *lsn + i, (*lsn + i) as i64);
            change.after = Some(Row(vec![Value::Text(text.clone())]));
            change
        })
        .collect();
    *lsn += n;
    changes
}

/// `src`'s physical partition `i`.
async fn src_physical(log: &SqliteLog, i: u32) -> u32 {
    log.namespaces()
        .await
        .unwrap()
        .into_iter()
        .find(|ns| ns.id == SRC)
        .expect("src exists")
        .physical(i)
}

/// The database's `page_count`.
async fn page_count(log: &SqliteLog) -> i64 {
    sqlx::query_scalar("PRAGMA page_count")
        .fetch_one(log.db().reader())
        .await
        .expect("page_count")
}

/// The database file and its `-wal` file, in bytes, as they are on disk.
fn on_disk(log: &SqliteLog) -> u64 {
    let path = log.db().path();
    let mut wal = path.as_os_str().to_owned();
    wal.push("-wal");
    let size = |p: &std::path::Path| std::fs::metadata(p).map_or(0, |m| m.len());
    size(path) + size(std::path::Path::new(&wal))
}

/// Append `batches` batches of `per_batch` padded changes, commit group `g` at the end and trim
/// everything: what one retention cycle does.
async fn append_consume_trim(
    root: &SqliteLog,
    log: &dyn LogStore,
    batches: u64,
    per_batch: u64,
    lsn: &mut u64,
) -> Trimmed {
    for _ in 0..batches {
        log.append(&writer("reader:src"), 0, padded(per_batch, 1000, lsn))
            .await
            .unwrap();
    }
    let g = ConsumerGroup("g".into());
    log.join(&g, &consumer(), 0).await.unwrap();
    let end = log.end(0).await.unwrap();
    log.commit(&g, &consumer(), 0, end).await.unwrap();
    root.trim(src_physical(root, 0).await, Duration::ZERO, u32::MAX, None)
        .await
        .unwrap()
        .expect("the trim lock is always acquired in one process")
}

/// ~5 MB appended, consumed and trimmed: `vacuum` gives the freed pages back, so the file (and
/// `physical_bytes`) shrinks by at least half.
#[tokio::test]
async fn trim_shrinks_the_file_after_vacuum() {
    let (_dir, root) = fresh(1).await;
    let log = open(&root).await;
    let mut lsn = 1;
    let trimmed = append_consume_trim(&root, &*log, 50, 100, &mut lsn).await;
    assert_eq!(trimmed.batches, 50);
    assert!(trimmed.bytes > 5_000_000, "{trimmed:?}");
    let (bytes, disk) = (root.physical_bytes().await.unwrap(), on_disk(&root));
    assert!(bytes > 5_000_000 && disk > 5_000_000, "{bytes} {disk}");

    assert!(root.vacuum().await.unwrap());
    let (after, disk_after) = (root.physical_bytes().await.unwrap(), on_disk(&root));
    eprintln!("physical_bytes {bytes} -> {after}, on disk {disk} -> {disk_after}");
    assert!(after * 2 <= bytes, "physical_bytes {bytes} -> {after}");
    assert!(disk_after * 2 <= disk, "on disk {disk} -> {disk_after}");
    // The log is intact: it appends and reads on from the trimmed start.
    let end = log.end(0).await.unwrap();
    log.append(&writer("reader:src"), 0, padded(1, 10, &mut lsn))
        .await
        .unwrap();
    assert_eq!(log.read(0, end, 10).await.unwrap()[0].offset, end);
}

/// Decision E1: 20 cycles of ~1 MB appended, committed, trimmed and vacuumed. Freed pages are
/// reused or given back, never accumulated: the file and its `-wal` after cycle 20 are at most
/// 1.5 times their size after cycle 5.
#[tokio::test]
async fn steady_retention_keeps_the_file_bounded() {
    let (_dir, root) = fresh(1).await;
    let log = open(&root).await;
    let mut lsn = 1;
    let mut after_five = 0;
    for cycle in 1..=20 {
        let trimmed = append_consume_trim(&root, &*log, 10, 100, &mut lsn).await;
        assert_eq!(trimmed.batches, 10, "cycle {cycle}");
        let pages = page_count(&root).await;
        assert!(root.vacuum().await.unwrap());
        // The vacuum itself gives the trimmed pages back (without it the cycles above would
        // still stay bounded, by reusing free pages).
        let vacuumed = page_count(&root).await;
        assert!(
            vacuumed < pages,
            "cycle {cycle}: {pages} pages before the vacuum, {vacuumed} after"
        );
        let disk = on_disk(&root);
        if cycle == 5 {
            after_five = disk;
        }
        if cycle == 20 {
            eprintln!("{after_five} bytes on disk after cycle 5, {disk} after cycle 20");
            assert!(
                disk * 2 <= after_five * 3,
                "{disk} bytes after cycle 20, {after_five} after cycle 5"
            );
        }
    }
}

/// `forget_group` writes its audit record in its own transaction: when the record cannot be
/// written, nothing is forgotten; once it can, the group is forgotten with exactly one record.
#[tokio::test]
async fn forget_group_writes_its_audit_record_atomically() {
    let (_dir, root) = fresh(1).await;
    let log = open(&root).await;
    let mut lsn = 1;
    log.append(&writer("reader:src"), 0, padded(10, 10, &mut lsn))
        .await
        .unwrap();
    let g = ConsumerGroup("g".into());
    log.join(&g, &consumer(), 0).await.unwrap();
    log.commit(&g, &consumer(), 0, Offset(4)).await.unwrap();
    root.raise_floors(
        "g",
        &[FloorRaise {
            group: "g".into(),
            partition: 0,
            to: Offset(6),
            reason: LimitKind::Messages,
        }],
    )
    .await
    .unwrap()
    .unwrap();
    root.mark_orphans(&BTreeSet::from(["g".to_owned()]), &BTreeSet::new())
        .await
        .unwrap();
    sqlx::query(
        "CREATE TRIGGER refuse_audit BEFORE INSERT ON audit \
         BEGIN SELECT RAISE(ABORT, 'audit refused'); END",
    )
    .execute(root.db().writer())
    .await
    .unwrap();

    let refused = root.forget_group("g", ForgetBy::Grace).await;
    assert!(matches!(refused, Err(LogError::Backend(_))), "{refused:?}");
    assert_eq!(log.committed(&g, 0).await.unwrap(), Some(Offset(4)));
    assert!(log.floor(&g, 0).await.unwrap().is_some());
    assert_eq!(root.orphans().await.unwrap().len(), 1);
    assert!(audit_rows(&root).await.is_empty());

    sqlx::query("DROP TRIGGER refuse_audit")
        .execute(root.db().writer())
        .await
        .unwrap();
    assert_eq!(root.forget_group("g", ForgetBy::Grace).await.unwrap(), 1);
    assert_eq!(log.committed(&g, 0).await.unwrap(), None);
    assert!(log.floor(&g, 0).await.unwrap().is_none());
    assert!(root.orphans().await.unwrap().is_empty());
    let rows = audit_rows(&root).await;
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0].action, FORGET_GROUP_ACTION);
    assert_eq!(rows[0].resource, "pipeline:g");
    assert_eq!(rows[0].params["entries"], 4, "{:?}", rows[0].params);
}

/// After a trim, `usage` and `oldest_batches` report from the first retained batch: a group
/// caught up with a fully trimmed partition has no backlog, and a `from` below the start lists
/// retained batches only.
#[tokio::test]
async fn backlog_probes_start_at_the_log_start() {
    let (_dir, root) = fresh(1).await;
    let log = open(&root).await;
    let mut lsn = 1;
    for _ in 0..20 {
        log.append(&writer("reader:src"), 0, padded(5, 10, &mut lsn))
            .await
            .unwrap();
    }
    let g = ConsumerGroup("g".into());
    log.join(&g, &consumer(), 0).await.unwrap();
    log.commit(&g, &consumer(), 0, Offset(52)).await.unwrap();
    let physical = src_physical(&root, 0).await;
    let trimmed = root
        .trim(physical, Duration::ZERO, u32::MAX, None)
        .await
        .unwrap()
        .unwrap();
    assert_eq!((trimmed.batches, trimmed.start), (10, Offset(50)));

    let usage = root.usage().await.unwrap();
    let group = &usage.groups[0];
    assert_eq!(group.entries, 48);
    assert!(group.oldest.is_some());
    let spans = root.oldest_batches(SRC, 0, Offset(3), 100).await.unwrap();
    assert_eq!(spans.len(), 10);
    assert_eq!(spans[0].start, Offset(50));
    let spans = root.oldest_batches(SRC, 0, Offset(52), 1).await.unwrap();
    assert_eq!(spans[0].start, Offset(50), "the batch containing 52");

    log.commit(&g, &consumer(), 0, Offset(100)).await.unwrap();
    let trimmed = root
        .trim(physical, Duration::ZERO, u32::MAX, None)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(trimmed.start, Offset(100));
    let usage = root.usage().await.unwrap();
    let group = &usage.groups[0];
    assert_eq!((group.entries, group.bytes, group.oldest), (0, 0, None));
    assert!(
        root.oldest_batches(SRC, 0, Offset(0), 10)
            .await
            .unwrap()
            .is_empty()
    );
}

// ---------------------------------------------------------------------------------------------
// Replays.
// ---------------------------------------------------------------------------------------------

impl Dirs {
    async fn replays(&self, partitions: u32) -> ReplayFixture {
        self.replays_and_db(partitions).await.0
    }

    async fn replays_and_db(&self, partitions: u32) -> (ReplayFixture, SqliteDb) {
        let log = self.log(partitions).await;
        let db = log.db().clone();
        let fixture = ReplayFixture {
            log: log.open(&SourceId::from(replay_c::SOURCE)).await.unwrap(),
            store: Arc::new(SqliteReplays::new(db.clone())),
            root: Arc::new(log),
        };
        (fixture, db)
    }
}

// `create_spans_the_shared_end` does not apply (S12): a SQLite log's shared range is empty.
conformance!(
    replay_c, replays:
    create_records_the_replay_and_holds_its_ranges,
    ids_differ_between_databases,
    create_replay_on_trimmed_range_rolls_back,
    create_holds_every_range_or_none,
    create_refuses_bad_ranges,
    create_races_trim,
    terminal_transition_stores_cursors_and_releases,
    pending_replays_can_be_cancelled_or_failed,
    cancel_finished_replay_is_an_error,
    of_two_cancels_one_gets_the_ended_replay,
    store_writes_are_epoch_fenced,
    the_last_run_counts_after_an_end,
    losses_are_kept_through_takeovers_and_ends,
    a_waiting_reason_ends_with_its_run,
    finish_needs_a_failure_exactly_when_failed,
    claims_respect_the_limit,
    racing_claims_respect_the_limit,
    list_filters_by_pipeline_and_state,
    release_ended_deletes_late_rows_only,
    release_ended_races_create,
    forgetting_a_pipeline_fails_its_replays,
);

/// Another process on the file (a `walle replay` command beside `walle run`) froze inside a write
/// and holds the file's only write lock, which nothing takes from it. The runner's write waits for
/// the busy timeout, then fails with an error that is retried, and nothing of it is stored. Once
/// the lock is free it goes through.
#[tokio::test]
async fn a_replay_write_beside_a_frozen_process_fails_and_can_be_retried() {
    let dirs = Dirs::default();
    let (f, db) = dirs.replays_and_db(2).await;
    let replay = f.two_partitions().await;
    let claimed = f.store.claim_running(&replay.id, 1, 1).await.unwrap();
    let url = SqliteUrl {
        path: db.path().to_owned(),
    };
    let other = open_db(&url, false).await;
    let frozen = other.writer().begin_with("BEGIN IMMEDIATE").await.unwrap();

    let finish = async || {
        let completed = ReplayState::Completed;
        f.store.finish(&replay.id, 1, completed, None).await
    };
    let waited = Instant::now();
    let refused = finish().await;
    assert!(
        matches!(refused, Err(ReplayError::Backend(_))),
        "{refused:?}"
    );
    assert!(waited.elapsed() >= Duration::from_secs(4), "it waits first");
    let stored = f.store.get(&replay.id).await.unwrap();
    assert_eq!(stored, Some(claimed), "reads go on; it has not ended");
    frozen.rollback().await.unwrap();
    assert_eq!(finish().await.unwrap().state, ReplayState::Completed);
}

async fn corrupt_keys(db: &SqliteDb, id: &ReplayId, json: &str) {
    sqlx::query("UPDATE replays SET keys = ?2 WHERE id = ?1")
        .bind(&id.0)
        .bind(json)
        .execute(db.writer())
        .await
        .unwrap();
}

#[tokio::test]
async fn undecodable_keys_are_not_quoted() {
    let dirs = Dirs::default();
    let (f, db) = dirs.replays_and_db(2).await;
    let corrupt = async |id: &ReplayId, json| corrupt_keys(&db, id, json).await;
    replay_c::undecodable_keys_are_not_quoted(&f, corrupt).await;
}

#[tokio::test]
async fn undecodable_keys_do_not_hold_the_log() {
    let dirs = Dirs::default();
    let (f, db) = dirs.replays_and_db(2).await;
    let corrupt = async |id: &ReplayId, json| corrupt_keys(&db, id, json).await;
    replay_c::undecodable_keys_do_not_hold_the_log(&f, corrupt).await;
}

#[tokio::test]
async fn ending_removes_floors_and_orphan_records() {
    let dirs = Dirs::default();
    let (f, db) = dirs.replays_and_db(2).await;
    replay_c::ending_removes_floors_and_orphan_records(&f, async |group, p, at| {
        sqlx::query(
            "INSERT INTO log_floors (grp, partition, floor_offset, raised_at, reason) \
             VALUES (?1, ?2, ?3, 0, 'max_bytes')",
        )
        .bind(&group.0)
        .bind(p)
        .bind(at.0 as i64)
        .execute(db.writer())
        .await
        .unwrap();
    })
    .await;
}

#[tokio::test]
async fn replay_run_all() {
    let dirs = Dirs::default();
    replay_c::run_all(async |n| dirs.replays(n).await).await;
}

// ---------------------------------------------------------------------------------------------
// Parking (DLQ) and backfills.
// ---------------------------------------------------------------------------------------------

impl Dirs {
    async fn parking(&self) -> SqliteParking {
        SqliteParking::new(self.db().await)
    }

    /// A log (two partitions), as namespace [`SRC`]'s view, and a parking store on its file.
    async fn parking_pair(&self) -> (Arc<dyn LogStore>, SqliteParking) {
        let log = self.log(2).await;
        let parking = SqliteParking::new(log.db().clone());
        (open(&log).await, parking)
    }

    async fn backfills(&self) -> SqliteBackfills {
        SqliteBackfills::new(self.db().await)
    }
}

macro_rules! fenced {
    ($($check:ident),+ $(,)?) => {$(
        #[tokio::test]
        async fn $check() {
            let dirs = Dirs::default();
            park_c::$check(async || dirs.parking_pair().await).await;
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

store_conformance!(
    park_c, parking:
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
async fn parking_run_all() {
    let dirs = Dirs::default();
    park_c::run_all(async || dirs.parking().await).await;
}

fn parked_entry(partition: u32, offset: u64) -> NewParked {
    NewParked {
        partition,
        log_offset: Offset(offset),
        group_key: bytes::Bytes::from_static(b"k"),
        change: walle_testkit::change("src", offset, offset as i64),
        status: ParkedStatus::Retrying,
        attempts: 1,
        next_attempt_at: None,
        last_error: None,
        error_info: Default::default(),
    }
}

fn every_parked() -> ParkedFilter {
    ParkedFilter {
        status: None,
        partition: None,
        after: None,
        limit: usize::MAX,
    }
}

/// A batch the store rejects part-way (the second entry's offset does not fit `INTEGER`, after
/// the first was inserted) stores nothing.
#[tokio::test]
async fn park_is_all_or_nothing() {
    let dirs = Dirs::default();
    let store = dirs.parking().await;
    let result = store
        .park(
            "p",
            vec![
                parked_entry(0, 1),
                parked_entry(0, u64::MAX),
                parked_entry(0, 3),
            ],
            0,
            None,
        )
        .await;
    let err = result.expect_err("an offset beyond i64 must fail the batch");
    assert!(err.to_string().contains("exceeds i64"), "{err}");
    assert!(store.list("p", every_parked()).await.unwrap().is_empty());
    assert_eq!(store.usage("p").await.unwrap().messages, 0);

    // The store still works afterwards.
    store
        .park("p", vec![parked_entry(0, 1)], 0, None)
        .await
        .unwrap();
    assert_eq!(store.list("p", every_parked()).await.unwrap().len(), 1);
}

/// Two `purge_oldest` racing on one pipeline delete exactly what one would have.
#[tokio::test]
async fn concurrent_purges_do_not_over_delete() {
    const N: u64 = 40;
    let dirs = Dirs::default();
    let store = dirs.parking().await;
    for round in 0..10 {
        let pipeline = format!("p{round}");
        let batch = (0..N).map(|o| parked_entry((o % 4) as u32, o)).collect();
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

/// `finish_redelivery` racing an operator's `remove` of the same ids never errors and leaves
/// neither the record nor the ids behind; each id is deleted once.
#[tokio::test]
async fn finish_redelivery_races_remove_atomically() {
    let dirs = Dirs::default();
    let store = dirs.parking().await;
    for round in 0..20u64 {
        let pipeline = format!("p{round}");
        let batch = (0..5).map(|o| parked_entry(0, o)).collect();
        store.park(&pipeline, batch, 0, None).await.unwrap();
        let ids: Vec<_> = store
            .list(&pipeline, every_parked())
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
                .list(&pipeline, every_parked())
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
async fn concurrent_begins_record_exactly_one() {
    let dirs = Dirs::default();
    let store = Arc::new(dirs.parking().await);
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

fn parking_fence(epoch: u64) -> OwnerFence {
    OwnerFence {
        group: ConsumerGroup("p".into()),
        partition: 0,
        epoch,
    }
}

/// A fenced park racing an in-flight claim from another handle on the file (an open `BEGIN
/// IMMEDIATE` transaction that has recorded the new epoch, as the claim's upsert does) waits for
/// it (busy timeout), then sees the new epoch: `Fenced`, nothing stored. Had the claim rolled
/// back, the park goes through.
#[tokio::test]
async fn fenced_park_waits_for_an_in_flight_claim_and_sees_it() {
    let (dir, root) = fresh(1).await;
    let parking = Arc::new(SqliteParking::new(root.db().clone()));
    let log = open(&root).await;
    let group = ConsumerGroup("p".into());
    log.claim(&group, &consumer_at(5), 0).await.unwrap();
    // A second handle on the file: another process, as far as SQLite is concerned.
    let other = open_db(&url_in(&dir), false).await;

    for commit in [false, true] {
        let mut claim = other.writer().begin_with("BEGIN IMMEDIATE").await.unwrap();
        sqlx::query(
            "UPDATE consumer_offsets SET epoch = 6, member = 'm6' \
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
                    .park(
                        "p",
                        vec![parked_entry(0, offset)],
                        0,
                        Some(&parking_fence(5)),
                    )
                    .await
            }
        });
        tokio::time::sleep(Duration::from_millis(300)).await;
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
    let stored = parking.list("p", every_parked()).await.unwrap();
    assert_eq!(stored.len(), 1, "only the park after the rolled-back claim");
    assert_eq!(stored[0].log_offset, Offset(1));
}

fn consumer_at(epoch: u64) -> ConsumerLease {
    ConsumerLease {
        member: format!("m{epoch}"),
        epoch,
    }
}

store_conformance!(
    backfill_c, backfills:
    create_assigns_increasing_ids_and_pending,
    create_initial_is_idempotent_per_key,
    transitions_follow_the_state_machine,
    chunk_done_accumulates_and_last_completes,
    list_filters_by_source_and_state,
    cancel_wins_over_a_later_chunk_done,
    note_error_records_until_the_next_chunk,
    start_records_the_plan_once,
    chunk_done_per_range_completes_only_when_all_ranges_are_settled,
    requeue_keeps_the_higher_attempts_and_cap_gives_up,
    followups_survive_a_reload,
    gave_up_keys_are_kept_bounded_and_counted,
    chunk_done_on_a_terminal_backfill_is_invalid_transition,
    record_key_fills_only_unset_key_columns,
    start_refuses_an_empty_plan,
    record_throttle_upserts_per_source_only_on_change,
);

#[tokio::test]
async fn backfills_run_all() {
    let dirs = Dirs::default();
    backfill_c::run_all(async || dirs.backfills().await).await;
}

fn backfill_spec() -> NewBackfill {
    NewBackfill {
        source_id: SourceId::from("s"),
        namespace: "public".into(),
        table: "t".into(),
        filter: None,
        pipelines: None,
        initial: None,
        key: None,
        parallelism: None,
    }
}

/// Concurrent `create_initial` calls for one key create the tables exactly once.
#[tokio::test]
async fn concurrent_create_initial_creates_once() {
    let dirs = Dirs::default();
    let store = Arc::new(dirs.backfills().await);
    let src = SourceId::from("s");
    let mut tasks = Vec::new();
    for _ in 0..8 {
        let store = store.clone();
        let src = src.clone();
        tasks.push(tokio::spawn(async move {
            store
                .create_initial(
                    &src,
                    "source",
                    None,
                    vec![("public".into(), "a".into()), ("public".into(), "b".into())],
                )
                .await
                .unwrap()
                .len()
        }));
    }
    let mut created = 0;
    for t in tasks {
        created += t.await.unwrap();
    }
    assert_eq!(created, 2);
    assert_eq!(store.list(Some(&src), &[]).await.unwrap().len(), 2);
}

/// Racing `cancel` and `chunk_done` leave one consistent outcome: either the chunk landed before
/// the cancel, or it was refused and the counts are unchanged.
#[tokio::test]
async fn cancel_races_chunk_done_consistently() {
    let dirs = Dirs::default();
    let store = Arc::new(dirs.backfills().await);
    for _ in 0..20 {
        let b = store.create(backfill_spec()).await.unwrap();
        store
            .start(
                &b.id,
                None,
                StartPlan {
                    key_source: KeySource::PrimaryKey,
                    key_columns: Vec::new(),
                    ranges: vec![RangeSpec {
                        no: 0,
                        lo: None,
                        hi: None,
                    }],
                },
                None,
            )
            .await
            .unwrap();
        let (s1, s2, id) = (store.clone(), store.clone(), b.id.clone());
        let chunk = tokio::spawn(async move {
            s1.chunk_done(
                &id,
                0,
                ChunkDone {
                    cursor: Some(vec![Some("1".into())]),
                    rows: 3,
                    evicted: 0,
                    last: false,
                    requeue: Vec::new(),
                    settled: Vec::new(),
                    gave_up: 0,
                    gave_up_keys: Vec::new(),
                },
                None,
            )
            .await
            .is_ok()
        });
        let id = b.id.clone();
        let cancel = tokio::spawn(async move { s2.cancel(&id).await });
        let landed = chunk.await.unwrap();
        cancel
            .await
            .unwrap()
            .expect("cancel from Running always succeeds");
        let now = store.get(&b.id).await.unwrap().unwrap();
        assert_eq!(now.state, BackfillState::Cancelled);
        assert_eq!(now.rows, if landed { 3 } else { 0 });
        assert_eq!(now.chunks, u64::from(landed));
    }
}

/// The fence checks against the file's `writer_epochs`, where epochs are recorded the way a
/// reader's fence records them (an empty append to the log).
macro_rules! fenced_backfills {
    ($($check:ident),+ $(,)?) => {$(
        #[tokio::test]
        async fn $check() {
            let dirs = Dirs::default();
            let db = Mutex::new(None::<SqliteDb>);
            backfill_c::$check(
                async || {
                    let fresh = dirs.db().await;
                    *db.lock().unwrap() = Some(fresh.clone());
                    SqliteBackfills::new(fresh)
                },
                async |_: &SqliteBackfills, writer: &str, epoch: u64| {
                    let fresh = db.lock().unwrap().clone().expect("a store was made");
                    let log = SqliteLog::open(fresh, 1).await.expect("log");
                    let lease = WriterLease {
                        writer: writer.into(),
                        epoch,
                    };
                    open(&log)
                        .await
                        .append(&lease, 0, Vec::new())
                        .await
                        .expect("fence");
                },
            )
            .await;
        }
    )+};
}

fenced_backfills!(
    fenced_fail_is_refused_once_a_newer_epoch_is_recorded,
    stale_progress_is_refused_after_a_takeover,
    stale_writes_are_refused_after_a_takeover,
);

/// A `chunk_done` that waits for a takeover in flight in another handle on the file (an open
/// `BEGIN IMMEDIATE` transaction that has recorded the new epoch) sees it: `Fenced`, nothing
/// changed. Had the takeover rolled back, the chunk is recorded.
#[tokio::test]
async fn chunk_done_waits_for_an_in_flight_takeover_and_sees_it() {
    let (dir, root) = fresh(1).await;
    let store = Arc::new(SqliteBackfills::new(root.db().clone()));
    let old = WriterLease {
        writer: "backfill:s".into(),
        epoch: 4,
    };
    let b = store.create(backfill_spec()).await.unwrap();
    let plan = StartPlan {
        key_source: KeySource::PrimaryKey,
        key_columns: Vec::new(),
        ranges: vec![RangeSpec {
            no: 0,
            lo: None,
            hi: None,
        }],
    };
    store.start(&b.id, None, plan, Some(&old)).await.unwrap();
    // A second handle on the file: another process, as far as SQLite is concerned.
    let other = open_db(&url_in(&dir), false).await;

    for (commit, key) in [(false, "1"), (true, "2")] {
        let before = store.get(&b.id).await.unwrap().unwrap();
        let mut takeover = other.writer().begin_with("BEGIN IMMEDIATE").await.unwrap();
        sqlx::query("INSERT INTO writer_epochs (writer, epoch) VALUES ('backfill:s', 5)")
            .execute(&mut *takeover)
            .await
            .unwrap();
        let late = tokio::spawn({
            let (store, id, old) = (store.clone(), b.id.clone(), old.clone());
            async move {
                let done = ChunkDone {
                    cursor: Some(vec![Some(key.into())]),
                    rows: 3,
                    evicted: 0,
                    last: false,
                    requeue: Vec::new(),
                    settled: Vec::new(),
                    gave_up: 0,
                    gave_up_keys: Vec::new(),
                };
                store.chunk_done(&id, 0, done, Some(&old)).await
            }
        });
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert!(!late.is_finished(), "the chunk waits for the takeover");
        if commit {
            takeover.commit().await.unwrap();
            let r = late.await.unwrap();
            assert!(
                matches!(&r, Err(BackfillError::Fenced { epoch: 4, .. })),
                "{r:?}"
            );
            assert_eq!(store.get(&b.id).await.unwrap().unwrap(), before);
        } else {
            takeover.rollback().await.unwrap();
            let recorded = late.await.unwrap().unwrap();
            assert_eq!(recorded.cursor, Some(vec![Some("1".to_string())]));
        }
    }
}

/// What `due` must return, computed from every entry of `partition` (the trait's definition).
fn due_model(
    all: &[Parked],
    partition: u32,
    now: i64,
    blocking: Blocking,
    max_keys: usize,
    run_len: usize,
    max_total: usize,
) -> Vec<Vec<i64>> {
    use std::collections::BTreeMap;
    let counts =
        |e: &&Parked| blocking == Blocking::DeadBlocks || e.status == ParkedStatus::Retrying;
    let due = |e: &Parked| {
        e.status == ParkedStatus::Retrying && e.next_attempt_at.is_none_or(|at| at <= now)
    };
    let mut keys: BTreeMap<&[u8], Vec<&Parked>> = BTreeMap::new();
    for e in all
        .iter()
        .filter(|e| e.partition == partition)
        .filter(counts)
    {
        keys.entry(&e.group_key[..]).or_default().push(e);
    }
    let mut runs: Vec<(u64, Vec<i64>)> = keys
        .into_values()
        .filter_map(|mut entries| {
            entries.sort_by_key(|e| e.log_offset);
            let run: Vec<i64> = entries
                .iter()
                .take_while(|e| due(e))
                .take(run_len)
                .map(|e| e.id)
                .collect();
            (!run.is_empty()).then(|| (entries[0].log_offset.0, run))
        })
        .collect();
    runs.sort_by_key(|(head, _)| *head);
    let mut budget = max_total;
    let mut out = Vec::new();
    for (_, mut run) in runs.into_iter().take(max_keys) {
        if budget == 0 {
            break;
        }
        run.truncate(budget);
        budget -= run.len();
        out.push(run);
    }
    out
}

/// `due` on a partition of many keys with many entries each (and noise in another partition and
/// pipeline): only key heads start runs, keys come in head order (which here is the reverse of key
/// order), and the key cap, the per-key cap and the total budget hold, under both blockings.
/// Heads that are not due, dead heads, dead entries mid-run and not-yet-due entries mid-run are
/// all present.
#[tokio::test]
async fn due_over_many_keys_returns_heads_in_order_within_caps() {
    const KEYS: u64 = 60;
    const ROWS: u64 = 25;
    let dirs = Dirs::default();
    let store = dirs.parking().await;
    let now = 1_000;
    let mut batch = Vec::new();
    for i in 0..KEYS {
        for row in 0..ROWS {
            // Head offsets descend as the key ascends.
            let offset = row * KEYS + (KEYS - 1 - i);
            let mut e = NewParked {
                group_key: bytes::Bytes::from(format!("key-{i:03}")),
                ..parked_entry(0, offset)
            };
            if row == 0 && i % 7 == 0 {
                e.next_attempt_at = Some(now + 1); // head not due yet
            }
            if row == 0 && i % 11 == 1 {
                e.status = ParkedStatus::Dead; // a dead head
            }
            if row == 3 && i % 5 == 0 {
                e.status = ParkedStatus::Dead; // a dead entry mid-run
            }
            if row == 9 && i % 4 == 0 {
                e.next_attempt_at = Some(now + 1); // not due mid-run
            }
            batch.push(e);
        }
    }
    batch.extend((0..30).map(|o| parked_entry(1, o)));
    store.park("p", batch, 0, None).await.unwrap();
    store
        .park("q", (0..30).map(|o| parked_entry(0, o)).collect(), 0, None)
        .await
        .unwrap();
    let all = store.list("p", every_parked()).await.unwrap();
    assert_eq!(all.len() as u64, KEYS * ROWS + 30);

    for blocking in [Blocking::DeadBlocks, Blocking::DeadSkips] {
        for (max_keys, run_len, max_total) in [
            (usize::MAX, usize::MAX, usize::MAX),
            (10, 5, 1_000),
            (100, 4, 37),
            (5, 100, 1_000),
            (60, 1, 60),
        ] {
            let runs = store
                .due("p", 0, now, blocking, max_keys, run_len, max_total)
                .await
                .unwrap();
            let got: Vec<Vec<i64>> = runs
                .iter()
                .map(|run| run.iter().map(|e| e.id).collect())
                .collect();
            let case = format!("{blocking:?} keys {max_keys} run {run_len} total {max_total}");
            assert_eq!(
                got,
                due_model(&all, 0, now, blocking, max_keys, run_len, max_total),
                "{case}"
            );
            assert!(!got.is_empty(), "{case}");
            // Spelled out: one run per key, starting at the key's head, keys in head order.
            let mut keys = std::collections::HashSet::new();
            let mut last_head = None;
            for run in &runs {
                let head = &run[0];
                assert!(keys.insert(head.group_key.clone()), "{case}: a key twice");
                let lowest = all
                    .iter()
                    .filter(|e| e.partition == 0 && e.group_key == head.group_key)
                    .filter(|e| {
                        blocking == Blocking::DeadBlocks || e.status == ParkedStatus::Retrying
                    })
                    .map(|e| e.log_offset)
                    .min();
                assert_eq!(Some(head.log_offset), lowest, "{case}: not the key's head");
                assert!(last_head < Some(head.log_offset), "{case}: head order");
                last_head = Some(head.log_offset);
                assert!(run.len() <= run_len, "{case}");
                assert!(run.iter().all(|e| e.group_key == head.group_key), "{case}");
            }
            assert!(runs.len() <= max_keys, "{case}");
            assert!(
                runs.iter().map(Vec::len).sum::<usize>() <= max_total,
                "{case}"
            );
        }
    }
}
