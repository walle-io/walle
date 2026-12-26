//! `LogRetention` on `PgLog` against a real Postgres (`WALLE_TEST_PG`, default 17): the
//! conformance suite, and what only a shared database can show (trims of two processes, trims
//! racing appends and joins, `VACUUM`). Run with
//! `cargo test -p walle-log-sql --test retention_postgres -- --ignored`.
//!
//! Each log is used through namespace `src`'s view; retention takes physical partitions
//! (`src`'s partition `i` is physical `partitions + i` in a fresh log).

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use sqlx::Connection;
use walle_core::audit::{AuditEvent, AuditFilter, AuditStore};
use walle_core::log::{
    ConsumerGroup, ConsumerLease, LogError, LogNamespaces, LogStore, Offset, WriterLease,
};
use walle_core::retention::{ForgetBy, LogRetention, Trimmed};
use walle_core::{Change, SourceId};
use walle_log_sql::testing::seed_shared_range;
use walle_log_sql::{PgAudit, PgLog, VACUUM_LOCK_CLASS};
use walle_testkit::pg::PgContainer;
use walle_testkit::retention_conformance as c;

static NEXT_DB: AtomicUsize = AtomicUsize::new(0);

async fn fresh_url(pg: &PgContainer) -> String {
    let name = format!("retention_{}", NEXT_DB.fetch_add(1, Ordering::Relaxed));
    pg.create_db(&name).await;
    pg.url(&name)
}

/// The log at `url`, opened with `partitions`, and its view of namespace `src`.
async fn handle(url: &str, partitions: u32) -> (Arc<PgLog>, Arc<dyn LogStore>) {
    let log = Arc::new(
        PgLog::connect(url, partitions)
            .await
            .expect("connect PgLog"),
    );
    let view = log.open(&SourceId::from("src")).await.expect("open src");
    (log, view)
}

/// A fresh log as a retention root and a view.
async fn rooted(pg: &PgContainer, partitions: u32) -> (Arc<PgLog>, Arc<dyn LogStore>) {
    handle(&fresh_url(pg).await, partitions).await
}

/// A fresh log whose frozen shared range holds `entries`, each appended before 0017 by
/// `reader:<source>` as one batch, then upgraded by `connect`.
async fn seeded(pg: &PgContainer, partitions: u32, entries: Vec<(u32, Change)>) -> Arc<PgLog> {
    let url = fresh_url(pg).await;
    let appends: Vec<(String, u32, Vec<Change>)> = entries
        .into_iter()
        .map(|(p, c)| (format!("reader:{}", c.source_id), p, vec![c]))
        .collect();
    seed_shared_range(&url, partitions, &appends)
        .await
        .expect("seed the shared range");
    Arc::new(
        PgLog::connect(&url, partitions)
            .await
            .expect("connect PgLog"),
    )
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

/// `src`'s physical partition `i`.
async fn src_physical(log: &PgLog, i: u32) -> u32 {
    log.namespaces()
        .await
        .unwrap()
        .into_iter()
        .find(|ns| ns.id == "src")
        .expect("src exists")
        .physical(i)
}

macro_rules! conformance {
    ($($check:ident),+ $(,)?) => {$(
        #[tokio::test]
        #[ignore = "needs Docker"]
        async fn $check() {
            let pg = PgContainer::start().await;
            c::$check(async |n| rooted(&pg, n).await).await;
        }
    )+};
}

conformance!(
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

macro_rules! namespaces {
    ($($check:ident),+ $(,)?) => {$(
        #[tokio::test]
        #[ignore = "needs Docker"]
        async fn $check() {
            let pg = PgContainer::start().await;
            c::$check(async |n, shared| seeded(&pg, n, shared).await).await;
        }
    )+};
}

namespaces!(
    namespace_trim_is_bounded_by_its_own_groups,
    shared_trim_waits_for_every_group,
    unconsumed_namespace_trims_to_the_given_bound,
    usage_splits_the_shared_remainder,
    replay_holds_ignore_other_namespaces,
);

#[tokio::test]
#[ignore = "needs Docker"]
async fn unadopted_group_holds_every_namespace() {
    let pg = PgContainer::start().await;
    c::unadopted_group_holds_every_namespace(
        async |n, shared| seeded(&pg, n, shared).await,
        unadopt,
    )
    .await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn unadopted_group_below_the_shared_end_holds_it() {
    let pg = PgContainer::start().await;
    c::unadopted_group_below_the_shared_end_holds_it(
        async |n, shared| seeded(&pg, n, shared).await,
        unadopt,
    )
    .await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn replay_holds_span_the_shared_range() {
    let pg = PgContainer::start().await;
    c::replay_holds_span_the_shared_range(async |n, shared| seeded(&pg, n, shared).await, unadopt)
        .await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn replay_holds_stop_at_keep() {
    let pg = PgContainer::start().await;
    c::replay_holds_stop_at_keep(async |n| rooted(&pg, n).await, set_append_time).await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn replay_holds_find_the_first_young_batch() {
    let pg = PgContainer::start().await;
    c::replay_holds_find_the_first_young_batch(async |n| rooted(&pg, n).await, set_append_time)
        .await;
}

/// Set when the batch of physical partition `physical` starting at `start` was appended.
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
async fn run_namespaces() {
    let pg = PgContainer::start().await;
    c::run_namespaces(async |n, shared| seeded(&pg, n, shared).await, unadopt).await;
}

/// The audit rows in `walle.audit`, oldest first, read through the audit store.
async fn audit_rows(root: &PgLog) -> Vec<AuditEvent> {
    let audit = PgAudit::from_pool(root.read_pool().clone()).await.unwrap();
    let mut rows = audit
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
#[ignore = "needs Docker"]
async fn forget_group_writes_one_audit_row() {
    let pg = PgContainer::start().await;
    c::forget_group_writes_one_audit_row(async |n| rooted(&pg, n).await, audit_rows).await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn run_all() {
    let pg = PgContainer::start().await;
    c::run_all(async |n| rooted(&pg, n).await).await;
}

fn writer() -> WriterLease {
    WriterLease {
        writer: "reader:src".into(),
        epoch: 1,
    }
}

fn consumer() -> ConsumerLease {
    ConsumerLease {
        member: "m".into(),
        epoch: 1,
    }
}

fn batch(n: u64, lsn: &mut u64) -> Vec<walle_core::Change> {
    let changes = (0..n)
        .map(|i| walle_testkit::change("src", *lsn + i, i as i64))
        .collect();
    *lsn += n;
    changes
}

/// The log start of `src`'s partition `partition`.
async fn start(root: &PgLog, partition: u32) -> Offset {
    let physical = src_physical(root, partition).await;
    root.usage()
        .await
        .unwrap()
        .partitions
        .into_iter()
        .find(|p| p.physical == physical)
        .expect("listed")
        .start
}

async fn dead_tuples(root: &PgLog) -> i64 {
    sqlx::query_scalar(
        "SELECT n_dead_tup FROM pg_stat_user_tables \
         WHERE schemaname = 'walle' AND relname = 'log_batches'",
    )
    .fetch_one(root.read_pool())
    .await
    .unwrap()
}

/// Poll `dead_tuples` until `done` holds (statistics reach the views asynchronously).
async fn wait_for_dead_tuples(root: &PgLog, done: impl Fn(i64) -> bool) -> i64 {
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let dead = dead_tuples(root).await;
        if done(dead) || Instant::now() > deadline {
            return dead;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// Two concurrent vacuums on two handles: one runs and the other is turned away, or they run
/// one after the other. A trim leaves dead tuples, and a vacuum clears them.
#[tokio::test]
#[ignore = "needs Docker"]
async fn vacuum_runs_and_is_exclusive() {
    let pg = PgContainer::start().await;
    let url = fresh_url(&pg).await;
    let (one, one_log) = handle(&url, 1).await;
    let (two, _) = handle(&url, 1).await;
    for _ in 0..5 {
        let (a, b) = tokio::join!(one.vacuum(), two.vacuum());
        let (a, b) = (a.unwrap(), b.unwrap());
        assert!(a || b, "neither vacuum ran");
    }

    // Another process holding the vacuum lock: `vacuum` is turned away, and the connection it
    // used goes back to the pool in working order.
    let mut holder = sqlx::PgConnection::connect(&url).await.unwrap();
    let held: bool = sqlx::query_scalar("SELECT pg_try_advisory_lock($1)")
        .bind(VACUUM_LOCK_CLASS)
        .fetch_one(&mut holder)
        .await
        .unwrap();
    assert!(held);
    for _ in 0..3 {
        assert!(
            !one.vacuum().await.unwrap(),
            "vacuum ran while the lock was held"
        );
    }
    one.usage().await.unwrap();
    assert!(one_log.read(0, Offset(0), 1).await.unwrap().is_empty());
    let released: bool = sqlx::query_scalar("SELECT pg_advisory_unlock($1)")
        .bind(VACUUM_LOCK_CLASS)
        .fetch_one(&mut holder)
        .await
        .unwrap();
    assert!(released);
    assert!(
        one.vacuum().await.unwrap(),
        "vacuum turned away after the lock was released"
    );

    let mut lsn = 1;
    for _ in 0..50 {
        one_log
            .append(&writer(), 0, batch(2, &mut lsn))
            .await
            .unwrap();
    }
    let g = ConsumerGroup("g".into());
    one_log.join(&g, &consumer(), 0).await.unwrap();
    one_log
        .commit(&g, &consumer(), 0, Offset(100))
        .await
        .unwrap();
    let trimmed = one
        .trim(src_physical(&one, 0).await, Duration::ZERO, u32::MAX, None)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(trimmed.batches, 50);
    let dead = wait_for_dead_tuples(&one, |dead| dead >= 50).await;
    assert!(dead >= 50, "{dead} dead tuples after deleting 50 rows");
    assert!(two.vacuum().await.unwrap());
    let after = wait_for_dead_tuples(&one, |after| after < dead).await;
    assert!(
        after < dead,
        "{after} dead tuples after VACUUM, {dead} before"
    );
    // The vacuum lock was released: the first handle can vacuum too.
    assert!(one.vacuum().await.unwrap());
}

/// Two `PgLog`s trimming one partition in a loop for 5 s while appends and commits run: every
/// trim is `None` (the other held the lock) or deletes a range of its own, and the ranges add up
/// to the log start.
#[tokio::test]
#[ignore = "needs Docker"]
async fn concurrent_trims_on_two_handles_never_double_delete() {
    let pg = PgContainer::start().await;
    let url = fresh_url(&pg).await;
    let (one, one_log) = handle(&url, 1).await;
    let (two, two_log) = handle(&url, 1).await;
    let g = ConsumerGroup("g".into());
    one_log.join(&g, &consumer(), 0).await.unwrap();
    let stop = Arc::new(AtomicBool::new(false));

    let appender = {
        let (log, stop) = (Arc::clone(&one_log), Arc::clone(&stop));
        tokio::spawn(async move {
            let mut lsn = 1;
            let mut n = 0;
            while !stop.load(Ordering::Relaxed) {
                log.append(&writer(), 0, batch(1 + n % 4, &mut lsn))
                    .await
                    .unwrap();
                n += 1;
            }
        })
    };
    let committer = {
        let (log, stop, g) = (Arc::clone(&two_log), Arc::clone(&stop), g.clone());
        tokio::spawn(async move {
            while !stop.load(Ordering::Relaxed) {
                let end = log.end(0).await.unwrap();
                log.commit(&g, &consumer(), 0, end).await.unwrap();
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
    };
    let physical = src_physical(&one, 0).await;
    let trimmer = |log: Arc<PgLog>| {
        let stop = Arc::clone(&stop);
        tokio::spawn(async move {
            let mut results: Vec<Option<Trimmed>> = Vec::new();
            while !stop.load(Ordering::Relaxed) {
                results.push(log.trim(physical, Duration::ZERO, 3, None).await.unwrap());
            }
            results
        })
    };
    let trimmers = [trimmer(Arc::clone(&one)), trimmer(Arc::clone(&two))];
    tokio::time::sleep(Duration::from_secs(5)).await;
    stop.store(true, Ordering::Relaxed);
    appender.await.unwrap();
    committer.await.unwrap();
    let mut ranges = Vec::new();
    let mut skipped = 0;
    for trimmer in trimmers {
        for result in trimmer.await.unwrap() {
            match result {
                None => skipped += 1,
                Some(t) if t.entries > 0 => ranges.push((t.start.0 - t.entries, t.start.0)),
                Some(_) => {}
            }
        }
    }
    ranges.sort_unstable();
    let mut next = 0;
    for (from, to) in &ranges {
        assert_eq!(*from, next, "ranges overlap or leave a gap: {ranges:?}");
        next = *to;
    }
    let start = start(&one, 0).await;
    assert_eq!(next, start.0, "trimmed entries add up to the log start");
    assert!(!ranges.is_empty(), "nothing was trimmed");
    let end = one_log.end(0).await.unwrap();
    if start < end {
        assert_eq!(one_log.read(0, start, 1).await.unwrap()[0].offset, start);
    }
    eprintln!(
        "{} trims deleted, {skipped} found the lock held",
        ranges.len()
    );
}

/// A trim transaction held open does not hold up an append to its partition.
#[tokio::test]
#[ignore = "needs Docker"]
async fn trim_never_blocks_appends() {
    let pg = PgContainer::start().await;
    let url = fresh_url(&pg).await;
    let (root, log) = handle(&url, 1).await;
    let mut lsn = 1;
    for _ in 0..10 {
        log.append(&writer(), 0, batch(2, &mut lsn)).await.unwrap();
    }
    let g = ConsumerGroup("g".into());
    log.join(&g, &consumer(), 0).await.unwrap();
    log.commit(&g, &consumer(), 0, Offset(20)).await.unwrap();

    let (held_tx, held_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = tokio::sync::oneshot::channel();
    let trim = {
        let root = Arc::clone(&root);
        tokio::spawn(async move {
            let physical = src_physical(&root, 0).await;
            root.trim_holding(physical, Duration::ZERO, u32::MAX, held_tx, async {
                let _ = release_rx.await;
            })
            .await
        })
    };
    held_rx.await.expect("the trim reached its hold point");
    // Another process's trim of the partition is turned away meanwhile.
    let (other, _) = handle(&url, 1).await;
    let physical = src_physical(&other, 0).await;
    assert!(
        other
            .trim(physical, Duration::ZERO, 1, None)
            .await
            .unwrap()
            .is_none()
    );

    let started = Instant::now();
    let appended = tokio::time::timeout(
        Duration::from_secs(20),
        log.append(&writer(), 0, batch(1, &mut lsn)),
    )
    .await
    .expect("the append did not wait for the trim")
    .unwrap();
    let took = started.elapsed();
    assert_eq!(appended.start, Offset(20));
    // 100 ms on a quiet machine; the margin is for a loaded host. A blocked append would wait
    // the full 20 s for the release below.
    assert!(took < Duration::from_secs(2), "append took {took:?}");
    eprintln!("append during a held trim took {took:?}");

    release_tx.send(()).unwrap();
    let trimmed = trim.await.unwrap().unwrap().unwrap();
    assert_eq!((trimmed.batches, trimmed.start), (10, Offset(20)));
    let read = log.read(0, Offset(20), 10).await.unwrap();
    assert_eq!(read.len(), 1);
}

/// Review Focus 1: 200 rounds of a fresh group's `join` racing a trim of everything while an
/// existing group commits the end. The joined offset is never truncated, and the log start
/// never passes it.
#[tokio::test]
#[ignore = "needs Docker"]
async fn join_races_trim_without_truncation() {
    let pg = PgContainer::start().await;
    let url = fresh_url(&pg).await;
    let (root, one) = handle(&url, 1).await;
    let (two, _) = handle(&url, 1).await;
    let a = ConsumerGroup("a".into());
    one.join(&a, &consumer(), 0).await.unwrap();
    let physical = src_physical(&two, 0).await;
    let mut lsn = 1;
    let mut trimmed_rounds = 0;
    for round in 0..200 {
        one.append(&writer(), 0, batch(3, &mut lsn)).await.unwrap();
        let end = one.end(0).await.unwrap();
        let fresh = ConsumerGroup(format!("j{round}"));
        let lease = consumer();
        // Stagger the join by 0 to 2 ms so that in some rounds the trim takes the log start
        // first (the join then waits and joins at the new start) and in others the join does.
        let stagger = Duration::from_micros(500 * (round % 5));
        let (committed, joined, trimmed) = tokio::join!(
            one.commit(&a, &lease, 0, end),
            async {
                tokio::time::sleep(stagger).await;
                one.join(&fresh, &lease, 0).await
            },
            two.trim(physical, Duration::ZERO, u32::MAX, None),
        );
        committed.unwrap();
        let joined = joined.unwrap();
        if trimmed.unwrap().is_some_and(|t| t.entries > 0) {
            trimmed_rounds += 1;
        }
        let start = start(&root, 0).await;
        assert!(
            start <= joined,
            "round {round}: start {start:?} passed {joined:?}"
        );
        match one.read(0, joined, 1).await {
            Ok(entries) => assert!(
                joined == end || entries[0].offset == joined,
                "round {round}: {entries:?}"
            ),
            Err(LogError::Truncated { .. }) => panic!("round {round}: {joined:?} truncated"),
            Err(e) => panic!("round {round}: {e}"),
        }
        // Done with it: forget it, so it does not hold the next rounds' trims.
        root.forget_group(&fresh.0, ForgetBy::Grace).await.unwrap();
    }
    eprintln!("{trimmed_rounds} of 200 rounds trimmed something");
}

/// `join_races_trim_without_truncation` for `claim`: 200 rounds of a fresh group's claim racing
/// a trim of everything, while an existing group commits the end and is claimed again with the
/// same, rising epoch (a claim that updates an existing row, holding `log_starts` shared while
/// it locks the `consumer_offsets` row). Nothing deadlocks, the claimed offset is never
/// truncated, and the log start never passes it.
#[tokio::test]
#[ignore = "needs Docker"]
async fn claim_races_trim_without_truncation() {
    let pg = PgContainer::start().await;
    let url = fresh_url(&pg).await;
    let (root, one) = handle(&url, 1).await;
    let (two_root, two) = handle(&url, 1).await;
    let a = ConsumerGroup("a".into());
    one.claim(&a, &consumer(), 0).await.unwrap();
    let physical = src_physical(&two_root, 0).await;
    let mut lsn = 1;
    let mut trimmed_rounds = 0;
    for round in 0..200u64 {
        one.append(&writer(), 0, batch(3, &mut lsn)).await.unwrap();
        let end = one.end(0).await.unwrap();
        let fresh = ConsumerGroup(format!("c{round}"));
        let owner = ConsumerLease {
            member: "m".into(),
            epoch: round + 2,
        };
        let stagger = Duration::from_micros(500 * (round % 5));
        let (committed, reclaimed, claimed, trimmed) = tokio::join!(
            one.commit(&a, &owner, 0, end),
            two.claim(&a, &owner, 0),
            async {
                tokio::time::sleep(stagger).await;
                one.claim(&fresh, &consumer(), 0).await
            },
            two_root.trim(physical, Duration::ZERO, u32::MAX, None),
        );
        committed.unwrap();
        reclaimed.unwrap();
        let claimed = claimed.unwrap();
        if trimmed.unwrap().is_some_and(|t| t.entries > 0) {
            trimmed_rounds += 1;
        }
        let start = start(&root, 0).await;
        assert!(
            start <= claimed,
            "round {round}: start {start:?} passed {claimed:?}"
        );
        match one.read(0, claimed, 1).await {
            Ok(entries) => assert!(
                claimed == end || entries[0].offset == claimed,
                "round {round}: {entries:?}"
            ),
            Err(LogError::Truncated { .. }) => panic!("round {round}: {claimed:?} truncated"),
            Err(e) => panic!("round {round}: {e}"),
        }
        // The re-claim recorded its epoch: the previous round's is fenced.
        let stale = ConsumerLease {
            member: "m".into(),
            epoch: round + 1,
        };
        assert!(matches!(
            one.commit(&a, &stale, 0, end).await,
            Err(LogError::ConsumerFenced { .. })
        ));
        root.forget_group(&fresh.0, ForgetBy::Grace).await.unwrap();
    }
    eprintln!("{trimmed_rounds} of 200 rounds trimmed something");
}

/// The backlog probes of `usage` and `oldest_batches` start at the log start, as the trim does:
/// after a trim (its dead rows not yet vacuumed) they still report from the first retained
/// batch, a group caught up with a fully trimmed partition has no backlog, and a `from` below
/// the start lists retained batches only.
#[tokio::test]
#[ignore = "needs Docker"]
async fn backlog_probes_start_at_the_log_start() {
    let pg = PgContainer::start().await;
    let (root, log) = rooted(&pg, 1).await;
    let mut lsn = 1;
    for _ in 0..20 {
        log.append(&writer(), 0, batch(5, &mut lsn)).await.unwrap();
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
    let spans = root.oldest_batches("src", 0, Offset(3), 100).await.unwrap();
    assert_eq!(spans.len(), 10);
    assert_eq!(spans[0].start, Offset(50));
    let spans = root.oldest_batches("src", 0, Offset(52), 1).await.unwrap();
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
        root.oldest_batches("src", 0, Offset(0), 10)
            .await
            .unwrap()
            .is_empty()
    );
}

/// Measuring what replays hold reads a number of batches that grows with the logarithm of the
/// log, not with what the replays hold, before and after the table is analyzed.
#[tokio::test]
#[ignore = "needs Docker"]
async fn replay_holds_read_few_batches() {
    use walle_core::log::{ConsumerGroup, ConsumerLease};
    use walle_log_sql::testing::{replay_holds_rows_read, seed_minutes};
    const N: i64 = 20_000;
    let pg = PgContainer::start().await;
    let (root, log) = rooted(&pg, 1).await;
    let physical = root.usage().await.unwrap().partitions[1].physical;
    seed_minutes(&root, physical, N).await.unwrap();
    let lease = ConsumerLease {
        member: "m".into(),
        epoch: 1,
    };
    for (group, at) in [("p", N as u64), ("p~rp-1", 0), ("p~rp-2", 10_000)] {
        let group = ConsumerGroup(group.into());
        log.join_at(&group, &lease, 0, Offset(at)).await.unwrap();
    }
    // 60 batches are at most an hour old, give or take the one on the edge.
    let hour = Duration::from_secs(3600);
    let holds = root.replay_holds(hour).await.unwrap();
    let expected = |h: u64, from: u64| (h + from).abs_diff(N as u64 - 60) <= 1;
    assert!(expected(holds[0].entries, 0), "{holds:?}");
    assert!(expected(holds[1].entries, 10_000), "{holds:?}");
    assert_eq!(holds[0].bytes, holds[0].entries);
    for analyzed in [false, true] {
        if analyzed {
            let analyze = sqlx::query("ANALYZE walle.log_batches");
            analyze.execute(root.read_pool()).await.unwrap();
        }
        for keep in [Duration::ZERO, hour, 1000 * hour] {
            let read = replay_holds_rows_read(&root, keep).await.unwrap();
            assert!(
                read > 0 && read <= 100,
                "{read} rows, analyzed: {analyzed}, {keep:?}"
            );
        }
    }
}
