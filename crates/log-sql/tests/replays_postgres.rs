//! `PgReplays` against a real Postgres (`WALLE_TEST_PG`, default 17), with the log it holds
//! ranges of. Run with `cargo test -p walle-log-sql --test replays_postgres -- --ignored`.
//!
//! Every fixture gets its own freshly created database.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use sqlx::Connection;
use walle_core::log::{LogNamespaces, LogStore, Offset, WriterLease};
use walle_core::replay::{
    LossReport, NO_LIMIT, ReplayCounters, ReplayError, ReplayFailure, ReplayId, ReplayRange,
    ReplaySpec, ReplayState, ReplayStore, Selection, Undelivered, WaitReason, Waiting,
};
use walle_core::retention::{ForgetBy, LogRetention};
use walle_core::{Change, SourceId};
use walle_log_sql::testing::{seed_shared_range, trim_shared_unchecked};
use walle_log_sql::{PgLog, PgReplays};
use walle_testkit::change;
use walle_testkit::pg::PgContainer;
use walle_testkit::replay_conformance::{self as c, ReplayFixture, SOURCE};

static NEXT_DB: AtomicUsize = AtomicUsize::new(0);

async fn fresh_url(pg: &PgContainer) -> String {
    let name = format!("replays_{}", NEXT_DB.fetch_add(1, Ordering::Relaxed));
    pg.create_db(&name).await;
    pg.url(&name)
}

/// The log at `url` and what the checks use of it.
async fn fixture(url: &str, partitions: u32) -> (ReplayFixture, Arc<PgLog>) {
    let log = Arc::new(PgLog::connect(url, partitions).await.expect("connect"));
    let store = PgReplays::from_pool(log.read_pool().clone()).await;
    let fixture = ReplayFixture {
        root: Arc::clone(&log) as Arc<dyn LogRetention>,
        log: log.open(&SourceId::from(SOURCE)).await.expect("open"),
        store: Arc::new(store.expect("the replay store")),
    };
    (fixture, log)
}

async fn make(pg: &PgContainer, partitions: u32) -> ReplayFixture {
    fixture(&fresh_url(pg).await, partitions).await.0
}

macro_rules! conformance {
    ($($check:ident),+ $(,)?) => {$(
        #[tokio::test]
        #[ignore = "needs Docker"]
        async fn $check() {
            let pg = PgContainer::start().await;
            c::$check(async |n| make(&pg, n).await).await;
        }
    )+};
}

conformance!(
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

#[tokio::test]
#[ignore = "needs Docker"]
async fn create_spans_the_shared_end() {
    let pg = PgContainer::start().await;
    c::create_spans_the_shared_end(
        async |partitions, entries: Vec<(u32, Change)>| {
            let url = fresh_url(&pg).await;
            let appends: Vec<(String, u32, Vec<Change>)> = entries
                .into_iter()
                .map(|(p, c)| (format!("reader:{}", c.source_id), p, vec![c]))
                .collect();
            seed_shared_range(&url, partitions, &appends)
                .await
                .expect("seed the shared range");
            fixture(&url, partitions).await
        },
        async |log: &Arc<PgLog>, partition, to| {
            trim_shared_unchecked(log, partition, to).await.unwrap()
        },
    )
    .await;
}

fn spec(partitions: u32, from: u64, to: u64) -> ReplaySpec {
    ReplaySpec {
        pipeline: "p".into(),
        target: None,
        selection: Selection::Offsets,
        ranges: (0..partitions)
            .map(|partition| ReplayRange {
                partition,
                from: Offset(from),
                to: Offset(to),
                cursor: None,
            })
            .collect(),
        tables: Vec::new(),
        keys: Vec::new(),
        rate: None,
        from_log_start: false,
    }
}

async fn fill(log: &dyn LogStore, partition: u32, n: u64) {
    let writer = WriterLease {
        writer: "reader:src".into(),
        epoch: 1,
    };
    for lsn in 1..=n {
        log.append(&writer, partition, vec![change(SOURCE, lsn, 1)])
            .await
            .unwrap();
    }
}

/// Wait until a session of the log's database waits for a lock in a statement like `statement`.
/// Panics if `finished` (the call that should wait returned), or after a minute.
async fn until_blocked(log: &PgLog, statement: &str, finished: impl Fn() -> bool) {
    let blocked = async {
        loop {
            let waiting: bool = sqlx::query_scalar(
                "SELECT EXISTS (SELECT 1 FROM pg_stat_activity \
                 WHERE datname = current_database() AND wait_event_type = 'Lock' \
                   AND query LIKE $1)",
            )
            .bind(statement)
            .fetch_one(log.read_pool())
            .await
            .unwrap();
            if waiting {
                return;
            }
            assert!(!finished(), "did not wait for a lock: {statement}");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(60), blocked)
        .await
        .unwrap_or_else(|_| panic!("nothing waits for a lock in {statement}"));
}

/// The other order: a `create` that has checked its ranges but not committed holds them already.
/// A trim that may delete past `from` waits for it, then counts its hold and deletes nothing.
#[tokio::test]
#[ignore = "needs Docker"]
async fn a_trim_waits_for_a_create_in_flight() {
    let pg = PgContainer::start().await;
    let url = fresh_url(&pg).await;
    let (f, log) = fixture(&url, 3).await;
    for p in 0..3 {
        fill(&*f.log, p, 2).await;
    }
    let helper = walle_core::log::ConsumerLease {
        member: "h".into(),
        epoch: 1,
    };
    f.log
        .commit(
            &walle_core::log::ConsumerGroup("helper".into()),
            &helper,
            1,
            Offset(1),
        )
        .await
        .unwrap();
    // Holds up `create`'s insert into `walle.replays`, which follows its locks and checks.
    let mut side = sqlx::PgConnection::connect(&url).await.unwrap();
    let mut gate = side.begin().await.unwrap();
    sqlx::query("LOCK TABLE walle.replays IN EXCLUSIVE MODE")
        .execute(&mut *gate)
        .await
        .unwrap();
    let store = Arc::clone(&f.store);
    let create = tokio::spawn(async move {
        store
            .create(&SourceId::from(SOURCE), spec(3, 0, 2), None)
            .await
    });
    let inserting = "INSERT INTO walle.replays %";
    until_blocked(&log, inserting, || create.is_finished()).await;
    // `src`'s partition 1 is physical 3 + 1.
    let root = Arc::clone(&log);
    let trim = tokio::spawn(async move { root.trim(4, Duration::ZERO, 10, None).await });
    let locking = "%FROM walle.log_starts s%FOR UPDATE OF s";
    until_blocked(&log, locking, || trim.is_finished()).await;
    gate.rollback().await.unwrap();
    let created = create.await.unwrap().expect("the create came first");
    let trimmed = trim.await.unwrap().unwrap().expect("the only trim");
    assert_eq!((trimmed.start, trimmed.batches), (Offset(0), 0));
    let held = f.log.committed(&created.group(), 1).await.unwrap();
    assert_eq!(held, Some(Offset(0)));
    assert_eq!(f.log.read(1, Offset(0), 1).await.unwrap().len(), 1);
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn undecodable_keys_are_not_quoted() {
    let pg = PgContainer::start().await;
    let (f, log) = fixture(&fresh_url(&pg).await, 2).await;
    let corrupt = async |id: &ReplayId, json| corrupt_keys(&log, id, json).await;
    c::undecodable_keys_are_not_quoted(&f, corrupt).await;
}

async fn corrupt_keys(log: &PgLog, id: &ReplayId, json: &str) {
    // Whatever the column's JSON type is.
    sqlx::query("UPDATE walle.replays SET keys = $2::json WHERE id = $1")
        .bind(&id.0)
        .bind(json)
        .execute(log.read_pool())
        .await
        .unwrap();
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn undecodable_keys_do_not_hold_the_log() {
    let pg = PgContainer::start().await;
    let (f, log) = fixture(&fresh_url(&pg).await, 2).await;
    let corrupt = async |id: &ReplayId, json| corrupt_keys(&log, id, json).await;
    c::undecodable_keys_do_not_hold_the_log(&f, corrupt).await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn ending_removes_floors_and_orphan_records() {
    let pg = PgContainer::start().await;
    let (f, log) = fixture(&fresh_url(&pg).await, 2).await;
    c::ending_removes_floors_and_orphan_records(&f, async |group, p, at| {
        sqlx::query(
            "INSERT INTO walle.log_floors (grp, partition, floor_offset, reason) \
             VALUES ($1, $2, $3, 'max_bytes')",
        )
        .bind(&group.0)
        .bind(p as i32)
        .bind(at.0 as i64)
        .execute(log.read_pool())
        .await
        .unwrap();
    })
    .await;
}

/// A replay whose creation has not committed: `release_ended` neither waits for it nor sees its
/// rows, and once it commits the replay is there with them. Rows of an ended replay that another
/// transaction has locked are left for the next call, not waited for.
#[tokio::test]
#[ignore = "needs Docker"]
async fn release_ended_waits_for_nobody() {
    let pg = PgContainer::start().await;
    let (f, log) = fixture(&fresh_url(&pg).await, 1).await;
    fill(&*f.log, 0, 2).await;
    let source = SourceId::from(SOURCE);
    // What `create` writes, not committed: a copy of a real replay's rows under a new id.
    let model = f.store.create(&source, spec(1, 0, 2), None).await.unwrap();
    let mut creating = log.read_pool().begin().await.unwrap();
    for copy in [
        "INSERT INTO walle.replays (seq, id, pipeline, namespace, selection, ranges, state, \
             created_at, updated_at) \
         SELECT 50, 'rp-50', pipeline, namespace, selection, ranges, state, created_at, \
             updated_at FROM walle.replays",
        "INSERT INTO walle.consumer_offsets (grp, partition, next_offset, epoch, member, \
             namespace) \
         SELECT 'p~rp-50', partition, next_offset, epoch, member, namespace \
         FROM walle.consumer_offsets",
    ] {
        sqlx::query(copy).execute(&mut *creating).await.unwrap();
    }
    f.store.cancel(&model.id).await.unwrap();
    let late = walle_core::log::ConsumerLease {
        member: "old".into(),
        epoch: 1,
    };
    let ended = model.group();
    f.log.commit(&ended, &late, 0, Offset(1)).await.unwrap();
    let mut holding = log.read_pool().begin().await.unwrap();
    sqlx::query("SELECT 1 FROM walle.consumer_offsets WHERE grp = $1 FOR UPDATE")
        .bind(&ended.0)
        .execute(&mut *holding)
        .await
        .unwrap();
    let release = async || {
        tokio::time::timeout(Duration::from_secs(20), f.store.release_ended())
            .await
            .expect("it waits for a lock")
            .unwrap()
    };
    assert_eq!(release().await, [""; 0]);
    holding.rollback().await.unwrap();
    assert_eq!(release().await, [ended.0]);
    creating.commit().await.unwrap();
    assert_eq!(release().await, [""; 0]);
    let groups = log.usage().await.unwrap().groups;
    assert_eq!(groups.len(), 1);
    assert_eq!(groups[0].group, "p~rp-50");
}

/// A time range resolved while a trim of its entries is in flight: before the trim commits nothing
/// of it shows, and the replay's creation refuses it; after it, start and record show together, so
/// resolving refuses it with certainty.
#[tokio::test]
#[ignore = "needs Docker"]
async fn a_time_range_never_misses_a_trim_in_flight() {
    use walle_core::replay::{ReplayRequest, resolve};
    let pg = PgContainer::start().await;
    let (f, log) = fixture(&fresh_url(&pg).await, 1).await;
    fill(&*f.log, 0, 3).await;
    let consumer = walle_core::log::ConsumerLease {
        member: "m".into(),
        epoch: 1,
    };
    let group = walle_core::log::ConsumerGroup("p".into());
    f.log.join(&group, &consumer, 0).await.unwrap();
    f.log.commit(&group, &consumer, 0, Offset(2)).await.unwrap();
    let (held, holding) = tokio::sync::oneshot::channel();
    let (release, released) = tokio::sync::oneshot::channel::<()>();
    let root = Arc::clone(&log);
    let trim = tokio::spawn(async move {
        let released = async { released.await.unwrap() };
        root.trim_holding(1, Duration::ZERO, 10, held, released)
            .await
    });
    holding.await.unwrap();
    let since = 1;
    let request = ReplayRequest {
        since: Some(since),
        ..ReplayRequest::default()
    };
    let ranges = resolve(&*f.log, &request, i64::MAX).await.unwrap();
    assert_eq!((ranges[0].from, ranges[0].to), (Offset(0), Offset(3)));
    assert!(!f.log.oldest(0).await.unwrap().may_miss_since(since));
    let store = Arc::clone(&f.store);
    let create = tokio::spawn(async move {
        let spec = ReplaySpec {
            ranges,
            ..spec(1, 0, 3)
        };
        store.create(&SourceId::from(SOURCE), spec, None).await
    });
    until_blocked(&log, "%FOR SHARE%", || create.is_finished()).await;
    release.send(()).unwrap();
    assert_eq!(
        trim.await.unwrap().unwrap().expect("the only trim").start,
        Offset(2)
    );
    assert!(matches!(
        create.await.unwrap(),
        Err(ReplayError::RangeTrimmed { .. })
    ));
    match resolve(&*f.log, &request, i64::MAX).await {
        Err(ReplayError::TimeTrimmed { partitions, .. }) => {
            assert!(partitions[0].1.deleted_since(since));
        }
        other => panic!("expected TimeTrimmed, got {other:?}"),
    }
}

/// A `create` that meets a trim in flight (its `log_starts` row moved, not committed) waits for
/// it, and then sees its start: the replay is refused. The same for `join_at`.
#[tokio::test]
#[ignore = "needs Docker"]
async fn create_and_join_at_wait_for_a_trim_in_flight() {
    let pg = PgContainer::start().await;
    let (f, log) = fixture(&fresh_url(&pg).await, 3).await;
    for p in 0..3 {
        fill(&*f.log, p, 2).await;
    }
    let consumer = |member: &str| walle_core::log::ConsumerLease {
        member: member.into(),
        epoch: 1,
    };
    let helper = walle_core::log::ConsumerGroup("helper".into());
    f.log
        .commit(&helper, &consumer("h"), 1, Offset(1))
        .await
        .unwrap();
    let (held, holding) = tokio::sync::oneshot::channel();
    let (release, released) = tokio::sync::oneshot::channel::<()>();
    let trim = tokio::spawn({
        let log = Arc::clone(&log);
        // `src`'s partition 1 is physical 3 + 1.
        async move {
            let release = async { released.await.unwrap() };
            log.trim_holding(4, Duration::ZERO, 10, held, release).await
        }
    });
    holding.await.unwrap();
    let store = Arc::clone(&f.store);
    let create = tokio::spawn(async move {
        store
            .create(&SourceId::from(SOURCE), spec(3, 0, 2), None)
            .await
    });
    let view = Arc::clone(&f.log);
    let who = consumer("j");
    let join = tokio::spawn(async move {
        let group = walle_core::log::ConsumerGroup("j".into());
        view.join_at(&group, &who, 1, Offset(0)).await
    });
    let create_waits = "SELECT partition FROM walle.log_starts%FOR SHARE";
    until_blocked(&log, create_waits, || create.is_finished()).await;
    until_blocked(&log, "WITH s AS MATERIALIZED%", || join.is_finished()).await;
    release.send(()).unwrap();
    assert_eq!(trim.await.unwrap().unwrap().unwrap().start, Offset(1));
    match create.await.unwrap() {
        Err(ReplayError::RangeTrimmed { partitions }) => {
            assert_eq!(partitions, [(1, Offset(0), Offset(1))]);
        }
        other => panic!("expected RangeTrimmed, got {other:?}"),
    }
    assert!(matches!(
        join.await.unwrap(),
        Err(walle_core::log::LogError::Truncated { start: 1, .. })
    ));
    assert_eq!(f.store.list(None, &[]).await.unwrap(), []);
    let rows: i64 = sqlx::query_scalar("SELECT count(*) FROM walle.consumer_offsets")
        .fetch_one(log.read_pool())
        .await
        .unwrap();
    assert_eq!(rows, 1, "only the helper's row");
}

/// Ending a replay while its group is forgotten and its runner commits: every call returns (no
/// deadlock), and the replay ends once.
#[tokio::test]
#[ignore = "needs Docker"]
async fn ending_a_replay_races_forget_and_commit() {
    let pg = PgContainer::start().await;
    let (f, log) = fixture(&fresh_url(&pg).await, 4).await;
    for p in 0..4 {
        fill(&*f.log, p, 2).await;
    }
    for round in 0..50u64 {
        let replay = f
            .store
            .create(&SourceId::from(SOURCE), spec(4, 0, 2), None)
            .await
            .unwrap();
        f.store
            .claim_running(&replay.id, 1, NO_LIMIT)
            .await
            .unwrap();
        let group = replay.group();
        let runner = walle_core::log::ConsumerLease {
            member: "r".into(),
            epoch: 1,
        };
        let race = async {
            tokio::join!(
                f.store.cancel(&replay.id),
                f.store.finish(&replay.id, 1, ReplayState::Completed, None),
                log.forget_group(&group.0, ForgetBy::Grace),
                f.log.commit(&group, &runner, 3, Offset(1)),
                f.log.commit(&group, &runner, 0, Offset(1)),
            )
        };
        let (cancelled, finished, forgotten, a, b) =
            tokio::time::timeout(Duration::from_secs(30), race)
                .await
                .expect("no deadlock");
        assert!(
            cancelled.is_ok() != finished.is_ok(),
            "round {round}: {cancelled:?}, {finished:?}"
        );
        for refused in [cancelled.err(), finished.err()].into_iter().flatten() {
            assert!(matches!(refused, ReplayError::Finished(_)), "{refused}");
        }
        forgotten.unwrap();
        a.unwrap();
        b.unwrap();
        // A commit that came last recreated its row, as a zombie runner's would.
        log.forget_group(&group.0, ForgetBy::Grace).await.unwrap();
    }
}

/// As two API instances cancel: each with a pool of its own, at the same moment.
#[tokio::test]
#[ignore = "needs Docker"]
async fn two_cancels_on_separate_pools_have_one_winner() {
    let pg = PgContainer::start().await;
    let url = fresh_url(&pg).await;
    let (first, _) = fixture(&url, 2).await;
    let (second, _) = fixture(&url, 2).await;
    for _ in 0..5 {
        let replay = first.two_partitions().await;
        let (a, b) = tokio::join!(
            first.store.cancel(&replay.id),
            second.store.cancel(&replay.id)
        );
        c::one_ended_it(&first, &replay.id, a, b).await;
    }
}

/// The calls that change a replay there is, as its runner, an operator or the janitor makes them.
const WRITES: [&str; 7] = [
    "claim_running",
    "progress",
    "set_waiting",
    "record_losses",
    "finish",
    "fail",
    "cancel",
];

/// Makes the call `write` for replay `id`, at epoch 1 where it takes one.
async fn write_to(store: &dyn ReplayStore, id: &ReplayId, write: &str) -> Result<(), ReplayError> {
    let why = || ReplayFailure::Fatal("x".into());
    match write {
        "claim_running" => store.claim_running(id, 1, NO_LIMIT).await.map(drop),
        "progress" => {
            let delta = ReplayCounters {
                delivered: 1,
                ..ReplayCounters::default()
            };
            store.progress(id, 1, delta, false).await
        }
        "set_waiting" => {
            let waiting = Waiting {
                reason: WaitReason::Setup,
                since: 1,
                attempts: None,
                partition: None,
                detail: None,
            };
            store.set_waiting(id, 1, Some(&waiting)).await
        }
        "record_losses" => {
            let report = LossReport {
                resent: Vec::new(),
                lost: vec![Undelivered {
                    partition: 0,
                    from: Offset(0),
                    to: Offset(1),
                    changes: 1,
                }],
            };
            store.record_losses(id, 1, &report).await
        }
        "finish" => {
            let failed = ReplayState::Failed;
            store.finish(id, 1, failed, Some(why())).await.map(drop)
        }
        "fail" => store.fail(id, why()).await.map(drop),
        "cancel" => store.cancel(id).await.map(drop),
        other => panic!("no such write: {other}"),
    }
}

/// How long a call may wait for a transaction whose process froze. The database ends it after 2 s;
/// far more, for a slow host.
const LETS_GO: Duration = Duration::from_secs(20);

/// A process that freezes inside a write to a replay, with its row locked, keeps the next runner
/// waiting only until the database ends its session. Nothing of the write stays, so none of them
/// ends a replay by it. When the process goes on it gets an error that its callers retry, and its
/// pool still works.
#[tokio::test]
#[ignore = "needs Docker"]
async fn a_frozen_write_lets_go_of_its_replay() {
    let pg = PgContainer::start().await;
    let (f, log) = fixture(&fresh_url(&pg).await, 2).await;
    for write in WRITES {
        let replay = f.two_partitions().await;
        let id = &replay.id;
        f.store.claim_running(id, 1, NO_LIMIT).await.unwrap();

        // The write waits for the row. From here on nobody polls it: its process is frozen. Then
        // the database gives it the row.
        let mut holder = log.read_pool().begin().await.unwrap();
        sqlx::query("SELECT 1 FROM walle.replays WHERE id = $1 FOR UPDATE")
            .bind(&id.0)
            .execute(&mut *holder)
            .await
            .unwrap();
        let mut frozen = std::pin::pin!(write_to(&*f.store, id, write));
        tokio::select! {
            r = &mut frozen => panic!("{write} did not wait for the row: {r:?}"),
            () = until_blocked(&log, "SELECT id, pipeline%FOR UPDATE", || false) => {}
        }
        holder.commit().await.unwrap();
        until_idle_in_transaction(&log).await;

        let next = f.store.claim_running(id, 2, NO_LIMIT);
        let taken = tokio::time::timeout(LETS_GO, next).await;
        let taken = taken
            .unwrap_or_else(|_| panic!("{write} keeps the replay"))
            .unwrap();
        assert_eq!((taken.state, taken.epoch), (ReplayState::Running, 2));
        assert_eq!(taken.counters, ReplayCounters::default(), "{write}");
        assert!(taken.undelivered.is_empty() && taken.waiting.is_none());

        let woken = frozen.await;
        assert!(
            matches!(woken, Err(ReplayError::Backend(_))),
            "{write}: {woken:?}"
        );
        assert_eq!(f.store.get(id).await.unwrap(), Some(taken), "{write}");
        // Tried again, it reaches the store: an operator's call is done, and what only the runner
        // at the newest epoch may do is refused.
        let again = write_to(&*f.store, id, write).await;
        match write {
            "record_losses" | "fail" | "cancel" => again.unwrap(),
            _ => assert!(
                matches!(again, Err(ReplayError::Fenced { .. })),
                "{write}: {again:?}"
            ),
        }
        let _ = f.store.cancel(id).await;
    }
}

/// Wait until a session of the log's database is inside a transaction and waits for its client.
async fn until_idle_in_transaction(log: &PgLog) {
    let idle = async {
        while !sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS (SELECT 1 FROM pg_stat_activity \
             WHERE datname = current_database() AND state = 'idle in transaction')",
        )
        .fetch_one(log.read_pool())
        .await
        .unwrap()
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(60), idle)
        .await
        .expect("the frozen write got its lock");
}

/// The same for a creation, which holds the log starts of its partitions: the trims of those
/// partitions go on, and no replay and no hold is left.
#[tokio::test]
#[ignore = "needs Docker"]
async fn a_frozen_create_lets_go_of_the_log() {
    let pg = PgContainer::start().await;
    let (f, log) = fixture(&fresh_url(&pg).await, 2).await;
    for p in 0..2 {
        fill(&*f.log, p, 2).await;
    }
    let helper = walle_core::log::ConsumerLease {
        member: "h".into(),
        epoch: 1,
    };
    let group = walle_core::log::ConsumerGroup("helper".into());
    f.log.commit(&group, &helper, 1, Offset(1)).await.unwrap();

    let mut holder = log.read_pool().begin().await.unwrap();
    sqlx::query("SELECT 1 FROM walle.log_starts FOR UPDATE")
        .execute(&mut *holder)
        .await
        .unwrap();
    let source = SourceId::from(SOURCE);
    let mut frozen = std::pin::pin!(f.store.create(&source, spec(2, 0, 2), None));
    let locking = "SELECT partition FROM walle.log_starts%FOR SHARE";
    tokio::select! {
        r = &mut frozen => panic!("it did not wait for the log starts: {r:?}"),
        () = until_blocked(&log, locking, || false) => {}
    }
    holder.commit().await.unwrap();
    until_idle_in_transaction(&log).await;

    // `src`'s partition 1 is physical 2 + 1.
    let trim = log.trim(3, Duration::ZERO, 10, None);
    let trimmed = tokio::time::timeout(LETS_GO, trim).await;
    let trimmed = trimmed.expect("the trim goes on").unwrap().unwrap();
    assert_eq!(trimmed.start, Offset(1));

    let woken = frozen.await;
    assert!(matches!(woken, Err(ReplayError::Backend(_))), "{woken:?}");
    assert_eq!(f.store.list(None, &[]).await.unwrap(), []);
    let groups = log.usage().await.unwrap().groups;
    assert!(groups.iter().all(|g| g.group == "helper"), "{groups:?}");
    let created = f.store.create(&source, spec(2, 1, 2), None).await.unwrap();
    let held = f.log.committed(&created.group(), 1).await.unwrap();
    assert_eq!(held, Some(Offset(1)));
}
