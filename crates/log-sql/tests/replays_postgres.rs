//! `PgReplays` against a real Postgres (`WALLE_TEST_PG`, default 17), with the log it holds
//! ranges of. Run with `cargo test -p walle-log-sql --test replays_postgres -- --ignored`.
//!
//! Every fixture gets its own freshly created database.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use walle_core::log::{LogNamespaces, LogStore, Offset, WriterLease};
use walle_core::replay::{ReplayError, ReplayRange, ReplaySpec, ReplayState, Selection};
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
    create_replay_on_trimmed_range_rolls_back,
    create_holds_every_range_or_none,
    create_refuses_bad_ranges,
    create_races_trim,
    terminal_transition_stores_cursors_and_releases,
    pending_replays_can_be_cancelled_or_failed,
    cancel_finished_replay_is_an_error,
    store_writes_are_epoch_fenced,
    list_filters_by_pipeline_and_state,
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
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(!create.is_finished(), "create did not wait for the trim");
    assert!(!join.is_finished(), "join_at did not wait for the trim");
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
        f.store.claim_running(&replay.id, 1).await.unwrap();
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
