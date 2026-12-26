//! `PgBackfills` against a real Postgres (`WALLE_TEST_PG`, default 17). Run with
//! `cargo test -p walle-log-sql --test backfills_postgres -- --ignored`.
//!
//! Every store `make` builds gets its own freshly created database, so checks never see each
//! other's data.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use sqlx::PgPool;
use walle_core::SourceId;
use walle_core::backfill::{
    BackfillError, BackfillState, BackfillStore, ChunkDone, KeySource, NewBackfill, RangeSpec,
    StartPlan, ThrottleMode, ThrottleView,
};
use walle_core::log::{LogNamespaces, WriterLease};
use walle_log_sql::{PgBackfills, PgLog};
use walle_testkit::backfill_conformance as c;
use walle_testkit::pg::PgContainer;

static NEXT_DB: AtomicUsize = AtomicUsize::new(0);

async fn fresh_db(pg: &PgContainer) -> String {
    let name = format!("backfills_{}", NEXT_DB.fetch_add(1, Ordering::Relaxed));
    pg.create_db(&name).await;
    pg.url(&name)
}

async fn fresh_store(pg: &PgContainer) -> PgBackfills {
    PgBackfills::connect(&fresh_db(pg).await)
        .await
        .expect("connect PgBackfills")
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
    record_throttle_upserts_per_source_only_on_change,
);

fn spec() -> NewBackfill {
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
#[ignore = "needs Docker"]
async fn concurrent_create_initial_creates_once() {
    let pg = PgContainer::start().await;
    let store = std::sync::Arc::new(fresh_store(&pg).await);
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
#[ignore = "needs Docker"]
async fn cancel_races_chunk_done_consistently() {
    let pg = PgContainer::start().await;
    let store = std::sync::Arc::new(fresh_store(&pg).await);
    for _ in 0..20 {
        let b = store.create(spec()).await.unwrap();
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

/// `PgBackfills` and `PgLog` share one schema and migration history: whichever connects first
/// applies every migration, and the other finds them applied.
#[tokio::test]
#[ignore = "needs Docker"]
async fn shares_migrations_with_pg_log() {
    let pg = PgContainer::start().await;

    let url = fresh_db(&pg).await;
    let backfills = PgBackfills::connect(&url).await.expect("backfills first");
    let log = PgLog::connect(&url, 2).await.expect("log second");
    backfills.create(spec()).await.unwrap();
    drop(log);

    let url = fresh_db(&pg).await;
    let log = PgLog::connect(&url, 2).await.expect("log first");
    let backfills = PgBackfills::from_pool(log.read_pool().clone())
        .await
        .expect("backfills from the log's pool");
    backfills.create(spec()).await.unwrap();
    // The pool's connections keep their default search_path.
    let path: String = sqlx::query_scalar("SHOW search_path")
        .fetch_one(log.read_pool())
        .await
        .unwrap();
    assert!(!path.contains("walle"), "search_path leaked: {path}");
}

/// Record `epoch` for `writer` in the database at `url`, the way a reader's fence does (an empty
/// `PgLog` append).
async fn record_epoch(url: &str, writer: &str, epoch: u64) {
    let log = PgLog::connect(url, 1).await.expect("log");
    let lease = WriterLease {
        writer: writer.into(),
        epoch,
    };
    let view = log.open(&SourceId::from("src")).await.expect("open src");
    view.append(&lease, 0, Vec::new()).await.expect("fence");
}

/// The fence checks against the real `walle.writer_epochs`.
macro_rules! fenced {
    ($($check:ident),+ $(,)?) => {$(
        #[tokio::test]
        #[ignore = "needs Docker"]
        async fn $check() {
            let pg = PgContainer::start().await;
            let url = std::sync::Mutex::new(String::new());
            c::$check(
                async || {
                    let fresh = fresh_db(&pg).await;
                    *url.lock().unwrap() = fresh.clone();
                    PgBackfills::connect(&fresh)
                        .await
                        .expect("connect PgBackfills")
                },
                async |_: &PgBackfills, writer: &str, epoch: u64| {
                    let url = url.lock().unwrap().clone();
                    record_epoch(&url, writer, epoch).await;
                },
            )
            .await;
        }
    )+};
}

fenced!(
    fenced_fail_is_refused_once_a_newer_epoch_is_recorded,
    stale_progress_is_refused_after_a_takeover,
    stale_writes_are_refused_after_a_takeover,
);

/// `backfill:s` at `epoch`.
fn leader(epoch: u64) -> WriterLease {
    WriterLease {
        writer: "backfill:s".into(),
        epoch,
    }
}

fn one_range() -> StartPlan {
    StartPlan {
        key_source: KeySource::PrimaryKey,
        key_columns: Vec::new(),
        ranges: vec![RangeSpec {
            no: 0,
            lo: None,
            hi: None,
        }],
    }
}

fn chunk_to(key: &str) -> ChunkDone {
    ChunkDone {
        cursor: Some(vec![Some(key.into())]),
        rows: 3,
        evicted: 0,
        last: false,
        requeue: Vec::new(),
        settled: Vec::new(),
        gave_up: 0,
        gave_up_keys: Vec::new(),
    }
}

/// A throttled source's record, with this limit.
fn throttled(limit: u32) -> ThrottleView {
    ThrottleView {
        state: ThrottleMode::Throttled,
        reasons: vec!["slot_lag".into()],
        limit,
        max: 4,
        updated_at: 0,
    }
}

/// Wait until exactly `n` sessions of the database wait for a lock.
async fn until_waiting(pool: &PgPool, n: i64) {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let waiting: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM pg_stat_activity \
             WHERE datname = current_database() AND wait_event_type = 'Lock'",
        )
        .fetch_one(pool)
        .await
        .unwrap();
        if waiting == n {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "{waiting} sessions wait for a lock, not {n}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// A takeover commits while an old leader's write waits for the backfill's row: the write sees the
/// new epoch once it has the row, and is refused. A check in the waiting statement itself would
/// still answer from before the wait.
#[tokio::test]
#[ignore = "needs Docker"]
async fn a_takeover_while_a_write_waits_for_its_row_fences_it() {
    let pg = PgContainer::start().await;
    let url = fresh_db(&pg).await;
    let store = Arc::new(PgBackfills::connect(&url).await.expect("connect"));
    let pool = PgPool::connect(&url).await.unwrap();
    let source = SourceId::from("s");
    let writes = [
        "chunk_done",
        "start",
        "record_key",
        "note_error",
        "fail",
        "record_throttle",
    ];
    for (epoch, write) in (4u64..).zip(writes) {
        record_epoch(&url, "backfill:s", epoch).await;
        let b = store.create(spec()).await.unwrap();
        let before = store
            .start(&b.id, None, one_range(), Some(&leader(epoch)))
            .await
            .unwrap();
        store
            .record_throttle(&source, &throttled(4), Some(&leader(epoch)))
            .await
            .unwrap();
        let throttle = store.throttle(&source).await.unwrap();

        // Both rows a write may lock first; each write takes one of them.
        let mut holder = pool.begin().await.unwrap();
        sqlx::query("SELECT 1 FROM walle.backfills WHERE id = $1 FOR UPDATE")
            .bind(&b.id)
            .execute(&mut *holder)
            .await
            .unwrap();
        sqlx::query("SELECT 1 FROM walle.backfill_throttle WHERE source_id = $1 FOR UPDATE")
            .bind(&source.0)
            .execute(&mut *holder)
            .await
            .unwrap();
        let late = tokio::spawn({
            let (store, id, old) = (store.clone(), b.id.clone(), leader(epoch));
            let source = source.clone();
            async move {
                let fence = Some(&old);
                let written = match write {
                    "chunk_done" => store.chunk_done(&id, 0, chunk_to("5"), fence).await,
                    "start" => store.start(&id, Some(9), one_range(), fence).await,
                    "record_key" => {
                        store
                            .record_key(&id, KeySource::Declared, vec!["id".into()], fence)
                            .await
                    }
                    "note_error" => store.note_error(&id, "stale", fence).await,
                    "fail" => store.fail(&id, "stale", fence).await,
                    _ => {
                        return store.record_throttle(&source, &throttled(0), fence).await;
                    }
                };
                written.map(drop)
            }
        });
        until_waiting(&pool, 1).await;
        record_epoch(&url, "backfill:s", epoch + 1).await;
        assert!(!late.is_finished(), "{write} waits for the row");
        holder.commit().await.unwrap();

        let r = late.await.unwrap();
        assert!(
            matches!(&r, Err(BackfillError::Fenced { epoch: e, .. }) if *e == epoch),
            "{write}: {r:?}"
        );
        assert_eq!(
            store.get(&b.id).await.unwrap().unwrap(),
            before,
            "{write} changed nothing"
        );
        assert_eq!(store.throttle(&source).await.unwrap(), throttle, "{write}");
    }
}

/// The other order: an old leader's `chunk_done` passed its fence and has not committed when a new
/// leader records its epoch. The new leader's `start` waits for it and returns what it wrote, so
/// the new leader never reads ranges that an older write still changes.
#[tokio::test]
#[ignore = "needs Docker"]
async fn a_new_leaders_start_waits_for_progress_that_passed_its_fence() {
    let pg = PgContainer::start().await;
    let url = fresh_db(&pg).await;
    let store = Arc::new(PgBackfills::connect(&url).await.expect("connect"));
    let pool = PgPool::connect(&url).await.unwrap();
    record_epoch(&url, "backfill:s", 4).await;
    let b = store.create(spec()).await.unwrap();
    store
        .start(&b.id, None, one_range(), Some(&leader(4)))
        .await
        .unwrap();

    // Holds the old write after its fence check: it takes the range's row next.
    let mut holder = pool.begin().await.unwrap();
    sqlx::query("SELECT 1 FROM walle.backfill_ranges WHERE backfill_id = $1 FOR UPDATE")
        .bind(&b.id)
        .execute(&mut *holder)
        .await
        .unwrap();
    let progress = tokio::spawn({
        let (store, id) = (store.clone(), b.id.clone());
        async move {
            store
                .chunk_done(&id, 0, chunk_to("5"), Some(&leader(4)))
                .await
        }
    });
    until_waiting(&pool, 1).await;
    record_epoch(&url, "backfill:s", 5).await;
    let takeover = tokio::spawn({
        let (store, id) = (store.clone(), b.id.clone());
        async move { store.start(&id, None, one_range(), Some(&leader(5))).await }
    });
    until_waiting(&pool, 2).await;
    holder.commit().await.unwrap();

    progress.await.unwrap().expect("the old write came first");
    let taken = takeover.await.unwrap().expect("the takeover");
    assert_eq!(taken.ranges[0].cursor, Some(vec![Some("5".to_string())]));
    assert_eq!((taken.rows, taken.chunks), (3, 1));
}

/// Every fenced write bounds how long its transaction may sit idle: a trigger notes the setting in
/// force when the write locks its row.
#[tokio::test]
#[ignore = "needs Docker"]
async fn every_fenced_write_is_bounded_when_its_process_freezes() {
    let pg = PgContainer::start().await;
    let url = fresh_db(&pg).await;
    let store = PgBackfills::connect(&url).await.expect("connect");
    let pool = PgPool::connect(&url).await.unwrap();
    sqlx::raw_sql(
        "CREATE TABLE public.seen (timeout text NOT NULL); \
         CREATE FUNCTION public.note_timeout() RETURNS trigger LANGUAGE plpgsql AS $$ \
         BEGIN \
             INSERT INTO public.seen \
             VALUES (current_setting('idle_in_transaction_session_timeout')); \
             RETURN NEW; \
         END $$; \
         CREATE TRIGGER note_timeout BEFORE UPDATE ON walle.backfills \
             FOR EACH ROW EXECUTE FUNCTION public.note_timeout(); \
         CREATE TRIGGER note_timeout BEFORE INSERT ON walle.backfill_throttle \
             FOR EACH ROW EXECUTE FUNCTION public.note_timeout();",
    )
    .execute(&pool)
    .await
    .unwrap();
    let bounded = async |write: &str| {
        let seen: Vec<String> = sqlx::query_scalar("DELETE FROM public.seen RETURNING timeout")
            .fetch_all(&pool)
            .await
            .unwrap();
        assert!(
            !seen.is_empty() && seen.iter().all(|t| t == "2s"),
            "{write}: {seen:?}"
        );
    };

    let b = store.create(spec()).await.unwrap();
    let (id, old) = (b.id.as_str(), leader(4));
    let fence = Some(&old);
    store.start(id, None, one_range(), fence).await.unwrap();
    bounded("start").await;
    store.chunk_done(id, 0, chunk_to("5"), fence).await.unwrap();
    bounded("chunk_done").await;
    store
        .record_key(id, KeySource::PrimaryKey, vec!["id".into()], fence)
        .await
        .unwrap();
    bounded("record_key").await;
    store.note_error(id, "x", fence).await.unwrap();
    bounded("note_error").await;
    store
        .record_throttle(&SourceId::from("s"), &throttled(2), fence)
        .await
        .unwrap();
    bounded("record_throttle").await;
    store.fail(id, "x", fence).await.unwrap();
    bounded("fail").await;
}
