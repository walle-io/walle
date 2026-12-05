//! `PgBackfills` against a real Postgres (`WALLE_TEST_PG`, default 17). Run with
//! `cargo test -p walle-log-sql --test backfills_postgres -- --ignored`.
//!
//! Every store `make` builds gets its own freshly created database, so checks never see each
//! other's data.

use std::sync::atomic::{AtomicUsize, Ordering};

use walle_core::SourceId;
use walle_core::backfill::{
    BackfillState, BackfillStore, ChunkDone, KeySource, NewBackfill, RangeSpec, StartPlan,
};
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
    restart_ranges_clears_cursors_and_followups_keeps_counts,
    chunk_done_on_a_terminal_backfill_is_invalid_transition,
    record_key_fills_only_unset_key_columns,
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
                    filenode: None,
                },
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

/// The fenced `fail` against the real `walle.writer_epochs`, where epochs are recorded the way a
/// reader's fence records them (an empty `PgLog` append).
#[tokio::test]
#[ignore = "needs Docker"]
async fn fenced_fail_is_refused_once_a_newer_epoch_is_recorded() {
    use walle_core::log::{LogNamespaces, WriterLease};
    let pg = PgContainer::start().await;
    let url = std::sync::Mutex::new(String::new());
    c::fenced_fail_is_refused_once_a_newer_epoch_is_recorded(
        async || {
            let fresh = fresh_db(&pg).await;
            *url.lock().unwrap() = fresh.clone();
            PgBackfills::connect(&fresh)
                .await
                .expect("connect PgBackfills")
        },
        async |_: &PgBackfills, writer: &str, epoch: u64| {
            let url = url.lock().unwrap().clone();
            let log = PgLog::connect(&url, 1).await.expect("log");
            let lease = WriterLease {
                writer: writer.into(),
                epoch,
            };
            let view = log.open(&SourceId::from("src")).await.expect("open src");
            view.append(&lease, 0, Vec::new()).await.expect("fence");
        },
    )
    .await;
}
