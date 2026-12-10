//! The reader's readiness flag follows its pipeline: set while its slot is active and
//! consistent, cleared while the walsender is gone (etl reconnecting) and when the pipeline ends
//! (shutdown, or the in-process restart after a schema change).

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use sqlx::{Connection, PgConnection};
use tokio_util::sync::CancellationToken;
use walle_core::SourceId;
use walle_core::emit::LogEmitter;
use walle_core::health::ReadyFlag;
use walle_core::log::{LogNamespaces, WriterLease};
use walle_core::source::{Source, SourceError};
use walle_log_sql::{PgLog, PgSchemaRegistry};
use walle_source_postgres::{PostgresSource, PostgresSourceConfig, StateStoreConfig};
use walle_testkit::pg::PgContainer;

const PARTITIONS: u32 = 4;

async fn exec(url: &str, sql: &'static str) {
    let mut conn = PgConnection::connect(url).await.expect("connect");
    sqlx::raw_sql(sql)
        .execute(&mut conn)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
}

struct Harness {
    src: String,
    slot: String,
    flag: ReadyFlag,
    shutdown: CancellationToken,
    run: tokio::task::JoinHandle<Result<(), SourceError>>,
    /// An open transaction holding an xid, opened before the run when asked for.
    held: Option<PgConnection>,
}

/// A source over a `users` table, built but not yet running: `run` is spawned by [`Harness::start`].
async fn start(pg: &PgContainer) -> Harness {
    start_holding(pg, false, None).await
}

/// [`start`], first opening a transaction that holds an xid when `hold_xid` (a logical slot
/// cannot reach its consistent point while a transaction older than it is running), and with
/// `hold_slot`, first creating the reader's slot and attaching another walsender to it for that
/// long (as the previous pipeline's walsender, not yet gone, after a restart).
async fn start_holding(pg: &PgContainer, hold_xid: bool, hold_slot: Option<Duration>) -> Harness {
    pg.create_db("src").await;
    pg.create_db("sys").await;
    let src = pg.url("src");
    let sys = pg.url("sys");
    exec(
        &src,
        "create table users(id int primary key, name text); \
         create publication pub for table users;",
    )
    .await;
    let held = match hold_xid {
        true => {
            let mut conn = PgConnection::connect(&src).await.expect("connect");
            sqlx::raw_sql("begin; select txid_current();")
                .execute(&mut conn)
                .await
                .expect("hold an xid");
            Some(conn)
        }
        false => None,
    };
    let root = PgLog::connect(&sys, PARTITIONS).await.expect("connect log");
    let log = root
        .open(&SourceId::from("src"))
        .await
        .expect("open the source's log view");
    let schemas = Arc::new(
        PgSchemaRegistry::from_pool(root.read_pool().clone())
            .await
            .expect("schema registry"),
    );
    let emitter = Arc::new(LogEmitter::new(
        log,
        WriterLease {
            writer: "reader:src".into(),
            epoch: 1,
        },
    ));
    let flag = ReadyFlag::detached();
    let source = PostgresSource::new(
        PostgresSourceConfig {
            source_id: SourceId::from("src"),
            connection_url: src.clone(),
            publication: "pub".into(),
            state_store: StateStoreConfig::Postgres(sys),
            pipeline_id: "src".into(),
            batch_max_fill_ms: PostgresSourceConfig::DEFAULT_BATCH_MAX_FILL_MS,
            max_in_flight: PostgresSourceConfig::DEFAULT_MAX_IN_FLIGHT,
            memory_backpressure: None,
        },
        schemas,
    )
    .with_readiness(flag.clone());
    assert!(!flag.is_ready(), "ready before run");
    let slot = source.slot_name();
    if let Some(hold) = hold_slot {
        let mut conn = PgConnection::connect(&src).await.expect("connect");
        sqlx::query("select pg_create_logical_replication_slot($1, 'pgoutput')")
            .bind(&slot)
            .execute(&mut conn)
            .await
            .expect("create slot");
        pg.hold_slot("src", &slot, "pub", hold).await;
        wait_until_async("slot held", Duration::from_secs(10), async || {
            sqlx::query_scalar::<_, bool>(
                "select active from pg_replication_slots where slot_name = $1",
            )
            .bind(&slot)
            .fetch_one(&mut conn)
            .await
            .expect("read slot")
        })
        .await;
    }
    let shutdown = CancellationToken::new();
    let run = tokio::spawn({
        let shutdown = shutdown.clone();
        async move { source.run(emitter, shutdown).await }
    });
    Harness {
        src,
        slot,
        flag,
        shutdown,
        run,
        held,
    }
}

async fn wait_until_async(what: &str, bound: Duration, mut cond: impl AsyncFnMut() -> bool) {
    let deadline = Instant::now() + bound;
    while !cond().await {
        assert!(
            Instant::now() < deadline,
            "{what}: not true within {bound:?}"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

async fn wait_until(what: &str, bound: Duration, mut cond: impl FnMut() -> bool) {
    let deadline = Instant::now() + bound;
    while !cond() {
        assert!(
            Instant::now() < deadline,
            "{what}: not true within {bound:?}"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn reader_ready_while_streaming() {
    let pg = PgContainer::start().await;
    let h = start(&pg).await;
    wait_until("ready", Duration::from_secs(30), || h.flag.is_ready()).await;

    // Ready means the slot exists, is consistent and streaming: a change committed from now
    // on is captured.
    let mut conn = PgConnection::connect(&h.src).await.expect("connect");
    let (active, consistent): (bool, bool) = sqlx::query_as(
        "select active, confirmed_flush_lsn is not null from pg_replication_slots \
         where slot_name = $1",
    )
    .bind(&h.slot)
    .fetch_optional(&mut conn)
    .await
    .expect("read slot")
    .unwrap_or_else(|| panic!("ready before slot {} exists", h.slot));
    assert!(active, "ready while slot {} is inactive", h.slot);
    assert!(
        consistent,
        "ready before slot {} has a consistent point",
        h.slot
    );

    h.shutdown.cancel();
    h.run.await.expect("join").expect("run");
    assert!(!h.flag.is_ready(), "still ready after shutdown");
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn reader_readiness_follows_restart() {
    let pg = PgContainer::start().await;
    let h = start(&pg).await;
    wait_until("ready", Duration::from_secs(30), || h.flag.is_ready()).await;

    // Observe every transition: a poll interval of 20 ms could miss a short re-seed, so a
    // watcher polls at 1 ms and latches whether the flag was ever seen false after the DDL.
    let ddl_done = Arc::new(AtomicBool::new(false));
    let saw_false = Arc::new(AtomicBool::new(false));
    let watcher = tokio::spawn({
        let (flag, ddl_done, saw_false) = (h.flag.clone(), ddl_done.clone(), saw_false.clone());
        async move {
            loop {
                if ddl_done.load(Ordering::SeqCst) && !flag.is_ready() {
                    saw_false.store(true, Ordering::SeqCst);
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        }
    });

    exec(&h.src, "alter table users add column age int").await;
    ddl_done.store(true, Ordering::SeqCst);
    exec(&h.src, "insert into users values (1, 'a', 30)").await;

    wait_until("flag seen false", Duration::from_secs(10), || {
        saw_false.load(Ordering::SeqCst)
    })
    .await;
    wait_until("ready again", Duration::from_secs(10), || h.flag.is_ready()).await;
    assert!(!h.run.is_finished(), "source exited");

    watcher.abort();
    h.shutdown.cancel();
    h.run.await.expect("join").expect("run");
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn reader_not_ready_until_slot_is_consistent() {
    let pg = PgContainer::start().await;
    let mut h = start_holding(&pg, true, None).await;
    let mut conn = PgConnection::connect(&h.src).await.expect("connect");
    let slot_state = async |conn: &mut PgConnection, slot: &str| -> Option<(bool, bool)> {
        sqlx::query_as(
            "select active, confirmed_flush_lsn is not null from pg_replication_slots \
             where slot_name = $1",
        )
        .bind(slot)
        .fetch_optional(conn)
        .await
        .expect("read slot")
    };
    // The pipeline starts and begins creating its slot, which waits for the held transaction.
    let deadline = Instant::now() + Duration::from_secs(30);
    while slot_state(&mut conn, &h.slot).await.is_none() {
        assert!(Instant::now() < deadline, "slot {} never created", h.slot);
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(
        slot_state(&mut conn, &h.slot).await,
        Some((true, false)),
        "slot reached its consistent point under a held transaction"
    );
    assert!(!h.flag.is_ready(), "ready before the slot is consistent");

    let mut held = h.held.take().expect("held transaction");
    sqlx::raw_sql("commit")
        .execute(&mut held)
        .await
        .expect("commit");
    wait_until("ready", Duration::from_secs(30), || h.flag.is_ready()).await;
    assert_eq!(slot_state(&mut conn, &h.slot).await, Some((true, true)));

    h.shutdown.cancel();
    h.run.await.expect("join").expect("run");
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn reader_readiness_follows_walsender_reconnect() {
    let pg = PgContainer::start().await;
    let h = start(&pg).await;
    wait_until("ready", Duration::from_secs(30), || h.flag.is_ready()).await;

    // Kill the walsender: etl retries the apply worker in-process (after a delay), so the
    // pipeline does not end, but nothing streams until it reconnects.
    let mut conn = PgConnection::connect(&h.src).await.expect("connect");
    let killed: bool = sqlx::query_scalar(
        "select pg_terminate_backend(active_pid) from pg_replication_slots \
         where slot_name = $1 and active",
    )
    .bind(&h.slot)
    .fetch_one(&mut conn)
    .await
    .expect("terminate walsender");
    assert!(killed, "walsender of slot {} not terminated", h.slot);

    wait_until(
        "not ready while reconnecting",
        Duration::from_secs(5),
        || !h.flag.is_ready(),
    )
    .await;
    assert!(
        !h.run.is_finished(),
        "source exited instead of reconnecting"
    );
    wait_until("ready after reconnect", Duration::from_secs(60), || {
        h.flag.is_ready()
    })
    .await;
    let active: bool =
        sqlx::query_scalar("select active from pg_replication_slots where slot_name = $1")
            .bind(&h.slot)
            .fetch_one(&mut conn)
            .await
            .expect("read slot");
    assert!(active, "ready again while slot {} is inactive", h.slot);

    h.shutdown.cancel();
    h.run.await.expect("join").expect("run");
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn reader_waits_for_its_slot_to_be_released() {
    let pg = PgContainer::start().await;
    // Another walsender holds the slot for 3 s, as the previous pipeline's does for a moment
    // after an in-process restart: etl fails a start on a slot in use without retrying.
    let mut h = start_holding(&pg, false, Some(Duration::from_secs(3))).await;
    let deadline = Instant::now() + Duration::from_secs(30);
    while !h.flag.is_ready() {
        if h.run.is_finished() {
            let result = (&mut h.run).await.expect("join");
            panic!("source exited before ready: {result:?}");
        }
        assert!(Instant::now() < deadline, "not ready within 30s");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    h.shutdown.cancel();
    h.run.await.expect("join").expect("run");
}
