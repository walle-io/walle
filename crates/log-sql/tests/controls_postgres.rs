//! `PgControls` and its `ControlWatcher` against a real Postgres (`WALLE_TEST_PG`, default 17).
//! Run with `cargo test -p walle-log-sql --test controls_postgres -- --ignored`.
//!
//! Every store `fresh` builds gets its own freshly created database, so checks never see each
//! other's data.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use sqlx::postgres::PgPoolOptions;
use sqlx::{Connection, PgConnection};
use tokio_util::sync::CancellationToken;
use walle_core::control::{ControlStore, PauseGate};
use walle_log_sql::{LISTENER_APPLICATION, PgControls};
use walle_testkit::controls_conformance as c;
use walle_testkit::pg::PgContainer;

static NEXT_DB: AtomicUsize = AtomicUsize::new(0);

/// A store over a fresh database, and that database's URL.
async fn fresh(pg: &PgContainer) -> (PgControls, String) {
    let name = format!("controls_{}", NEXT_DB.fetch_add(1, Ordering::Relaxed));
    pg.create_db(&name).await;
    let url = pg.url(&name);
    let pool = PgPoolOptions::new().connect(&url).await.expect("connect");
    let store = PgControls::from_pool(pool)
        .await
        .expect("PgControls::from_pool");
    (store, url)
}

macro_rules! conformance {
    ($($check:ident),+ $(,)?) => {$(
        #[tokio::test]
        #[ignore = "needs Docker"]
        async fn $check() {
            let pg = PgContainer::start().await;
            c::$check(async || fresh(&pg).await.0).await;
        }
    )+};
}

conformance!(
    set_and_get,
    set_is_idempotent_and_updates_changed_at,
    all_lists_every_pipeline,
);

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

async fn exec(url: &str, sql: &str) -> u64 {
    let mut conn = PgConnection::connect(url).await.expect("connect");
    sqlx::query(sqlx::AssertSqlSafe(sql.to_owned()))
        .execute(&mut conn)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .rows_affected()
}

/// With a long poll, only the NOTIFY can apply a change quickly.
#[tokio::test]
#[ignore = "needs Docker"]
async fn notify_reaches_gate_within_one_second() {
    let pg = PgContainer::start().await;
    let (store, _) = fresh(&pg).await;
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
    until(&orders, true, Duration::from_secs(1)).await;
    tokio::time::timeout(Duration::from_secs(1), changes.changed())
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
    until(&orders, false, Duration::from_secs(1)).await;
    shutdown.cancel();
}

/// A change written without NOTIFY (or whose NOTIFY was missed) is applied by the poll.
#[tokio::test]
#[ignore = "needs Docker"]
async fn missed_notify_applies_by_poll() {
    let pg = PgContainer::start().await;
    let (store, url) = fresh(&pg).await;
    store
        .set_paused("orders", false, None, "alice")
        .await
        .unwrap();
    let poll = Duration::from_millis(500);
    let shutdown = CancellationToken::new();
    let watcher = store
        .watch(&pipelines(), poll, shutdown.clone())
        .await
        .unwrap();
    let gate = watcher.gate("orders");
    assert!(!gate.is_paused());

    let updated = exec(
        &url,
        "UPDATE walle.pipeline_controls SET paused = true WHERE pipeline = 'orders'",
    )
    .await;
    assert_eq!(updated, 1);
    until(&gate, true, poll + Duration::from_secs(1)).await;

    exec(
        &url,
        "INSERT INTO walle.pipeline_controls (pipeline, paused, changed_by) \
         VALUES ('audit', true, 'sql')",
    )
    .await;
    until(&watcher.gate("audit"), true, poll + Duration::from_secs(1)).await;
    shutdown.cancel();
}

/// Killing the listener's backend loses its LISTEN; the watcher reconnects and re-reads, so a
/// change made after that is still applied, without waiting for the (long) poll.
#[tokio::test]
#[ignore = "needs Docker"]
async fn listener_reconnect_rereads() {
    let pg = PgContainer::start().await;
    let (store, url) = fresh(&pg).await;
    let shutdown = CancellationToken::new();
    let watcher = store
        .watch(&pipelines(), Duration::from_secs(60), shutdown.clone())
        .await
        .unwrap();
    let gate = watcher.gate("orders");

    let pid_query = format!(
        "SELECT pid FROM pg_stat_activity \
         WHERE application_name = '{LISTENER_APPLICATION}' AND datname = current_database()"
    );
    let mut conn = PgConnection::connect(&url).await.unwrap();
    let pids: Vec<i32> = sqlx::query_scalar(sqlx::AssertSqlSafe(pid_query.clone()))
        .fetch_all(&mut conn)
        .await
        .unwrap();
    assert_eq!(pids.len(), 1, "one listener connection: {pids:?}");
    let killed: bool = sqlx::query_scalar("SELECT pg_terminate_backend($1)")
        .bind(pids[0])
        .fetch_one(&mut conn)
        .await
        .unwrap();
    assert!(killed);

    // A change while the listener may still be down: its NOTIFY may be lost, the re-read after
    // the reconnect applies it.
    store
        .set_paused("orders", true, None, "alice")
        .await
        .unwrap();
    until(&gate, true, Duration::from_secs(5)).await;

    // The listener is back on a new backend, and NOTIFYs reach it again.
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let now: Vec<i32> = sqlx::query_scalar(sqlx::AssertSqlSafe(pid_query.clone()))
            .fetch_all(&mut conn)
            .await
            .unwrap();
        if now.len() == 1 && now[0] != pids[0] {
            break;
        }
        assert!(Instant::now() < deadline, "no new listener: {now:?}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    store
        .set_paused("orders", false, None, "bob")
        .await
        .unwrap();
    until(&gate, false, Duration::from_secs(1)).await;
    shutdown.cancel();
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn paused_before_start_starts_paused() {
    let pg = PgContainer::start().await;
    let (store, _) = fresh(&pg).await;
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
