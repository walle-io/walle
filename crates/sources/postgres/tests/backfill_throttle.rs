//! The backfill throttle against a real Postgres source (`WALLE_TEST_PG`, default 17): the slot
//! lag signal, yielding to a waiting `ALTER TABLE`, and the signals an unprivileged role cannot
//! read. The test harness (never walle) writes to the source: it holds the reader's acks, takes
//! locks and alters a table.

use std::sync::Arc;
use std::time::{Duration, Instant};

use sqlx::{Connection, PgConnection};
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;
use walle_core::backfill::{
    Backfill, BackfillState, BackfillStore, NewBackfill, ThrottleMode, ThrottleView,
};
use walle_core::emit::{EmitFuture, Emitter, LogEmitter};
use walle_core::log::{LogNamespaces, WriterLease};
use walle_core::source::{Source, SourceError};
use walle_core::{Change, SourceId};
use walle_log_sql::{PgBackfills, PgLog, PgSchemaRegistry};
use walle_source_postgres::backfill_testing::{SignalRequest, connect, read_signals};
use walle_source_postgres::{
    BackfillConfig, PostgresSource, PostgresSourceConfig, StateStoreConfig, ThrottleConfig,
};
use walle_testkit::pg::PgContainer;

async fn exec(url: &str, sql: &str) {
    let mut conn = PgConnection::connect(url).await.expect("connect");
    sqlx::raw_sql(sqlx::AssertSqlSafe(sql.to_owned()))
        .execute(&mut conn)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
}

/// The reader's emitter, whose stream emits resolve only while `open`: the reader acks nothing
/// (its slot stays put) while it is closed, as when the log stalls. Appends still happen, in
/// order; only their futures wait.
struct HeldEmitter {
    inner: Arc<dyn Emitter>,
    open: watch::Receiver<bool>,
    /// How many stream emits were dispatched while closed.
    held: watch::Sender<usize>,
}

impl Emitter for HeldEmitter {
    fn dispatch(&self, batch: Vec<Change>) -> EmitFuture {
        let emit = self.inner.dispatch(batch);
        if !*self.open.borrow() {
            self.held.send_modify(|n| *n += 1);
        }
        let mut open = self.open.clone();
        Box::pin(async move {
            let _ = open.wait_for(|open| *open).await;
            emit.await
        })
    }

    fn dispatch_as(&self, writer: &str, batch: Vec<Change>) -> EmitFuture {
        self.inner.dispatch_as(writer, batch)
    }

    fn epoch(&self) -> u64 {
        self.inner.epoch()
    }

    fn fence(&self, writers: &[&str]) -> EmitFuture {
        self.inner.fence(writers)
    }

    fn reset(&self) {
        self.inner.reset();
    }
}

struct Reader {
    _pg: PgContainer,
    src: String,
    backfills: Arc<PgBackfills>,
    /// Lets the reader's stream emits resolve.
    open: watch::Sender<bool>,
    /// The stream emits dispatched while `open` was false.
    held: watch::Receiver<usize>,
    shutdown: CancellationToken,
    run: tokio::task::JoinHandle<Result<(), SourceError>>,
}

/// Starts Postgres, runs `ddl` in the source and starts a reader on publication `pub`.
async fn reader(ddl: &str, config: BackfillConfig) -> Reader {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .with_test_writer()
        .try_init();
    let pg = PgContainer::start().await;
    pg.create_db("src").await;
    pg.create_db("sys").await;
    let (src, sys) = (pg.url("src"), pg.url("sys"));
    exec(&src, ddl).await;
    let root = PgLog::connect(&sys, 4).await.expect("connect log");
    let log = root
        .open(&SourceId::from("src"))
        .await
        .expect("open the source's log view");
    let (open, open_rx) = watch::channel(true);
    let (held_tx, held) = watch::channel(0);
    let emitter = Arc::new(HeldEmitter {
        inner: Arc::new(LogEmitter::new(
            log,
            WriterLease {
                writer: "reader:src".into(),
                epoch: 1,
            },
        )),
        open: open_rx,
        held: held_tx,
    });
    let schemas = Arc::new(
        PgSchemaRegistry::from_pool(root.read_pool().clone())
            .await
            .expect("schema registry"),
    );
    let backfills = Arc::new(
        PgBackfills::from_pool(root.read_pool().clone())
            .await
            .expect("backfill store"),
    );
    let source = PostgresSource::new(
        PostgresSourceConfig {
            source_id: SourceId::from("src"),
            connection_url: src.clone(),
            publication: "pub".into(),
            state_store: StateStoreConfig::Postgres(sys.clone()),
            pipeline_id: "src".into(),
            batch_max_fill_ms: PostgresSourceConfig::DEFAULT_BATCH_MAX_FILL_MS,
            max_in_flight: PostgresSourceConfig::DEFAULT_MAX_IN_FLIGHT,
            memory_backpressure: None,
        },
        schemas,
    )
    .with_backfills(backfills.clone(), config);
    let shutdown = CancellationToken::new();
    let run = tokio::spawn({
        let shutdown = shutdown.clone();
        async move { source.run(emitter, shutdown).await }
    });
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let mut conn = PgConnection::connect(&src).await.expect("connect");
        let slots: i64 = sqlx::query_scalar(
            "select count(*) from pg_replication_slots where database = 'src' and active",
        )
        .fetch_one(&mut conn)
        .await
        .expect("query slots");
        if slots > 0 {
            break;
        }
        assert!(!run.is_finished(), "source exited early");
        assert!(Instant::now() < deadline, "no active replication slot");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    Reader {
        _pg: pg,
        src,
        backfills,
        open,
        held,
        shutdown,
        run,
    }
}

fn config(throttle: ThrottleConfig) -> BackfillConfig {
    BackfillConfig {
        chunk_size: 100,
        poll_interval: Duration::from_millis(200),
        frontier_poll: Duration::from_millis(100),
        retry_backoff: Duration::from_millis(200),
        throttle,
        ..BackfillConfig::default()
    }
}

impl Reader {
    async fn backfill(&self, table: &str, filter: Option<&str>) -> String {
        self.backfills
            .create(NewBackfill {
                source_id: SourceId::from("src"),
                namespace: "public".into(),
                table: table.into(),
                filter: filter.map(Into::into),
                pipelines: None,
                initial: None,
                key: None,
                parallelism: None,
            })
            .await
            .expect("create backfill")
            .id
    }

    async fn until(&self, id: &str, what: &str, done: impl Fn(&Backfill) -> bool) -> Backfill {
        let deadline = Instant::now() + Duration::from_secs(120);
        loop {
            let b = self.backfills.get(id).await.expect("get").expect("exists");
            if done(&b) {
                return b;
            }
            assert!(!self.run.is_finished(), "reader exited early");
            assert!(Instant::now() < deadline, "{what}: {b:?}");
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    /// Waits until the recorded throttle satisfies `done`.
    async fn until_throttle(
        &self,
        what: &str,
        done: impl Fn(&ThrottleView) -> bool,
    ) -> ThrottleView {
        let deadline = Instant::now() + Duration::from_secs(120);
        loop {
            let view = self
                .backfills
                .throttle(&SourceId::from("src"))
                .await
                .expect("throttle");
            if let Some(view) = view.as_ref().filter(|v| done(v)) {
                return view.clone();
            }
            assert!(!self.run.is_finished(), "reader exited early");
            if Instant::now() >= deadline {
                let slots = self.slot_lags().await;
                let backfills = self.backfills.list(None, &[]).await;
                panic!(
                    "{what}: last throttle record {view:?}; slot lag (bytes) {slots:?}; \
                     backfills {backfills:?}"
                );
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    /// Every logical slot of the source database and how far it is behind, in bytes, measured
    /// as the throttle does (`pg_current_wal_lsn() - confirmed_flush_lsn`).
    async fn slot_lags(&self) -> Vec<(String, bool, Option<i64>)> {
        let mut conn = PgConnection::connect(&self.src).await.expect("connect");
        sqlx::query_as(
            "select slot_name::text, active, \
                    (pg_current_wal_lsn() - confirmed_flush_lsn)::int8 \
             from pg_replication_slots where database = 'src' order by slot_name",
        )
        .fetch_all(&mut conn)
        .await
        .expect("query slots")
    }

    async fn stop(self) {
        self.shutdown.cancel();
        self.run.await.expect("join").expect("reader");
    }
}

/// The slot falling behind past `max_slot_lag` (the reader acks nothing while its emits are
/// held) lowers the read limit; once the reader catches up the limit comes back.
#[tokio::test]
#[ignore = "needs Docker"]
async fn slot_lag_throttles_and_recovers() {
    let r = reader(
        "create table t (id int primary key, pad text);
         insert into t select g, repeat('x', 100) from generate_series(1, 2000) g;
         create publication pub for table t;",
        BackfillConfig {
            // Keeps the backfill running for the whole test.
            max_rows_per_second: Some(20),
            ..config(ThrottleConfig {
                interval: Duration::from_millis(500),
                max_slot_lag: Some(1024 * 1024),
                ..ThrottleConfig::default()
            })
        },
    )
    .await;
    let id = r.backfill("t", None).await;
    r.until(&id, "running", |b| b.state == BackfillState::Running)
        .await;
    let running = r
        .until_throttle("first record", |v| v.state == ThrottleMode::Running)
        .await;
    assert_eq!((running.limit, running.max), (4, 4));

    // The reader stops acking. A quiescent reader (no change emitted and unresolved) confirms
    // the keepalives' WAL position, which can run ahead into a transaction not yet committed:
    // WAL written while it is idle never piles up behind its slot. So one held emit is in
    // flight first.
    r.open.send_replace(false);
    exec(&r.src, "insert into t values (200001, 'z')").await;
    let mut held = r.held.clone();
    tokio::time::timeout(Duration::from_secs(30), held.wait_for(|n| *n > 0))
        .await
        .expect("the reader never dispatched the held change")
        .expect("emitter alive");
    // About 3 MiB of WAL piles up behind the slot. The transaction stays open a while after its
    // inserts, so the walsender has caught up and sent keepalives inside it before it commits:
    // a reader confirming them would keep its slot near the WAL end.
    exec(
        &r.src,
        "insert into t select g, repeat('y', 1000) from generate_series(100001, 103000) g;
         select pg_sleep(1);",
    )
    .await;
    let lowered = r
        .until_throttle("throttled by the slot lag", |v| {
            v.state != ThrottleMode::Running && v.reasons == ["slot_lag"]
        })
        .await;
    assert!(lowered.limit < 4, "{lowered:?}");

    r.open.send_replace(true);
    let back = r
        .until_throttle("running again", |v| v.state == ThrottleMode::Running)
        .await;
    assert_eq!(back.limit, 4);
    assert!(back.reasons.is_empty());
    assert!(back.updated_at > lowered.updated_at);
    r.stop().await;
}

/// A chunk read that holds a lock an `ALTER TABLE` waits on is cancelled within an interval:
/// the `ALTER` completes long before the chunk's query would have, and the backfill still
/// completes, reading the chunk again.
#[tokio::test]
#[ignore = "needs Docker"]
async fn waiting_ddl_cancels_the_blocking_chunk() {
    yields_to_ddl(true).await;
}

/// The same with the throttle off: yielding to DDL is a setting of its own.
#[tokio::test]
#[ignore = "needs Docker"]
async fn waiting_ddl_cancels_the_blocking_chunk_with_the_throttle_off() {
    yields_to_ddl(false).await;
}

async fn yields_to_ddl(enabled: bool) {
    let interval = Duration::from_secs(1);
    let r = reader(
        "create table t (id int primary key, v text);
         insert into t values (1, 'a');
         create table ctl (s float8);
         insert into ctl values (30);
         create publication pub for table t;",
        config(ThrottleConfig {
            enabled,
            interval,
            ..ThrottleConfig::default()
        }),
    )
    .await;
    // The chunk's query sleeps `ctl.s` seconds while holding its lock on `t`.
    let id = r
        .backfill(
            "t",
            Some("(select pg_sleep(s) from public.ctl) is not null"),
        )
        .await;
    let mut admin = PgConnection::connect(&r.src).await.expect("connect");
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let sleeping: i64 = sqlx::query_scalar(
            "select count(*) from pg_stat_activity \
             where application_name = 'walle_backfill' and state = 'active' \
               and query like '%pg_sleep%'",
        )
        .fetch_one(&mut admin)
        .await
        .expect("activity");
        if sleeping > 0 {
            break;
        }
        assert!(Instant::now() < deadline, "the chunk never started");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    // The chunk read again after the yield runs at once.
    exec(&r.src, "update ctl set s = 0").await;
    let started = Instant::now();
    exec(&r.src, "alter table t add column c int").await;
    let waited = started.elapsed();
    assert!(
        waited < interval + Duration::from_secs(2),
        "the ALTER waited {waited:?}"
    );
    // A change shows the stream the new column, so the redone chunk's schema matches.
    exec(&r.src, "insert into t values (2, 'b', 7)").await;
    let b = r
        .until(&id, "completed", |b| b.state == BackfillState::Completed)
        .await;
    assert!(b.rows >= 1, "{b:?}");
    let view = r
        .backfills
        .throttle(&SourceId::from("src"))
        .await
        .expect("throttle")
        .expect("recorded");
    assert_eq!(view.state, ThrottleMode::Running, "back after the yield");
    r.stop().await;
}

/// Without `pg_read_all_stats` (`pg_monitor`) other roles' sessions are hidden: the active
/// backends and the longest query are unavailable, never zero. The slot lag and the lock
/// waiters (from `pg_locks`) are readable by any role.
#[tokio::test]
#[ignore = "needs Docker"]
async fn signals_without_pg_monitor_are_unavailable() {
    let pg = PgContainer::start().await;
    pg.create_db("src").await;
    let src = pg.url("src");
    exec(&src, "create role plain login password 'pw'").await;
    exec(
        &src,
        "select pg_create_logical_replication_slot('walle_test', 'pgoutput')",
    )
    .await;
    // Another role's session in the source database, busy with a query.
    let busy = tokio::spawn({
        let src = src.clone();
        async move { exec(&src, "select pg_sleep(30)").await }
    });
    let mut superuser = connect(&src).await.expect("connect");
    let req = SignalRequest {
        slot: "walle_test",
        chunk_pids: &[],
        load: true,
        replay_lag: true,
    };
    // Until the busy session shows.
    let deadline = Instant::now() + Duration::from_secs(30);
    let full = loop {
        let full = read_signals(&mut superuser, req).await.expect("signals");
        if full.active_backends.is_some_and(|n| n >= 1) {
            break full;
        }
        assert!(Instant::now() < deadline, "{full:?}");
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    assert!(full.hidden.is_empty(), "{full:?}");
    assert!(full.longest_query.is_some());
    assert_eq!(full.replay_lag, Some(Duration::ZERO), "no standby");
    assert!(full.slot_lag.is_some());

    let plain = src.replacen("postgres:postgres@", "plain:pw@", 1);
    let mut plain = connect(&plain).await.expect("connect as plain");
    let hidden = read_signals(&mut plain, req).await.expect("signals");
    assert_eq!(hidden.active_backends, None, "{hidden:?}");
    assert_eq!(hidden.longest_query, None);
    assert_eq!(hidden.hidden, ["active_backends", "query_age"]);
    assert_eq!(
        hidden.lock_waiters,
        Some(0),
        "pg_locks is readable by every role"
    );
    assert!(
        hidden.slot_lag.is_some(),
        "pg_replication_slots is readable"
    );
    // Without the load signals (the throttle off) only the waiting sessions are looked for.
    let yield_only = read_signals(&mut plain, SignalRequest { load: false, ..req })
        .await
        .expect("signals");
    assert_eq!(
        yield_only,
        walle_source_postgres::backfill_testing::SourceSignals::default()
    );
    busy.abort();
    exec(&src, "select pg_drop_replication_slot('walle_test')").await;
}
