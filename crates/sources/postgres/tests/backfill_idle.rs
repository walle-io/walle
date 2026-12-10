//! Backfills on an idle source cluster: nothing writes WAL but walle's own reader, so a chunk's
//! frontier only moves on the walsender's keepalives.
//!
//! The system DB runs in a second container, so walle's own log writes put no WAL on the source
//! cluster.

use std::sync::Arc;
use std::time::{Duration, Instant};

use sqlx::{Connection, PgConnection};
use tokio_util::sync::CancellationToken;
use walle_core::SourceId;
use walle_core::backfill::{Backfill, BackfillState, BackfillStore, NewBackfill};
use walle_core::emit::LogEmitter;
use walle_core::log::{LogNamespaces, WriterLease};
use walle_core::source::{Source, SourceError};
use walle_log_sql::{PgBackfills, PgLog, PgSchemaRegistry};
use walle_source_postgres::{
    BackfillConfig, PostgresSource, PostgresSourceConfig, StateStoreConfig,
};
use walle_testkit::pg::PgContainer;

const ROWS: i64 = 100;

async fn exec(url: &str, sql: &str) {
    let mut conn = PgConnection::connect(url).await.expect("connect");
    sqlx::raw_sql(sqlx::AssertSqlSafe(sql.to_owned()))
        .execute(&mut conn)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
}

async fn scalar_i64(url: &str, sql: &str) -> i64 {
    let mut conn = PgConnection::connect(url).await.expect("connect");
    sqlx::query_scalar(sqlx::AssertSqlSafe(sql.to_owned()))
        .fetch_one(&mut conn)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
}

/// A reader on a source cluster that hosts nothing else, with its system DB on another one.
struct IdleReader {
    _source: PgContainer,
    _system: PgContainer,
    src: String,
    backfills: Arc<PgBackfills>,
    shutdown: CancellationToken,
    run: tokio::task::JoinHandle<Result<(), SourceError>>,
}

/// Starts both clusters and a reader with `chunk_size`; `wal_sender_timeout`, if set, is set on
/// the source cluster (`ALTER SYSTEM`, by the test as superuser) before the reader connects.
/// Returns once the table is filled and the slot confirmed every write.
async fn idle_reader(chunk_size: u32, wal_sender_timeout: Option<&str>) -> IdleReader {
    let (source, system) = tokio::join!(PgContainer::start(), PgContainer::start());
    source.create_db("src").await;
    system.create_db("sys").await;
    let (src, sys) = (source.url("src"), system.url("sys"));
    if let Some(timeout) = wal_sender_timeout {
        exec(
            &src,
            &format!("alter system set wal_sender_timeout = '{timeout}'"),
        )
        .await;
        exec(&src, "select pg_reload_conf()").await;
    }
    exec(
        &src,
        "create table t(id int primary key, v int not null); \
         create publication pub for table t;",
    )
    .await;

    let root = PgLog::connect(&sys, 4).await.expect("connect log");
    let log = root
        .open(&SourceId::from("src"))
        .await
        .expect("open the source's log view");
    let emitter = Arc::new(LogEmitter::new(
        log,
        WriterLease {
            writer: "reader:src".into(),
            epoch: 1,
        },
    ));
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
    let source_pg = PostgresSource::new(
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
    .with_backfills(
        backfills.clone(),
        BackfillConfig {
            chunk_size,
            poll_interval: Duration::from_millis(200),
            frontier_poll: Duration::from_millis(100),
            retry_backoff: Duration::from_millis(200),
            ..BackfillConfig::default()
        },
    );
    let shutdown = CancellationToken::new();
    let run = tokio::spawn({
        let shutdown = shutdown.clone();
        async move { source_pg.run(emitter, shutdown).await }
    });

    let deadline = Instant::now() + Duration::from_secs(60);
    while scalar_i64(
        &src,
        "select count(*) from pg_replication_slots where database = 'src' and active",
    )
    .await
        == 0
    {
        assert!(!run.is_finished(), "source exited early");
        assert!(Instant::now() < deadline, "no active replication slot");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    // Filled after the slot exists, so the fill is streamed and its commit confirmed.
    exec(
        &src,
        &format!("insert into t select i, i from generate_series(1, {ROWS}) i"),
    )
    .await;
    let written = scalar_i64(&src, "select (pg_current_wal_lsn() - '0/0')::int8").await;
    let deadline = Instant::now() + Duration::from_secs(120);
    loop {
        let confirmed = scalar_i64(
            &src,
            "select coalesce(max((confirmed_flush_lsn - '0/0')::int8), 0) \
             from pg_replication_slots where database = 'src'",
        )
        .await;
        if confirmed >= written {
            break;
        }
        assert!(!run.is_finished(), "source exited early");
        assert!(
            Instant::now() < deadline,
            "slot confirmed {confirmed}, written {written}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    IdleReader {
        _source: source,
        _system: system,
        src,
        backfills,
        shutdown,
        run,
    }
}

impl IdleReader {
    async fn backfill(&self) -> String {
        self.backfills
            .create(NewBackfill {
                source_id: SourceId::from("src"),
                namespace: "public".into(),
                table: "t".into(),
                filter: None,
                pipelines: None,
                initial: None,
                key: None,
                parallelism: None,
            })
            .await
            .expect("create backfill")
            .id
    }

    /// Waits up to `limit` for `id` to complete; returns it and how long it took.
    async fn completed_within(&self, id: &str, limit: Duration) -> (Backfill, Duration) {
        let started = Instant::now();
        loop {
            let b = self.backfills.get(id).await.expect("get").expect("exists");
            if b.state == BackfillState::Completed {
                return (b, started.elapsed());
            }
            assert!(!self.run.is_finished(), "reader exited early");
            assert!(
                started.elapsed() < limit,
                "backfill not completed within {limit:?}: {b:?}"
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    async fn stop(self) {
        self.shutdown.cancel();
        tokio::time::timeout(Duration::from_secs(40), self.run)
            .await
            .expect("reader stops")
            .expect("reader task")
            .expect("reader run");
    }
}

/// Right after `pg_switch_wal()` the insert LSN sits just past the new segment's long page header
/// (40 bytes), where no record ends. A chunk read then must not wait for a record that only the
/// next write would bring. It does not: the switch is WAL the background writer answers with a
/// standby snapshot record within about 15 s, past the header, and the slot's confirmed position
/// follows it (7 to 13 s measured). 90 s is a generous bound; `wal_sender_timeout` plays no part
/// (see `idle_chunk_wait_by_wal_sender_timeout`).
#[tokio::test]
#[ignore = "needs Docker"]
async fn chunk_after_wal_switch_on_an_idle_cluster_is_dispatched() {
    let r = idle_reader(1_000, None).await;
    let mut conn = PgConnection::connect(&r.src).await.expect("connect");
    sqlx::query("select pg_switch_wal()")
        .execute(&mut conn)
        .await
        .expect("switch wal");
    let gap: i64 = sqlx::query_scalar(
        "select (pg_current_wal_insert_lsn() - pg_current_wal_flush_lsn())::int8",
    )
    .fetch_one(&mut conn)
    .await
    .expect("insert and flush lsn");
    assert_eq!(gap, 40, "insert lsn - flush lsn right after the switch");
    let lsn = "select (pg_current_wal_insert_lsn() - '0/0')::int8";
    let switched: i64 = sqlx::query_scalar(lsn)
        .fetch_one(&mut conn)
        .await
        .expect("insert lsn");

    let id = r.backfill().await;
    let (b, took) = r.completed_within(&id, Duration::from_secs(90)).await;
    let now: i64 = sqlx::query_scalar(lsn)
        .fetch_one(&mut conn)
        .await
        .expect("insert lsn");
    eprintln!(
        "idle cluster after a WAL switch: one chunk completed in {took:?}; \
         the insert lsn moved {} bytes past the header meanwhile",
        now - switched
    );
    assert_eq!(b.rows, ROWS as u64);
    r.stop().await;
}

/// Not a check but a measurement (printed with `--nocapture`): how long a one-chunk backfill
/// waits on an idle cluster, with the default `wal_sender_timeout` and with 5 s, when the last
/// WAL is a commit (nothing before it), a `CHECKPOINT` or a WAL switch (non-commit WAL the
/// frontier must reach through the slot's confirmed position).
#[tokio::test]
#[ignore = "needs Docker; a measurement"]
async fn idle_chunk_wait_by_wal_sender_timeout() {
    for timeout in [None, Some("5s")] {
        let r = idle_reader(1_000, timeout).await;
        let mut conn = PgConnection::connect(&r.src).await.expect("connect");
        let setting: String = sqlx::query_scalar("select current_setting('wal_sender_timeout')")
            .fetch_one(&mut conn)
            .await
            .expect("setting");
        for before in [None, Some("checkpoint"), Some("select pg_switch_wal()")] {
            if let Some(sql) = before {
                sqlx::raw_sql(sql).execute(&mut conn).await.expect(sql);
            }
            let id = r.backfill().await;
            let (b, took) = r.completed_within(&id, Duration::from_secs(300)).await;
            assert_eq!(b.rows, ROWS as u64);
            eprintln!(
                "idle cluster, wal_sender_timeout = {setting}, after {}: one chunk in {took:?}",
                before.unwrap_or("the fill's commit")
            );
        }
        r.stop().await;
    }
}
