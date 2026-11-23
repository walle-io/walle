//! End to end: a publication in a real Postgres streams through etl into a `PgLog`.

use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use sqlx::{Connection, PgConnection};
use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;
use walle_core::emit::{Emitter, LogEmitter};
use walle_core::log::{LogError, LogStore, Offset, WriterLease};
use walle_core::schema::SchemaRegistry;
use walle_core::source::Source;
use walle_core::{Change, Op, Row, SourceId, Value};
use walle_log_sql::{PgLog, PgSchemaRegistry};
use walle_source_postgres::{PostgresSource, PostgresSourceConfig, SlotStats, slot_stats};
use walle_testkit::pg::PgContainer;

const PARTITIONS: u32 = 4;

async fn exec(url: &str, sql: &'static str) {
    let mut conn = PgConnection::connect(url).await.expect("connect");
    sqlx::raw_sql(sql)
        .execute(&mut conn)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
}

async fn all_changes(log: &PgLog) -> Vec<Change> {
    let mut changes = Vec::new();
    for partition in 0..PARTITIONS {
        let entries = log
            .read(partition, Offset(0), 1_000)
            .await
            .expect("read log");
        changes.extend(entries.into_iter().map(|e| e.change));
    }
    changes
}

/// The slot must exist before the writes, or they precede the stream's start point.
async fn wait_for_slot(
    src: &str,
    run: &tokio::task::JoinHandle<Result<(), walle_core::source::SourceError>>,
) {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let mut conn = PgConnection::connect(src).await.expect("connect");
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
}

fn int(v: i64) -> Value {
    Value::Int(v)
}

fn text(s: &str) -> Value {
    Value::Text(s.into())
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn streams_insert_update_delete() {
    let pg = PgContainer::start().await;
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

    let log = Arc::new(PgLog::connect(&sys, PARTITIONS).await.expect("connect log"));
    let emitter = Arc::new(LogEmitter::new(
        log.clone(),
        WriterLease {
            writer: "reader:src".into(),
            epoch: 1,
        },
    ));
    let schemas = Arc::new(
        PgSchemaRegistry::from_pool(log.pool().clone())
            .await
            .expect("schema registry"),
    );
    let source = PostgresSource::new(
        PostgresSourceConfig {
            source_id: SourceId::from("src"),
            connection_url: src.clone(),
            publication: "pub".into(),
            system_db_url: sys.clone(),
            pipeline_id: "src".into(),
            batch_max_fill_ms: PostgresSourceConfig::DEFAULT_BATCH_MAX_FILL_MS,
            memory_backpressure: None,
        },
        schemas,
    );
    let shutdown = CancellationToken::new();
    let run = tokio::spawn({
        let shutdown = shutdown.clone();
        async move { source.run(emitter, shutdown).await }
    });

    wait_for_slot(&src, &run).await;

    exec(
        &src,
        "insert into users values (1, 'a'), (2, 'b'), (3, 'c'); \
         update users set name = 'a2' where id = 1; \
         delete from users where id = 2;",
    )
    .await;

    let deadline = Instant::now() + Duration::from_secs(10);
    let mut changes = all_changes(&log).await;
    while changes.len() < 5 {
        assert!(
            Instant::now() < deadline,
            "only {} changes after 10s: {changes:?}",
            changes.len()
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
        changes = all_changes(&log).await;
    }
    assert_eq!(changes.len(), 5, "{changes:?}");
    let log_order = changes.clone();

    changes.sort_by_key(|c| c.position.as_postgres().expect("postgres position"));
    let summary: Vec<(Op, Row, Option<Row>)> = changes
        .iter()
        .map(|c| (c.op, c.key.clone(), c.after.clone()))
        .collect();
    assert_eq!(
        summary,
        vec![
            (
                Op::Insert,
                Row(vec![int(1)]),
                Some(Row(vec![int(1), text("a")]))
            ),
            (
                Op::Insert,
                Row(vec![int(2)]),
                Some(Row(vec![int(2), text("b")]))
            ),
            (
                Op::Insert,
                Row(vec![int(3)]),
                Some(Row(vec![int(3), text("c")]))
            ),
            (
                Op::Update,
                Row(vec![int(1)]),
                Some(Row(vec![int(1), text("a2")]))
            ),
            (Op::Delete, Row(vec![int(2)]), None),
        ]
    );
    // Within one key, log order (offsets in its partition) follows source order.
    for key in [1, 2] {
        let in_log: Vec<Op> = log_order
            .iter()
            .filter(|c| c.key == Row(vec![int(key)]))
            .map(|c| c.op)
            .collect();
        let expected = if key == 1 {
            vec![Op::Insert, Op::Update]
        } else {
            vec![Op::Insert, Op::Delete]
        };
        assert_eq!(in_log, expected, "log order for key {key}");
    }
    for c in &changes {
        assert_eq!(c.source_id, SourceId::from("src"));
        assert_eq!(
            (c.namespace.as_str(), c.table.as_str()),
            ("public", "users")
        );
        assert!(c.txn.is_some(), "change without txn: {c:?}");
    }

    let mut conn = PgConnection::connect(&src).await.expect("connect");
    let schemas: Vec<String> = sqlx::query_scalar(
        "select nspname::text from pg_namespace where nspname in ('etl', 'walle')",
    )
    .fetch_all(&mut conn)
    .await
    .expect("query schemas");
    assert!(
        schemas.is_empty(),
        "source DB has walle/etl schemas: {schemas:?}"
    );

    shutdown.cancel();
    tokio::time::timeout(Duration::from_secs(40), run)
        .await
        .expect("source stops after shutdown")
        .expect("source task")
        .expect("source run");
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn changes_carry_registered_schema_version() {
    let pg = PgContainer::start().await;
    pg.create_db("src").await;
    pg.create_db("sys").await;
    let src = pg.url("src");
    let sys = pg.url("sys");
    exec(
        &src,
        "create table users(id int primary key, name text); \
         create table orders(id bigint primary key, total numeric, note text); \
         create publication pub for table users, orders;",
    )
    .await;

    let log = Arc::new(PgLog::connect(&sys, PARTITIONS).await.expect("connect log"));
    let schemas = Arc::new(
        PgSchemaRegistry::from_pool(log.pool().clone())
            .await
            .expect("schema registry"),
    );
    let emitter = Arc::new(LogEmitter::new(
        log.clone(),
        WriterLease {
            writer: "reader:src".into(),
            epoch: 1,
        },
    ));
    let source = PostgresSource::new(
        PostgresSourceConfig {
            source_id: SourceId::from("src"),
            connection_url: src.clone(),
            publication: "pub".into(),
            system_db_url: sys.clone(),
            pipeline_id: "src".into(),
            batch_max_fill_ms: PostgresSourceConfig::DEFAULT_BATCH_MAX_FILL_MS,
            memory_backpressure: None,
        },
        schemas.clone(),
    );
    let shutdown = CancellationToken::new();
    let run = tokio::spawn({
        let shutdown = shutdown.clone();
        async move { source.run(emitter, shutdown).await }
    });
    wait_for_slot(&src, &run).await;

    exec(
        &src,
        "insert into users values (1, 'a'); \
         insert into orders values (1, 9.5, 'x');",
    )
    .await;

    let deadline = Instant::now() + Duration::from_secs(10);
    let mut changes = all_changes(&log).await;
    while changes.len() < 2 {
        assert!(Instant::now() < deadline, "only {changes:?} after 10s");
        tokio::time::sleep(Duration::from_millis(100)).await;
        changes = all_changes(&log).await;
    }
    assert_eq!(changes.len(), 2, "{changes:?}");

    let source_id = SourceId::from("src");
    let mut seen = Vec::new();
    for c in &changes {
        assert_ne!(c.schema_version, 0, "{c:?}");
        let schema = schemas
            .get(&source_id, &c.namespace, &c.table, c.schema_version)
            .await
            .expect("registry get")
            .unwrap_or_else(|| panic!("no registered schema for {c:?}"));
        let names: Vec<_> = schema.columns.iter().map(|col| col.name.clone()).collect();
        seen.push((c.table.clone(), names));
    }
    seen.sort();
    assert_eq!(
        seen,
        vec![
            (
                "orders".to_owned(),
                vec!["id".into(), "total".into(), "note".into()]
            ),
            ("users".to_owned(), vec!["id".into(), "name".into()]),
        ]
    );

    shutdown.cancel();
    tokio::time::timeout(Duration::from_secs(40), run)
        .await
        .expect("source stops after shutdown")
        .expect("source task")
        .expect("source run");
}

/// Holds every emit until a permit is added, so etl cannot confirm what it has read.
struct GatedEmitter {
    gate: Arc<Semaphore>,
    inner: LogEmitter,
}

#[async_trait]
impl Emitter for GatedEmitter {
    async fn emit(&self, batch: Vec<Change>) -> Result<(), LogError> {
        self.gate.acquire().await.expect("gate open").forget();
        self.inner.emit(batch).await
    }
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn slot_stats_reports_lag_and_status() {
    let pg = PgContainer::start().await;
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

    let log = Arc::new(PgLog::connect(&sys, PARTITIONS).await.expect("connect log"));
    let gate = Arc::new(Semaphore::new(0));
    let emitter = Arc::new(GatedEmitter {
        gate: gate.clone(),
        inner: LogEmitter::new(
            log.clone(),
            WriterLease {
                writer: "reader:src".into(),
                epoch: 1,
            },
        ),
    });
    let schemas = Arc::new(
        PgSchemaRegistry::from_pool(log.pool().clone())
            .await
            .expect("schema registry"),
    );
    let source = PostgresSource::new(
        PostgresSourceConfig {
            source_id: SourceId::from("src"),
            connection_url: src.clone(),
            publication: "pub".into(),
            system_db_url: sys.clone(),
            pipeline_id: "src".into(),
            batch_max_fill_ms: PostgresSourceConfig::DEFAULT_BATCH_MAX_FILL_MS,
            memory_backpressure: None,
        },
        schemas,
    );
    let slot = source.slot_name();
    let shutdown = CancellationToken::new();
    let run = tokio::spawn({
        let shutdown = shutdown.clone();
        async move { source.run(emitter, shutdown).await }
    });
    wait_for_slot(&src, &run).await;

    exec(
        &src,
        "insert into users select g, repeat('x', 100) from generate_series(1, 200) g;",
    )
    .await;

    let mut conn = PgConnection::connect(&src).await.expect("connect");
    let deadline = Instant::now() + Duration::from_secs(10);
    let stats: SlotStats = loop {
        let stats = slot_stats(&mut conn, &slot)
            .await
            .expect("slot stats")
            .expect("slot exists");
        if stats.lag_bytes > 0 {
            break stats;
        }
        assert!(Instant::now() < deadline, "no lag after 10s: {stats:?}");
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    assert_eq!(stats.wal_status.as_deref(), Some("reserved"), "{stats:?}");

    gate.add_permits(1_000_000);
    shutdown.cancel();
    tokio::time::timeout(Duration::from_secs(40), run)
        .await
        .expect("source stops after shutdown")
        .expect("source task")
        .expect("source run");
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn slot_stats_absent_slot_is_none() {
    let pg = PgContainer::start().await;
    pg.create_db("src").await;
    let mut conn = PgConnection::connect(&pg.url("src"))
        .await
        .expect("connect");
    let stats = slot_stats(&mut conn, "walle_no_such_slot")
        .await
        .expect("slot stats");
    assert_eq!(stats, None);
}
