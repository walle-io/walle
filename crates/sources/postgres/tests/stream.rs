//! End to end: a publication in a real Postgres streams through etl into a `PgLog`.

use std::sync::Arc;
use std::time::{Duration, Instant};

use sqlx::{Connection, PgConnection};
use tokio_util::sync::CancellationToken;
use walle_core::emit::LogEmitter;
use walle_core::log::{LogStore, Offset, WriterLease};
use walle_core::source::Source;
use walle_core::{Change, Op, Row, SourceId, Value};
use walle_log_sql::PgLog;
use walle_source_postgres::{PostgresSource, PostgresSourceConfig};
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
    let source = PostgresSource::new(PostgresSourceConfig {
        source_id: SourceId::from("src"),
        connection_url: src.clone(),
        publication: "pub".into(),
        system_db_url: sys.clone(),
        pipeline_id: "src".into(),
        batch_max_fill_ms: PostgresSourceConfig::DEFAULT_BATCH_MAX_FILL_MS,
        memory_backpressure: None,
    });
    let shutdown = CancellationToken::new();
    let run = tokio::spawn({
        let shutdown = shutdown.clone();
        async move { source.run(emitter, shutdown).await }
    });

    // The slot must exist before the writes, or they precede the stream's start point.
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
        assert!(!run.is_finished(), "source exited early: {:?}", run.await);
        assert!(Instant::now() < deadline, "no active replication slot");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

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
