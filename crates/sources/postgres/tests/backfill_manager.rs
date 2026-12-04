//! The backfill manager inside a real reader: a real Postgres source, `PgLog` and `PgBackfills`.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use sqlx::{Connection, PgConnection};
use tokio_util::sync::CancellationToken;
use walle_core::backfill::{Backfill, BackfillState, BackfillStore, NewBackfill};
use walle_core::emit::LogEmitter;
use walle_core::log::{LogNamespaces, LogStore, Offset, WriterLease};
use walle_core::source::{Source, SourceError};
use walle_core::{Change, Op, Origin, SourceId, Value};
use walle_log_sql::{PgBackfills, PgLog, PgSchemaRegistry};
use walle_source_postgres::{
    BackfillConfig, InitialSnapshot, PostgresSource, PostgresSourceConfig,
};
use walle_testkit::pg::PgContainer;

const PARTITIONS: u32 = 4;

async fn exec(url: &str, sql: &str) {
    let mut conn = PgConnection::connect(url).await.expect("connect");
    sqlx::raw_sql(sqlx::AssertSqlSafe(sql.to_owned()))
        .execute(&mut conn)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
}

/// A running reader with the backfill manager.
struct Reader {
    _pg: PgContainer,
    src: String,
    log: Arc<dyn LogStore>,
    backfills: Arc<PgBackfills>,
    shutdown: CancellationToken,
    run: tokio::task::JoinHandle<Result<(), SourceError>>,
}

/// Starts Postgres, runs `ddl` in the source and starts a reader on publication `pub`.
async fn reader(ddl: &str, config: BackfillConfig) -> Reader {
    let pg = PgContainer::start().await;
    pg.create_db("src").await;
    pg.create_db("sys").await;
    let (src, sys) = (pg.url("src"), pg.url("sys"));
    exec(&src, ddl).await;

    let root = PgLog::connect(&sys, PARTITIONS).await.expect("connect log");
    let log = root
        .open(&SourceId::from("src"))
        .await
        .expect("open the source's log view");
    let emitter = Arc::new(LogEmitter::new(
        log.clone(),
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
    let source = PostgresSource::new(
        PostgresSourceConfig {
            source_id: SourceId::from("src"),
            connection_url: src.clone(),
            publication: "pub".into(),
            system_db_url: sys.clone(),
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
    // The slot must exist before writes, or they precede the stream's start point.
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
        log,
        backfills,
        shutdown,
        run,
    }
}

fn config() -> BackfillConfig {
    BackfillConfig {
        chunk_size: 100,
        poll_interval: Duration::from_millis(200),
        frontier_poll: Duration::from_millis(100),
        retry_backoff: Duration::from_millis(200),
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
            })
            .await
            .expect("create backfill")
            .id
    }

    async fn get(&self, id: &str) -> Backfill {
        self.backfills.get(id).await.expect("get").expect("exists")
    }

    async fn until(&self, id: &str, what: &str, done: impl Fn(&Backfill) -> bool) -> Backfill {
        let deadline = Instant::now() + Duration::from_secs(120);
        loop {
            let b = self.get(id).await;
            if done(&b) {
                return b;
            }
            assert!(!self.run.is_finished(), "reader exited early");
            assert!(Instant::now() < deadline, "{what}: {b:?}");
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    /// Every log entry, per partition in offset order.
    async fn partitions(&self) -> Vec<Vec<Change>> {
        let mut out = Vec::new();
        for partition in 0..PARTITIONS {
            let mut changes = Vec::new();
            let mut from = Offset(0);
            loop {
                let entries = self.log.read(partition, from, 1_000).await.expect("read");
                let Some(last) = entries.last() else { break };
                from = Offset(last.offset.0 + 1);
                changes.extend(entries.into_iter().map(|e| e.change));
            }
            out.push(changes);
        }
        out
    }

    /// Waits until the log holds a stream change of `table` with key `id`.
    async fn until_streamed(&self, table: &str, id: i64) {
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            let found = self.partitions().await.into_iter().flatten().any(|c| {
                c.origin == Origin::Stream && c.table == table && c.key.0 == [Value::Int(id)]
            });
            if found {
                return;
            }
            assert!(!self.run.is_finished(), "reader exited early");
            assert!(
                Instant::now() < deadline,
                "no stream change of {table} {id}"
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

fn int(change: &Change, at: usize) -> i64 {
    match change.after.as_ref().map(|row| &row.0[at]) {
        Some(Value::Int(v)) => *v,
        other => panic!("column {at} of {change:?}: {other:?}"),
    }
}

fn key(change: &Change) -> i64 {
    match change.key.0.as_slice() {
        [Value::Int(k)] => *k,
        other => panic!("key {other:?}"),
    }
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn whole_table_backfill_lands_once_in_order() {
    const ROWS: i64 = 2_000;
    let r = reader(
        &format!(
            "create table t(id int primary key, v int not null); \
             insert into t select i, 0 from generate_series(1, {ROWS}) i; \
             create publication pub for table t;"
        ),
        config(),
    )
    .await;
    let id = r.backfill("t", None).await;

    // Live writes during the backfill: each bumps a key's version `v`.
    let src = r.src.clone();
    let writing = CancellationToken::new();
    let writer = tokio::spawn({
        let writing = writing.clone();
        async move {
            let mut conn = PgConnection::connect(&src).await.expect("connect");
            let mut n = 0i64;
            while !writing.is_cancelled() {
                let k = (n * 7919) % ROWS + 1;
                sqlx::query("update t set v = v + 1 where id = $1")
                    .bind(k as i32)
                    .execute(&mut conn)
                    .await
                    .expect("update");
                n += 1;
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            n
        }
    });
    let b = r
        .until(&id, "backfill completes", |b| {
            b.state == BackfillState::Completed
        })
        .await;
    writing.cancel();
    let updates = writer.await.unwrap();
    assert!(updates > 0);
    // A marker after every update: once it is in the log, so is every update.
    exec(&r.src, "update t set v = v + 1 where id = 1").await;
    let mut conn = PgConnection::connect(&r.src).await.expect("connect");
    let final_v: HashMap<i64, i64> = sqlx::query_as::<_, (i32, i32)>("select id, v from t")
        .fetch_all(&mut conn)
        .await
        .expect("final rows")
        .into_iter()
        .map(|(k, v)| (i64::from(k), i64::from(v)))
        .collect();
    let deadline = Instant::now() + Duration::from_secs(30);
    let partitions = loop {
        let partitions = r.partitions().await;
        let marker = partitions
            .iter()
            .flatten()
            .any(|c| c.origin == Origin::Stream && key(c) == 1 && int(c, 1) == final_v[&1]);
        if marker {
            break partitions;
        }
        assert!(Instant::now() < deadline, "marker never streamed");
        tokio::time::sleep(Duration::from_millis(100)).await;
    };

    let mut reads: HashMap<i64, usize> = HashMap::new();
    let mut last: HashMap<i64, i64> = HashMap::new();
    for changes in &partitions {
        let mut last_backfill_position = None;
        for c in changes {
            let k = key(c);
            let v = int(c, 1);
            // Per key the version never goes back in log order: no backfilled row lands after
            // a newer live change.
            if let Some(&before) = last.get(&k) {
                assert!(v >= before, "key {k}: {v} after {before} ({c:?})");
            }
            last.insert(k, v);
            if c.op == Op::Read {
                *reads.entry(k).or_default() += 1;
                assert_eq!(
                    c.origin,
                    Origin::Backfill {
                        backfill_id: id.clone(),
                        pipelines: None
                    }
                );
                assert!(c.schema_version > 0);
                // One writer's appends to a partition stay position-ordered.
                assert!(Some(&c.position) > last_backfill_position.as_ref());
                last_backfill_position = Some(c.position.clone());
            }
        }
    }
    assert!(reads.values().all(|&n| n == 1), "every row lands once");
    assert_eq!(reads.len() as u64, b.rows);
    assert_eq!(b.rows + b.evicted, ROWS as u64);
    // Every row reached the log (as its backfilled row or a live change) and ends current.
    for (k, v) in &final_v {
        assert_eq!(last.get(k), Some(v), "key {k}");
    }
    r.stop().await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn table_dropped_mid_backfill_fails_backfill_not_reader() {
    let r = reader(
        "create table t(id int primary key, v int not null); \
         insert into t select i, i from generate_series(1, 20000) i; \
         create table u(id int primary key); \
         create publication pub for table t, u;",
        BackfillConfig {
            max_rows_per_second: Some(1_000),
            ..config()
        },
    )
    .await;
    let id = r.backfill("t", None).await;
    r.until(&id, "a chunk is durable", |b| b.chunks >= 1).await;
    exec(&r.src, "drop table t").await;
    let b = r
        .until(&id, "backfill fails", |b| b.state == BackfillState::Failed)
        .await;
    assert!(
        b.error
            .as_deref()
            .unwrap_or("")
            .contains("not in the publication"),
        "{b:?}"
    );
    // The reader keeps streaming the other tables.
    exec(&r.src, "insert into u values (1)").await;
    r.until_streamed("u", 1).await;
    r.stop().await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn invalid_backfills_fail_with_reason() {
    let r = reader(
        "create table t(id int primary key, v int not null); \
         insert into t values (1, 1), (2, 2); \
         create table np(id int primary key); insert into np values (1); \
         create table nopk(id int, v int); insert into nopk values (1, 1); \
         create publication pub for table t, nopk;",
        config(),
    )
    .await;
    let cases = [
        (r.backfill("np", None).await, "not in the publication"),
        (r.backfill("nopk", None).await, "no primary key"),
        (
            r.backfill("t", Some("no_such_column > 0")).await,
            "filter failed",
        ),
    ];
    for (id, reason) in &cases {
        let b = r
            .until(id, "backfill fails", |b| b.state == BackfillState::Failed)
            .await;
        assert!(
            b.error.as_deref().unwrap_or("").contains(reason),
            "{reason}: {b:?}"
        );
        assert_eq!(b.rows, 0);
    }
    exec(&r.src, "insert into t values (3, 3)").await;
    r.until_streamed("t", 3).await;
    let reads = r
        .partitions()
        .await
        .into_iter()
        .flatten()
        .filter(|c| c.op == Op::Read)
        .count();
    assert_eq!(reads, 0, "a failed backfill emits nothing");
    r.stop().await;
}

/// Runs a reader on `src` until it is stopped; `epoch` is the writer lease of this process.
fn spawn_reader(
    src: &str,
    sys: &str,
    log: &Arc<dyn LogStore>,
    schemas: Arc<PgSchemaRegistry>,
    backfills: &Arc<PgBackfills>,
    initial: Vec<InitialSnapshot>,
    epoch: u64,
) -> (
    CancellationToken,
    tokio::task::JoinHandle<Result<(), SourceError>>,
) {
    let emitter = Arc::new(LogEmitter::new(
        log.clone(),
        WriterLease {
            writer: "reader:src".into(),
            epoch,
        },
    ));
    let source = PostgresSource::new(
        PostgresSourceConfig {
            source_id: SourceId::from("src"),
            connection_url: src.to_owned(),
            publication: "pub".into(),
            system_db_url: sys.to_owned(),
            pipeline_id: "src".into(),
            batch_max_fill_ms: PostgresSourceConfig::DEFAULT_BATCH_MAX_FILL_MS,
            max_in_flight: PostgresSourceConfig::DEFAULT_MAX_IN_FLIGHT,
            memory_backpressure: None,
        },
        schemas,
    )
    .with_backfills(backfills.clone(), config())
    .with_initial_snapshots(initial);
    let shutdown = CancellationToken::new();
    let run = tokio::spawn({
        let shutdown = shutdown.clone();
        async move { source.run(emitter, shutdown).await }
    });
    (shutdown, run)
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn initial_snapshot_is_created_once() {
    let pg = PgContainer::start().await;
    pg.create_db("src").await;
    pg.create_db("sys").await;
    let (src, sys) = (pg.url("src"), pg.url("sys"));
    exec(
        &src,
        "create table a (id bigint primary key, v text);
         create table b (id bigint primary key, v text);
         insert into a select g, 'a' || g from generate_series(1, 150) g;
         insert into b select g, 'b' || g from generate_series(1, 20) g;
         create table c (v text);
         insert into c values ('no primary key');
         create publication pub for table a, b, c;",
    )
    .await;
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
    let backfills = Arc::new(
        PgBackfills::from_pool(root.read_pool().clone())
            .await
            .expect("backfill store"),
    );
    let source_snapshot = InitialSnapshot {
        key: "source".into(),
        pipelines: None,
    };
    let stop = |shutdown: CancellationToken,
                run: tokio::task::JoinHandle<Result<(), SourceError>>| async move {
        shutdown.cancel();
        tokio::time::timeout(Duration::from_secs(40), run)
            .await
            .expect("reader stops")
            .expect("reader task")
            .expect("reader run");
    };
    let all = |backfills: Arc<PgBackfills>| async move {
        backfills
            .list(Some(&SourceId::from("src")), &[])
            .await
            .expect("list")
    };

    // First start: one backfill per published table with a primary key (not `c`), copied.
    let (shutdown, run) = spawn_reader(
        &src,
        &sys,
        &log,
        schemas.clone(),
        &backfills,
        vec![source_snapshot.clone()],
        1,
    );
    let deadline = Instant::now() + Duration::from_secs(120);
    loop {
        let created = all(backfills.clone()).await;
        if created.len() == 2 && created.iter().all(|b| b.state == BackfillState::Completed) {
            let mut tables: Vec<_> = created.iter().map(|b| b.table.as_str()).collect();
            tables.sort_unstable();
            assert_eq!(tables, ["a", "b"]);
            assert!(
                created
                    .iter()
                    .all(|b| b.initial.as_deref() == Some("source"))
            );
            assert!(created.iter().all(|b| b.pipelines.is_none()));
            break;
        }
        assert!(!run.is_finished(), "reader exited early");
        assert!(Instant::now() < deadline, "backfills: {created:?}");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    stop(shutdown, run).await;

    // Second start with the same flag creates nothing; a new pipeline key creates its own.
    let pipeline_snapshot = InitialSnapshot {
        key: "pipeline:other".into(),
        pipelines: Some(vec!["other".into()]),
    };
    let (shutdown, run) = spawn_reader(
        &src,
        &sys,
        &log,
        schemas.clone(),
        &backfills,
        vec![source_snapshot, pipeline_snapshot.clone()],
        2,
    );
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let created = all(backfills.clone()).await;
        if created.len() >= 4 {
            assert_eq!(created.len(), 4, "{created:?}");
            let scoped: Vec<_> = created
                .iter()
                .filter(|b| b.initial.as_deref() == Some("pipeline:other"))
                .collect();
            assert_eq!(scoped.len(), 2);
            assert!(
                scoped
                    .iter()
                    .all(|b| b.pipelines == Some(vec!["other".to_owned()]))
            );
            break;
        }
        assert!(!run.is_finished(), "reader exited early");
        assert!(Instant::now() < deadline, "backfills: {created:?}");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    stop(shutdown, run).await;

    // A third start with all keys known changes nothing.
    let (shutdown, run) = spawn_reader(
        &src,
        &sys,
        &log,
        schemas,
        &backfills,
        vec![
            InitialSnapshot {
                key: "source".into(),
                pipelines: None,
            },
            pipeline_snapshot,
        ],
        3,
    );
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert!(!run.is_finished(), "reader exited early");
    assert_eq!(all(backfills.clone()).await.len(), 4);
    stop(shutdown, run).await;
}
