//! The backfill manager inside a real reader: a real Postgres source, `PgLog` and `PgBackfills`.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use sqlx::{Connection, PgConnection};
use tokio_util::sync::CancellationToken;
use walle_core::backfill::{Backfill, BackfillState, BackfillStore, KeySource, NewBackfill};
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
        self.backfill_with_key(table, filter, None).await
    }

    async fn backfill_with_key(
        &self,
        table: &str,
        filter: Option<&str>,
        key: Option<&[&str]>,
    ) -> String {
        self.backfills
            .create(NewBackfill {
                source_id: SourceId::from("src"),
                namespace: "public".into(),
                table: table.into(),
                filter: filter.map(Into::into),
                pipelines: None,
                initial: None,
                key: key.map(|k| k.iter().map(|c| (*c).to_owned()).collect()),
                parallelism: None,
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
    let b = lands_once_in_order(&r, ROWS).await;
    assert_eq!(b.key_source, Some(KeySource::PrimaryKey));
    assert_eq!(b.key_columns, Some(vec!["id".to_owned()]));
    r.stop().await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn backfill_without_pk_via_replica_identity_index_lands_once_in_order() {
    const ROWS: i64 = 5_000;
    let r = reader(
        &format!(
            "create table t(id int not null, v int not null); \
             create unique index t_id on t(id); \
             alter table t replica identity using index t_id; \
             insert into t select i, 0 from generate_series(1, {ROWS}) i; \
             create publication pub for table t;"
        ),
        config(),
    )
    .await;
    let b = lands_once_in_order(&r, ROWS).await;
    assert_eq!(b.key_source, Some(KeySource::ReplicaIdentity));
    assert_eq!(b.key_columns, Some(vec!["id".to_owned()]));
    r.stop().await;
}

/// Backfills table `t(id int, v int)` of `rows` rows while live updates bump `v`, and checks the
/// 4a guarantees: every row lands once, per key the version never goes back in log order, and
/// every key ends current. Returns the completed backfill.
async fn lands_once_in_order(r: &Reader, rows: i64) -> Backfill {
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
                let k = (n * 7919) % rows + 1;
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
    assert_eq!(b.rows + b.evicted, rows as u64);
    // Every row reached the log (as its backfilled row or a live change) and ends current.
    for (k, v) in &final_v {
        assert_eq!(last.get(k), Some(v), "key {k}");
    }
    b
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
        (
            r.backfill("nopk", None).await,
            "REPLICA IDENTITY DEFAULT without a primary key",
        ),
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

#[tokio::test]
#[ignore = "needs Docker"]
async fn declared_key_backfill_lands_once() {
    const ROWS: i64 = 1_000;
    // No primary key and no replica identity index: only the declared unique key can read it.
    let r = reader(
        &format!(
            "create table d(id int not null, code int not null, v int not null); \
             create unique index d_code on d(code); \
             alter table d replica identity full; \
             insert into d select i, {ROWS} - i, 0 from generate_series(1, {ROWS}) i; \
             create publication pub for table d;"
        ),
        config(),
    )
    .await;
    let undeclared = r.backfill("d", None).await;
    let failed = r
        .until(&undeclared, "the undeclared backfill fails", |b| {
            b.state == BackfillState::Failed
        })
        .await;
    assert!(
        failed.error.as_deref().unwrap_or("").contains("--key"),
        "{failed:?}"
    );

    let id = r.backfill_with_key("d", None, Some(&["code"])).await;
    let b = r
        .until(&id, "backfill completes", |b| {
            b.state == BackfillState::Completed
        })
        .await;
    assert_eq!(b.key, Some(vec!["code".to_owned()]));
    assert_eq!(b.key_source, Some(KeySource::Declared));
    assert_eq!(b.key_columns, Some(vec!["code".to_owned()]));
    assert_eq!(b.rows + b.evicted, ROWS as u64);
    let mut reads: HashMap<i64, usize> = HashMap::new();
    for c in r.partitions().await.into_iter().flatten() {
        if c.op == Op::Read {
            *reads.entry(int(&c, 0)).or_default() += 1;
        }
    }
    assert_eq!(reads.len() as u64, b.rows);
    assert!(reads.values().all(|&n| n == 1), "every row lands once");
    assert_eq!(b.rows, ROWS as u64, "no stream change evicted a row");
    r.stop().await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn dropped_key_index_fails_the_backfill_with_reason() {
    let r = reader(
        "create table d(id int not null, code int not null); \
         create unique index d_code on d(code); \
         alter table d replica identity full; \
         insert into d select i, i from generate_series(1, 20000) i; \
         create publication pub for table d;",
        BackfillConfig {
            max_rows_per_second: Some(1_000),
            ..config()
        },
    )
    .await;
    let id = r.backfill_with_key("d", None, Some(&["code"])).await;
    r.until(&id, "a chunk is durable", |b| b.chunks >= 1).await;
    exec(&r.src, "drop index d_code").await;
    let b = r
        .until(&id, "backfill fails", |b| b.state == BackfillState::Failed)
        .await;
    let error = b.error.as_deref().unwrap_or("");
    assert!(
        error.contains("key changed") && error.contains("declared key (code)"),
        "{b:?}"
    );
    assert!(b.rows < 20_000, "{b:?}");
    r.stop().await;
}

/// A `MakeWriter` that keeps everything written.
#[derive(Clone, Default)]
struct Captured(Arc<std::sync::Mutex<Vec<u8>>>);

impl std::io::Write for Captured {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for Captured {
    type Writer = Captured;

    fn make_writer(&'a self) -> Self::Writer {
        self.clone()
    }
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn initial_snapshot_includes_identity_index_tables_and_warns_about_others() {
    // Global: a thread-local subscriber can miss events whose callsite interest another test's
    // thread cached first. Other tests' warnings land here too, so lines are picked by table.
    let logs = Captured::default();
    let subscriber = tracing_subscriber::fmt()
        .with_writer(logs.clone())
        .with_ansi(false)
        .with_max_level(tracing::Level::WARN)
        .finish();
    tracing::subscriber::set_global_default(subscriber).expect("the only global subscriber");

    let pg = PgContainer::start().await;
    pg.create_db("src").await;
    pg.create_db("sys").await;
    let (src, sys) = (pg.url("src"), pg.url("sys"));
    exec(
        &src,
        "create table a (id bigint primary key, v text);
         insert into a select g, 'a' || g from generate_series(1, 30) g;
         create table ri (id bigint not null, v text);
         create unique index ri_id on ri(id);
         alter table ri replica identity using index ri_id;
         insert into ri select g, 'r' || g from generate_series(1, 40) g;
         create table uq (id bigint not null, v text);
         create unique index uq_id on uq(id);
         insert into uq values (1, 'unique index, no identity');
         create table c (v text);
         insert into c values ('no key');
         create table cl (id bigint primary key, v text);
         insert into cl values (1, 'primary key left out of the column list');
         create publication pub for table a, ri, uq, c, cl (v);",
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
    let (shutdown, run) = spawn_reader(
        &src,
        &sys,
        &log,
        schemas,
        &backfills,
        vec![InitialSnapshot {
            key: "source".into(),
            pipelines: None,
        }],
        1,
    );
    let deadline = Instant::now() + Duration::from_secs(120);
    let created = loop {
        let created = backfills
            .list(Some(&SourceId::from("src")), &[])
            .await
            .expect("list");
        if created.len() == 2 && created.iter().all(|b| b.state == BackfillState::Completed) {
            break created;
        }
        assert!(!run.is_finished(), "reader exited early");
        assert!(Instant::now() < deadline, "backfills: {created:?}");
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    let mut tables: Vec<_> = created
        .iter()
        .map(|b| (b.table.as_str(), b.key_source, b.rows))
        .collect();
    tables.sort_unstable_by_key(|t| t.0);
    assert_eq!(
        tables,
        [
            ("a", Some(KeySource::PrimaryKey), 30),
            ("ri", Some(KeySource::ReplicaIdentity), 40)
        ]
    );
    shutdown.cancel();
    tokio::time::timeout(Duration::from_secs(40), run)
        .await
        .expect("reader stops")
        .expect("reader task")
        .expect("reader run");

    let logs = String::from_utf8(logs.0.lock().unwrap().clone()).unwrap();
    let warns: Vec<&str> = logs
        .lines()
        .filter(|l| l.contains("initial snapshot skips") && l.contains("public.uq"))
        .collect();
    assert_eq!(warns.len(), 1, "{logs}");
    assert!(
        warns[0].contains("public.uq")
            && warns[0].contains("public.c,")
            && warns[0].contains("public.cl"),
        "{}",
        warns[0]
    );
    assert!(!warns[0].contains("public.ri"), "{}", warns[0]);
}

/// Tables whose changes carry no key (empty replica identity) are refused whatever the keyset
/// key: an append-only table without a primary key on an insert-only publication with a declared
/// key, a table with a primary key and REPLICA IDENTITY NOTHING, and a table whose publication
/// column list leaves out its primary key (refused by the probe, before the backfill starts).
/// Concurrent inserts run throughout; nothing is emitted.
#[tokio::test]
#[ignore = "needs Docker"]
async fn tables_whose_changes_carry_no_key_are_refused_and_emit_nothing() {
    let r = reader(
        "create table ev(id int not null, v int not null); \
         create unique index ev_id on ev(id); \
         insert into ev select i, 0 from generate_series(1, 2000) i; \
         create table pn(id int primary key, v int not null); \
         alter table pn replica identity nothing; \
         insert into pn select i, 0 from generate_series(1, 2000) i; \
         create table cl(id int primary key, v int not null); \
         insert into cl select i, 0 from generate_series(1, 2000) i; \
         create publication pub for table ev, pn, cl (v) with (publish = 'insert');",
        config(),
    )
    .await;
    let src = r.src.clone();
    let writing = CancellationToken::new();
    let writer = tokio::spawn({
        let writing = writing.clone();
        async move {
            let mut conn = PgConnection::connect(&src).await.expect("connect");
            let mut n = 10_000i32;
            while !writing.is_cancelled() {
                for table in ["ev", "pn", "cl"] {
                    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
                        "insert into {table} values ({n}, 0)"
                    )))
                    .execute(&mut conn)
                    .await
                    .expect("insert");
                }
                n += 1;
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        }
    });
    let cases = [
        (
            r.backfill_with_key("ev", None, Some(&["id"])).await,
            "table public.ev has REPLICA IDENTITY DEFAULT without a primary key",
            "ALTER TABLE public.ev REPLICA IDENTITY USING INDEX",
        ),
        (
            r.backfill("pn", None).await,
            "table public.pn has REPLICA IDENTITY NOTHING",
            "ALTER TABLE public.pn REPLICA IDENTITY USING INDEX",
        ),
        (
            r.backfill("cl", None).await,
            "column list for table public.cl leaves out id",
            "add the columns to the publication's column list",
        ),
    ];
    for (id, why, fix) in &cases {
        let b = r
            .until(id, "backfill fails", |b| b.state == BackfillState::Failed)
            .await;
        let error = b.error.as_deref().unwrap_or("");
        assert!(
            error.contains(why)
                && error.contains(fix)
                && error.contains(if why.contains("column list") {
                    "change its REPLICA IDENTITY"
                } else {
                    "REPLICA IDENTITY FULL"
                }),
            "{b:?}"
        );
        assert_eq!((b.rows, b.evicted, b.chunks), (0, 0, 0), "{b:?}");
        // Refused by the probe: the backfill never started, so it recorded no key.
        assert_eq!(b.key_source, None, "{b:?}");
    }
    writing.cancel();
    writer.await.unwrap();
    // The stream kept going: the inserts reached the log, but no backfilled row did.
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let changes: Vec<Change> = r.partitions().await.into_iter().flatten().collect();
        assert!(
            changes.iter().all(|c| c.op != Op::Read),
            "a refused backfill emits nothing"
        );
        if ["ev", "pn", "cl"]
            .iter()
            .all(|t| changes.iter().any(|c| c.table == *t))
        {
            break;
        }
        assert!(Instant::now() < deadline, "no streamed inserts");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    r.stop().await;
}
