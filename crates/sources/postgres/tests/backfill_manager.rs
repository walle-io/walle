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
    BackfillConfig, InitialSnapshot, PostgresSource, PostgresSourceConfig, StateStoreConfig,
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

async fn create_backfill(
    backfills: &PgBackfills,
    table: &str,
    filter: Option<&str>,
    key: Option<&[&str]>,
    parallelism: Option<u32>,
) -> String {
    backfills
        .create(NewBackfill {
            source_id: SourceId::from("src"),
            namespace: "public".into(),
            table: table.into(),
            filter: filter.map(Into::into),
            pipelines: None,
            initial: None,
            key: key.map(|k| k.iter().map(|c| (*c).to_owned()).collect()),
            parallelism,
        })
        .await
        .expect("create backfill")
        .id
}

/// Every log entry, per partition in offset order.
async fn read_partitions(log: &Arc<dyn LogStore>) -> Vec<Vec<Change>> {
    let mut out = Vec::new();
    for partition in 0..PARTITIONS {
        let mut changes = Vec::new();
        let mut from = Offset(0);
        loop {
            let entries = log.read(partition, from, 1_000).await.expect("read");
            let Some(last) = entries.last() else { break };
            from = Offset(last.offset.0 + 1);
            changes.extend(entries.into_iter().map(|e| e.change));
        }
        out.push(changes);
    }
    out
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
        create_backfill(&self.backfills, table, filter, key, None).await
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
        read_partitions(&self.log).await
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
    lands_in_order(r, &["t"], rows, 1, None).await.remove(0)
}

/// [`lands_once_in_order`] for a backfill of each of `tables` (all of `t`'s rows between them,
/// e.g. its partitions), with the backfills' `parallelism` and `writers` concurrent writers each
/// bumping `v` of keys of `t`. Returns the completed backfills, in `tables` order.
async fn lands_in_order(
    r: &Reader,
    tables: &[&str],
    rows: i64,
    writers: i64,
    parallelism: Option<u32>,
) -> Vec<Backfill> {
    let mut ids = Vec::new();
    for table in tables {
        ids.push(create_backfill(&r.backfills, table, None, None, parallelism).await);
    }

    // Live writes during the backfill: each bumps a key's version `v`.
    let writing = CancellationToken::new();
    let writer_tasks: Vec<_> = (0..writers)
        .map(|w| {
            let src = r.src.clone();
            let writing = writing.clone();
            tokio::spawn(async move {
                let mut conn = PgConnection::connect(&src).await.expect("connect");
                let mut n = 0i64;
                while !writing.is_cancelled() {
                    let k = ((n * writers + w) * 7919) % rows + 1;
                    sqlx::query("update t set v = v + 1 where id = $1")
                        .bind(k as i32)
                        .execute(&mut conn)
                        .await
                        .expect("update");
                    n += 1;
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
                n
            })
        })
        .collect();
    let mut done = Vec::new();
    for id in &ids {
        done.push(
            r.until(id, "backfill completes", |b| {
                b.state == BackfillState::Completed
            })
            .await,
        );
    }
    writing.cancel();
    let mut updates = 0;
    for task in writer_tasks {
        updates += task.await.unwrap();
    }
    assert!(updates > 0);
    // A marker after every update. Partitions are appended to independently, so when it is in the
    // log an earlier update of another partition can still be on its way.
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
        let mut last: HashMap<i64, i64> = HashMap::new();
        for c in partitions.iter().flatten() {
            last.insert(key(c), int(c, 1));
        }
        let behind = final_v.iter().find(|(k, v)| last.get(k) != Some(v));
        if marker && behind.is_none() {
            break partitions;
        }
        assert!(
            Instant::now() < deadline,
            "marker streamed: {marker}; a key that is not current: {behind:?}"
        );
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
                match &c.origin {
                    Origin::Backfill {
                        backfill_id,
                        pipelines: None,
                    } => assert!(ids.contains(backfill_id), "{c:?}"),
                    other => panic!("read from {other:?}"),
                }
                assert!(c.schema_version > 0);
                // One writer's appends to a partition stay position-ordered.
                assert!(Some(&c.position) > last_backfill_position.as_ref());
                last_backfill_position = Some(c.position.clone());
            }
        }
    }
    assert!(reads.values().all(|&n| n == 1), "every row lands once");
    let landed: u64 = done.iter().map(|b| b.rows).sum();
    let evicted: u64 = done.iter().map(|b| b.evicted).sum();
    assert_eq!(reads.len() as u64, landed);
    assert_eq!(landed + evicted, rows as u64);
    // Every row reached the log (as its backfilled row or a live change) and ends current.
    for (k, v) in &final_v {
        assert_eq!(last.get(k), Some(v), "key {k}");
    }
    done
}

/// A config that splits a table into up to `parallelism` ranges of at least 1,000 rows.
fn parallel_config(parallelism: u32) -> BackfillConfig {
    BackfillConfig {
        chunk_size: 500,
        parallelism,
        max_connections: parallelism.max(4),
        min_rows_per_range: 1_000,
        ..config()
    }
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn parallel_ranges_land_once_in_order_under_writes() {
    const ROWS: i64 = 100_000;
    let r = reader(
        &format!(
            "create table t(id int primary key, v int not null); \
             insert into t select i, 0 from generate_series(1, {ROWS}) i; \
             analyze t; \
             create publication pub for table t;"
        ),
        parallel_config(4),
    )
    .await;
    let b = lands_in_order(&r, &["t"], ROWS, 4, None).await.remove(0);
    assert_eq!(b.ranges.len(), 4, "{:?}", b.ranges);
    assert!(
        b.ranges.iter().all(|range| range.rows > 0),
        "{:?}",
        b.ranges
    );
    // The ranges were read at once: each range's rows were dispatched while another's were.
    let bound = |b: &Option<String>| b.as_deref().map(|t| t.parse::<i64>().unwrap());
    let partitions = r.partitions().await;
    let spans: Vec<_> = b
        .ranges
        .iter()
        .map(|range| {
            let (lo, hi) = (bound(&range.spec.lo), bound(&range.spec.hi));
            let positions: Vec<_> = partitions
                .iter()
                .flatten()
                .filter(|c| c.op == Op::Read)
                .filter(|c| {
                    let k = key(c);
                    lo.is_none_or(|lo| k >= lo) && hi.is_none_or(|hi| k < hi)
                })
                .map(|c| c.position.clone())
                .collect();
            let first = positions.iter().min().unwrap().clone();
            let last = positions.iter().max().unwrap().clone();
            (first, last)
        })
        .collect();
    for (no, (first, _)) in spans.iter().enumerate().skip(1) {
        assert!(
            first < &spans[no - 1].1,
            "range {no} started after range {} ended: {spans:?}",
            no - 1
        );
    }
    r.stop().await;
}

/// A partitioned table, published per partition and then through its root, backfilled with
/// parallelism 2: every row lands once and in order. Per partition, each leaf is a table of its
/// own with its own statistics, so each is split into two ranges. Through the root, the parent
/// has no statistics of its own rows (only the inherited ones, which the planner does not
/// read), so it is read in one range.
#[tokio::test]
#[ignore = "needs Docker"]
async fn partitioned_table_lands_once_in_order_with_parallelism() {
    const ROWS: i64 = 20_000;
    for via_root in [false, true] {
        let with = if via_root {
            " with (publish_via_partition_root = true)"
        } else {
            ""
        };
        let r = reader(
            &format!(
                "create table t(id int not null, v int not null, primary key (id)) \
                   partition by range (id); \
                 create table t_1 partition of t for values from (1) to (10001); \
                 create table t_2 partition of t for values from (10001) to (20001); \
                 insert into t select i, 0 from generate_series(1, {ROWS}) i; \
                 analyze t; \
                 create publication pub for table t{with};"
            ),
            parallel_config(2),
        )
        .await;
        if via_root {
            let b = lands_in_order(&r, &["t"], ROWS, 2, None).await.remove(0);
            assert_eq!(b.ranges.len(), 1, "{:?}", b.ranges);
        } else {
            let done = lands_in_order(&r, &["t_1", "t_2"], ROWS, 2, None).await;
            for b in &done {
                assert_eq!(b.ranges.len(), 2, "{}: {:?}", b.table, b.ranges);
            }
        }
        r.stop().await;
    }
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
         create table fl(id int, v int); alter table fl replica identity full; \
         insert into fl values (1, 1), (1, 1); \
         create publication pub for table t, nopk, fl;",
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
        // FULL without a unique key: identical rows would share one key (D14 dropped).
        (
            r.backfill("fl", None).await,
            "no primary key or replica identity index",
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
    spawn_reader_with(src, sys, log, schemas, backfills, initial, epoch, config())
}

/// [`spawn_reader`] with the backfill `config`.
#[allow(clippy::too_many_arguments)]
fn spawn_reader_with(
    src: &str,
    sys: &str,
    log: &Arc<dyn LogStore>,
    schemas: Arc<PgSchemaRegistry>,
    backfills: &Arc<PgBackfills>,
    initial: Vec<InitialSnapshot>,
    epoch: u64,
    config: BackfillConfig,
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
            state_store: StateStoreConfig::Postgres(sys.to_owned()),
            pipeline_id: "src".into(),
            batch_max_fill_ms: PostgresSourceConfig::DEFAULT_BATCH_MAX_FILL_MS,
            max_in_flight: PostgresSourceConfig::DEFAULT_MAX_IN_FLIGHT,
            memory_backpressure: None,
        },
        schemas,
    )
    .with_backfills(backfills.clone(), config)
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
         create publication pub for table a, b;",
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

    // First start: one backfill per published table, copied.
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

/// `initial_snapshot` creates a backfill for every published table: the usable ones complete, and
/// each unusable kind ends `failed` with its reason (shown by `backfill status`) and emits
/// nothing, like a manual `backfill start` on it. Nothing is skipped silently.
#[tokio::test]
#[ignore = "needs Docker"]
async fn initial_snapshot_fails_unusable_tables_visibly() {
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
         create table nopk (id bigint, v text);
         insert into nopk values (1, 'no primary key, default identity');
         create table pn (id bigint primary key, v text);
         alter table pn replica identity nothing;
         insert into pn values (1, 'identity nothing');
         create table cl (id bigint primary key, v text);
         insert into cl values (1, 'primary key left out of the column list');
         create table fl (id bigint, v text);
         alter table fl replica identity full;
         insert into fl values (1, 'full, no unique key');
         create publication pub for table a, ri, nopk, pn, cl (v), fl with (publish = 'insert');",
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
        if created.len() == 6
            && created
                .iter()
                .all(|b| matches!(b.state, BackfillState::Completed | BackfillState::Failed))
        {
            break created;
        }
        assert!(!run.is_finished(), "reader exited early");
        assert!(Instant::now() < deadline, "backfills: {created:?}");
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    let by_table: HashMap<&str, &Backfill> =
        created.iter().map(|b| (b.table.as_str(), b)).collect();
    for (table, rows) in [("a", 30), ("ri", 40)] {
        let b = by_table[table];
        assert_eq!((b.state, b.rows), (BackfillState::Completed, rows), "{b:?}");
    }
    for (table, reason) in [
        ("nopk", "REPLICA IDENTITY DEFAULT without a primary key"),
        ("pn", "REPLICA IDENTITY NOTHING"),
        ("cl", "column list for table public.cl leaves out id"),
        ("fl", "no primary key or replica identity index"),
    ] {
        let b = by_table[table];
        assert_eq!(b.state, BackfillState::Failed, "{table}: {b:?}");
        assert!(
            b.error.as_deref().unwrap_or("").contains(reason),
            "{table}: {b:?}"
        );
        assert_eq!(b.rows, 0, "{table}: {b:?}");
    }
    shutdown.cancel();
    tokio::time::timeout(Duration::from_secs(40), run)
        .await
        .expect("reader stops")
        .expect("reader task")
        .expect("reader run");
    let mut reads: HashMap<String, usize> = HashMap::new();
    for partition in 0..PARTITIONS {
        let mut from = Offset(0);
        loop {
            let entries = log.read(partition, from, 1_000).await.expect("read");
            let Some(last) = entries.last() else { break };
            from = Offset(last.offset.0 + 1);
            for e in entries.into_iter().filter(|e| e.change.op == Op::Read) {
                *reads.entry(e.change.table).or_default() += 1;
            }
        }
    }
    assert_eq!(
        reads,
        HashMap::from([("a".to_owned(), 30), ("ri".to_owned(), 40)]),
        "only the usable tables emit rows"
    );
}

/// A table published with a column list under a quoted mixed-case name (and a schema that needs
/// quoting) is found by its oid, with the right columns: the initial snapshot backfills it, and
/// a sibling whose column list leaves out its key fails with its reason.
#[tokio::test]
#[ignore = "needs Docker"]
async fn initial_snapshot_finds_published_columns_of_a_quoted_mixed_case_table() {
    let pg = PgContainer::start().await;
    pg.create_db("src").await;
    pg.create_db("sys").await;
    let (src, sys) = (pg.url("src"), pg.url("sys"));
    exec(
        &src,
        "create schema \"Odd Schema\";
         create table \"Odd Schema\".\"MixedCase\" (id bigint primary key, v text, hidden text);
         insert into \"Odd Schema\".\"MixedCase\" select g, 'v' || g, 'h' from generate_series(1, 25) g;
         create table \"Other\" (id bigint primary key, v text);
         insert into \"Other\" values (1, 'key left out of the column list');
         create publication pub for table \"Odd Schema\".\"MixedCase\" (id, v), \"Other\" (v);",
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
        if created.len() == 2
            && created
                .iter()
                .all(|b| matches!(b.state, BackfillState::Completed | BackfillState::Failed))
        {
            break created;
        }
        assert!(!run.is_finished(), "reader exited early");
        assert!(Instant::now() < deadline, "backfills: {created:?}");
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    let by_table: HashMap<&str, &Backfill> =
        created.iter().map(|b| (b.table.as_str(), b)).collect();
    assert_eq!(by_table["MixedCase"].state, BackfillState::Completed);
    assert_eq!(by_table["MixedCase"].rows, 25);
    assert_eq!(by_table["Other"].state, BackfillState::Failed);
    assert!(
        by_table["Other"]
            .error
            .as_deref()
            .unwrap_or("")
            .contains("leaves out id"),
        "{:?}",
        by_table["Other"]
    );
    shutdown.cancel();
    tokio::time::timeout(Duration::from_secs(40), run)
        .await
        .expect("reader stops")
        .expect("reader task")
        .expect("reader run");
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

/// A table with no row in `pg_publication_tables` is refused at the probe: the backfill fails
/// with a reason that names the publication, never starts (no key recorded, no chunk), and
/// nothing of it is emitted while the stream goes on.
#[tokio::test]
#[ignore = "needs Docker"]
async fn unpublished_table_is_refused_at_the_probe_and_emits_nothing() {
    let r = reader(
        "create table t(id int primary key, v int not null); \
         insert into t values (1, 1); \
         create table np(id int primary key, v int not null); \
         insert into np select i, 0 from generate_series(1, 2000) i; \
         create publication pub for table t;",
        config(),
    )
    .await;
    let id = r.backfill("np", None).await;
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
    assert_eq!((b.rows, b.evicted, b.chunks), (0, 0, 0), "{b:?}");
    assert_eq!(b.key_source, None, "refused before the plan: {b:?}");
    assert!(b.ranges.is_empty(), "no plan recorded: {b:?}");
    exec(&r.src, "insert into t values (2, 2)").await;
    r.until_streamed("t", 2).await;
    let changes: Vec<Change> = r.partitions().await.into_iter().flatten().collect();
    assert!(
        changes.iter().all(|c| c.op != Op::Read && c.table != "np"),
        "nothing of the refused table is emitted"
    );
    r.stop().await;
}

/// A reader stopped mid-backfill resumes each range from its own cursor: no row at or before a
/// range's persisted cursor is read again, and every row lands.
#[tokio::test]
#[ignore = "needs Docker"]
async fn reader_restart_resumes_each_range_from_its_cursor() {
    const ROWS: i64 = 20_000;
    let pg = PgContainer::start().await;
    pg.create_db("src").await;
    pg.create_db("sys").await;
    let (src, sys) = (pg.url("src"), pg.url("sys"));
    exec(
        &src,
        &format!(
            "create table t(id int primary key, v int not null); \
             insert into t select i, 0 from generate_series(1, {ROWS}) i; \
             analyze t; \
             create publication pub for table t;"
        ),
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
    let stop = |shutdown: CancellationToken,
                run: tokio::task::JoinHandle<Result<(), SourceError>>| async move {
        shutdown.cancel();
        tokio::time::timeout(Duration::from_secs(40), run)
            .await
            .expect("reader stops")
            .expect("reader task")
            .expect("reader run");
    };
    let until = |what: &'static str, done: fn(&Backfill) -> bool, id: String| {
        let backfills = Arc::clone(&backfills);
        async move {
            let deadline = Instant::now() + Duration::from_secs(120);
            loop {
                let b = backfills.get(&id).await.expect("get").expect("exists");
                if done(&b) {
                    return b;
                }
                assert!(Instant::now() < deadline, "{what}: {b:?}");
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }
    };
    let reads = |partitions: Vec<Vec<Change>>| {
        let mut reads: HashMap<i64, usize> = HashMap::new();
        for c in partitions.iter().flatten().filter(|c| c.op == Op::Read) {
            *reads.entry(key(c)).or_default() += 1;
        }
        reads
    };

    // Slow enough to stop it mid-way, once every range has a durable chunk.
    let (shutdown, run) = spawn_reader_with(
        &src,
        &sys,
        &log,
        schemas.clone(),
        &backfills,
        Vec::new(),
        1,
        BackfillConfig {
            max_rows_per_second: Some(2_000),
            ..parallel_config(4)
        },
    );
    let id = create_backfill(&backfills, "t", None, None, None).await;
    let b = until(
        "every range has a cursor",
        |b| b.ranges.len() == 4 && b.ranges.iter().all(|r| r.cursor.is_some()),
        id.clone(),
    )
    .await;
    assert_eq!(b.state, BackfillState::Running);
    stop(shutdown, run).await;
    let stopped = backfills.get(&id).await.expect("get").expect("exists");
    assert_eq!(stopped.state, BackfillState::Running, "{stopped:?}");
    let before = reads(read_partitions(&log).await);

    let (shutdown, run) = spawn_reader_with(
        &src,
        &sys,
        &log,
        schemas,
        &backfills,
        Vec::new(),
        2,
        parallel_config(4),
    );
    until(
        "backfill completes",
        |b| b.state == BackfillState::Completed,
        id.clone(),
    )
    .await;
    stop(shutdown, run).await;
    let after = reads(read_partitions(&log).await);

    let bound = |b: &Option<String>| b.as_deref().map(|t| t.parse::<i64>().unwrap());
    let cursor = |c: &Option<Vec<Option<String>>>| {
        c.as_ref()
            .map(|c| c[0].as_deref().unwrap().parse::<i64>().unwrap())
    };
    let mut kept = 0;
    for range in &stopped.ranges {
        let (lo, hi) = (bound(&range.spec.lo), bound(&range.spec.hi));
        let at = cursor(&range.cursor).expect("a cursor");
        for k in 1..=ROWS {
            let inside = lo.is_none_or(|lo| k >= lo) && hi.is_none_or(|hi| k < hi);
            if inside && k <= at {
                // Durable before the stop: read exactly once, and never again.
                assert_eq!(before.get(&k), Some(&1), "range {}: key {k}", range.spec.no);
                assert_eq!(after.get(&k), Some(&1), "range {}: key {k}", range.spec.no);
                kept += 1;
            }
        }
    }
    assert!(kept > 0);
    for k in 1..=ROWS {
        assert!(
            after.get(&k).is_some_and(|&n| n >= 1),
            "key {k} never landed"
        );
    }
}

/// D15 pin: under `REPLICA IDENTITY FULL` an update that leaves a TOASTed column unchanged still
/// delivers the column's value. Postgres logs the whole old tuple, flattened, and etl fills the
/// new tuple's unchanged TOAST fields from it, so the change is a full new image (`changed_cols`
/// unset) and walle needs no fill of its own. The insert and the update are separate transactions.
#[tokio::test]
#[ignore = "needs Docker"]
async fn full_identity_update_delivers_unchanged_toast() {
    let r = reader(
        "create table f(id int primary key, payload text, n int not null); \
         alter table f alter column payload set storage external; \
         alter table f replica identity full; \
         create publication pub for table f;",
        config(),
    )
    .await;
    // About 8 kB, incompressible and stored out of line.
    exec(
        &r.src,
        "insert into f select 1, string_agg(md5(g::text), ''), 0 from generate_series(1, 250) g",
    )
    .await;
    exec(&r.src, "update f set n = 1 where id = 1").await;
    let mut conn = PgConnection::connect(&r.src).await.expect("connect");
    let payload: String = sqlx::query_scalar("select payload from f where id = 1")
        .fetch_one(&mut conn)
        .await
        .expect("payload");
    assert!(payload.len() > 7_000);
    let deadline = Instant::now() + Duration::from_secs(30);
    let update = loop {
        let found = r
            .partitions()
            .await
            .into_iter()
            .flatten()
            .find(|c| c.op == Op::Update && c.table == "f");
        if let Some(update) = found {
            break update;
        }
        assert!(Instant::now() < deadline, "the update is never streamed");
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    let shown = format!("changed_cols {:?}", update.changed_cols);
    let after = update.after.as_ref().expect("a new image");
    assert!(after.0[1] == Value::Text(payload.clone()), "{shown}");
    assert_eq!(after.0[2], Value::Int(1));
    assert_eq!(update.changed_cols, None, "a full new image");
    let before = update.before.as_ref().expect("an old image under FULL");
    assert!(before.0[1] == Value::Text(payload), "{shown}");
    r.stop().await;
}
