//! A chunk inserted through the running reader, then a poisoned append and etl's replay: the
//! chunk's key keeps its order in the log. In the crate because the reconciler is crate-private.

use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use etl::data::Cell;
use sqlx::{Connection, PgConnection};
use tokio_util::sync::CancellationToken;
use walle_core::emit::LogEmitter;
use walle_core::log::{
    ConsumerGroup, ConsumerLease, Floor, LogEntry, LogError, LogNamespaces, LogStore, Offset,
    OffsetRange, OldestRetained, WriterLease,
};
use walle_core::source::Source;
use walle_core::{Change, Op, Origin, Position, Row, SourceId, Value};
use walle_log_sql::{PgLog, PgSchemaRegistry};
use walle_testkit::pg::PgContainer;

use crate::backfill::reconcile::{ChunkRow, Insert};
use crate::backfill::snapshot::PgSnapshot;
use crate::convert::{cell_to_value, key_for};
use crate::{PostgresSource, PostgresSourceConfig};

const PARTITIONS: u32 = 4;

/// Fails, once, the first reader append that starts after a chunk append landed.
struct FailAfterChunk {
    inner: Arc<dyn LogStore>,
    chunk_landed: AtomicBool,
    failed: AtomicBool,
}

#[async_trait]
impl LogStore for FailAfterChunk {
    fn partitions(&self) -> u32 {
        self.inner.partitions()
    }

    async fn identity(
        &self,
        group: &walle_core::log::ConsumerGroup,
    ) -> Result<walle_core::log::LogIdentity, walle_core::log::LogError> {
        self.inner.identity(group).await
    }

    async fn shared_end(
        &self,
        partition: u32,
    ) -> Result<walle_core::log::Offset, walle_core::log::LogError> {
        self.inner.shared_end(partition).await
    }

    async fn append(
        &self,
        lease: &WriterLease,
        partition: u32,
        batch: Vec<Change>,
    ) -> Result<OffsetRange, LogError> {
        if lease.writer.starts_with("backfill:") {
            let range = self.inner.append(lease, partition, batch).await?;
            self.chunk_landed.store(true, Ordering::SeqCst);
            return Ok(range);
        }
        if self.chunk_landed.load(Ordering::SeqCst) && !self.failed.swap(true, Ordering::SeqCst) {
            return Err(LogError::Backend("injected append failure".into()));
        }
        self.inner.append(lease, partition, batch).await
    }

    async fn read(
        &self,
        partition: u32,
        from: Offset,
        max: usize,
    ) -> Result<Vec<LogEntry>, LogError> {
        self.inner.read(partition, from, max).await
    }

    async fn end(&self, partition: u32) -> Result<Offset, LogError> {
        self.inner.end(partition).await
    }

    async fn wait_for(
        &self,
        partition: u32,
        after: Offset,
        timeout: Duration,
    ) -> Result<bool, LogError> {
        self.inner.wait_for(partition, after, timeout).await
    }

    async fn commit(
        &self,
        group: &ConsumerGroup,
        lease: &ConsumerLease,
        partition: u32,
        next: Offset,
    ) -> Result<(), LogError> {
        self.inner.commit(group, lease, partition, next).await
    }

    async fn committed(
        &self,
        group: &ConsumerGroup,
        partition: u32,
    ) -> Result<Option<Offset>, LogError> {
        self.inner.committed(group, partition).await
    }

    async fn join(
        &self,
        group: &ConsumerGroup,
        lease: &ConsumerLease,
        partition: u32,
    ) -> Result<Offset, LogError> {
        self.inner.join(group, lease, partition).await
    }

    async fn claim(
        &self,
        group: &ConsumerGroup,
        lease: &ConsumerLease,
        partition: u32,
    ) -> Result<Offset, LogError> {
        self.inner.claim(group, lease, partition).await
    }

    async fn join_at(
        &self,
        group: &ConsumerGroup,
        lease: &ConsumerLease,
        partition: u32,
        at: Offset,
    ) -> Result<Offset, LogError> {
        self.inner.join_at(group, lease, partition, at).await
    }

    async fn claim_existing(
        &self,
        group: &ConsumerGroup,
        lease: &ConsumerLease,
        partition: u32,
    ) -> Result<Option<Offset>, LogError> {
        self.inner.claim_existing(group, lease, partition).await
    }

    async fn commit_existing(
        &self,
        group: &ConsumerGroup,
        lease: &ConsumerLease,
        partition: u32,
        next: Offset,
    ) -> Result<(), LogError> {
        self.inner
            .commit_existing(group, lease, partition, next)
            .await
    }

    async fn first_offset_at(&self, partition: u32, at_us: i64) -> Result<Offset, LogError> {
        self.inner.first_offset_at(partition, at_us).await
    }

    async fn oldest(&self, partition: u32) -> Result<OldestRetained, LogError> {
        self.inner.oldest(partition).await
    }

    async fn floor(
        &self,
        group: &ConsumerGroup,
        partition: u32,
    ) -> Result<Option<Floor>, LogError> {
        self.inner.floor(group, partition).await
    }
}

async fn exec(conn: &mut PgConnection, sql: &'static str) {
    sqlx::raw_sql(sql)
        .execute(conn)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
}

fn parse_lsn(lsn: &str) -> u64 {
    let (hi, lo) = lsn.split_once('/').expect("lsn");
    (u64::from_str_radix(hi, 16).unwrap() << 32) | u64::from_str_radix(lo, 16).unwrap()
}

/// Every log entry, per partition in offset order.
async fn read_all(log: &dyn LogStore) -> Vec<Vec<Change>> {
    let mut partitions = Vec::new();
    for partition in 0..PARTITIONS {
        let mut changes = Vec::new();
        loop {
            let entries = log
                .read(partition, Offset(changes.len() as u64), 1_000)
                .await
                .expect("read log");
            if entries.is_empty() {
                break;
            }
            changes.extend(entries.into_iter().map(|e| e.change));
        }
        partitions.push(changes);
    }
    partitions
}

/// Wait until some partition holds a change matching `pred`.
async fn wait_for_change(log: &dyn LogStore, what: &str, pred: impl Fn(&Change) -> bool) {
    let deadline = Instant::now() + Duration::from_secs(30);
    while !read_all(log).await.iter().flatten().any(&pred) {
        assert!(Instant::now() < deadline, "no {what} in the log after 30s");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

fn v_of(change: &Change) -> Option<i64> {
    match change.after.as_ref()?.0.get(1)? {
        Value::Int(v) => Some(*v),
        _ => None,
    }
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn replay_after_poison_keeps_chunk_order() {
    let pg = PgContainer::start().await;
    pg.create_db("src").await;
    pg.create_db("sys").await;
    let src = pg.url("src");
    let sys = pg.url("sys");
    let mut conn = PgConnection::connect(&src).await.expect("connect");
    exec(
        &mut conn,
        "create table t(id int primary key, v int); create publication pub for table t;",
    )
    .await;

    let root = PgLog::connect(&sys, PARTITIONS).await.expect("connect log");
    let log = root
        .open(&SourceId::from("src"))
        .await
        .expect("open the source's log view");
    let flaky = Arc::new(FailAfterChunk {
        inner: log.clone(),
        chunk_landed: AtomicBool::new(false),
        failed: AtomicBool::new(false),
    });
    let emitter = Arc::new(LogEmitter::new(
        flaky.clone(),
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
    let source = Arc::new(PostgresSource::new(
        PostgresSourceConfig {
            source_id: SourceId::from("src"),
            connection_url: src.clone(),
            publication: "pub".into(),
            state_store: crate::StateStoreConfig::Postgres(sys.clone()),
            pipeline_id: "src".into(),
            batch_max_fill_ms: 5,
            max_in_flight: 1,
            memory_backpressure: None,
        },
        schemas,
    ));
    let shutdown = CancellationToken::new();
    let run = tokio::spawn({
        let (source, shutdown) = (source.clone(), shutdown.clone());
        async move { source.run(emitter, shutdown).await }
    });
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let active: i64 = sqlx::query_scalar(
            "select count(*) from pg_replication_slots where database = 'src' and active",
        )
        .fetch_one(&mut conn)
        .await
        .expect("query slots");
        if active > 0 {
            break;
        }
        assert!(!run.is_finished(), "source exited early");
        assert!(Instant::now() < deadline, "no active replication slot");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let link = source.reader_link().expect("run started");
    let r = link.reconciler.clone();

    // Visible to the chunk: insert v=0, update v=1.
    exec(&mut conn, "insert into t values (1, 0)").await;
    exec(&mut conn, "update t set v = 1 where id = 1").await;
    wait_for_change(&*log, "update v=1", |c| v_of(c) == Some(1)).await;

    // The backfill manager's part: activate, floor, window, then the chunk transaction.
    r.activate();
    let floor: String = sqlx::query_scalar("select pg_current_snapshot()::text")
        .fetch_one(&mut conn)
        .await
        .unwrap();
    r.set_floor(&PgSnapshot::parse(&floor).unwrap());
    let w = r.open("public", "t");
    let mut chunk_conn = PgConnection::connect(&src).await.expect("connect");
    exec(
        &mut chunk_conn,
        "begin isolation level repeatable read read only",
    )
    .await;
    let (snapshot, lsn): (String, String) =
        sqlx::query_as("select pg_current_snapshot()::text, pg_current_wal_insert_lsn()::text")
            .fetch_one(&mut chunk_conn)
            .await
            .unwrap();
    let (id, v): (i32, i32) = sqlx::query_as("select id, v from t where id = 1")
        .fetch_one(&mut chunk_conn)
        .await
        .unwrap();
    exec(&mut chunk_conn, "commit").await;
    let insert_lsn = parse_lsn(&lsn);
    r.snapshot_taken(w, &PgSnapshot::parse(&snapshot).unwrap())
        .expect("no lingering transaction");

    // The chunk row, keyed and stamped as the stream decoded the table.
    let (schema, version) = link
        .stream_schemas
        .get("public", "t")
        .expect("the stream decoded t");
    let cells = [Cell::I32(id), Cell::I32(v)];
    let change = Change {
        replay: None,
        output_index: 0,
        enriched: None,
        source_id: SourceId::from("src"),
        namespace: "public".into(),
        table: "t".into(),
        op: Op::Read,
        key: key_for(&schema, &cells),
        before: None,
        after: Some(Row(cells.iter().map(cell_to_value).collect())),
        changed_cols: None,
        schema_version: version,
        position: Position::postgres(0, 0),
        txn: None,
        origin: Origin::Backfill {
            backfill_id: "bf-1".into(),
            pipelines: None,
        },
        message: None,
        schema: None,
        trace: None,
        route: None,
    };
    let mut rows = vec![ChunkRow {
        key: change.group_key(),
        change,
    }];

    // A commit after the insert LSN moves the frontier past it.
    exec(&mut conn, "insert into t values (100, 0)").await;
    let deadline = Instant::now() + Duration::from_secs(30);
    let emit = loop {
        let advanced = r.advanced();
        match r.try_insert(w, rows, insert_lsn, None) {
            Insert::Dispatched {
                emit,
                rows,
                evicted,
                ..
            } => {
                assert_eq!((rows, evicted), (1, 0));
                break emit;
            }
            Insert::NotYet(back) => rows = back,
            Insert::Closed(_) => panic!("window closed"),
        }
        assert!(
            Instant::now() < deadline,
            "frontier never reached the insert LSN"
        );
        let _ = tokio::time::timeout(Duration::from_millis(200), advanced).await;
    };
    emit.await.expect("chunk durable");

    // The next stream append fails; etl replays from its last durable checkpoint.
    exec(&mut conn, "update t set v = 2 where id = 1").await;
    wait_for_change(&*log, "update v=2", |c| v_of(c) == Some(2)).await;
    assert!(
        flaky.failed.load(Ordering::SeqCst),
        "the failure was not injected"
    );
    exec(&mut conn, "insert into t values (101, 0)").await;
    wait_for_change(&*log, "insert of 101", |c| {
        c.key == Row(vec![Value::Int(101)])
    })
    .await;

    let partitions = read_all(&*log).await;
    let k1: Vec<(Op, bool, Option<i64>)> = partitions
        .iter()
        .flatten()
        .filter(|c| c.table == "t" && c.key == Row(vec![Value::Int(1)]))
        .map(|c| (c.op, c.origin == Origin::Stream, v_of(c)))
        .collect();
    assert_eq!(
        k1,
        [
            (Op::Insert, true, Some(0)),
            (Op::Update, true, Some(1)),
            (Op::Read, false, Some(1)),
            (Op::Update, true, Some(2)),
        ],
        "partition order of key 1"
    );
    // No stream change twice.
    let mut seen = HashSet::new();
    for c in partitions
        .iter()
        .flatten()
        .filter(|c| c.origin == Origin::Stream)
    {
        assert!(
            seen.insert(c.idempotency_key()),
            "duplicate stream change {c:?}"
        );
    }

    shutdown.cancel();
    tokio::time::timeout(Duration::from_secs(40), run)
        .await
        .expect("source stops after shutdown")
        .expect("source task")
        .expect("source run");
}
