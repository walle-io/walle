//! End to end: a publication in a real Postgres streams through etl into a `PgLog`.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use futures::FutureExt as _;
use futures::future::{BoxFuture, Shared};
use sqlx::{Connection, PgConnection};
use tokio::sync::{Semaphore, watch};
use tokio_util::sync::CancellationToken;
use walle_core::emit::{EmitFuture, Emitter, LogEmitter};
use walle_core::log::{
    ConsumerGroup, ConsumerLease, Floor, LogEntry, LogError, LogNamespaces, LogStore, Offset,
    OffsetRange, OldestRetained, WriterLease,
};
use walle_core::schema::SchemaRegistry;
use walle_core::source::Source;
use walle_core::{Change, Op, Row, SourceId, Value};
use walle_log_sql::{PgLog, PgSchemaRegistry};
use walle_source_postgres::{
    PostgresSource, PostgresSourceConfig, SlotStats, StateStoreConfig, slot_stats,
};
use walle_testkit::pg::PgContainer;

const PARTITIONS: u32 = 4;

async fn exec(url: &str, sql: &'static str) {
    let mut conn = PgConnection::connect(url).await.expect("connect");
    sqlx::raw_sql(sql)
        .execute(&mut conn)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
}

async fn all_changes(log: &dyn LogStore) -> Vec<Change> {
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
    let mut changes = all_changes(&*log).await;
    while changes.len() < 5 {
        assert!(
            Instant::now() < deadline,
            "only {} changes after 10s: {changes:?}",
            changes.len()
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
        changes = all_changes(&*log).await;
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
            state_store: StateStoreConfig::Postgres(sys.clone()),
            pipeline_id: "src".into(),
            batch_max_fill_ms: PostgresSourceConfig::DEFAULT_BATCH_MAX_FILL_MS,
            max_in_flight: PostgresSourceConfig::DEFAULT_MAX_IN_FLIGHT,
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
    let mut changes = all_changes(&*log).await;
    while changes.len() < 2 {
        assert!(Instant::now() < deadline, "only {changes:?} after 10s");
        tokio::time::sleep(Duration::from_millis(100)).await;
        changes = all_changes(&*log).await;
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

/// Holds every emit until a permit is added, so etl cannot confirm what it has read. Emits pass
/// the gate one at a time, in dispatch order.
struct GatedEmitter {
    gate: Arc<Semaphore>,
    inner: Arc<LogEmitter>,
    /// Resolves once the last dispatched emit passed the gate.
    last: Mutex<Option<Shared<BoxFuture<'static, ()>>>>,
}

impl Emitter for GatedEmitter {
    fn dispatch_as(&self, writer: &str, batch: Vec<Change>) -> EmitFuture {
        self.inner.dispatch_as(writer, batch)
    }

    fn epoch(&self) -> u64 {
        self.inner.epoch()
    }

    fn fence(&self, writers: &[&str]) -> EmitFuture {
        self.inner.fence(writers)
    }

    fn dispatch(&self, batch: Vec<Change>) -> EmitFuture {
        let (passed, rx) = tokio::sync::oneshot::channel::<()>();
        let previous = self
            .last
            .lock()
            .unwrap()
            .replace(rx.map(drop).boxed().shared());
        let gate = self.gate.clone();
        let inner = self.inner.clone();
        async move {
            if let Some(previous) = previous {
                previous.await;
            }
            gate.acquire().await.expect("gate open").forget();
            let emit = inner.dispatch(batch);
            let _ = passed.send(());
            emit.await
        }
        .boxed()
    }

    fn reset(&self) {
        self.inner.reset();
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

    let root = PgLog::connect(&sys, PARTITIONS).await.expect("connect log");
    let log = root
        .open(&SourceId::from("src"))
        .await
        .expect("open the source's log view");
    let gate = Arc::new(Semaphore::new(0));
    let emitter = Arc::new(GatedEmitter {
        gate: gate.clone(),
        inner: Arc::new(LogEmitter::new(
            log.clone(),
            WriterLease {
                writer: "reader:src".into(),
                epoch: 1,
            },
        )),
        last: Mutex::default(),
    });
    let schemas = Arc::new(
        PgSchemaRegistry::from_pool(root.read_pool().clone())
            .await
            .expect("schema registry"),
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
    assert!(stats.active, "the reader holds its slot: {stats:?}");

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

/// A log that fails one append once, with a backend error: the first non-empty append that starts
/// while more than one dispatched batch is unresolved, once `warmup` non-empty appends landed. So
/// the failure hits the pipelined path by construction, not by timing, and with pipelining off
/// nothing is injected. Every non-empty append first waits for `open`, so the test can build a
/// replication backlog before anything lands.
struct FlakyLog {
    inner: Arc<dyn LogStore>,
    warmup: usize,
    landed: AtomicUsize,
    failed: AtomicBool,
    /// Batches dispatched and not yet resolved, kept by [`Depth`].
    in_flight: Arc<AtomicUsize>,
    depth_at_failure: AtomicUsize,
    /// `in_flight` as each non-empty append started.
    depths: Mutex<Vec<usize>>,
    open: watch::Receiver<bool>,
}

/// Counts the batches dispatched through it that have not resolved yet.
struct Depth {
    inner: LogEmitter,
    in_flight: Arc<AtomicUsize>,
}

impl Emitter for Depth {
    fn dispatch_as(&self, writer: &str, batch: Vec<Change>) -> EmitFuture {
        self.inner.dispatch_as(writer, batch)
    }

    fn epoch(&self) -> u64 {
        self.inner.epoch()
    }

    fn fence(&self, writers: &[&str]) -> EmitFuture {
        self.inner.fence(writers)
    }

    fn dispatch(&self, batch: Vec<Change>) -> EmitFuture {
        self.in_flight.fetch_add(1, Ordering::SeqCst);
        let emit = self.inner.dispatch(batch);
        let in_flight = self.in_flight.clone();
        async move {
            let result = emit.await;
            in_flight.fetch_sub(1, Ordering::SeqCst);
            result
        }
        .boxed()
    }

    fn reset(&self) {
        self.inner.reset();
    }
}

#[async_trait]
impl LogStore for FlakyLog {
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
        // Fences (empty appends) pass straight through.
        if batch.is_empty() {
            return self.inner.append(lease, partition, batch).await;
        }
        self.open
            .clone()
            .wait_for(|open| *open)
            .await
            .map(drop)
            .expect("the test holds the gate");
        let depth = self.in_flight.load(Ordering::SeqCst);
        self.depths.lock().unwrap().push(depth);
        if depth > 1
            && self.landed.load(Ordering::SeqCst) >= self.warmup
            && !self.failed.swap(true, Ordering::SeqCst)
        {
            self.depth_at_failure.store(depth, Ordering::SeqCst);
            return Err(LogError::Backend("injected append failure".into()));
        }
        let appended = self.inner.append(lease, partition, batch).await;
        if appended.is_ok() {
            self.landed.fetch_add(1, Ordering::SeqCst);
        }
        appended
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

fn parse_lsn(lsn: &str) -> u64 {
    let (hi, lo) = lsn.split_once('/').expect("lsn");
    (u64::from_str_radix(hi, 16).unwrap() << 32) | u64::from_str_radix(lo, 16).unwrap()
}

fn key_of(change: &Change) -> i64 {
    match change.key.0.as_slice() {
        [Value::Int(id)] => *id,
        other => panic!("unexpected key {other:?}"),
    }
}

/// One source transaction: an upper bound of its commit end LSN and the `(key, op)`s it wrote.
type Committed = (u64, Vec<(i64, Op)>);

/// The first committed transaction (in commit order) whose end the slot's confirmed `lsn` covers
/// but whose changes the log lacks.
fn undelivered(committed: &[Committed], lsn: u64, log: &[Vec<Change>]) -> Option<usize> {
    let present: HashSet<(i64, Op)> = log.iter().flatten().map(|c| (key_of(c), c.op)).collect();
    committed
        .iter()
        .take_while(|(end, _)| *end <= lsn)
        .position(|(_, changes)| !changes.iter().all(|c| present.contains(c)))
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn pipelined_emit_survives_injected_append_failure() {
    const ROWS: i64 = 5_000;
    let pg = PgContainer::start().await;
    pg.create_db("src").await;
    pg.create_db("sys").await;
    let src = pg.url("src");
    let sys = pg.url("sys");
    exec(
        &src,
        "create table users(id int primary key, v int); \
         create publication pub for table users;",
    )
    .await;

    let root = PgLog::connect(&sys, PARTITIONS).await.expect("connect log");
    let log = root
        .open(&SourceId::from("src"))
        .await
        .expect("open the source's log view");
    let in_flight = Arc::new(AtomicUsize::new(0));
    let (open, gate) = watch::channel(false);
    let flaky = Arc::new(FlakyLog {
        inner: log.clone(),
        // Two batches' worth (one append per partition each), so the failure lands mid-stream.
        warmup: 2 * PARTITIONS as usize,
        landed: AtomicUsize::new(0),
        failed: AtomicBool::new(false),
        in_flight: in_flight.clone(),
        depth_at_failure: AtomicUsize::new(0),
        depths: Mutex::default(),
        open: gate,
    });
    let emitter = Arc::new(Depth {
        inner: LogEmitter::new(
            flaky.clone(),
            WriterLease {
                writer: "reader:src".into(),
                epoch: 1,
            },
        ),
        in_flight,
    });
    let schemas = Arc::new(
        PgSchemaRegistry::from_pool(root.read_pool().clone())
            .await
            .expect("schema registry"),
    );
    let source = PostgresSource::new(
        PostgresSourceConfig {
            source_id: SourceId::from("src"),
            connection_url: src.clone(),
            publication: "pub".into(),
            state_store: StateStoreConfig::Postgres(sys.clone()),
            pipeline_id: "src".into(),
            batch_max_fill_ms: 5,
            max_in_flight: 4,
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

    // Sample the slot's confirmed LSN while the rows stream: every transaction it covers must
    // already be in the log.
    let committed: Arc<Mutex<Vec<Committed>>> = Arc::default();
    let done = CancellationToken::new();
    let monitor = tokio::spawn({
        let (src, slot, log) = (src.clone(), slot.clone(), log.clone());
        let (committed, done) = (committed.clone(), done.clone());
        async move {
            let mut conn = PgConnection::connect(&src).await.expect("connect");
            let mut samples = 0;
            while !done.is_cancelled() {
                let confirmed: Option<String> = sqlx::query_scalar(
                    "select confirmed_flush_lsn::text from pg_replication_slots where slot_name = $1",
                )
                .bind(&slot)
                .fetch_one(&mut conn)
                .await
                .expect("confirmed lsn");
                let lsn = confirmed.as_deref().map_or(0, parse_lsn);
                let entries = read_all(&*log).await;
                let committed = committed.lock().unwrap().clone();
                if let Some(t) = undelivered(&committed, lsn, &entries) {
                    panic!("slot confirmed {lsn:X} past undelivered transaction {t}");
                }
                samples += 1;
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            samples
        }
    });

    // 50 insert transactions, then 10 updating every row, so each key has an insert then an
    // update. Nothing lands until all are committed: when the reader keeps up with the writer, etl
    // follows each write with an empty `RequireDurable` barrier, which waits for that write to be
    // durable before etl dispatches another, so only one batch is ever in flight. A backlog lets
    // the writes pipeline.
    let mut conn = PgConnection::connect(&src).await.expect("connect");
    let mut commit = async |sql: &'static str, from: i64, to: i64, op: Op| {
        sqlx::query(sql)
            .bind(from as i32)
            .bind(to as i32)
            .execute(&mut conn)
            .await
            .expect(sql);
        let end: String = sqlx::query_scalar("select pg_current_wal_lsn()::text")
            .fetch_one(&mut conn)
            .await
            .expect("wal lsn");
        let changes = (from..=to).map(|k| (k, op)).collect();
        committed.lock().unwrap().push((parse_lsn(&end), changes));
    };
    for t in 0..50 {
        commit(
            "insert into users select g, 0 from generate_series($1::int, $2::int) g",
            t * 100 + 1,
            t * 100 + 100,
            Op::Insert,
        )
        .await;
    }
    for t in 0..10 {
        commit(
            "update users set v = 1 where id between $1 and $2",
            t * 500 + 1,
            t * 500 + 500,
            Op::Update,
        )
        .await;
    }
    open.send(true).expect("open the gate");

    let deadline = Instant::now() + Duration::from_secs(120);
    let entries = loop {
        let entries = read_all(&*log).await;
        if entries.iter().map(Vec::len).sum::<usize>() >= 2 * ROWS as usize {
            break entries;
        }
        assert!(!run.is_finished(), "source exited early");
        assert!(
            Instant::now() < deadline,
            "only {} changes after 120s",
            entries.iter().map(Vec::len).sum::<usize>()
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    };
    // Let the slot catch up, then stop sampling.
    tokio::time::sleep(Duration::from_millis(500)).await;
    done.cancel();
    let samples = monitor.await.expect("monitor");
    assert!(samples > 0);
    let depths = flaky.depths.lock().unwrap().clone();
    assert!(
        flaky.failed.load(Ordering::SeqCst),
        "the failure was not injected; batches in flight at each append: {depths:?}"
    );
    let depth = flaky.depth_at_failure.load(Ordering::SeqCst);
    assert!(
        depth > 1,
        "the append failed with {depth} batch(es) in flight; batches in flight at each append: \
         {depths:?}"
    );

    // Exactly once, and per key the insert precedes the update in its partition.
    let mut seen: HashMap<(i64, Op), usize> = HashMap::new();
    for partition in &entries {
        let mut inserted = HashSet::new();
        for change in partition {
            let key = key_of(change);
            *seen.entry((key, change.op)).or_default() += 1;
            match change.op {
                Op::Insert => {
                    inserted.insert(key);
                }
                Op::Update => assert!(inserted.contains(&key), "update before insert of {key}"),
                op => panic!("unexpected {op:?}"),
            }
        }
    }
    assert_eq!(seen.len(), 2 * ROWS as usize);
    assert!(
        seen.values().all(|&n| n == 1),
        "duplicates: {:?}",
        seen.iter()
            .filter(|(_, n)| **n > 1)
            .take(5)
            .collect::<Vec<_>>()
    );

    shutdown.cancel();
    tokio::time::timeout(Duration::from_secs(40), run)
        .await
        .expect("source stops after shutdown")
        .expect("source task")
        .expect("source run");
}

/// At start, before any pipeline, the reader records its epoch for `backfill:<source>` as well as
/// its own writer, so an older process's backfill appends are fenced from then on.
#[tokio::test]
#[ignore = "needs Docker"]
async fn reader_start_fences_backfill_writer() {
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

    let root = PgLog::connect(&sys, PARTITIONS).await.expect("connect log");
    let log = root
        .open(&SourceId::from("src"))
        .await
        .expect("open the source's log view");
    // An older process (epoch 2) had appended as the backfill writer.
    let stale = WriterLease {
        writer: "backfill:src".into(),
        epoch: 2,
    };
    log.append(&stale, 1, vec![walle_testkit::change("src", 1, 1)])
        .await
        .expect("old backfill append");
    let emitter = Arc::new(LogEmitter::new(
        log.clone(),
        WriterLease {
            writer: "reader:src".into(),
            epoch: 3,
        },
    ));
    let schemas = Arc::new(
        PgSchemaRegistry::from_pool(root.read_pool().clone())
            .await
            .expect("schema registry"),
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
    );
    let shutdown = CancellationToken::new();
    let run = tokio::spawn({
        let shutdown = shutdown.clone();
        async move { source.run(emitter, shutdown).await }
    });
    // Once the pipeline streams (its slot is active), the fence has committed.
    wait_for_slot(&src, &run).await;

    let mut conn = PgConnection::connect(&sys).await.expect("connect");
    let epochs: Vec<(String, i64)> =
        sqlx::query_as("select writer, epoch from walle.writer_epochs order by writer")
            .fetch_all(&mut conn)
            .await
            .expect("writer epochs");
    assert_eq!(
        epochs,
        [("backfill:src".to_owned(), 3), ("reader:src".to_owned(), 3)]
    );
    match log
        .append(&stale, 2, vec![walle_testkit::change("src", 2, 1)])
        .await
    {
        Err(LogError::Fenced { epoch, current, .. }) => assert_eq!((epoch, current), (2, 3)),
        other => panic!("expected the old backfill writer fenced, got {other:?}"),
    }

    shutdown.cancel();
    tokio::time::timeout(Duration::from_secs(40), run)
        .await
        .expect("source stops after shutdown")
        .expect("source task")
        .expect("source run");
}
