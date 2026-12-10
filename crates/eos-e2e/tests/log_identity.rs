//! The log identity guard of `exactly_once` (plan 15, decisions L3, L6, L7, L10) end to end: a
//! real system DB (Postgres or SQLite), a real transactional sink (Kafka transactions or NATS
//! JetStream atomic batches) and the worker, on one partition. Run with
//! `cargo test -p walle-eos-e2e -- --ignored` (Postgres from `WALLE_TEST_PG`, default 17).
//!
//! No source or reader: "the reader ran" means entries appended to the log through
//! `LogStore::append`, the way the reader writes them. The guard lives in the worker.
//!
//! One Postgres, one Kafka and one NATS container serve every test of this binary that is running
//! at the same time; the last test to finish with one removes it. Each test has its own name
//! (pipeline, consumer group, topic or stream, marker prefix, databases), so they never share a
//! position.

use std::any::Any;
use std::future::Future;
use std::path::PathBuf;
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

use serde_json::{Value as Json, json};
use sqlx::postgres::PgPoolOptions;
use tempfile::TempDir;
use tokio::sync::Mutex;
use tokio_util::sync::CancellationToken;
use walle_core::log::{
    ConsumerGroup, ConsumerLease, LogId, LogIdentity, LogNamespaces, LogStore, Offset, WriterLease,
};
use walle_core::sink::{
    DeliveryGuarantee, ErrorClass, SinkCommit, SinkSession, TransactionalSink, TxnOutcome,
};
use walle_core::{Position, SourceId};
use walle_log_sql::PgLog;
use walle_log_sql::testing::migrate_up_to;
use walle_log_sqlite::{OpenOptions, SqliteDb, SqliteLog, SqliteUrl, migrations};
use walle_sink_kafka::testing::{create_topic, read_topic_to_end};
use walle_sink_kafka::{KafkaConfig, KafkaTransactionalSink};
use walle_sink_nats::testing::{StreamOpts, connect, create_stream, read_all};
use walle_sink_nats::{NatsConfig, NatsTransactionalSink};
use walle_testkit::kafka::KafkaContainer;
use walle_testkit::nats::NatsContainer;
use walle_testkit::pg::PgContainer;
use walle_testkit::{MemoryParking, MemorySchemaRegistry, change};
use walle_worker::{Worker, WorkerConfig, WorkerError};

/// How long a condition is waited for (a delivery, a worker stopping, a sink opening).
const WAIT: Duration = Duration::from_secs(60);

/// The source every change comes from, and the log namespace the worker reads.
const SOURCE: &str = "s";

/// The lease epoch of a seeded sink position; every worker run takes a higher one.
const SEED_EPOCH: u64 = 1;

/// The remedy every refusal of a sink position ends with (E8).
const REMEDY: &str = "Give the pipeline a new sink position (Kafka: new \
                      `transactions.group_prefix` and `transactions.transactional_id_prefix`; \
                      NATS: a new `transactions.offsets_prefix`), then restart";

// Containers shared by the tests running at the same time.

static PG: Mutex<Weak<PgContainer>> = Mutex::const_new(Weak::new());
static KAFKA: Mutex<Weak<KafkaContainer>> = Mutex::const_new(Weak::new());
static NATS: Mutex<Weak<NatsContainer>> = Mutex::const_new(Weak::new());

/// The container in `slot` if a running test holds it, else a new one from `start`. Dropping the
/// last `Arc` removes the container.
async fn shared<T>(slot: &Mutex<Weak<T>>, start: impl Future<Output = T>) -> Arc<T> {
    let mut held = slot.lock().await;
    if let Some(container) = held.upgrade() {
        return container;
    }
    let container = Arc::new(start.await);
    *held = Arc::downgrade(&container);
    container
}

#[derive(Clone, Copy, Debug)]
enum Backend {
    Postgres,
    Sqlite,
}

#[derive(Clone, Copy, Debug)]
enum SinkKind {
    Kafka,
    Nats,
}

enum Broker {
    Kafka(Arc<KafkaContainer>),
    Nats(Arc<NatsContainer>),
}

/// A system DB: the namespace view the worker reads, and its log root, kept open with it.
struct Db {
    log: Arc<dyn LogStore>,
    _root: Box<dyn Any + Send + Sync>,
}

/// One test: its name, its backend and its sink.
struct Case {
    /// The pipeline, its consumer group, the topic or stream, and the prefix of database names.
    name: String,
    backend: Backend,
    broker: Broker,
    pg: Option<Arc<PgContainer>>,
    dir: TempDir,
    dbs: u32,
    /// The lease epoch of the last worker run.
    epoch: u64,
}

impl Case {
    async fn new(tag: &str, sink: SinkKind, backend: Backend) -> Case {
        let name = format!(
            "{tag}_{}_{}",
            match sink {
                SinkKind::Kafka => "kafka",
                SinkKind::Nats => "nats",
            },
            match backend {
                Backend::Postgres => "pg",
                Backend::Sqlite => "sqlite",
            }
        );
        let broker = match sink {
            SinkKind::Kafka => {
                let kafka = shared(&KAFKA, KafkaContainer::start()).await;
                create_topic(&kafka.bootstrap(), &name, 1).await;
                Broker::Kafka(kafka)
            }
            SinkKind::Nats => {
                let nats = shared(&NATS, NatsContainer::start()).await;
                let data = format!("{name}.t");
                let markers = format!("{name}.offsets.>");
                let opts = StreamOpts {
                    allow_atomic: true,
                    ..StreamOpts::default()
                };
                create_stream(
                    connect(&nats.url()).await.jetstream(),
                    &name,
                    &[data.as_str(), markers.as_str()],
                    opts,
                )
                .await;
                Broker::Nats(nats)
            }
        };
        let pg = match backend {
            Backend::Postgres => Some(shared(&PG, PgContainer::start()).await),
            Backend::Sqlite => None,
        };
        Case {
            name,
            backend,
            broker,
            pg,
            dir: tempfile::tempdir().expect("a temporary directory"),
            dbs: 0,
            epoch: SEED_EPOCH,
        }
    }

    fn group(&self) -> ConsumerGroup {
        ConsumerGroup(self.name.clone())
    }

    /// The name of the next database (Postgres) or file (SQLite) of this test.
    fn next_db(&mut self) -> String {
        self.dbs += 1;
        format!("{}_{}", self.name, self.dbs)
    }

    fn sqlite_path(&self, db: &str) -> PathBuf {
        self.dir.path().join(format!("{db}.db"))
    }

    /// A new system DB, as a new walle creates it.
    async fn fresh_db(&mut self) -> Db {
        let db = self.next_db();
        match self.backend {
            Backend::Postgres => {
                let url = self.create_pg_db(&db).await;
                let root = PgLog::connect(&url, 1).await.expect("connect the log");
                Db::of_pg(root).await
            }
            Backend::Sqlite => {
                let sqlite = open_sqlite(&self.sqlite_path(&db)).await;
                migrations::apply(&sqlite).await.expect("migrate");
                Db::of_sqlite(sqlite).await
            }
        }
    }

    /// A system DB an older walle (before the log identity) created, holding a committed offset
    /// 0 of this test's group on partition 0, upgraded by opening it.
    async fn legacy_db(&mut self) -> Db {
        let db = self.next_db();
        let group = self.name.clone();
        match self.backend {
            Backend::Postgres => {
                let url = self.create_pg_db(&db).await;
                let pool = PgPoolOptions::new().connect(&url).await.expect("pool");
                migrate_up_to(&pool, 19).await.expect("migrate to 0019");
                // What an older `PgLog::connect` wrote for a new log of one partition.
                sqlx::raw_sql(
                    "INSERT INTO walle.log_meta (partitions) VALUES (1); \
                     INSERT INTO walle.log_heads (partition, next_offset) VALUES (0, 0); \
                     INSERT INTO walle.log_starts (partition, start_offset) VALUES (0, 0); \
                     INSERT INTO walle.log_namespaces (namespace, slot, base, partitions) \
                         VALUES ('', 0, 0, 1); \
                     INSERT INTO walle.log_legacy (partition, end_offset, end_byte) \
                         VALUES (0, 0, 0)",
                )
                .execute(&pool)
                .await
                .expect("log rows");
                sqlx::query(
                    "INSERT INTO walle.consumer_offsets (grp, partition, next_offset, epoch, \
                     member) VALUES ($1, 0, 0, 1, 'm')",
                )
                .bind(&group)
                .execute(&pool)
                .await
                .expect("the group's committed offset");
                pool.close().await;
                let root = PgLog::connect(&url, 1).await.expect("connect upgrades");
                Db::of_pg(root).await
            }
            Backend::Sqlite => {
                let sqlite = open_sqlite(&self.sqlite_path(&db)).await;
                migrations::apply_up_to(&sqlite, 7)
                    .await
                    .expect("migrate to 7");
                sqlx::query(
                    "INSERT INTO consumer_offsets (grp, partition, next_offset, epoch, member) \
                     VALUES ($1, 0, 0, 1, 'm')",
                )
                .bind(&group)
                .execute(sqlite.writer())
                .await
                .expect("the group's committed offset");
                migrations::apply(&sqlite).await.expect("migrate to 8");
                Db::of_sqlite(sqlite).await
            }
        }
    }

    async fn create_pg_db(&self, db: &str) -> String {
        let pg = self.pg.as_ref().expect("a Postgres case");
        pg.create_db(db).await;
        pg.url(db)
    }

    /// A new handle on this test's transactional sink.
    fn sink(&self) -> Arc<dyn TransactionalSink> {
        match &self.broker {
            Broker::Kafka(kafka) => {
                let config = json!({ "brokers": kafka.bootstrap(), "topic": self.name });
                let config = KafkaConfig::from_value(config).expect("kafka config");
                Arc::new(KafkaTransactionalSink::new(&self.name, config).expect("kafka sink"))
            }
            Broker::Nats(nats) => {
                let config = json!({
                    "servers": nats.url(),
                    "subject": format!("{}.t", self.name),
                    "transactions": { "offsets_prefix": format!("{}.offsets", self.name) },
                });
                let config = NatsConfig::from_value(config).expect("nats config");
                Arc::new(NatsTransactionalSink::new(&self.name, config).expect("nats sink"))
            }
        }
    }

    fn sink_kind(&self) -> &'static str {
        match self.broker {
            Broker::Kafka(_) => "kafka",
            Broker::Nats(_) => "nats",
        }
    }

    /// The sink's committed position of partition 0, read by opening it afresh.
    async fn sink_commit(&self) -> Option<SinkCommit> {
        open(self.sink().as_ref()).await.1
    }

    /// Plant sink position `k` without a log identity, as an older walle wrote it.
    async fn seed(&self, k: u64) {
        let (mut session, committed) = open(self.sink().as_ref()).await;
        assert_eq!(committed, None, "a fresh sink has no position");
        let commit = SinkCommit {
            next: Offset(k),
            seq: 1,
            epoch: SEED_EPOCH,
            log: None,
        };
        match session.write(&[], commit).await {
            TxnOutcome::Committed => {}
            other => panic!("seeding sink position {k}: {other:?}"),
        }
    }

    /// `(lsn, key)` of every change at the sink, in sink order.
    async fn delivered(&self) -> Vec<(u64, i64)> {
        match &self.broker {
            Broker::Kafka(kafka) => read_topic_to_end(&kafka.bootstrap(), &self.name, WAIT)
                .await
                .iter()
                .map(|r| lsn_and_key(&r.value))
                .collect(),
            Broker::Nats(nats) => {
                let data = format!("{}.t", self.name);
                read_all(connect(&nats.url()).await.jetstream(), &self.name)
                    .await
                    .iter()
                    .filter(|m| m.subject == data)
                    .map(|m| lsn_and_key(&serde_json::from_slice(&m.payload).expect("JSON")))
                    .collect()
            }
        }
    }

    /// Start an `exactly_once` worker of this test's pipeline on `db`'s partition 0, under a
    /// lease epoch above every earlier run's.
    fn start(&mut self, db: &Db) -> Running {
        self.epoch += 1;
        let lease = ConsumerLease {
            member: "w".into(),
            epoch: self.epoch,
        };
        let config = WorkerConfig {
            delivery: DeliveryGuarantee::ExactlyOnce,
            sink_kind: self.sink_kind().into(),
            ..WorkerConfig::new(&self.name, self.group(), lease, vec![0])
        };
        let worker = Worker::exactly_once(
            Arc::clone(&db.log),
            Arc::new(MemoryParking::new()),
            Arc::new(MemorySchemaRegistry::new()),
            self.sink(),
            config,
        );
        let shutdown = CancellationToken::new();
        let token = shutdown.clone();
        Running {
            shutdown,
            task: tokio::spawn(async move { worker.run(token).await }),
        }
    }

    /// walle's committed offset of this test's group on `db`'s partition 0.
    async fn committed(&self, db: &Db) -> Option<Offset> {
        db.log
            .committed(&self.group(), 0)
            .await
            .expect("committed offset")
    }

    /// Wait until walle has committed `next` on `db`. The worker commits walle's offset after
    /// the sink's transaction, so everything below `next` is at the sink then.
    async fn wait_committed(&self, db: &Db, next: u64) {
        let deadline = Instant::now() + WAIT;
        while self.committed(db).await != Some(Offset(next)) {
            assert!(
                Instant::now() < deadline,
                "{}: walle's offset did not reach {next}",
                self.name
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
}

impl Db {
    async fn of_pg(root: PgLog) -> Db {
        let log = root
            .open(&SourceId::from(SOURCE))
            .await
            .expect("open the namespace");
        Db {
            log,
            _root: Box::new(root),
        }
    }

    async fn of_sqlite(db: SqliteDb) -> Db {
        let root = SqliteLog::open(db, 1).await.expect("open the log");
        let log = root
            .open(&SourceId::from(SOURCE))
            .await
            .expect("open the namespace");
        Db {
            log,
            _root: Box::new(root),
        }
    }

    async fn identity(&self, group: &ConsumerGroup) -> LogIdentity {
        self.log.identity(group).await.expect("the log identity")
    }

    async fn end(&self) -> u64 {
        self.log.end(0).await.expect("log end").0
    }

    /// Append changes with `keys` to partition 0, as the reader would; their `(lsn, key)`.
    async fn append(&self, keys: impl IntoIterator<Item = i64>) -> Vec<(u64, i64)> {
        let start = self.end().await;
        // lsn = 1000 + offset: increasing, and never 0.
        let expected: Vec<(u64, i64)> = keys
            .into_iter()
            .enumerate()
            .map(|(i, key)| (1000 + start + i as u64, key))
            .collect();
        let batch = expected
            .iter()
            .map(|(lsn, key)| change(SOURCE, *lsn, *key))
            .collect();
        let lease = WriterLease {
            writer: format!("reader:{SOURCE}"),
            epoch: 1,
        };
        self.log.append(&lease, 0, batch).await.expect("append");
        expected
    }
}

async fn open_sqlite(path: &std::path::Path) -> SqliteDb {
    SqliteDb::open(
        &SqliteUrl {
            path: path.to_owned(),
        },
        OpenOptions {
            create: true,
            readers: 2,
        },
    )
    .await
    .expect("open the SQLite system DB")
}

/// Open partition 0 of `sink`, retrying `Retryable` errors (a broker still starting) until
/// [`WAIT`] has passed.
async fn open(sink: &dyn TransactionalSink) -> (Box<dyn SinkSession>, Option<SinkCommit>) {
    let deadline = Instant::now() + WAIT;
    loop {
        match sink.open(0).await {
            Ok(opened) => return opened,
            Err(e) if e.class == ErrorClass::Retryable && Instant::now() < deadline => {
                eprintln!("open partition 0: {}", e.message);
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
            Err(e) => panic!("open partition 0: {e:?}"),
        }
    }
}

/// `(lsn, key)` of the `walle_testkit::change` a payload v1 record was made from.
fn lsn_and_key(value: &Json) -> (u64, i64) {
    let position: Position = serde_json::from_value(value["position"].clone()).expect("a position");
    let lsn = position.as_postgres().expect("a Postgres position").0;
    let key = value["key"]
        .as_object()
        .and_then(|k| k.values().next())
        .and_then(|v| v["v"].as_i64())
        .expect("an integer key");
    (lsn, key)
}

/// A running worker.
struct Running {
    shutdown: CancellationToken,
    task: tokio::task::JoinHandle<Result<(), WorkerError>>,
}

impl Running {
    /// Shut the worker down; it stops cleanly.
    async fn stop(self) {
        self.shutdown.cancel();
        tokio::time::timeout(WAIT, self.task)
            .await
            .expect("the worker stops after shutdown")
            .expect("the worker task")
            .expect("the worker stops cleanly");
    }

    /// The error the worker stopped with on its own.
    async fn stopped_with(self) -> WorkerError {
        tokio::time::timeout(WAIT, self.task)
            .await
            .expect("the worker stops on its own")
            .expect("the worker task")
            .expect_err("the worker stops with an error")
    }
}

// Scenarios.

/// The pipeline ran on system DB 1 and its sink holds *K* = 5, stamped with DB 1's identity.
/// System DB 2 replaces it, and its reader runs past *K* before the worker starts. Resuming at
/// *K* would skip DB 2's entries `[0, 5)`: refused with `SinkLogMismatch`, and nothing reaches
/// the sink or walle's offsets.
async fn moved_system_db_with_a_longer_log_refuses(sink: SinkKind, backend: Backend) {
    let mut case = Case::new("move", sink, backend).await;
    let one = case.fresh_db().await;
    let first = one.append(1..=5).await;
    let worker = case.start(&one);
    case.wait_committed(&one, 5).await;
    worker.stop().await;
    assert_eq!(case.delivered().await, first);

    let two = case.fresh_db().await;
    two.append(101..=108).await;
    let k = 5;
    assert!(two.end().await > k, "DB 2's log end exceeds the sink's K");
    let one_id = one.identity(&case.group()).await.id;
    let two_id = two.identity(&case.group()).await.id;
    assert_ne!(one_id, two_id);

    let error = case.start(&two).stopped_with().await;
    match &error {
        WorkerError::SinkLogMismatch {
            pipeline,
            partition,
            sink,
            sink_log,
            walle_log,
        } => assert_eq!(
            (pipeline.as_str(), *partition, *sink, *sink_log, *walle_log),
            (case.name.as_str(), 0, k, one_id, two_id)
        ),
        other => panic!("expected SinkLogMismatch, got {other:?}"),
    }
    assert_eq!(
        error.to_string(),
        format!(
            "pipeline {}, partition 0: the sink's committed position (offset 5) belongs to walle \
             log {one_id}, but this system DB's log is {two_id} (a new, moved or replaced system \
             DB); resuming at it would skip or misattribute entries; nothing was delivered. \
             {REMEDY}",
            case.name
        )
    );
    assert_eq!(
        case.delivered().await,
        first,
        "no new data reached the sink"
    );
    // The start joins the group at the log start (offset 0) before it reads the sink (D5);
    // nothing past it is committed.
    let committed = case.committed(&two).await;
    assert!(
        matches!(committed, None | Some(Offset(0))),
        "DB 2's committed offset is unset or 0, got {committed:?}"
    );
    let kept = case.sink_commit().await.expect("the sink's position");
    assert_eq!((kept.next, kept.log), (Offset(k), Some(one_id)));
}

/// An upgrade: the system DB held the group's offset before it gained its identity, and the sink
/// holds an unidentified *K* = 0. The worker resumes at it, delivers every change once and in
/// order, and its commits stamp the DB's identity.
async fn upgrade_keeps_an_unidentified_position_of_an_existing_group(
    sink: SinkKind,
    backend: Backend,
) {
    let mut case = Case::new("upgrade", sink, backend).await;
    let db = case.legacy_db().await;
    let identity = db.identity(&case.group()).await;
    assert!(identity.accepts_legacy, "the group predates the identity");
    case.seed(0).await;

    let worker = case.start(&db);
    let expected = db.append(1..=5).await;
    case.wait_committed(&db, 5).await;
    worker.stop().await;

    assert_eq!(case.delivered().await, expected);
    let commit = case.sink_commit().await.expect("the sink's position");
    assert_eq!((commit.next, commit.log), (Offset(5), Some(identity.id)));
}

/// A new system DB, and a sink holding an unidentified *K* = 3 (an older walle's, on another
/// log), with the reader past *K*: refused with `SinkPositionUnidentified`, and nothing reaches
/// the sink or walle's offsets.
async fn unidentified_position_on_a_new_log_refuses(sink: SinkKind, backend: Backend) {
    let mut case = Case::new("unidentified", sink, backend).await;
    let db = case.fresh_db().await;
    let id: LogId = db.identity(&case.group()).await.id;
    case.seed(3).await;
    db.append(1..=5).await;
    assert!(db.end().await >= 5);
    assert_eq!(case.committed(&db).await, None);

    let error = case.start(&db).stopped_with().await;
    match &error {
        WorkerError::SinkPositionUnidentified {
            pipeline,
            partition,
            sink,
            walle_log,
        } => assert_eq!(
            (pipeline.as_str(), *partition, *sink, *walle_log),
            (case.name.as_str(), 0, 3, id)
        ),
        other => panic!("expected SinkPositionUnidentified, got {other:?}"),
    }
    assert_eq!(
        error.to_string(),
        format!(
            "pipeline {}, partition 0: the sink's committed position (offset 3) was written \
             before walle recorded log identities, and walle log {id} did not hold this \
             pipeline's offsets when it gained its identity (a new or replaced system DB); \
             resuming at it could skip entries; nothing was delivered. {REMEDY}",
            case.name
        )
    );
    assert_eq!(case.delivered().await, vec![], "nothing was delivered");
    // At most the join at the log start, as in the moved case.
    let committed = case.committed(&db).await;
    assert!(
        matches!(committed, None | Some(Offset(0))),
        "nothing was committed, got {committed:?}"
    );
}

/// A normal restart on the same system DB resumes where it stopped: every change once, in
/// order, and the sink's position carries the DB's identity.
async fn restart_keeps_working_and_stamps(sink: SinkKind, backend: Backend) {
    let mut case = Case::new("restart", sink, backend).await;
    let db = case.fresh_db().await;
    let id = db.identity(&case.group()).await.id;
    let mut expected = db.append(1..=5).await;
    let worker = case.start(&db);
    case.wait_committed(&db, 5).await;
    worker.stop().await;

    expected.extend(db.append(6..=10).await);
    let worker = case.start(&db);
    case.wait_committed(&db, 10).await;
    worker.stop().await;

    assert_eq!(case.delivered().await, expected);
    let commit = case.sink_commit().await.expect("the sink's position");
    assert_eq!((commit.next, commit.log), (Offset(10), Some(id)));
}

/// One `#[ignore]`d test per `name => (sink, backend)`, running `scenario`.
macro_rules! cases {
    ($scenario:ident: $($name:ident => ($sink:ident, $backend:ident)),+ $(,)?) => {
        $(
            #[tokio::test]
            #[ignore = "needs Docker"]
            async fn $name() {
                $scenario(SinkKind::$sink, Backend::$backend).await;
            }
        )+
    };
}

cases!(moved_system_db_with_a_longer_log_refuses:
    moved_system_db_with_a_longer_log_refuses_kafka_pg => (Kafka, Postgres),
    moved_system_db_with_a_longer_log_refuses_kafka_sqlite => (Kafka, Sqlite),
    moved_system_db_with_a_longer_log_refuses_nats_pg => (Nats, Postgres),
    moved_system_db_with_a_longer_log_refuses_nats_sqlite => (Nats, Sqlite),
);

cases!(upgrade_keeps_an_unidentified_position_of_an_existing_group:
    upgrade_keeps_an_unidentified_position_of_an_existing_group_kafka_pg => (Kafka, Postgres),
    upgrade_keeps_an_unidentified_position_of_an_existing_group_kafka_sqlite => (Kafka, Sqlite),
    upgrade_keeps_an_unidentified_position_of_an_existing_group_nats_pg => (Nats, Postgres),
    upgrade_keeps_an_unidentified_position_of_an_existing_group_nats_sqlite => (Nats, Sqlite),
);

cases!(unidentified_position_on_a_new_log_refuses:
    unidentified_position_on_a_new_log_refuses_kafka_pg => (Kafka, Postgres),
    unidentified_position_on_a_new_log_refuses_kafka_sqlite => (Kafka, Sqlite),
    unidentified_position_on_a_new_log_refuses_nats_pg => (Nats, Postgres),
    unidentified_position_on_a_new_log_refuses_nats_sqlite => (Nats, Sqlite),
);

cases!(restart_keeps_working_and_stamps:
    restart_keeps_working_and_stamps_kafka_pg => (Kafka, Postgres),
    restart_keeps_working_and_stamps_kafka_sqlite => (Kafka, Sqlite),
    restart_keeps_working_and_stamps_nats_pg => (Nats, Postgres),
    restart_keeps_working_and_stamps_nats_sqlite => (Nats, Sqlite),
);
