//! Replays under `exactly_once` end to end: a real system DB, a real transactional sink (Kafka
//! transactions or NATS JetStream atomic batches), the live worker, and beside it a replay whose
//! runner dies twice. Run with `cargo test -p walle-eos-e2e --test replay -- --ignored`
//! (Postgres from `WALLE_TEST_PG`, default 17).
//!
//! The runner dies once inside a transaction (its records are at the broker and not committed) and
//! once between the sink's commit and walle's. Each next runner has a newer lease, as after a
//! takeover.

use std::any::Any;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use serde_json::{Value as Json, json};
use tokio_util::sync::CancellationToken;
use walle_core::log::{ConsumerGroup, ConsumerLease, LogNamespaces, LogStore, Offset, WriterLease};
use walle_core::payload::hex;
use walle_core::replay::{
    HOLD_MEMBER, Replay, ReplayCounters, ReplayId, ReplayMark, ReplayRange, ReplayState, Selection,
};
use walle_core::sink::{
    Delivery, DeliveryGuarantee, ErrorClass, SinkCommit, SinkError, SinkSession, TransactionalSink,
    TxnOutcome,
};
use walle_core::{Change, SourceId};
use walle_log_sql::PgLog;
use walle_log_sqlite::{OpenOptions, SqliteDb, SqliteLog, SqliteUrl, migrations};
use walle_sink_kafka::testing::{create_topic, read_topic_to_end};
use walle_sink_kafka::{KafkaConfig, KafkaSession, KafkaTransactionalSink};
use walle_sink_nats::testing::{
    AtomicError, AtomicMsg, StreamOpts, connect, create_stream, publish_atomic_stopping_after,
    read_all,
};
use walle_sink_nats::{NatsConfig, NatsSession, NatsTransactionalSink};
use walle_testkit::kafka::KafkaContainer;
use walle_testkit::nats::NatsContainer;
use walle_testkit::pg::PgContainer;
use walle_testkit::{MemoryParking, MemorySchemaRegistry, change};
use walle_worker::{
    BuildTransactional, ReplayContext, ReplayEnd, ReplayResult, ReplayStop, Worker, WorkerConfig,
    run_replay,
};

/// How long a condition is waited for.
const WAIT: Duration = Duration::from_secs(60);
const SOURCE: &str = "s";
const LIVE_EPOCH: u64 = 5;
/// The lease epochs of the replay's three runners.
const RUNNERS: [u64; 3] = [11, 12, 13];
/// The replayed range, inside the 12 changes live has delivered.
const RANGE: std::ops::Range<u64> = 2..10;

/// The broker, with one topic or stream for the data.
enum Broker {
    Kafka(KafkaContainer),
    Nats(NatsContainer),
}

const DATA: &str = "changes";
const ID: &str = "rp-7-4f2a9c1e";

impl Broker {
    fn kind(&self) -> &'static str {
        match self {
            Self::Kafka(_) => "kafka",
            Self::Nats(_) => "nats",
        }
    }

    /// The transactional sink of `scope`, as `SinkFactory::build_transactional` makes it. `dies`
    /// says where the replay's runner with it dies.
    fn sink(&self, scope: &str, dies: Dies) -> Arc<dyn TransactionalSink> {
        let inner = match self {
            Self::Kafka(kafka) => {
                let config = json!({ "brokers": kafka.bootstrap(), "topic": DATA });
                let config = KafkaConfig::from_value(config).expect("kafka config");
                let sink = KafkaTransactionalSink::new(scope, config).expect("kafka sink");
                Inner::Kafka(Box::new(sink))
            }
            Self::Nats(nats) => {
                let config = json!({ "servers": nats.url(), "subject": DATA });
                let config = NatsConfig::from_value(config).expect("nats config");
                let sink = NatsTransactionalSink::new(scope, config).expect("nats sink");
                Inner::Nats(sink, nats.url())
            }
        };
        Arc::new(Mortal { inner, dies })
    }
}

#[derive(Clone, Debug)]
enum Dies {
    Never,
    /// In the transaction after `after` committed ones, with records of it at the broker.
    BeforeCommit {
        after: usize,
        dead: Arc<AtomicUsize>,
    },
    /// Once the first transaction has committed, before the worker hears of it.
    AfterCommit {
        dead: Arc<AtomicUsize>,
    },
}

enum Inner {
    Kafka(Box<KafkaTransactionalSink>),
    Nats(NatsTransactionalSink, String),
}

struct Mortal {
    inner: Inner,
    dies: Dies,
}

enum InnerSession {
    Kafka(KafkaSession),
    Nats(NatsSession, String),
}

struct MortalSession {
    inner: InnerSession,
    dies: Dies,
    writes: usize,
}

#[async_trait]
impl TransactionalSink for Mortal {
    fn kind(&self) -> &'static str {
        "mortal"
    }

    async fn open(
        &self,
        partition: u32,
    ) -> Result<(Box<dyn SinkSession>, Option<SinkCommit>), SinkError> {
        let (inner, committed) = match &self.inner {
            Inner::Kafka(sink) => {
                let (session, committed) = sink.open_session(partition).await?;
                (InnerSession::Kafka(session), committed)
            }
            Inner::Nats(sink, url) => {
                let (session, committed) = sink.open_session(partition).await?;
                (InnerSession::Nats(session, url.clone()), committed)
            }
        };
        let session = MortalSession {
            inner,
            dies: self.dies.clone(),
            writes: 0,
        };
        Ok((Box::new(session), committed))
    }
}

/// The process is gone: the test aborts the runner.
async fn die(dead: &AtomicUsize) -> TxnOutcome {
    dead.fetch_add(1, Ordering::SeqCst);
    std::future::pending().await
}

#[async_trait]
impl SinkSession for MortalSession {
    async fn write(&mut self, _: &[Change], _: SinkCommit) -> TxnOutcome {
        unreachable!("the worker writes fenced")
    }

    async fn write_fenced(
        &mut self,
        batch: &[Change],
        delivery: Delivery<'_>,
        commit: SinkCommit,
    ) -> TxnOutcome {
        if let Dies::BeforeCommit { after, dead } = &self.dies
            && self.writes == *after
        {
            match &mut self.inner {
                InnerSession::Kafka(session) => {
                    let sent = session.produce_without_commit_for_test(batch).await;
                    assert!(sent.iter().all(Result::is_ok), "{sent:?}");
                }
                InnerSession::Nats(_, url) => {
                    let msg = |i: usize| AtomicMsg {
                        subject: DATA.into(),
                        headers: Default::default(),
                        payload: format!("never stored {i}").into(),
                    };
                    let msgs = (0..3).map(msg).collect();
                    let connected = connect(url).await;
                    let timeout = Duration::from_secs(1);
                    let sent =
                        publish_atomic_stopping_after(connected.client(), msgs, timeout, 2).await;
                    assert!(matches!(sent, Err(AtomicError::Unknown(_))), "{sent:?}");
                }
            }
            return die(dead).await;
        }
        self.writes += 1;
        let outcome = match &mut self.inner {
            InnerSession::Kafka(session) => session.write_fenced(batch, delivery, commit).await,
            InnerSession::Nats(session, _) => session.write_fenced(batch, delivery, commit).await,
        };
        if let Dies::AfterCommit { dead } = &self.dies {
            assert_eq!(outcome, TxnOutcome::Committed);
            return die(dead).await;
        }
        outcome
    }
}

/// A record at the broker: its headers of walle's, and its payload.
struct Stored {
    headers: Vec<(String, String)>,
    payload: Json,
}

impl Stored {
    fn header(&self, name: &str) -> Option<&str> {
        let found = self.headers.iter().find(|(n, _)| n == name);
        found.map(|(_, value)| value.as_str())
    }
}

/// What a `read_committed` consumer of the data sees, in order.
async fn stored(broker: &Broker) -> Vec<Stored> {
    match broker {
        Broker::Kafka(kafka) => read_topic_to_end(&kafka.bootstrap(), DATA, WAIT)
            .await
            .into_iter()
            .map(|r| Stored {
                headers: (r.headers.into_iter())
                    .map(|(name, value)| (name, String::from_utf8(value).expect("UTF-8")))
                    .collect(),
                payload: r.value,
            })
            .collect(),
        Broker::Nats(nats) => read_all(connect(&nats.url()).await.jetstream(), "S")
            .await
            .into_iter()
            .filter(|m| m.subject == DATA)
            .map(|m| Stored {
                headers: (m.headers.iter())
                    .map(|(name, values)| (name.to_string(), values[0].to_string()))
                    .collect(),
                payload: serde_json::from_slice(&m.payload).expect("JSON"),
            })
            .collect(),
    }
}

/// The change at log `offset`.
fn at(offset: u64) -> Change {
    change(SOURCE, 1000 + offset, i64::try_from(offset % 3).unwrap())
}

async fn append(log: &dyn LogStore, offsets: std::ops::Range<u64>) {
    let lease = WriterLease {
        writer: format!("reader:{SOURCE}"),
        epoch: 1,
    };
    assert_eq!(log.end(0).await.expect("end"), Offset(offsets.start));
    let batch = offsets.map(at).collect();
    log.append(&lease, 0, batch).await.expect("append");
}

async fn committed(log: &dyn LogStore, group: &ConsumerGroup) -> Option<u64> {
    let committed = log.committed(group, 0).await.expect("committed offset");
    committed.map(|offset| offset.0)
}

async fn until(what: &str, mut done: impl AsyncFnMut() -> bool) {
    let deadline = Instant::now() + WAIT;
    while !done().await {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// The position `scope` has at the sink. Opening it fences whoever has it open.
async fn position(broker: &Broker, scope: &str) -> SinkCommit {
    let sink = broker.sink(scope, Dies::Never);
    let deadline = Instant::now() + WAIT;
    loop {
        match sink.open(0).await {
            Ok((_, committed)) => return committed.expect("a position"),
            Err(e) if e.class == ErrorClass::Retryable && Instant::now() < deadline => {
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
            Err(e) => panic!("open {scope}: {e:?}"),
        }
    }
}

/// Live delivers 12 changes and stays up. A replay of `RANGE`, in transactions of at most three
/// changes, is run by three runners, the first two of which die. Each selected change is stored
/// once more, marked, and live's session, offsets and position are as they were.
async fn a_replay_with_two_crashes_stores_each_change_once(
    broker: &Broker,
    log: Arc<dyn LogStore>,
) {
    // Longer than any id in use, to see that the brokers take the scope's names as they are.
    let pipeline = format!("orders-{}", "x".repeat(200));
    let live_group = ConsumerGroup(pipeline.clone());
    let config = |epoch: u64| WorkerConfig {
        delivery: DeliveryGuarantee::ExactlyOnce,
        sink_kind: broker.kind().into(),
        max_batch: 3,
        ..WorkerConfig::new(&pipeline, live_group.clone(), lease(epoch), vec![0])
    };
    let live = Worker::exactly_once(
        Arc::clone(&log),
        Arc::new(MemoryParking::new()),
        Arc::new(MemorySchemaRegistry::new()),
        broker.sink(&pipeline, Dies::Never),
        config(LIVE_EPOCH),
    );
    let shutdown = CancellationToken::new();
    let live = tokio::spawn({
        let shutdown = shutdown.clone();
        async move { live.run(shutdown).await }
    });
    append(&*log, 0..12).await;
    until("live delivery", async || {
        committed(&*log, &live_group).await == Some(12)
    })
    .await;
    let delivered = Instant::now();

    let replay = replay(&pipeline);
    let group = replay.group();
    log.join_at(&group, &hold(), 0, Offset(RANGE.start))
        .await
        .expect("the hold");
    let start = |epoch: u64, dies: Dies| {
        let sink = broker.sink(&group.0, dies);
        let expected = group.0.clone();
        let build: BuildTransactional = Arc::new(move |scope| {
            assert_eq!(scope, expected);
            Ok(Arc::clone(&sink))
        });
        let ctx = ReplayContext::exactly_once(
            Arc::clone(&log),
            Arc::new(MemorySchemaRegistry::new()),
            build,
            config(epoch),
            lease(epoch),
        );
        let replay = replay.clone();
        tokio::spawn(async move { run_replay(&replay, ctx, ReplayStop::default()).await })
    };
    let crash = async |running: tokio::task::JoinHandle<ReplayResult>, dead: Arc<AtomicUsize>| {
        until("the runner's death", async || {
            assert!(!running.is_finished(), "the runner ended by itself");
            dead.load(Ordering::SeqCst) == 1
        })
        .await;
        running.abort();
        assert!(running.await.expect_err("aborted").is_cancelled());
    };

    // [2, 5) is stored; [5, 8) is at the broker, in a transaction nobody commits.
    let dead = Arc::new(AtomicUsize::new(0));
    let dies = Dies::BeforeCommit {
        after: 1,
        dead: dead.clone(),
    };
    crash(start(RUNNERS[0], dies), dead).await;
    assert_eq!(committed(&*log, &group).await, Some(5));
    // Live goes on beside it.
    append(&*log, 12..14).await;
    // [5, 8) is stored, and walle does not know.
    let dead = Arc::new(AtomicUsize::new(0));
    crash(
        start(RUNNERS[1], Dies::AfterCommit { dead: dead.clone() }),
        dead,
    )
    .await;
    assert_eq!(committed(&*log, &group).await, Some(5));
    // [8, 10).
    let result = tokio::time::timeout(WAIT, start(RUNNERS[2], Dies::Never))
        .await
        .expect("the replay ends")
        .expect("the runner");
    assert_eq!(result.end, ReplayEnd::Completed);
    assert_eq!(result.counters.delivered, 2);
    assert_eq!(committed(&*log, &group).await, Some(RANGE.end));
    if matches!(broker, Broker::Nats(..)) {
        // JetStream's default duplicate window.
        assert!(delivered.elapsed() < Duration::from_secs(120));
    }

    // The live worker's session was never fenced: it delivers what comes next.
    append(&*log, 14..15).await;
    until("live delivery after the replay", async || {
        committed(&*log, &live_group).await == Some(15)
    })
    .await;
    shutdown.cancel();
    tokio::time::timeout(WAIT, live)
        .await
        .expect("the live worker stops")
        .expect("its task")
        .expect("without an error");

    let (replayed, lived): (Vec<_>, Vec<_>) = (stored(broker).await.into_iter())
        .partition(|record| record.header("walle-replay-id").is_some());
    assert_eq!(lived.len(), 15);
    for (offset, record) in (0..).zip(&lived) {
        let key = hex(&at(offset).idempotency_key());
        assert_eq!(record.header("walle-idempotency-key"), Some(key.as_str()));
        assert_eq!(record.payload["offset"], offset);
        assert_eq!(record.header("walle-epoch"), Some("5"));
        assert_eq!(record.payload.get("replay"), None);
    }
    assert_eq!(replayed.len(), RANGE.count());
    for (offset, record) in RANGE.zip(&replayed) {
        let epoch = match offset {
            2..5 => RUNNERS[0],
            5..8 => RUNNERS[1],
            _ => RUNNERS[2],
        };
        let of = hex(&at(offset).idempotency_key());
        let mark = ReplayMark {
            id: replay.id.clone(),
            epoch,
        };
        let key = hex(&Change {
            replay: Some(Arc::new(mark)),
            ..at(offset)
        }
        .idempotency_key());
        assert_ne!(key, of);
        for (name, value) in [
            ("walle-idempotency-key", Some(key.as_str())),
            ("walle-pipeline", Some(pipeline.as_str())),
            ("walle-partition", Some("0")),
            ("walle-replay-id", Some(ID)),
            ("walle-replay-epoch", Some(epoch.to_string().as_str())),
            ("walle-replay-of", Some(of.as_str())),
            ("walle-epoch", None),
        ] {
            assert_eq!(record.header(name), value, "{name} of offset {offset}");
        }
        assert_eq!(record.payload["offset"], offset);
        assert_eq!(
            record.payload["replay"],
            json!({"id": ID, "of": of, "epoch": epoch})
        );
    }

    // Two positions, side by side. The replay's is still there after it ended.
    let id = log.identity(&group).await.expect("identity").id;
    let of_replay = SinkCommit {
        next: Offset(RANGE.end),
        seq: 3,
        epoch: RUNNERS[2],
        log: Some(id),
    };
    assert_eq!(position(broker, &group.0).await, of_replay);
    let of_live = position(broker, &pipeline).await;
    assert_eq!(
        (of_live.next, of_live.epoch, of_live.log),
        (Offset(15), LIVE_EPOCH, Some(id))
    );
    assert_eq!(committed(&*log, &live_group).await, Some(15));
}

fn lease(epoch: u64) -> ConsumerLease {
    ConsumerLease {
        member: format!("m{epoch}"),
        epoch,
    }
}

fn hold() -> ConsumerLease {
    ConsumerLease {
        member: HOLD_MEMBER.into(),
        epoch: 0,
    }
}

fn replay(pipeline: &str) -> Replay {
    Replay {
        id: ReplayId(ID.into()),
        pipeline: pipeline.into(),
        target: None,
        namespace: SourceId::from(SOURCE),
        selection: Selection::Offsets,
        ranges: vec![ReplayRange {
            partition: 0,
            from: Offset(RANGE.start),
            to: Offset(RANGE.end),
            cursor: None,
        }],
        tables: vec![],
        keys: Ok(vec![]),
        rate: None,
        state: ReplayState::Running,
        epoch: 0,
        counters: ReplayCounters::default(),
        undelivered: vec![],
        counted: false,
        waiting: None,
        failure: None,
        created_by: None,
        created_at: 0,
        updated_at: 0,
        finished_at: None,
    }
}

async fn open_log(root: impl LogNamespaces + Any) -> (Arc<dyn LogStore>, Box<dyn Any>) {
    let log = root.open(&SourceId::from(SOURCE)).await.expect("open");
    (log, Box::new(root))
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn e2e_kafka_eos_replay_read_committed_once() {
    let (kafka, pg) = tokio::join!(KafkaContainer::start(), PgContainer::start());
    create_topic(&kafka.bootstrap(), DATA, 1).await;
    pg.create_db("replay").await;
    let root = PgLog::connect(&pg.url("replay"), 1).await.expect("the log");
    let (log, _root) = open_log(root).await;
    let broker = Broker::Kafka(kafka);
    a_replay_with_two_crashes_stores_each_change_once(&broker, log).await;
}

/// The stream's duplicate window has just seen the live delivery of every replayed change.
#[tokio::test]
#[ignore = "needs Docker"]
async fn e2e_nats_eos_replay_within_duplicate_window_stores_all() {
    let nats = NatsContainer::start().await;
    let opts = StreamOpts {
        allow_atomic: true,
        ..StreamOpts::default()
    };
    let js = connect(&nats.url()).await;
    create_stream(js.jetstream(), "S", &[DATA, "walle.offsets.>"], opts).await;
    let dir = tempfile::tempdir().expect("a temporary directory");
    let url = SqliteUrl {
        path: dir.path().join("walle.db"),
    };
    let options = OpenOptions {
        create: true,
        readers: 2,
    };
    let db = SqliteDb::open(&url, options).await.expect("the DB");
    migrations::apply(&db).await.expect("migrate");
    let root = SqliteLog::open(db, 1).await.expect("the log");
    let (log, _root) = open_log(root).await;
    let broker = Broker::Nats(nats);
    a_replay_with_two_crashes_stores_each_change_once(&broker, log).await;
    // Live opened its markers' subject once: every open leaves a fence there. The last is this
    // test's own look at the position.
    let Broker::Nats(nats) = &broker else {
        unreachable!()
    };
    let live = format!("walle.offsets.orders-{}.0", "x".repeat(200));
    let fences = read_all(connect(&nats.url()).await.jetstream(), "S")
        .await
        .into_iter()
        .filter(|m| m.subject == live)
        .filter(|m| {
            let marker: Json = serde_json::from_slice(&m.payload).expect("a marker");
            marker["kind"] == "fence"
        })
        .count();
    assert_eq!(fences, 2);
}
