//! `KafkaTransactionalSink` against a real broker (Docker). Run with `cargo test -p
//! walle-sink-kafka --test exactly_once -- --ignored`.
//!
//! Each test starts its own broker, so names only need to be unique within a test. Records are
//! read back with `read_committed` unless a test says otherwise.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use serde_json::{Value as Json, json};
use walle_core::log::Offset;
use walle_core::payload::hex;
use walle_core::replay::{ReplayId, ReplayMark, replay_scope};
use walle_core::sink::{
    AlwaysValid, Delivery, DeliveryFence, DeliveryGuarantee, ErrorClass, Sink, SinkCommit,
    SinkError, SinkFactory, SinkSession, TransactionalSink, TxnOutcome,
};
use walle_core::{Change, Position, Row, Value};
use walle_sink_kafka::testing::{
    Received, commit_group_offset, create_topic, open_transaction_records, read_topic,
    read_topic_uncommitted,
};
use walle_sink_kafka::{
    HEADER_IDEMPOTENCY_KEY, KafkaConfig, KafkaSink, KafkaSinkFactory, KafkaTransactionalSink,
};
use walle_testkit::change;
use walle_testkit::kafka::KafkaContainer;

const READ_TIMEOUT: Duration = Duration::from_secs(30);
/// How long a read waits when the expected count is already reached or nothing more may come.
const SETTLE: Duration = Duration::from_secs(3);

fn config(bootstrap: &str, topic: &str, extra: Json) -> KafkaConfig {
    let mut config = json!({ "brokers": bootstrap, "topic": topic });
    for (k, v) in extra.as_object().cloned().unwrap_or_default() {
        config[k] = v;
    }
    KafkaConfig::from_value(config).unwrap()
}

/// A transactional sink of `pipeline` writing to `topic`, with extra config fields merged in.
fn txn_sink(bootstrap: &str, topic: &str, pipeline: &str, extra: Json) -> KafkaTransactionalSink {
    KafkaTransactionalSink::new(pipeline, config(bootstrap, topic, extra)).unwrap()
}

/// The writer lease epoch of every commit these tests write.
const EPOCH: u64 = 1_700_000_000_123;

fn commit(next: u64, seq: u64) -> SinkCommit {
    SinkCommit {
        next: Offset(next),
        seq,
        epoch: EPOCH,
        log: None,
    }
}

fn idempotency_hex(c: &Change) -> Vec<u8> {
    hex(&c.idempotency_key()).into_bytes()
}

/// The `walle_testkit::change` a record was produced from: source, Postgres lsn and integer key
/// decoded from the payload v1 value.
fn decode(r: &Received) -> Change {
    let source = r.value["source_id"].as_str().expect("source_id");
    let position: Position = serde_json::from_value(r.value["position"].clone()).expect("position");
    let lsn = u64::from_be_bytes(position.as_bytes()[..8].try_into().unwrap());
    let key = r.value["key"]
        .as_object()
        .and_then(|k| k.values().next())
        .and_then(|v| v["v"].as_i64())
        .expect("integer key");
    change(source, lsn, key)
}

/// A change whose record exceeds `message_max_bytes: 1000`.
fn too_large(lsn: u64, key: i64) -> Change {
    let mut c = change("src", lsn, key);
    c.after = Some(Row(vec![Value::Int(key), Value::Text("x".repeat(2000))]));
    c
}

/// Idempotency keys of `records`, grouped by Kafka key, each group in offset order.
fn idempotency_by_key(records: &[Received]) -> HashMap<Vec<u8>, Vec<Vec<u8>>> {
    let mut sorted: Vec<&Received> = records.iter().collect();
    sorted.sort_by_key(|r| (r.partition, r.offset));
    let mut groups: HashMap<Vec<u8>, Vec<Vec<u8>>> = HashMap::new();
    for r in sorted {
        groups
            .entry(r.key.clone())
            .or_default()
            .push(r.header(HEADER_IDEMPOTENCY_KEY).unwrap().to_vec());
    }
    groups
}

/// `records` hold every change of `batch` exactly once, each key's changes in batch order.
fn assert_exactly(records: &[Received], batch: &[Change]) {
    assert_eq!(records.len(), batch.len(), "{records:?}");
    let groups = idempotency_by_key(records);
    let mut sent: HashMap<Vec<u8>, Vec<Vec<u8>>> = HashMap::new();
    for c in batch {
        sent.entry(c.group_key().to_vec())
            .or_default()
            .push(idempotency_hex(c));
    }
    assert_eq!(groups, sent, "per-key records");
}

/// Open partition `p`, retrying `Retryable` errors until `deadline`.
async fn open_until_ok(
    sink: &KafkaTransactionalSink,
    p: u32,
    deadline: Instant,
) -> (Box<dyn SinkSession>, Option<SinkCommit>) {
    loop {
        match sink.open(p).await {
            Ok(opened) => return opened,
            Err(e) if e.class == ErrorClass::Retryable && Instant::now() < deadline => {
                eprintln!("open: {}", e.message);
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
            Err(e) => panic!("open: {e:?}"),
        }
    }
}

/// The sink under conformance, with the topic `visible` reads.
struct Conformance {
    sink: KafkaTransactionalSink,
    bootstrap: String,
    topic: String,
}

#[async_trait]
impl TransactionalSink for Conformance {
    fn kind(&self) -> &'static str {
        self.sink.kind()
    }

    async fn open(
        &self,
        partition: u32,
    ) -> Result<(Box<dyn SinkSession>, Option<SinkCommit>), SinkError> {
        self.sink.open(partition).await
    }
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn eos_conformance() {
    let kafka = KafkaContainer::start().await;
    let bootstrap = kafka.bootstrap();
    let n = AtomicUsize::new(0);
    let make = async || {
        let i = n.fetch_add(1, Ordering::SeqCst);
        let topic = format!("conf-{i}");
        create_topic(&bootstrap, &topic, 1).await;
        Conformance {
            sink: txn_sink(
                &bootstrap,
                &topic,
                &format!("conf{i}"),
                json!({ "message_max_bytes": 1000 }),
            ),
            bootstrap: bootstrap.clone(),
            topic,
        }
    };
    let visible = async |s: &Conformance, _partition: u32| -> Vec<Change> {
        read_topic(&s.bootstrap, &s.topic, usize::MAX, SETTLE)
            .await
            .iter()
            .map(decode)
            .collect()
    };
    walle_testkit::txn_sink_conformance::run_all(&make, Some(too_large(3, 3)), visible).await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn open_transaction_records_sees_an_open_transaction() {
    let kafka = KafkaContainer::start().await;
    let bootstrap = kafka.bootstrap();
    create_topic(&bootstrap, "lso", 1).await;
    assert_eq!(open_transaction_records(&bootstrap, "lso").await, 0);

    let sink = txn_sink(&bootstrap, "lso", "p", json!({}));
    let (mut a, _) = sink.open_session(0).await.expect("open");
    let batch: Vec<Change> = (1..=3).map(|i| change("src", i, i as i64)).collect();
    let outcome = a.produce_without_commit_for_test(&batch).await;
    assert!(outcome.iter().all(Result::is_ok), "{outcome:?}");
    // Three records of an open transaction sit between the LSO and the high watermark.
    assert_eq!(open_transaction_records(&bootstrap, "lso").await, 3);
    assert_eq!(
        read_topic_uncommitted(&bootstrap, "lso", 3, READ_TIMEOUT)
            .await
            .len(),
        3
    );
    assert!(read_topic(&bootstrap, "lso", 1, SETTLE).await.is_empty());

    // A newer session aborts it: the abort marker moves the LSO up to the high watermark.
    let (_b, _) = sink.open(0).await.expect("reopen");
    assert_eq!(open_transaction_records(&bootstrap, "lso").await, 0);
    drop(a);
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn eos_open_creates_offsets_topic() {
    let kafka = KafkaContainer::start().await;
    let bootstrap = kafka.bootstrap();
    let sink = txn_sink(&bootstrap, "created", "p", json!({}));
    let (_s, committed) = sink.open(0).await.expect("open");
    assert_eq!(committed, None);
    assert_eq!(partition_count(&bootstrap, "walle-offsets").await, Some(1));

    // A second sink finds the topic already there.
    let other = txn_sink(&bootstrap, "created", "q", json!({}));
    let (_t, committed) = other.open(0).await.expect("second open");
    assert_eq!(committed, None);
    assert_eq!(partition_count(&bootstrap, "walle-offsets").await, Some(1));
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn eos_open_requires_offsets_topic_when_creation_off() {
    let kafka = KafkaContainer::start().await;
    let bootstrap = kafka.bootstrap();
    let sink = txn_sink(
        &bootstrap,
        "nocreate",
        "p",
        json!({ "transactions": { "create_offsets_topic": false } }),
    );
    let err = sink.open(0).await.err().expect("open without the topic");
    assert_eq!(err.class, ErrorClass::Fatal);
    assert_eq!(
        err.message,
        "offsets topic \"walle-offsets\" does not exist and transactions.create_offsets_topic is \
         false"
    );
    // The check did not create it either.
    assert_eq!(partition_count(&bootstrap, "walle-offsets").await, None);
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn eos_commit_records_offset_and_sequence() {
    let kafka = KafkaContainer::start().await;
    let bootstrap = kafka.bootstrap();
    create_topic(&bootstrap, "seq", 1).await;
    let sink = txn_sink(&bootstrap, "seq", "p", json!({}));
    let (mut s, committed) = sink.open(0).await.expect("open");
    assert_eq!(committed, None);
    let batch = [change("src", 1, 1), change("src", 2, 2)];
    assert_eq!(s.write(&batch, commit(7, 1)).await, TxnOutcome::Committed);
    let fresh = txn_sink(&bootstrap, "seq", "p", json!({}));
    let (mut s, committed) = fresh.open(0).await.expect("reopen");
    assert_eq!(
        committed,
        Some(commit(7, 1)),
        "the writer's epoch round-trips"
    );
    // A later writer's epoch replaces it.
    let later = SinkCommit {
        epoch: EPOCH + 5,
        ..commit(9, 2)
    };
    assert_eq!(s.write(&[], later).await, TxnOutcome::Committed);
    drop(s);

    let fresh = txn_sink(&bootstrap, "seq", "p", json!({}));
    let (_s, committed) = fresh.open(0).await.expect("reopen");
    assert_eq!(committed, Some(later));
    assert_eq!(committed.map(|c| c.epoch), Some(EPOCH + 5));
    // Partitions are separate.
    let (_s, committed) = fresh.open(1).await.expect("open partition 1");
    assert_eq!(committed, None);
    assert_exactly(
        &read_topic(&bootstrap, "seq", 2, READ_TIMEOUT).await,
        &batch,
    );
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn eos_crash_mid_transaction_aborts_and_resumes_exactly() {
    let kafka = KafkaContainer::start().await;
    let bootstrap = kafka.bootstrap();
    create_topic(&bootstrap, "crash", 4).await;
    let sink = txn_sink(&bootstrap, "crash", "p", json!({}));
    let batch: Vec<Change> = (0..10u64)
        .map(|i| change("src", i + 1, (i % 3) as i64))
        .collect();

    // 1. Session A writes the batch and crashes before committing.
    let (mut a, committed) = sink.open_session(0).await.expect("open A");
    assert_eq!(committed, None);
    let outcome = a.produce_without_commit_for_test(&batch).await;
    assert!(outcome.iter().all(Result::is_ok), "{outcome:?}");
    assert_eq!(
        read_topic_uncommitted(&bootstrap, "crash", 10, READ_TIMEOUT)
            .await
            .len(),
        10,
        "A's records reached the broker"
    );
    assert!(read_topic(&bootstrap, "crash", 1, SETTLE).await.is_empty());

    // 2. The crash: A goes away without committing or aborting.
    drop(a);
    tokio::time::sleep(Duration::from_secs(1)).await;
    // Its transaction is still open on the broker.
    assert_eq!(open_transaction_records(&bootstrap, "crash").await, 10);

    // 3. B fences A; the broker aborts A's transaction.
    let (mut b, committed) = sink.open(0).await.expect("open B");
    assert_eq!(committed, None);
    assert_eq!(open_transaction_records(&bootstrap, "crash").await, 0);
    assert!(read_topic(&bootstrap, "crash", 1, SETTLE).await.is_empty());

    // 4. B writes the same batch.
    assert_eq!(b.write(&batch, commit(10, 1)).await, TxnOutcome::Committed);

    // 5. Exactly those ten, once each, in per-key order.
    let records = read_topic(&bootstrap, "crash", usize::MAX, SETTLE).await;
    assert_exactly(&records, &batch);
    assert_eq!(open_transaction_records(&bootstrap, "crash").await, 0);
    assert_eq!(
        read_topic_uncommitted(&bootstrap, "crash", usize::MAX, SETTLE)
            .await
            .len(),
        20,
        "read_uncommitted still sees A's aborted records"
    );
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn eos_newer_session_fences_older() {
    let kafka = KafkaContainer::start().await;
    let bootstrap = kafka.bootstrap();
    create_topic(&bootstrap, "fence", 1).await;
    let sink = txn_sink(&bootstrap, "fence", "p", json!({}));
    let (mut a, _) = sink.open(0).await.expect("open A");
    let (mut b, _) = sink.open(0).await.expect("open B");

    let stale = [change("src", 1, 1)];
    let outcome = a.write(&stale, commit(1, 1)).await;
    assert!(matches!(outcome, TxnOutcome::Fenced(_)), "{outcome:?}");
    // A is dead now; it does not touch Kafka again.
    let again = a.write(&stale, commit(1, 1)).await;
    assert_eq!(
        again,
        TxnOutcome::Unknown(SinkError::retryable("session closed"))
    );

    let fresh = [change("src", 2, 2)];
    assert_eq!(b.write(&fresh, commit(1, 1)).await, TxnOutcome::Committed);
    let records = read_topic(&bootstrap, "fence", usize::MAX, SETTLE).await;
    assert_exactly(&records, &fresh);
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn eos_kafka_outage_blocks_then_delivers_exactly_once() {
    let kafka = KafkaContainer::start().await;
    let bootstrap = kafka.bootstrap();
    create_topic(&bootstrap, "outage", 4).await;
    let sink = txn_sink(
        &bootstrap,
        "outage",
        "p",
        json!({ "message_timeout_ms": 5000, "transactions": { "timeout_ms": 10000 } }),
    );
    let first = [change("src", 1, 100)];
    let (mut s, _) = sink.open(0).await.expect("open");
    assert_eq!(s.write(&first, commit(1, 1)).await, TxnOutcome::Committed);
    let mut seq = 1;

    // 1. The broker goes down.
    kafka.stop().await;
    let batch: Vec<Change> = (0..20u64)
        .map(|i| change("src", i + 2, (i % 4) as i64))
        .collect();

    // 2. A write fails within 12 s, never `Committed`.
    let started = Instant::now();
    let outcome = s.write(&batch, commit(21, seq + 1)).await;
    let elapsed = started.elapsed();
    assert!(
        elapsed < Duration::from_secs(12),
        "write took {elapsed:?} with timeout_ms 10000"
    );
    assert!(
        matches!(outcome, TxnOutcome::Retry(_) | TxnOutcome::Unknown(_)),
        "{outcome:?}"
    );
    eprintln!("outage: first failed write took {elapsed:?}: {outcome:?}");

    // 3. Down for 15 s, then back.
    tokio::time::sleep(Duration::from_secs(15).saturating_sub(started.elapsed())).await;
    kafka.restart().await;

    // 4. The worker rule: on `Unknown` reopen and decide by `seq`; then write until committed.
    let deadline = Instant::now() + Duration::from_secs(90);
    let mut last = outcome;
    let mut attempts = 1;
    loop {
        match last {
            TxnOutcome::Committed => {
                seq += 1;
                break;
            }
            TxnOutcome::Retry(_) => {}
            TxnOutcome::Unknown(_) => {
                let (reopened, committed) = open_until_ok(&sink, 0, deadline).await;
                s = reopened;
                let reported = committed.expect("first commit is recorded").seq;
                if reported == seq + 1 {
                    seq += 1;
                    break;
                }
                assert_eq!(reported, seq, "seq after reopen");
            }
            other => panic!("unexpected outcome {other:?}"),
        }
        assert!(Instant::now() < deadline, "not committed: {last:?}");
        tokio::time::sleep(Duration::from_millis(500)).await;
        attempts += 1;
        last = s.write(&batch, commit(21, seq + 1)).await;
    }
    eprintln!("outage: committed after {attempts} attempt(s)");

    // 5. Every change once.
    let all: Vec<Change> = first.iter().chain(&batch).cloned().collect();
    let records = read_topic(&bootstrap, "outage", usize::MAX, SETTLE).await;
    assert_exactly(&records, &all);
    let (_s, committed) = open_until_ok(&sink, 0, deadline).await;
    assert_eq!(committed, Some(commit(21, seq)));
}

/// The timeout gap of `later_change_of_a_timed_out_key_is_not_written` (tests/kafka.rs) under
/// `exactly_once`, where every change of a key is enqueued at once: a later change of the key may
/// reach the broker after the earlier one failed, but only inside a transaction that is then
/// aborted, so a `read_committed` consumer sees nothing of it; the retry commits the key in order.
#[tokio::test]
#[ignore = "needs Docker"]
async fn eos_timed_out_change_never_commits_a_later_change_of_its_key() {
    const TIMEOUT: Duration = Duration::from_secs(8);
    let kafka = KafkaContainer::start().await;
    let bootstrap = kafka.bootstrap();
    create_topic(&bootstrap, "gap", 1).await;
    let sink = txn_sink(
        &bootstrap,
        "gap",
        "p",
        json!({
            "message_timeout_ms": TIMEOUT.as_millis() as u64,
            "queue_max_messages": 1,
            "transactions": { "timeout_ms": 60000 },
        }),
    );
    let (mut s, _) = sink.open(0).await.expect("open");
    kafka.stop().await;
    let batch = [change("src", 1, 7), change("src", 2, 7)];

    // The first change times out at TIMEOUT; the broker is back well before 2 * TIMEOUT.
    let restart = async {
        tokio::time::sleep(TIMEOUT + Duration::from_millis(500)).await;
        kafka.restart().await;
    };
    let (outcome, ()) = tokio::join!(s.write(&batch, commit(2, 1)), restart);
    assert!(
        matches!(outcome, TxnOutcome::Retry(_) | TxnOutcome::Unknown(_)),
        "{outcome:?}"
    );
    let records = read_topic(&bootstrap, "gap", usize::MAX, SETTLE).await;
    assert!(
        records.is_empty(),
        "committed after a failed change: {records:?}"
    );

    // The worker rule: on `Unknown` reopen and decide by `seq`; then write until committed.
    let deadline = Instant::now() + Duration::from_secs(90);
    let mut last = outcome;
    loop {
        match last {
            TxnOutcome::Committed => break,
            TxnOutcome::Retry(_) => {}
            TxnOutcome::Unknown(_) => {
                let (reopened, committed) = open_until_ok(&sink, 0, deadline).await;
                s = reopened;
                if committed.is_some_and(|c| c.seq == 1) {
                    break;
                }
            }
            other => panic!("unexpected outcome {other:?}"),
        }
        assert!(Instant::now() < deadline, "not committed: {last:?}");
        tokio::time::sleep(Duration::from_millis(500)).await;
        last = s.write(&batch, commit(2, 1)).await;
    }
    let records = read_topic(&bootstrap, "gap", usize::MAX, SETTLE).await;
    assert_exactly(&records, &batch);
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn eos_rejected_change_is_dead_parked_rest_committed() {
    let kafka = KafkaContainer::start().await;
    let bootstrap = kafka.bootstrap();
    create_topic(&bootstrap, "reject", 1).await;
    let sink = txn_sink(
        &bootstrap,
        "reject",
        "p",
        json!({ "message_max_bytes": 1000 }),
    );
    let (mut s, _) = sink.open(0).await.expect("open");
    let small = [change("src", 1, 1), change("src", 3, 2)];
    let batch = [small[0].clone(), too_large(2, 3), small[1].clone()];
    match s.write(&batch, commit(3, 1)).await {
        TxnOutcome::Rejected(rejected) => {
            assert_eq!(rejected.len(), 1, "{rejected:?}");
            assert_eq!(rejected[0].0, 1);
            assert_eq!(rejected[0].1.class, ErrorClass::Fatal, "{rejected:?}");
        }
        other => panic!("expected Rejected, got {other:?}"),
    }
    assert!(read_topic(&bootstrap, "reject", 1, SETTLE).await.is_empty());

    assert_eq!(s.write(&small, commit(3, 1)).await, TxnOutcome::Committed);
    let records = read_topic(&bootstrap, "reject", usize::MAX, SETTLE).await;
    assert_exactly(&records, &small);
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn eos_foreign_group_metadata_is_fatal() {
    let kafka = KafkaContainer::start().await;
    let bootstrap = kafka.bootstrap();
    create_topic(&bootstrap, "walle-offsets", 1).await;
    commit_group_offset(&bootstrap, "walle-p-0", "walle-offsets", 5, "x").await;
    let sink = txn_sink(&bootstrap, "foreign", "p", json!({}));
    let err = sink.open(0).await.err().expect("foreign offsets");
    assert_eq!(err.class, ErrorClass::Fatal);
    assert_eq!(
        err.message,
        "consumer group \"walle-p-0\" holds offsets walle did not write (metadata \"x\"); use \
         another transactions.group_prefix or delete the group"
    );
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn eos_record_shape_matches_at_least_once() {
    let kafka = KafkaContainer::start().await;
    let bootstrap = kafka.bootstrap();
    create_topic(&bootstrap, "shape-alo", 1).await;
    create_topic(&bootstrap, "shape-eos", 1).await;
    let c = change("src", 1, 1);

    // Both paths are fenced: the same partition, epoch and offsets give the same record.
    let delivery = Delivery {
        pipeline: "p",
        partition: 0,
        epoch: EPOCH,
        offsets: &[41],
        fence: &AlwaysValid,
    };
    let plain = KafkaSink::new(config(&bootstrap, "shape-alo", json!({}))).unwrap();
    let outcome = plain
        .deliver_fenced(std::slice::from_ref(&c), delivery)
        .await;
    assert!(outcome.iter().all(Result::is_ok), "{outcome:?}");
    let txn = txn_sink(&bootstrap, "shape-eos", "p", json!({}));
    let (mut s, _) = txn.open(0).await.expect("open");
    assert_eq!(
        s.write_fenced(std::slice::from_ref(&c), delivery, commit(42, 1))
            .await,
        TxnOutcome::Committed
    );

    let alo = read_topic(&bootstrap, "shape-alo", 1, READ_TIMEOUT).await;
    let eos = read_topic(&bootstrap, "shape-eos", 1, READ_TIMEOUT).await;
    assert_eq!((alo.len(), eos.len()), (1, 1));
    assert_eq!(alo[0].key, eos[0].key);
    assert_eq!(alo[0].value, eos[0].value);
    let names = |r: &Received| r.headers.iter().map(|(k, _)| k.clone()).collect::<Vec<_>>();
    assert_eq!(names(&alo[0]), names(&eos[0]));
    assert_eq!(alo[0].headers, eos[0].headers);
    let header = |r: &Received, name: &str| {
        r.headers
            .iter()
            .find(|(k, _)| k == name)
            .map(|(_, v)| v.clone())
    };
    for r in [&alo[0], &eos[0]] {
        assert_eq!(header(r, "walle-pipeline"), Some(b"p".to_vec()));
        assert_eq!(header(r, "walle-partition"), Some(b"0".to_vec()));
        assert_eq!(
            header(r, "walle-epoch"),
            Some(EPOCH.to_string().into_bytes())
        );
        assert_eq!(r.value["offset"], 41);
    }
}

struct Revoked;

impl walle_core::sink::DeliveryFence for Revoked {
    fn is_valid(&self) -> bool {
        false
    }
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn eos_invalid_fence_aborts_and_shows_nothing() {
    let kafka = KafkaContainer::start().await;
    let bootstrap = kafka.bootstrap();
    create_topic(&bootstrap, "walle-offsets", 1).await;
    create_topic(&bootstrap, "lost", 1).await;
    let sink = txn_sink(&bootstrap, "lost", "p", json!({}));
    let (mut s, _) = sink.open(0).await.expect("open");
    let batch: Vec<Change> = (1..=3).map(|i| change("src", i, i as i64)).collect();
    let delivery = Delivery {
        pipeline: "p",
        partition: 0,
        epoch: EPOCH,
        offsets: &[0, 1, 2],
        fence: &Revoked,
    };
    let outcome = s.write_fenced(&batch, delivery, commit(3, 1)).await;
    assert!(matches!(outcome, TxnOutcome::Retry(_)), "{outcome:?}");
    assert!(
        read_topic(&bootstrap, "lost", usize::MAX, SETTLE)
            .await
            .is_empty()
    );
    // The session is still usable once the fence is valid again (a new delivery).
    let delivery = Delivery {
        fence: &AlwaysValid,
        ..delivery
    };
    assert_eq!(
        s.write_fenced(&batch, delivery, commit(3, 1)).await,
        TxnOutcome::Committed
    );
}

/// Valid for the first `valid` checks, invalid after.
struct FlipAfter {
    valid: usize,
    checks: AtomicUsize,
}

impl FlipAfter {
    fn new(valid: usize) -> Self {
        Self {
            valid,
            checks: AtomicUsize::new(0),
        }
    }
}

impl walle_core::sink::DeliveryFence for FlipAfter {
    fn is_valid(&self) -> bool {
        self.checks.fetch_add(1, Ordering::SeqCst) < self.valid
    }
}

/// The fence turns invalid after the first record was produced into the open transaction: the
/// transaction is aborted (`Retry`), the produced record never becomes visible to
/// `read_committed`, and the session commits the batch on the next delivery.
#[tokio::test]
#[ignore = "needs Docker"]
async fn eos_fence_lost_mid_batch_aborts_and_session_is_reusable() {
    let kafka = KafkaContainer::start().await;
    let bootstrap = kafka.bootstrap();
    create_topic(&bootstrap, "walle-offsets", 1).await;
    create_topic(&bootstrap, "midway", 1).await;
    let sink = txn_sink(&bootstrap, "midway", "p", json!({}));
    let (mut s, _) = sink.open(0).await.expect("open");
    let batch: Vec<Change> = (1..=3).map(|i| change("src", i, i as i64)).collect();
    let fence = FlipAfter::new(1);
    let delivery = Delivery {
        pipeline: "p",
        partition: 0,
        epoch: EPOCH,
        offsets: &[0, 1, 2],
        fence: &fence,
    };
    match s.write_fenced(&batch, delivery, commit(3, 1)).await {
        TxnOutcome::Retry(e) => {
            assert_eq!(e.class, ErrorClass::Retryable, "{e:?}");
            assert!(e.message.contains("delivery fence"), "{e:?}");
        }
        other => panic!("expected Retry, got {other:?}"),
    }
    // Before the first record (valid), before the second (invalid: the batch stops), and once
    // more when the failed batch is settled (a lost fence makes it `Retry`).
    assert_eq!(fence.checks.load(Ordering::SeqCst), 3);
    // The first record reached the broker inside the transaction, which was aborted.
    let uncommitted = read_topic_uncommitted(&bootstrap, "midway", 1, READ_TIMEOUT).await;
    assert_eq!(uncommitted.len(), 1, "one record produced before the loss");
    assert_eq!(decode(&uncommitted[0]), batch[0]);
    assert!(
        read_topic(&bootstrap, "midway", usize::MAX, SETTLE)
            .await
            .is_empty(),
        "nothing visible to read_committed"
    );

    let delivery = Delivery {
        fence: &AlwaysValid,
        ..delivery
    };
    assert_eq!(
        s.write_fenced(&batch, delivery, commit(3, 1)).await,
        TxnOutcome::Committed
    );
    let records = read_topic(&bootstrap, "midway", usize::MAX, SETTLE).await;
    assert_exactly(&records, &batch);
}

/// A record failed fatally before the fence was lost: the outcome is `Retry`, not `Rejected`,
/// so a worker that lost its partition never drops (dead-parks) a change on the way out; the new
/// owner meets the fatal record again and rejects it itself.
#[tokio::test]
#[ignore = "needs Docker"]
async fn eos_fence_lost_after_a_fatal_record_is_retry() {
    let kafka = KafkaContainer::start().await;
    let bootstrap = kafka.bootstrap();
    create_topic(&bootstrap, "walle-offsets", 1).await;
    create_topic(&bootstrap, "fatal-then-lost", 1).await;
    let sink = txn_sink(
        &bootstrap,
        "fatal-then-lost",
        "p",
        json!({ "message_max_bytes": 1000 }),
    );
    let (mut s, _) = sink.open(0).await.expect("open");
    let batch = [too_large(1, 1), change("src", 2, 2), change("src", 3, 3)];
    let fence = FlipAfter::new(2);
    let delivery = Delivery {
        pipeline: "p",
        partition: 0,
        epoch: EPOCH,
        offsets: &[0, 1, 2],
        fence: &fence,
    };
    match s.write_fenced(&batch, delivery, commit(3, 1)).await {
        TxnOutcome::Retry(e) => {
            assert_eq!(e.class, ErrorClass::Retryable, "{e:?}");
            assert!(e.message.contains("delivery fence"), "{e:?}");
        }
        other => panic!("expected Retry, got {other:?}"),
    }
    assert!(
        read_topic(&bootstrap, "fatal-then-lost", usize::MAX, SETTLE)
            .await
            .is_empty()
    );
}

/// `changes` as a replay delivers them.
fn replayed(changes: Vec<Change>) -> Vec<Change> {
    let mark = Arc::new(ReplayMark {
        id: ReplayId("rp-7-4f2a9c1e".into()),
        epoch: EPOCH,
    });
    let marked = |change| Change {
        replay: Some(Arc::clone(&mark)),
        ..change
    };
    changes.into_iter().map(marked).collect()
}

/// A write whose future is dropped with records in its open transaction. A replay's (nothing
/// resumes a cancelled one) aborts it: consumers of the topic do not wait for
/// `transactions.timeout_ms`, here a minute, to read past it. With a lost fence it is left to the
/// new owner's open, and so is a live write's, as if the process had died.
#[tokio::test]
#[ignore = "needs Docker"]
async fn eos_dropped_write_aborts_its_transaction() {
    let kafka = KafkaContainer::start().await;
    let bootstrap = kafka.bootstrap();
    for topic in ["walle-offsets", "big", "small"] {
        create_topic(&bootstrap, topic, 1).await;
    }
    // The large record goes out at once, the small one waits half a minute for company.
    let extra = json!({ "linger_ms": 30_000, "batch_size": 1000, "message_timeout_ms": 60_000 });
    let sink = txn_sink(&bootstrap, "{table}", "p", extra);
    let on = |table: &str, c: Change| Change {
        table: table.into(),
        ..c
    };
    let live = vec![on("big", too_large(1, 1)), on("small", change("src", 2, 2))];
    let replay = replayed(live.clone());
    for (batch, fence, aborted) in [
        (&replay, &AlwaysValid as &dyn DeliveryFence, true),
        (&live, &AlwaysValid, false),
        (&replay, &FlipAfter::new(2), false),
        (&live, &FlipAfter::new(2), false),
    ] {
        // Fences what the case before it left open.
        let (mut s, _) = sink.open(0).await.expect("open");
        assert_eq!(open_transaction_records(&bootstrap, "big").await, 0);
        let delivery = Delivery {
            pipeline: "p",
            partition: 0,
            epoch: EPOCH,
            offsets: &[0, 1],
            fence,
        };
        let deadline = Instant::now() + READ_TIMEOUT;
        tokio::select! {
            outcome = s.write_fenced(batch, delivery, commit(2, 1)) => panic!("{outcome:?}"),
            () = async {
                while open_transaction_records(&bootstrap, "big").await == 0 {
                    assert!(Instant::now() < deadline, "the record reaches the broker");
                }
            } => {}
        }
        // Nothing is written behind it: the session is over.
        match s.write(&[], commit(2, 1)).await {
            TxnOutcome::Unknown(e) => assert_eq!(e.message, "session closed"),
            other => panic!("expected Unknown, got {other:?}"),
        }
        drop(s);
        let dropped = Instant::now();
        while dropped.elapsed() < Duration::from_secs(10)
            && open_transaction_records(&bootstrap, "big").await != 0
        {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        let open = open_transaction_records(&bootstrap, "big").await;
        assert_eq!(open == 0, aborted, "{open} records in an open transaction");
    }
    let (_s, committed) = sink.open(0).await.expect("open");
    assert_eq!(committed, None);
    assert_eq!(open_transaction_records(&bootstrap, "big").await, 0);
    assert!(read_topic(&bootstrap, "big", 1, SETTLE).await.is_empty());
}

/// A replay's write dropped at any point up to and inside `commit_transaction` is stored whole or
/// not at all, and the position says which. Only a write dropped while its commit ran can turn out
/// stored, since its future had not ended, so rounds search for the commit: between the longest
/// time after which a dropped write was aborted and the shortest after which it had finished. They
/// go on until a write has landed after its drop, and one was aborted.
#[tokio::test]
#[ignore = "needs Docker"]
async fn eos_write_dropped_in_its_commit_is_all_or_nothing() {
    const LIMIT: Duration = Duration::from_secs(300);
    const BATCH: u64 = 5;
    /// Bounds closer than this have met: a timer is no more exact.
    const MET: Duration = Duration::from_millis(1);
    let kafka = KafkaContainer::start().await;
    let bootstrap = kafka.bootstrap();
    create_topic(&bootstrap, "cut", 1).await;
    let sink = txn_sink(&bootstrap, "cut", "p~rp-7-4f2a9c1e", json!({}));
    let batch_at = |next: u64| {
        let changes = (next..next + BATCH).map(|i| change("src", i + 1, 1));
        replayed(changes.collect())
    };
    let mut k = commit(0, 0);
    let mut stored = Vec::new();
    // The first writes create what later ones find; the last one's time is that of a round's.
    let mut whole = Duration::ZERO;
    for _ in 0..3 {
        let (mut s, _) = sink.open(0).await.expect("open");
        let batch = batch_at(k.next.0);
        k = commit(k.next.0 + BATCH, k.seq + 1);
        let begun = Instant::now();
        assert_eq!(s.write(&batch, k).await, TxnOutcome::Committed);
        whole = begun.elapsed();
        stored.extend(batch);
    }

    let (mut low, mut high) = (Duration::ZERO, whole * 2);
    let mut widen = 1.25;
    let (mut finished, mut landed, mut aborted) = (0, 0, 0);
    let begun = Instant::now();
    while (landed == 0 || aborted == 0) && begun.elapsed() < LIMIT {
        if high.saturating_sub(low) < MET {
            // They met without a hit: write times vary.
            (low, high) = (low.div_f64(widen), high.mul_f64(widen) + MET);
            widen *= 1.25;
        }
        let cut = low + (high.saturating_sub(low)) / 2;
        let round = format!("round {}, cut {cut:?}", finished + landed + aborted);
        let (mut s, committed) = sink.open(0).await.expect("open");
        assert_eq!(committed, Some(k), "{round}");
        let batch = batch_at(k.next.0);
        let next = commit(k.next.0 + BATCH, k.seq + 1);
        let ended = tokio::time::timeout(cut, s.write(&batch, next)).await;
        drop(s);
        // No newer session helps: the abort, or the commit that was under way, ends it.
        let deadline = Instant::now() + READ_TIMEOUT;
        while open_transaction_records(&bootstrap, "cut").await != 0 {
            assert!(Instant::now() < deadline, "{round}: still open");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let (_s, committed) = sink.open(0).await.expect("reopen");
        if committed == Some(next) {
            match ended {
                Ok(_) => finished += 1,
                Err(_) => landed += 1,
            }
            stored.extend(batch);
            k = next;
            high = cut;
        } else {
            assert_eq!(committed, Some(k), "{round}");
            assert!(ended.is_err(), "{round}: {ended:?}");
            aborted += 1;
            low = cut;
        }
        let records = read_topic(&bootstrap, "cut", stored.len(), READ_TIMEOUT).await;
        assert_exactly(&records, &stored);
    }
    let summary = format!(
        "{} rounds in {:.1?}: {finished} finished before the drop, {landed} landed after it, \
         {aborted} aborted; a whole write took {whole:?}, bounds {low:?} to {high:?}",
        finished + landed + aborted,
        begun.elapsed()
    );
    println!("{summary}");
    assert!(landed > 0 && aborted > 0, "{summary}");
    let records = read_topic(&bootstrap, "cut", usize::MAX, SETTLE).await;
    assert_exactly(&records, &stored);
}

/// The names a replay's scope gives a producer and a group: its own, whatever other pipelines are
/// called (`~` is reserved), and unchanged by any encoding.
#[test]
fn a_replay_scope_names_a_producer_of_its_own() {
    let id = |pipeline: &str, partition| {
        let config = config("127.0.0.1:1", "cdc", json!({}));
        let props = config
            .transactional_properties(pipeline, partition)
            .unwrap();
        props["transactional.id"].clone()
    };
    let scope = replay_scope("orders", &ReplayId::of(7, 0x4f2a_9c1e));
    assert_eq!(id(&scope, 0), "walle-orders~rp-7-4f2a9c1e-0");
    let others = [
        ("orders", 0),
        ("orders", 7),
        ("orders-rp-7-4f2a9c1e", 0),
        ("orders-rp-7", 0),
        ("orders~rp-7-4f2a9c1f", 0),
        ("orders~rp-70-4f2a9c1e", 0),
        ("orders~rp-7-4f2a9c1e", 10),
    ];
    for (other, partition) in others {
        assert_ne!(id(&scope, 0), id(other, partition));
    }
    // Neither librdkafka nor the protocol (16-bit lengths) limits a name walle could make.
    let long = "p".repeat(10_000);
    let scope = replay_scope(&long, &ReplayId::of(i64::MAX as u64, u32::MAX));
    assert_eq!(id(&scope, u32::MAX).len(), 10_000 + 49);
    KafkaTransactionalSink::new(&scope, config("127.0.0.1:1", "cdc", json!({}))).unwrap();
}

#[test]
fn factory_builds_transactional_sinks() {
    let caps = KafkaSinkFactory.capabilities();
    assert_eq!(
        caps.guarantees,
        &[
            DeliveryGuarantee::AtMostOnce,
            DeliveryGuarantee::AtLeastOnce,
            DeliveryGuarantee::ExactlyOnce,
        ]
    );
    let sink = KafkaSinkFactory
        .build_transactional("p", json!({"brokers": "127.0.0.1:1", "topic": "cdc"}))
        .expect("kafka has a transactional form")
        .expect("built without a broker");
    assert_eq!(sink.kind(), "kafka");
    let err = KafkaSinkFactory
        .build_transactional(
            "p",
            json!({"brokers": "127.0.0.1:1", "topic": "cdc", "acks": "leader"}),
        )
        .expect("kafka has a transactional form")
        .err()
        .expect("acks leader");
    assert_eq!(err.class, ErrorClass::Fatal);
}

/// The partition count of `topic`, or `None` if the broker does not know it. Never creates it.
async fn partition_count(bootstrap: &str, topic: &str) -> Option<usize> {
    use rdkafka::consumer::{BaseConsumer, Consumer as _};
    let bootstrap = bootstrap.to_owned();
    let topic = topic.to_owned();
    tokio::task::spawn_blocking(move || {
        let consumer: BaseConsumer = rdkafka::ClientConfig::new()
            .set("bootstrap.servers", &bootstrap)
            .set("allow.auto.create.topics", "false")
            .create()
            .expect("kafka consumer");
        let metadata = consumer
            .fetch_metadata(Some(&topic), Duration::from_secs(10))
            .expect("kafka metadata");
        metadata
            .topics()
            .iter()
            .find(|t| t.name() == topic && t.error().is_none())
            .map(|t| t.partitions().len())
    })
    .await
    .expect("metadata task")
}
