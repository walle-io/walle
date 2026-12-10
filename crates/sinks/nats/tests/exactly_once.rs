//! The JetStream atomic batch publisher (`atomic_` tests) and the `exactly_once` sink (`eos_` and
//! `open_` tests) against a real server (Docker). Run with `cargo test -p walle-sink-nats --test
//! exactly_once -- --ignored`. One container per test; streams are created by the tests.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use async_nats::HeaderMap;
use async_nats::header::NATS_EXPECTED_LAST_SUBJECT_SEQUENCE;
use async_trait::async_trait;
use bytes::Bytes;
use serde_json::{Value as Json, json};
use walle_core::log::Offset;
use walle_core::payload::ChangeV1;
use walle_core::sink::{
    AlwaysValid, Delivery, ErrorClass, Sink, SinkCommit, SinkError, SinkSession, TransactionalSink,
    TxnOutcome,
};
use walle_core::{Change, Position, Route, RouteValue, Row, Value};
use walle_sink_nats::testing::{
    AtomicError, AtomicMsg, BATCH_HEADER_OVERHEAD, StoredMessage, StreamOpts, connect,
    create_stream, publish_atomic, publish_atomic_stopping_after, read_all,
};
use walle_sink_nats::{NatsConfig, NatsSink, NatsTransactionalSink};
use walle_testkit::change;
use walle_testkit::nats::NatsContainer;

const TIMEOUT: Duration = Duration::from_secs(5);

/// A plain server with stream `name` binding `subjects`, atomic batches allowed or not.
async fn server_with_stream(name: &str, subjects: &[&str], allow_atomic: bool) -> NatsContainer {
    let nats = NatsContainer::start().await;
    let c = connect(&nats.url()).await;
    let opts = StreamOpts {
        allow_atomic,
        ..StreamOpts::default()
    };
    create_stream(c.jetstream(), name, subjects, opts).await;
    nats
}

async fn stored(nats: &NatsContainer, stream: &str) -> Vec<StoredMessage> {
    read_all(connect(&nats.url()).await.jetstream(), stream).await
}

/// `n` messages on `subject` with payloads `{tag}-0`, `{tag}-1`, ...
fn batch(subject: &str, tag: &str, n: usize) -> Vec<AtomicMsg> {
    (0..n)
        .map(|i| AtomicMsg {
            subject: subject.to_owned(),
            headers: HeaderMap::new(),
            payload: Bytes::from(format!("{tag}-{i}")),
        })
        .collect()
}

/// A marker on `subject` expecting `expected` as the subject's last sequence.
fn marker(subject: &str, expected: u64) -> AtomicMsg {
    let mut headers = HeaderMap::new();
    headers.insert(
        NATS_EXPECTED_LAST_SUBJECT_SEQUENCE,
        expected.to_string().as_str(),
    );
    AtomicMsg {
        subject: subject.to_owned(),
        headers,
        payload: Bytes::from_static(b"marker"),
    }
}

fn payloads(messages: &[StoredMessage]) -> Vec<String> {
    messages
        .iter()
        .map(|m| String::from_utf8(m.payload.to_vec()).unwrap())
        .collect()
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn atomic_commit_is_visible_at_once() {
    let nats = server_with_stream("ATOM", &["atom.>"], true).await;
    let c = connect(&nats.url()).await;
    let ack = publish_atomic(c.client(), batch("atom.data", "m", 500), TIMEOUT)
        .await
        .unwrap();
    assert_eq!(ack.stream, "ATOM");
    assert_eq!(ack.count, 500);
    assert_eq!(ack.last_seq, 500);

    let messages = stored(&nats, "ATOM").await;
    assert_eq!(messages.len(), 500);
    let seqs: Vec<u64> = messages.iter().map(|m| m.seq).collect();
    assert_eq!(seqs, (1..=500).collect::<Vec<u64>>(), "contiguous");
    let sent: Vec<String> = (0..500).map(|i| format!("m-{i}")).collect();
    assert_eq!(payloads(&messages), sent, "in batch order");
    let first = &messages[0];
    assert_eq!(first.header("Nats-Batch-Sequence"), Some("1"));
    assert_eq!(first.header("Nats-Batch-Id").map(str::len), Some(32));
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn atomic_single_message_batch_commits() {
    let nats = server_with_stream("ONE", &["one"], true).await;
    let c = connect(&nats.url()).await;
    let ack = publish_atomic(c.client(), batch("one", "m", 1), TIMEOUT)
        .await
        .unwrap();
    assert_eq!(
        (ack.stream.as_str(), ack.last_seq, ack.count),
        ("ONE", 1, 1)
    );
    let messages = stored(&nats, "ONE").await;
    assert_eq!(payloads(&messages), ["m-0"]);
    assert_eq!(messages[0].header("Nats-Batch-Sequence"), Some("1"));
    assert_eq!(messages[0].header("Nats-Batch-Commit"), Some("1"));
}

/// Message 1 and the commit, with no middle messages.
#[tokio::test]
#[ignore = "needs Docker"]
async fn atomic_two_message_batch_commits() {
    let nats = server_with_stream("TWO", &["two"], true).await;
    let c = connect(&nats.url()).await;
    let ack = publish_atomic(c.client(), batch("two", "m", 2), TIMEOUT)
        .await
        .unwrap();
    assert_eq!(
        (ack.stream.as_str(), ack.last_seq, ack.count),
        ("TWO", 2, 2)
    );
    let messages = stored(&nats, "TWO").await;
    assert_eq!(payloads(&messages), ["m-0", "m-1"]);
    assert_eq!(messages[1].header("Nats-Batch-Sequence"), Some("2"));
    assert_eq!(messages[1].header("Nats-Batch-Commit"), Some("1"));
}

/// A single-message batch is its own commit: once the request is handed to the client, a missing
/// reply is `Unknown`, never `Transport`. The client holds the request while the server is down
/// and may send it after the reconnect, so the message is stored once or not at all.
#[tokio::test]
#[ignore = "needs Docker"]
async fn atomic_single_message_commit_without_reply_is_unknown() {
    let nats = server_with_stream("LOST", &["lost"], true).await;
    let c = connect(&nats.url()).await;
    nats.stop().await;
    let result = publish_atomic(c.client(), batch("lost", "m", 1), Duration::from_secs(1)).await;
    assert!(matches!(result, Err(AtomicError::Unknown(_))), "{result:?}");
    nats.start_again().await;
    let messages = stored(&nats, "LOST").await;
    assert!(messages.len() <= 1, "{} stored", messages.len());
}

/// The only test that waits for the server's 10 s abandon timer.
#[tokio::test]
#[ignore = "needs Docker"]
async fn atomic_abandoned_batch_is_invisible() {
    let nats = server_with_stream("ABANDON", &["abandon"], true).await;
    let c = connect(&nats.url()).await;
    let result =
        publish_atomic_stopping_after(c.client(), batch("abandon", "m", 20), TIMEOUT, 10).await;
    assert!(matches!(result, Err(AtomicError::Unknown(_))), "{result:?}");
    assert!(stored(&nats, "ABANDON").await.is_empty(), "nothing before");
    tokio::time::sleep(Duration::from_secs(11)).await;
    assert!(stored(&nats, "ABANDON").await.is_empty(), "nothing after");
    // The stream still takes batches.
    let ack = publish_atomic(c.client(), batch("abandon", "n", 3), TIMEOUT)
        .await
        .unwrap();
    assert_eq!(ack.count, 3);
    assert_eq!(
        payloads(&stored(&nats, "ABANDON").await),
        ["n-0", "n-1", "n-2"]
    );
}

/// `Nats-Expected-Last-Subject-Sequence` on the commit fences the whole batch.
#[tokio::test]
#[ignore = "needs Docker"]
async fn atomic_expected_last_subject_sequence_fences() {
    let nats = server_with_stream("FENCE", &["fence.>"], true).await;
    let c = connect(&nats.url()).await;
    // 0: no message on the marker subject yet.
    let mut first = batch("fence.data", "a", 3);
    first.push(marker("fence.marker", 0));
    let ack = publish_atomic(c.client(), first, TIMEOUT).await.unwrap();
    assert_eq!((ack.last_seq, ack.count), (4, 4));

    // A stale expectation: the marker is at 4, not 0.
    let mut stale = batch("fence.data", "b", 3);
    stale.push(marker("fence.marker", 0));
    let result = publish_atomic(c.client(), stale, TIMEOUT).await;
    assert!(
        matches!(result, Err(AtomicError::WrongLastSequence(_))),
        "{result:?}"
    );
    assert_eq!(
        stored(&nats, "FENCE").await.len(),
        4,
        "the fenced batch is not stored"
    );

    // The right expectation commits.
    let mut next = batch("fence.data", "c", 3);
    next.push(marker("fence.marker", 4));
    let ack = publish_atomic(c.client(), next, TIMEOUT).await.unwrap();
    assert_eq!((ack.last_seq, ack.count), (8, 4));
    assert_eq!(
        payloads(&stored(&nats, "FENCE").await),
        ["a-0", "a-1", "a-2", "marker", "c-0", "c-1", "c-2", "marker"]
    );
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn atomic_on_stream_without_allow_atomic_is_server_error() {
    let nats = server_with_stream("PLAIN", &["plain"], false).await;
    let c = connect(&nats.url()).await;
    let result = publish_atomic(c.client(), batch("plain", "m", 3), TIMEOUT).await;
    let Err(AtomicError::Server { err_code, .. }) = result else {
        panic!("expected a server error, got {result:?}");
    };
    assert_eq!(err_code, 10174);
    assert!(stored(&nats, "PLAIN").await.is_empty());
}

/// A restart lands inside a batch: batches are published back to back while the server stops.
/// The interrupted batch fails with `Transport` (not stored) or `Unknown` (all or nothing).
///
/// The stop waits until the publisher has seen a batch commit: how long a batch of `N` takes
/// depends on the host's load (about 15 ms on a quiet machine, more than 100 ms on a busy CI
/// runner), so a fixed head start could stop the server inside the first batch.
#[tokio::test]
#[ignore = "needs Docker"]
async fn atomic_restart_before_commit_is_not_stored_or_unknown() {
    const N: usize = 1000;
    let nats = server_with_stream("RESTART", &["restart"], true).await;
    let c = connect(&nats.url()).await;
    let (commits_tx, mut commits) = tokio::sync::watch::channel(0u64);
    let publishing = {
        let client = c.client().clone();
        tokio::spawn(async move {
            let mut committed = 0u64;
            loop {
                let msgs = batch("restart", &format!("r{committed}"), N);
                match publish_atomic(&client, msgs, Duration::from_secs(2)).await {
                    Ok(ack) => {
                        assert_eq!(ack.count, N as u64);
                        committed += 1;
                        commits_tx.send_replace(committed);
                    }
                    Err(e) => return (committed, e),
                }
            }
        })
    };
    // Stop only once a batch has committed; the publisher keeps going, so the stop lands in a
    // later batch.
    // The value is copied out: the `Ref` that `wait_for` returns holds the channel's lock, which
    // the publisher's next `send_replace` would block on.
    let first = tokio::time::timeout(Duration::from_secs(60), async {
        commits.wait_for(|&n| n >= 1).await.map(|n| *n)
    })
    .await;
    match first {
        Ok(Ok(_)) => {}
        Ok(Err(_)) => panic!(
            "the publisher ended before a batch committed: {:?}",
            publishing.await.unwrap()
        ),
        Err(_) => panic!("no batch committed within 60 s"),
    }
    nats.stop().await;
    let (committed, error) = publishing.await.unwrap();
    nats.start_again().await;
    eprintln!("restart: {committed} batches committed, then {error:?}");
    assert!(committed > 0, "no batch committed before the stop");

    let messages = stored(&nats, "RESTART").await;
    let complete = committed as usize * N;
    match &error {
        AtomicError::Transport(_) => assert_eq!(messages.len(), complete),
        AtomicError::Unknown(_) => assert!(
            messages.len() == complete || messages.len() == complete + N,
            "{} stored, not all or nothing of the interrupted batch",
            messages.len()
        ),
        other => panic!("expected Transport or Unknown, got {other:?}"),
    }
    // Every stored batch is whole and contiguous.
    for (i, chunk) in messages.chunks(N).enumerate() {
        let tag = payloads(&chunk[..1])[0]
            .split('-')
            .next()
            .unwrap()
            .to_owned();
        let sent: Vec<String> = (0..N).map(|j| format!("{tag}-{j}")).collect();
        assert_eq!(payloads(chunk), sent, "batch {i}");
        assert_eq!(chunk[N - 1].seq - chunk[0].seq, N as u64 - 1, "batch {i}");
    }
}

// ---------------------------------------------------------------------------------------------
// The exactly_once sink.

/// The pipeline id of every `eos_` sink.
const PIPELINE: &str = "p";
/// The marker subject of partition 0 of [`PIPELINE`].
const MARKER: &str = "walle.offsets.p.0";
/// The subjects of an exactly_once stream: the data subjects and the offset markers.
const EOS_SUBJECTS: &[&str] = &["t.>", "walle.offsets.>"];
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

fn nats_config(url: &str, subject: &str, extra: Json) -> NatsConfig {
    let mut config = json!({ "servers": url, "subject": subject });
    for (k, v) in extra.as_object().cloned().unwrap_or_default() {
        config[k] = v;
    }
    NatsConfig::from_value(config).unwrap()
}

/// An exactly_once sink of [`PIPELINE`] publishing to `t.{table}`, with extra config merged in.
fn txn_sink(url: &str, extra: Json) -> NatsTransactionalSink {
    NatsTransactionalSink::new(PIPELINE, nats_config(url, "t.{table}", extra)).unwrap()
}

fn eos_opts() -> StreamOpts {
    StreamOpts {
        allow_atomic: true,
        ..StreamOpts::default()
    }
}

/// A server with stream `EOS` binding [`EOS_SUBJECTS`], with `opts`.
async fn eos_server(opts: StreamOpts) -> NatsContainer {
    let nats = NatsContainer::start().await;
    create_stream(
        connect(&nats.url()).await.jetstream(),
        "EOS",
        EOS_SUBJECTS,
        opts,
    )
    .await;
    nats
}

/// The `walle_testkit::change` a message was published from: source, Postgres lsn and integer
/// key decoded from the payload v1 body, which must be exactly that change's payload.
fn decode(m: &StoredMessage) -> Change {
    let v: Json = serde_json::from_slice(&m.payload).expect("payload v1 JSON");
    let source = v["source_id"].as_str().expect("source_id");
    let position: Position = serde_json::from_value(v["position"].clone()).expect("position");
    let lsn = u64::from_be_bytes(position.as_bytes()[..8].try_into().unwrap());
    let key = v["key"]
        .as_object()
        .and_then(|k| k.values().next())
        .and_then(|k| k["v"].as_i64())
        .expect("integer key");
    let c = change(source, lsn, key);
    assert_eq!(
        m.payload.as_ref(),
        serde_json::to_vec(&ChangeV1::new(&c)).unwrap(),
        "the payload is exactly the decoded change's"
    );
    c
}

/// The data messages of `stream` (all but the offset markers), decoded.
async fn data(url: &str, stream: &str) -> Vec<Change> {
    read_all(connect(url).await.jetstream(), stream)
        .await
        .iter()
        .filter(|m| !m.subject.starts_with("walle.offsets."))
        .map(decode)
        .collect()
}

/// `c` with `route.subject` set to `subject`.
fn routed_to(mut c: Change, subject: &str) -> Change {
    let mut fields = BTreeMap::new();
    fields.insert("subject".to_owned(), RouteValue::Text(subject.to_owned()));
    c.route = Some(Arc::new(Route(fields)));
    c
}

fn large_change(lsn: u64, key: i64, bytes: usize) -> Change {
    let mut c = change("src", lsn, key);
    c.after = Some(Row(vec![Value::Int(key), Value::Text("x".repeat(bytes))]));
    c
}

fn rejected_indexes(outcome: &TxnOutcome) -> Vec<usize> {
    match outcome {
        TxnOutcome::Rejected(rejected) => rejected.iter().map(|(i, _)| *i).collect(),
        other => panic!("expected Rejected, got {other:?}"),
    }
}

fn open_error(result: Result<(Box<dyn SinkSession>, Option<SinkCommit>), SinkError>) -> SinkError {
    match result {
        Ok(_) => panic!("open succeeded"),
        Err(e) => e,
    }
}

/// Open partition 0, retrying `Retryable` errors until `deadline`.
async fn open_until_ok(
    sink: &NatsTransactionalSink,
    deadline: Instant,
) -> (Box<dyn SinkSession>, Option<SinkCommit>) {
    loop {
        match sink.open(0).await {
            Ok(opened) => return opened,
            Err(e) if e.class == ErrorClass::Retryable && Instant::now() < deadline => {
                eprintln!("open: {}", e.message);
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
            Err(e) => panic!("open: {e:?}"),
        }
    }
}

/// The sink under conformance, with the server and stream `visible` reads.
struct Conformance {
    sink: NatsTransactionalSink,
    url: String,
    stream: String,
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
    let nats = NatsContainer::start().await;
    let url = nats.url();
    let admin = connect(&url).await;
    let n = AtomicUsize::new(0);
    let make = async || {
        let i = n.fetch_add(1, Ordering::SeqCst);
        // Streams cannot share subjects: the previous check's stream goes first.
        if let Some(previous) = i.checked_sub(1) {
            admin
                .jetstream()
                .delete_stream(format!("CONF{previous}"))
                .await
                .expect("delete the previous stream");
        }
        let stream = format!("CONF{i}");
        create_stream(admin.jetstream(), &stream, EOS_SUBJECTS, eos_opts()).await;
        Conformance {
            sink: txn_sink(&url, json!({})),
            url: url.clone(),
            stream,
        }
    };
    let visible =
        async |s: &Conformance, _partition: u32| -> Vec<Change> { data(&s.url, &s.stream).await };
    let bad = routed_to(change("src", 3, 3), "outside.x");
    walle_testkit::txn_sink_conformance::run_all(make, Some(bad), visible).await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn eos_subject_outside_stream_is_rejected_alone() {
    let nats = eos_server(eos_opts()).await;
    let sink = txn_sink(&nats.url(), json!({}));
    let (mut session, _) = sink.open(0).await.unwrap();
    let batch = vec![
        change("src", 1, 1),
        routed_to(change("src", 2, 2), "outside.x"),
        change("src", 3, 3),
    ];
    let outcome = session.write(&batch, commit(3, 1)).await;
    assert_eq!(rejected_indexes(&outcome), [1]);
    let TxnOutcome::Rejected(rejected) = &outcome else {
        unreachable!()
    };
    assert_eq!(rejected[0].1.class, ErrorClass::Fatal);
    assert!(
        rejected[0].1.message.contains("outside.x") && rejected[0].1.message.contains("EOS"),
        "{}",
        rejected[0].1.message
    );
    assert!(data(&nats.url(), "EOS").await.is_empty(), "nothing sent");
    let rest = vec![batch[0].clone(), batch[2].clone()];
    assert_eq!(
        session.write(&rest, commit(3, 1)).await,
        TxnOutcome::Committed
    );
    assert_eq!(data(&nats.url(), "EOS").await, rest);
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn eos_oversize_change_is_rejected_alone() {
    let opts = StreamOpts {
        max_msg_size: 2048,
        ..eos_opts()
    };
    let nats = eos_server(opts).await;
    let sink = txn_sink(&nats.url(), json!({}));
    let (mut session, _) = sink.open(0).await.unwrap();
    let batch = vec![
        change("src", 1, 1),
        large_change(2, 2, 3000),
        change("src", 3, 3),
    ];
    let outcome = session.write(&batch, commit(3, 1)).await;
    assert_eq!(rejected_indexes(&outcome), [1]);
    assert!(data(&nats.url(), "EOS").await.is_empty(), "nothing sent");
    let rest = vec![batch[0].clone(), batch[2].clone()];
    assert_eq!(
        session.write(&rest, commit(3, 1)).await,
        TxnOutcome::Committed
    );
    assert_eq!(data(&nats.url(), "EOS").await, rest);
}

/// The largest change the sink accepts under `max_msg_size: 2048` commits, and its size plus the
/// worst-case batch headers is exactly the limit; one byte more is rejected alone. Rejected
/// probes send nothing, so the search costs only the committed ones.
#[tokio::test]
#[ignore = "needs Docker"]
async fn eos_change_at_the_size_limit_commits() {
    const LIMIT: usize = 2048;
    let opts = StreamOpts {
        max_msg_size: LIMIT as i32,
        ..eos_opts()
    };
    let nats = eos_server(opts).await;
    let sink = txn_sink(&nats.url(), json!({}));
    let (mut session, _) = sink.open(0).await.unwrap();
    // Every probe has key 1 and a four-digit lsn, so only the padding changes its size.
    let mut n = 0u64;
    let mut probe = async |padding: usize| -> bool {
        n += 1;
        match session
            .write(&[large_change(1_000 + n, 1, padding)], commit(n, n))
            .await
        {
            TxnOutcome::Committed => true,
            TxnOutcome::Rejected(r) if r.len() == 1 => false,
            other => panic!("padding {padding}: {other:?}"),
        }
    };
    assert!(probe(0).await);
    let (mut lo, mut hi) = (0, LIMIT);
    while lo < hi {
        let mid = (lo + hi).div_ceil(2);
        if probe(mid).await {
            lo = mid;
        } else {
            hi = mid - 1;
        }
    }
    // The largest accepted change, as stored, without the batch headers the server keeps.
    let stored = read_all(connect(&nats.url()).await.jetstream(), "EOS").await;
    let largest = stored
        .iter()
        .filter(|m| m.subject.starts_with("t."))
        .max_by_key(|m| m.payload.len())
        .expect("the largest accepted change is stored");
    let mut own = "NATS/1.0\r\n\r\n".len() + largest.payload.len();
    for (name, values) in largest.headers.iter() {
        let name: &str = name.as_ref();
        if !name.starts_with("Nats-Batch-") {
            for v in values {
                own += name.len() + 2 + v.as_str().len() + 2;
            }
        }
    }
    assert_eq!(own + BATCH_HEADER_OVERHEAD, LIMIT, "padding {lo}");

    // The same change shape as the probes (key and lsn of the same width), one byte larger.
    let batch = vec![
        change("src", 1_998, 2),
        large_change(1_999, 1, lo + 1),
        change("src", 1_997, 3),
    ];
    let (mut session, _) = sink.open(0).await.unwrap();
    let outcome = session.write(&batch, commit(9_003, 9_003)).await;
    assert_eq!(rejected_indexes(&outcome), [1]);
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn eos_open_requires_allow_atomic() {
    let nats = eos_server(StreamOpts::default()).await;
    let sink = txn_sink(&nats.url(), json!({}));
    let e = open_error(sink.open(0).await);
    assert_eq!(e.class, ErrorClass::Fatal);
    assert!(
        e.message.contains("allow_atomic") && e.message.contains("EOS"),
        "{}",
        e.message
    );
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn eos_open_requires_offsets_subject_bound() {
    let nats = NatsContainer::start().await;
    let c = connect(&nats.url()).await;
    create_stream(c.jetstream(), "DATA", &["t.>"], eos_opts()).await;
    let sink = txn_sink(&nats.url(), json!({}));
    let e = open_error(sink.open(0).await);
    assert_eq!(e.class, ErrorClass::Fatal);
    assert!(
        e.message.contains(&format!("no stream binds {MARKER}")),
        "{}",
        e.message
    );

    // A stream that binds the markers but not the data subjects is refused too.
    create_stream(c.jetstream(), "OFFSETS", &["walle.offsets.>"], eos_opts()).await;
    let e = open_error(sink.open(0).await);
    assert_eq!(e.class, ErrorClass::Fatal);
    assert!(
        e.message.contains("OFFSETS") && e.message.contains("does not bind t.*"),
        "{}",
        e.message
    );

    // A marker stream other than the configured `stream` is refused.
    let named = txn_sink(&nats.url(), json!({ "stream": "DATA" }));
    let e = open_error(named.open(0).await);
    assert_eq!(e.class, ErrorClass::Fatal);
    assert!(
        e.message.contains("OFFSETS") && e.message.contains("DATA"),
        "{}",
        e.message
    );
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn eos_open_with_foreign_message_on_marker_subject_is_fatal() {
    let nats = eos_server(eos_opts()).await;
    let c = connect(&nats.url()).await;
    c.jetstream()
        .publish(MARKER, Bytes::from_static(b"not a marker"))
        .await
        .unwrap()
        .await
        .unwrap();
    let sink = txn_sink(&nats.url(), json!({}));
    let e = open_error(sink.open(0).await);
    assert_eq!(e.class, ErrorClass::Fatal);
    assert!(
        e.message.contains(&format!("foreign message on {MARKER}")),
        "{}",
        e.message
    );
}

/// The server stops while batches are written back to back. Whatever the interrupted write
/// reported, reopening and comparing *S* decides whether to write it again, and every change ends
/// up stored exactly once, in order.
#[tokio::test]
#[ignore = "needs Docker"]
async fn eos_restart_mid_write_resolves_by_reopen() {
    const SIZE: u64 = 100;
    const MAX_BATCHES: u64 = 2_000;
    let nats = eos_server(eos_opts()).await;
    let sink = Arc::new(txn_sink(
        &nats.url(),
        json!({ "ack_timeout_ms": 1000, "connect_timeout_ms": 1000,
                "transactions": { "timeout_ms": 1000 } }),
    ));
    let batch_of = |b: u64| -> Vec<Change> {
        (0..SIZE)
            .map(|i| change("src", b * SIZE + i + 1, (i % 10) as i64))
            .collect()
    };
    let (mut session, _) = sink.open(0).await.unwrap();
    let writing = tokio::spawn(async move {
        for b in 0..MAX_BATCHES {
            let outcome = session
                .write(&batch_of(b), commit((b + 1) * SIZE, b + 1))
                .await;
            if outcome != TxnOutcome::Committed {
                return (b, outcome);
            }
        }
        (MAX_BATCHES, TxnOutcome::Committed)
    });
    // Stop once the first batch is visible, so the stop lands among the writes.
    let first_commit = Instant::now() + Duration::from_secs(10);
    while data(&nats.url(), "EOS").await.is_empty() {
        assert!(Instant::now() < first_commit, "no batch committed");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    nats.stop().await;
    let (interrupted, outcome) = writing.await.unwrap();
    nats.start_again().await;
    eprintln!("restart: batch {interrupted} ended {outcome:?}");
    assert!(
        matches!(
            outcome,
            TxnOutcome::Committed | TxnOutcome::Retry(_) | TxnOutcome::Unknown(_)
        ),
        "{outcome:?}"
    );
    assert!(interrupted > 0, "no batch committed before the stop");

    let deadline = Instant::now() + Duration::from_secs(30);
    let (mut session, committed) = open_until_ok(&sink, deadline).await;
    let committed = committed.expect("a commit").seq;
    eprintln!("restart: reopen reports S = {committed}");
    let last = if interrupted == MAX_BATCHES {
        assert_eq!(committed, MAX_BATCHES);
        MAX_BATCHES
    } else if committed == interrupted + 1 {
        // The interrupted write committed after all.
        assert!(matches!(outcome, TxnOutcome::Unknown(_)), "{outcome:?}");
        interrupted + 1
    } else {
        assert_eq!(committed, interrupted, "S is the last committed batch");
        let batch = batch_of(interrupted);
        let c = commit((interrupted + 1) * SIZE, interrupted + 1);
        loop {
            match session.write(&batch, c).await {
                TxnOutcome::Committed => break,
                TxnOutcome::Retry(e) if Instant::now() < deadline => {
                    eprintln!("rewrite: {}", e.message);
                    tokio::time::sleep(Duration::from_millis(200)).await;
                }
                other => panic!("rewrite: {other:?}"),
            }
        }
        interrupted + 1
    };
    let expected: Vec<Change> = (0..last).flat_map(batch_of).collect();
    let stored = data(&nats.url(), "EOS").await;
    assert_eq!(stored.len(), expected.len(), "each change exactly once");
    assert!(stored == expected, "every change once, in log order");
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn eos_marker_purged_reports_nothing() {
    let nats = eos_server(eos_opts()).await;
    let sink = txn_sink(&nats.url(), json!({}));
    let (mut session, _) = sink.open(0).await.unwrap();
    let batch = vec![change("src", 1, 1)];
    assert_eq!(
        session.write(&batch, commit(1, 1)).await,
        TxnOutcome::Committed
    );
    let (_, committed) = sink.open(0).await.unwrap();
    assert_eq!(committed, Some(commit(1, 1)));

    let c = connect(&nats.url()).await;
    let stream = c.jetstream().get_stream("EOS").await.unwrap();
    stream.purge().filter(MARKER).await.unwrap();

    // The fence then expects no message on the marker subject (`0`), which the server accepts.
    let (mut session, committed) = sink.open(0).await.unwrap();
    assert_eq!(committed, None, "a purged marker reports no commit");
    let next = vec![change("src", 2, 2)];
    assert_eq!(
        session.write(&next, commit(2, 1)).await,
        TxnOutcome::Committed
    );
    let (_, committed) = sink.open(0).await.unwrap();
    assert_eq!(committed, Some(commit(2, 1)));
}

/// Each stored message's headers, by name, without `drop`.
fn header_map(m: &StoredMessage, drop: &[&str]) -> BTreeMap<String, Vec<String>> {
    m.headers
        .iter()
        .map(|(name, values)| {
            (
                name.to_string(),
                values.iter().map(|v| v.as_str().to_owned()).collect(),
            )
        })
        .filter(|(name, _)| !drop.iter().any(|d| d.eq_ignore_ascii_case(name)))
        .collect()
}

struct Revoked;

impl walle_core::sink::DeliveryFence for Revoked {
    fn is_valid(&self) -> bool {
        false
    }
}

/// A delivery whose fence is already invalid sends nothing: `Retry`, and nothing is stored.
#[tokio::test]
#[ignore = "needs Docker"]
async fn eos_invalid_fence_sends_nothing() {
    let nats = NatsContainer::start().await;
    let url = nats.url();
    let c = connect(&url).await;
    create_stream(
        c.jetstream(),
        "EOS",
        &["t.>", "walle.offsets.>"],
        eos_opts(),
    )
    .await;
    let eos = txn_sink(&url, json!({ "stream": "EOS" }));
    let (mut session, _) = eos.open(0).await.unwrap();
    let batch = vec![change("src", 1, 1), change("src", 2, 2)];
    let delivery = Delivery {
        pipeline: "p",
        partition: 0,
        epoch: 5,
        offsets: &[0, 1],
        fence: &Revoked,
    };
    let before = read_all(c.jetstream(), "EOS").await.len();
    let outcome = session.write_fenced(&batch, delivery, commit(2, 1)).await;
    assert!(matches!(outcome, TxnOutcome::Retry(_)), "{outcome:?}");
    assert_eq!(read_all(c.jetstream(), "EOS").await.len(), before);
}

/// The same changes delivered `at_least_once` and `exactly_once`: the same payload, and the same
/// headers except `Nats-Msg-Id` and `Nats-Expected-Stream` (at_least_once only) and the atomic
/// batch headers the server stores (exactly_once only).
#[tokio::test]
#[ignore = "needs Docker"]
async fn eos_record_shape_matches_at_least_once() {
    let nats = NatsContainer::start().await;
    let url = nats.url();
    let c = connect(&url).await;
    create_stream(
        c.jetstream(),
        "EOS",
        &["t.>", "a.>", "walle.offsets.>"],
        eos_opts(),
    )
    .await;
    let mut batch = vec![change("src", 1, 1), change("src", 2, 2)];
    batch[1].origin = walle_core::Origin::Backfill {
        backfill_id: "bf-1".into(),
        pipelines: None,
    };

    // Both paths are fenced: the same partition, epoch and offsets give the same message.
    let delivery = Delivery {
        pipeline: "p",
        partition: 0,
        epoch: 5,
        offsets: &[41, 42],
        fence: &AlwaysValid,
    };
    let plain = NatsSink::new(nats_config(&url, "a.{table}", json!({ "stream": "EOS" }))).unwrap();
    let outcome = plain.deliver_fenced(&batch, delivery).await;
    assert!(outcome.iter().all(Result::is_ok), "{outcome:?}");
    let eos = txn_sink(&url, json!({ "stream": "EOS" }));
    let (mut session, _) = eos.open(0).await.unwrap();
    assert_eq!(
        session.write_fenced(&batch, delivery, commit(43, 1)).await,
        TxnOutcome::Committed
    );

    let stored = read_all(c.jetstream(), "EOS").await;
    let on = |prefix: &str| -> Vec<StoredMessage> {
        stored
            .iter()
            .filter(|m| m.subject.starts_with(prefix))
            .cloned()
            .collect()
    };
    let (alo, eo) = (on("a."), on("t."));
    assert_eq!((alo.len(), eo.len()), (2, 2));
    for (a, e) in alo.iter().zip(&eo) {
        assert_eq!(a.payload, e.payload, "the same payload");
        let a_headers = header_map(a, &["Nats-Msg-Id", "Nats-Expected-Stream"]);
        let e_headers = header_map(e, &["Nats-Batch-Id", "Nats-Batch-Sequence"]);
        assert_eq!(a_headers, e_headers);
        assert!(a.header("Nats-Msg-Id").is_some());
        assert!(e.header("Nats-Msg-Id").is_none() && e.header("Nats-Expected-Stream").is_none());
        for m in [a, e] {
            assert_eq!(m.header("walle-pipeline"), Some("p"));
            assert_eq!(m.header("walle-partition"), Some("0"));
            assert_eq!(m.header("walle-epoch"), Some("5"));
        }
    }
    for (m, offset) in alo.iter().zip([41, 42]) {
        let payload: Json = serde_json::from_slice(&m.payload).unwrap();
        assert_eq!(payload["offset"], offset);
    }
}
