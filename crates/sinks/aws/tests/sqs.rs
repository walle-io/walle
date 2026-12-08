//! `SqsSink` against moto (Docker). Run with `cargo test -p walle-sink-aws --test sqs --
//! --ignored`. One moto container per test; the tests create their queues.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use serde_json::{Value as Json, json};
use walle_core::group_key::key_token;
use walle_core::payload::{
    ChangeV1, HEADER_EPOCH, HEADER_IDEMPOTENCY_KEY, HEADER_OP, HEADER_PARTITION,
    HEADER_PAYLOAD_VERSION, HEADER_PIPELINE, HEADER_SOURCE, HEADER_TRACEPARENT, hex,
};
use walle_core::sink::waves::FENCE_LOST_NOT_SENT;
use walle_core::sink::{
    AlwaysValid, BatchOutcome, Delivery, DeliveryFence, ErrorClass, Sink, SinkError, SinkFactory,
};
use walle_core::{Change, Route, RouteValue, Row, Value};
use walle_sink_aws::testing::{QueueOpts, Received, create_queue, read_all};
use walle_sink_aws::{SqsConfig, SqsSink, SqsSinkFactory};
use walle_telemetry::SinkRequestMetrics;
use walle_telemetry::testing::MetricsCapture;
use walle_testkit::change;
use walle_testkit::moto::{MotoContainer, REGION};
use walle_testkit::sink_conformance::{run_all, sample_changes};

const FIFO: QueueOpts = QueueOpts {
    fifo: true,
    max_message_size: None,
};
const STANDARD: QueueOpts = QueueOpts {
    fifo: false,
    max_message_size: None,
};

/// A sink for `queue_url` on `moto`, with extra config fields merged in.
fn sink(moto: &MotoContainer, queue_url: &str, extra: Json) -> SqsSink {
    let mut config = json!({
        "queue_url": queue_url,
        "endpoint_url": moto.endpoint(),
        "region": REGION,
    });
    for (k, v) in extra.as_object().cloned().unwrap_or_default() {
        config[k] = v;
    }
    SqsSink::with_static_credentials(
        SqsConfig::from_value(config).unwrap(),
        SinkRequestMetrics::new(&MetricsCapture::new().meter()),
        MotoContainer::ACCESS_KEY,
        MotoContainer::SECRET_KEY,
    )
    .unwrap()
}

/// A moto container with one queue.
async fn moto_with_queue(name: &str, opts: QueueOpts) -> (MotoContainer, String) {
    let moto = MotoContainer::start().await;
    let url = create_queue(&moto.endpoint(), name, opts).await;
    (moto, url)
}

fn id(c: &Change) -> String {
    hex(&c.idempotency_key())
}

fn assert_all_ok(outcome: &[Result<(), SinkError>]) {
    assert!(outcome.iter().all(Result::is_ok), "{outcome:?}");
}

fn routed(c: &mut Change, fields: &[(&str, RouteValue)]) {
    c.route = Some(Arc::new(Route(
        fields
            .iter()
            .map(|(k, v)| ((*k).to_owned(), v.clone()))
            .collect(),
    )));
}

fn attributes(pairs: &[(&str, &str)]) -> RouteValue {
    RouteValue::Map(
        pairs
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect(),
    )
}

fn ids(received: &[Received]) -> Vec<String> {
    received
        .iter()
        .map(|m| m.attributes[HEADER_IDEMPOTENCY_KEY].clone())
        .collect()
}

/// The idempotency keys of each message group, in received order.
fn by_group(received: &[Received]) -> HashMap<String, Vec<String>> {
    let mut groups: HashMap<String, Vec<String>> = HashMap::new();
    for m in received {
        groups
            .entry(m.group_id.clone().expect("a FIFO message has a group"))
            .or_default()
            .push(m.attributes[HEADER_IDEMPOTENCY_KEY].clone());
    }
    groups
}

/// Each key's changes, in log order, by key token.
fn sent_by_key(batch: &[Change]) -> HashMap<String, Vec<String>> {
    let mut keys: HashMap<String, Vec<String>> = HashMap::new();
    for c in batch {
        keys.entry(key_token(c)).or_default().push(id(c));
    }
    keys
}

/// Redeliver `batch` the way the worker's retry path would: only the changes that failed, in
/// order, until every one is `Ok`. Every failure on the way is `Retryable`.
async fn redeliver_until_ok(sink: &SqsSink, batch: &[Change], mut outcome: BatchOutcome) {
    let deadline = Instant::now() + Duration::from_secs(60);
    let mut pending: Vec<Change> = batch
        .iter()
        .zip(&outcome)
        .filter(|(_, o)| o.is_err())
        .map(|(c, _)| c.clone())
        .collect();
    while !pending.is_empty() {
        assert!(Instant::now() < deadline, "still failing: {outcome:?}");
        for o in &outcome {
            if let Err(e) = o {
                assert_eq!(e.class, ErrorClass::Retryable, "{}", e.message);
            }
        }
        outcome = sink.deliver(&pending).await;
        pending = pending
            .into_iter()
            .zip(&outcome)
            .filter(|(_, o)| o.is_err())
            .map(|(c, _)| c)
            .collect();
        if !pending.is_empty() {
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }
}

/// The size of a received message as AWS counts it: the body plus each attribute's name, type
/// (`String`) and value.
fn aws_size(m: &Received) -> usize {
    m.body.len()
        + m.attributes
            .iter()
            .map(|(k, v)| k.len() + "String".len() + v.len())
            .sum::<usize>()
}

/// A change whose text column holds `n` bytes (single-digit `lsn` and `key`, so the body width
/// depends on `n` alone).
fn with_text(lsn: u64, key: i64, n: usize) -> Change {
    let mut c = change("src", lsn, key);
    c.after = Some(Row(vec![Value::Int(key), Value::Text("x".repeat(n))]));
    c
}

/// The limit test: a message of exactly `limit` bytes is sent, one a byte over it, whose body
/// alone fits, is `Fatal` before sending, and a third change is unaffected.
async fn assert_size_limit(
    sink: &(impl Sink + ?Sized),
    moto: &MotoContainer,
    target: &str,
    limit: usize,
) {
    // A probe measures the attributes (and the empty-text body) as the service stores them.
    assert_all_ok(&sink.deliver(&[with_text(1, 1, 0)]).await);
    let probe = read_all(&moto.endpoint(), target).await;
    assert_eq!(probe.len(), 1);
    let base = aws_size(&probe[0]);

    let exact = with_text(2, 2, limit - base);
    let over = with_text(3, 3, limit - base + 1);
    assert!(serde_json::to_vec(&ChangeV1::new(&over)).unwrap().len() < limit);
    let batch = vec![exact, over, change("src", 4, 4)];
    let outcome = sink.deliver(&batch).await;
    assert!(outcome[0].is_ok(), "{:?}", outcome[0]);
    let e = outcome[1].as_ref().unwrap_err();
    assert_eq!(e.class, ErrorClass::Fatal);
    assert!(
        e.message.contains(&(limit + 1).to_string())
            && e.message.contains("max_message_bytes")
            && e.message.contains(&limit.to_string()),
        "{}",
        e.message
    );
    assert!(outcome[2].is_ok());
    let received = read_all(&moto.endpoint(), target).await;
    let mut got = ids(&received);
    got.sort();
    let mut sent = vec![id(&batch[0]), id(&batch[2])];
    sent.sort();
    assert_eq!(got, sent);
    let exact_msg = received
        .iter()
        .find(|m| m.attributes[HEADER_IDEMPOTENCY_KEY] == id(&batch[0]))
        .unwrap();
    assert_eq!(aws_size(exact_msg), limit);
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn conformance() {
    let (moto, url) = moto_with_queue("conf.fifo", FIFO).await;
    let sink = sink(&moto, &url, json!({}));
    run_all(
        &sink,
        SqsSinkFactory::default().capabilities(),
        sample_changes(),
    )
    .await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn record_shape() {
    let (moto, url) = moto_with_queue("shape.fifo", FIFO).await;
    let sink = sink(&moto, &url, json!({}));
    let batch = sample_changes();
    let offsets: Vec<u64> = (0..batch.len() as u64).map(|i| 100 + i).collect();
    let delivery = Delivery {
        pipeline: "p",
        partition: 2,
        epoch: 7,
        offsets: &offsets,
        fence: &AlwaysValid,
    };
    assert_all_ok(&sink.deliver_fenced(&batch, delivery).await);

    let received = read_all(&moto.endpoint(), &url).await;
    assert_eq!(received.len(), batch.len());
    for (c, offset) in batch.iter().zip(&offsets) {
        let m = received
            .iter()
            .find(|m| m.attributes.get(HEADER_IDEMPOTENCY_KEY) == Some(&id(c)))
            .expect("message of the change");
        // The body is the Kafka value, byte for byte.
        assert_eq!(
            m.body.as_bytes(),
            serde_json::to_vec(&ChangeV1::with_offset(c, Some(*offset))).unwrap()
        );
        let op = serde_json::to_value(c.op).unwrap();
        let expected: BTreeMap<String, String> = [
            (HEADER_IDEMPOTENCY_KEY, id(c)),
            (HEADER_OP, op.as_str().unwrap().to_owned()),
            (HEADER_SOURCE, "src".into()),
            (HEADER_PAYLOAD_VERSION, "1".into()),
            (HEADER_PIPELINE, "p".into()),
            (HEADER_PARTITION, "2".into()),
            (HEADER_EPOCH, "7".into()),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_owned(), v))
        .collect();
        assert_eq!(m.attributes, expected);
        assert_eq!(m.group_id.as_deref(), Some(key_token(c).as_str()));
        assert_eq!(m.dedup_id.as_deref(), Some(id(c).as_str()));
    }
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn per_key_order_in_fifo_group() {
    let (moto, url) = moto_with_queue("order.fifo", FIFO).await;
    let sink = sink(&moto, &url, json!({}));
    let batch: Vec<Change> = (0..1_000u64)
        .map(|i| change("src", i + 1, (i % 20) as i64))
        .collect();
    let started = Instant::now();
    assert_all_ok(&sink.deliver(&batch).await);
    eprintln!("1000 changes over 20 keys in {:?}", started.elapsed());
    let received = read_all(&moto.endpoint(), &url).await;
    assert_eq!(received.len(), batch.len());
    let groups = by_group(&received);
    assert_eq!(groups.len(), 20);
    assert_eq!(groups, sent_by_key(&batch));
}

/// The wave cost: one key's changes go one request at a time.
#[tokio::test]
#[ignore = "needs Docker"]
async fn hot_key_batch_is_delivered_in_order() {
    let (moto, url) = moto_with_queue("hot.fifo", FIFO).await;
    let sink = sink(&moto, &url, json!({}));
    let batch: Vec<Change> = (0..200u64).map(|i| change("src", i + 1, 7)).collect();
    let started = Instant::now();
    assert_all_ok(&sink.deliver(&batch).await);
    eprintln!("hot key: 200 changes of one key in {:?}", started.elapsed());
    let received = read_all(&moto.endpoint(), &url).await;
    assert_eq!(ids(&received), batch.iter().map(id).collect::<Vec<_>>());
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn standard_queue_delivers_all() {
    let (moto, url) = moto_with_queue("standard", STANDARD).await;
    let sink = sink(&moto, &url, json!({}));
    let batch: Vec<Change> = (0..50u64)
        .map(|i| change("src", i + 1, (i % 5) as i64))
        .collect();
    assert_all_ok(&sink.deliver(&batch).await);
    let received = read_all(&moto.endpoint(), &url).await;
    let mut got = ids(&received);
    let mut sent: Vec<String> = batch.iter().map(id).collect();
    got.sort();
    sent.sort();
    assert_eq!(got, sent);
    for m in &received {
        assert_eq!(m.group_id, None);
        assert_eq!(m.dedup_id, None);
    }
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn route_queue_url_per_table() {
    let moto = MotoContainer::start().await;
    let orders = create_queue(&moto.endpoint(), "orders.fifo", FIFO).await;
    let users = create_queue(&moto.endpoint(), "users.fifo", FIFO).await;
    let sink = sink(&moto, &orders, json!({}));
    let batch: Vec<Change> = (0..20u64)
        .map(|i| {
            let mut c = change("src", i + 1, (i % 4) as i64);
            if i % 2 == 1 {
                c.table = "users".into();
                routed(&mut c, &[("queue_url", RouteValue::Text(users.clone()))]);
            }
            c
        })
        .collect();
    assert_all_ok(&sink.deliver(&batch).await);
    let in_orders = read_all(&moto.endpoint(), &orders).await;
    let in_users = read_all(&moto.endpoint(), &users).await;
    let sent = |table: &str| -> Vec<Change> {
        batch.iter().filter(|c| c.table == table).cloned().collect()
    };
    assert_eq!(by_group(&in_orders), sent_by_key(&sent("t")));
    assert_eq!(by_group(&in_users), sent_by_key(&sent("users")));
}

/// Review Focus 3: a route that adds attributes past the cap of 10, or an `aws.` name, fails that
/// change alone, before sending (moto would accept both); the rest of the batch is delivered.
#[tokio::test]
#[ignore = "needs Docker"]
async fn attribute_cap_is_fatal_alone() {
    let (moto, url) = moto_with_queue("attrs.fifo", FIFO).await;
    let sink = sink(&moto, &url, json!({}));
    let mut batch: Vec<Change> = (0..6u64).map(|i| change("src", i + 1, i as i64)).collect();
    // Four walle attributes plus seven: eleven.
    let seven: Vec<(String, String)> = (0..7).map(|i| (format!("a{i}"), "v".into())).collect();
    let seven: Vec<(&str, &str)> = seven
        .iter()
        .map(|(k, v)| (k.as_str(), v.as_str()))
        .collect();
    routed(&mut batch[1], &[("attributes", attributes(&seven))]);
    routed(
        &mut batch[3],
        &[("attributes", attributes(&[("aws.x", "v")]))],
    );
    // Six route attributes fit, and arrive.
    routed(&mut batch[4], &[("attributes", attributes(&seven[..6]))]);
    let outcome = sink.deliver(&batch).await;
    for (i, o) in outcome.iter().enumerate() {
        if i == 1 || i == 3 {
            let e = o.as_ref().unwrap_err();
            assert_eq!(e.class, ErrorClass::Fatal, "{i}");
            assert!(e.message.contains("attribute"), "{}", e.message);
        } else {
            assert!(o.is_ok(), "{i}: {o:?}");
        }
    }
    let received = read_all(&moto.endpoint(), &url).await;
    let mut got = ids(&received);
    got.sort();
    let mut sent: Vec<String> = [0, 2, 4, 5].iter().map(|&i| id(&batch[i])).collect();
    sent.sort();
    assert_eq!(got, sent);
    let with_six = received
        .iter()
        .find(|m| m.attributes[HEADER_IDEMPOTENCY_KEY] == id(&batch[4]))
        .unwrap();
    assert_eq!(with_six.attributes.len(), 10);
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn oversize_change_is_fatal_alone() {
    let (moto, url) = moto_with_queue("big.fifo", FIFO).await;
    let sink = sink(&moto, &url, json!({ "max_message_bytes": 2048 }));
    assert_size_limit(&sink, &moto, &url, 2048).await;
}

/// Review Focus 1: U+FFFE, U+FFFF and a NUL in a text column are delivered (escaped in the body),
/// not dead-parked.
#[tokio::test]
#[ignore = "needs Docker"]
async fn noncharacter_text_is_delivered() {
    let (moto, url) = moto_with_queue("text.fifo", FIFO).await;
    let sink = sink(&moto, &url, json!({}));
    let mut c = change("src", 1, 1);
    c.after = Some(Row(vec![
        Value::Int(1),
        Value::Text("a\u{FFFE}b\u{FFFF}c\u{0}d".into()),
    ]));
    assert_all_ok(&sink.deliver(std::slice::from_ref(&c)).await);
    let received = read_all(&moto.endpoint(), &url).await;
    assert_eq!(received.len(), 1);
    let body = &received[0].body;
    assert!(
        body.contains("\\ufffe") && body.contains("\\uffff"),
        "{body}"
    );
    let parsed: Json = serde_json::from_str(body).unwrap();
    assert_eq!(parsed, serde_json::to_value(ChangeV1::new(&c)).unwrap());
}

/// Review Focus 2: a FIFO delivery whose requests time out (1 ms) may or may not have been stored;
/// redelivered with a normal timeout, each change is in the queue once, in per-key order.
#[tokio::test]
#[ignore = "needs Docker"]
async fn fifo_timeout_then_redelivery_stores_one_copy_in_order() {
    let (moto, url) = moto_with_queue("timeout.fifo", FIFO).await;
    let hasty = sink(&moto, &url, json!({ "request_timeout_ms": 1 }));
    let batch: Vec<Change> = (0..40u64)
        .map(|i| change("src", i + 1, (i % 4) as i64))
        .collect();
    let first = hasty.deliver(&batch).await;
    let ok = first.iter().filter(|o| o.is_ok()).count();
    eprintln!(
        "1 ms timeout: {ok} of {} Ok in the first deliver",
        batch.len()
    );
    for o in &first {
        if let Err(e) = o {
            assert_eq!(e.class, ErrorClass::Retryable, "{}", e.message);
        }
    }
    let patient = sink(&moto, &url, json!({}));
    redeliver_until_ok(&patient, &batch, first).await;
    let received = read_all(&moto.endpoint(), &url).await;
    assert_eq!(received.len(), batch.len(), "each change stored once");
    assert_eq!(by_group(&received), sent_by_key(&batch));
}

/// Review Focus 2, the dedup itself: a FIFO batch delivered and stored, then delivered again
/// within SQS's 5-minute window (a redelivery after a lost ack), is stored once, in per-key order.
#[tokio::test]
#[ignore = "needs Docker"]
async fn fifo_redelivery_within_window_stores_one_copy() {
    let (moto, url) = moto_with_queue("redeliver.fifo", FIFO).await;
    let sink = sink(&moto, &url, json!({}));
    let batch: Vec<Change> = (0..40u64)
        .map(|i| change("src", i + 1, (i % 4) as i64))
        .collect();
    assert_all_ok(&sink.deliver(&batch).await);
    assert_all_ok(&sink.deliver(&batch).await);
    let received = read_all(&moto.endpoint(), &url).await;
    assert_eq!(received.len(), batch.len(), "each change stored once");
    assert_eq!(by_group(&received), sent_by_key(&batch));
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn missing_queue_is_retryable_then_recovers() {
    let moto = MotoContainer::start().await;
    let url = format!("{}/123456789012/later.fifo", moto.endpoint());
    let sink = sink(&moto, &url, json!({}));
    let batch: Vec<Change> = (0..5u64)
        .map(|i| change("src", i + 1, (i % 2) as i64))
        .collect();
    let outcome = sink.deliver(&batch).await;
    for o in &outcome {
        assert_eq!(
            o.as_ref().unwrap_err().class,
            ErrorClass::Retryable,
            "{o:?}"
        );
    }
    let created = create_queue(&moto.endpoint(), "later.fifo", FIFO).await;
    assert_eq!(created, url);
    redeliver_until_ok(&sink, &batch, outcome).await;
    let received = read_all(&moto.endpoint(), &url).await;
    assert_eq!(by_group(&received), sent_by_key(&batch));
}

/// Valid for its first four checks. Of the first wave's three requests (10, 10, 5 entries), the
/// wave checks the fence as it launches each (three checks), and a request checks it again once
/// it holds a permit: the fourth check is the first request's, so only it is sent.
struct LostAfterFirstCheck(AtomicUsize);

impl DeliveryFence for LostAfterFirstCheck {
    fn is_valid(&self) -> bool {
        self.0.fetch_add(1, Ordering::SeqCst) < 4
    }
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn fence_lost_mid_batch_sends_nothing_more() {
    let (moto, url) = moto_with_queue("fence.fifo", FIFO).await;
    let sink = sink(&moto, &url, json!({}));
    // One wave of 25 keys: three requests (10, 10, 5), then a second wave.
    let batch: Vec<Change> = (0..30u64)
        .map(|i| change("src", i + 1, (i % 25) as i64))
        .collect();
    let offsets: Vec<u64> = (0..batch.len() as u64).collect();
    let fence = LostAfterFirstCheck(AtomicUsize::new(0));
    let delivery = Delivery {
        pipeline: "p",
        partition: 0,
        epoch: 1,
        offsets: &offsets,
        fence: &fence,
    };
    let outcome = sink.deliver_fenced(&batch, delivery).await;
    let delivered: Vec<String> = batch
        .iter()
        .zip(&outcome)
        .filter(|(_, o)| o.is_ok())
        .map(|(c, _)| id(c))
        .collect();
    assert_eq!(delivered.len(), 10, "only the first request went out");
    for o in outcome.iter().filter(|o| o.is_err()) {
        let e = o.as_ref().unwrap_err();
        assert_eq!(e.class, ErrorClass::Retryable);
        assert_eq!(e.message, FENCE_LOST_NOT_SENT);
    }
    let received = read_all(&moto.endpoint(), &url).await;
    assert!(received.len() <= 10, "{}", received.len());
    let mut got = ids(&received);
    let mut want = delivered;
    got.sort();
    want.sort();
    assert_eq!(got, want);
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn traceparent_inside_sampled_span() {
    use tracing::Instrument as _;

    let moto = MotoContainer::start().await;
    let traced_url = create_queue(&moto.endpoint(), "traced.fifo", FIFO).await;
    let plain_url = create_queue(&moto.endpoint(), "plain.fifo", FIFO).await;
    let capture = walle_telemetry::testing::TraceCapture::new(1.0);
    let _guard = tracing::subscriber::set_default(capture.subscriber());

    let trace = "0af7651916cd43dd8448eb211c80319c";
    let traceparent = format!("00-{trace}-b7ad6b7169203331-01");
    let span = walle_telemetry::trace::deliver_span(&[&traceparent]);
    let traced = sink(&moto, &traced_url, json!({}));
    assert_all_ok(
        &traced
            .deliver(&[change("src", 1, 1)])
            .instrument(span)
            .await,
    );

    let received = read_all(&moto.endpoint(), &traced_url).await;
    assert_eq!(received.len(), 1);
    let header = received[0].attributes[HEADER_TRACEPARENT].clone();
    // The delivery span continues the change's trace with a span of its own.
    let parts: Vec<&str> = header.split('-').collect();
    assert_eq!(parts.len(), 4, "{header}");
    assert_eq!(
        (parts[0], parts[1], parts[3]),
        ("00", trace, "01"),
        "{header}"
    );
    assert!(
        parts[2].len() == 16 && parts[2].bytes().all(|b| b.is_ascii_hexdigit()),
        "{header}"
    );
    assert_ne!(parts[2], "b7ad6b7169203331", "{header}");

    // Outside any sampled span, no attribute.
    let plain = sink(&moto, &plain_url, json!({}));
    assert_all_ok(&plain.deliver(&[change("src", 2, 2)]).await);
    let received = read_all(&moto.endpoint(), &plain_url).await;
    assert_eq!(received.len(), 1);
    assert!(!received[0].attributes.contains_key(HEADER_TRACEPARENT));
}

#[test]
fn factory_builds_from_json() {
    let sink = SqsSinkFactory::default()
        .build(json!({
            "queue_url": "http://127.0.0.1:1/123456789012/q.fifo",
            "region": REGION,
        }))
        .expect("built without a network");
    assert_eq!(sink.kind(), "sqs");
}
