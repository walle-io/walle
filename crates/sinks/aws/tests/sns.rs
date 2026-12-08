//! `SnsSink` against moto (Docker). Run with `cargo test -p walle-sink-aws --test sns --
//! --ignored`. One moto container per test; each test creates its topic and a queue subscribed
//! to it with raw message delivery, and reads what was published through that queue.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::{Duration, Instant};

use serde_json::{Value as Json, json};
use walle_core::group_key::key_token;
use walle_core::payload::{
    ChangeV1, HEADER_EPOCH, HEADER_IDEMPOTENCY_KEY, HEADER_OP, HEADER_PARTITION,
    HEADER_PAYLOAD_VERSION, HEADER_PIPELINE, HEADER_SOURCE, hex,
};
use walle_core::sink::{
    AlwaysValid, BatchOutcome, Delivery, ErrorClass, Sink, SinkError, SinkFactory,
};
use walle_core::{Change, Route, RouteValue, Row, Value};
use walle_sink_aws::testing::{Received, create_topic_with_queue, read_all};
use walle_sink_aws::{SnsConfig, SnsSink, SnsSinkFactory};
use walle_telemetry::SinkRequestMetrics;
use walle_telemetry::testing::MetricsCapture;
use walle_testkit::change;
use walle_testkit::moto::{MotoContainer, REGION};
use walle_testkit::sink_conformance::{run_all, sample_changes};

/// A sink for `topic_arn` on `moto`, with extra config fields merged in.
fn sink(moto: &MotoContainer, topic_arn: &str, extra: Json) -> SnsSink {
    let mut config = json!({
        "topic_arn": topic_arn,
        "endpoint_url": moto.endpoint(),
        "region": REGION,
    });
    for (k, v) in extra.as_object().cloned().unwrap_or_default() {
        config[k] = v;
    }
    SnsSink::with_static_credentials(
        SnsConfig::from_value(config).unwrap(),
        SinkRequestMetrics::new(&MetricsCapture::new().meter()),
        MotoContainer::ACCESS_KEY,
        MotoContainer::SECRET_KEY,
    )
    .unwrap()
}

/// A moto container with one topic and a raw-delivery queue behind it.
async fn moto_with_topic(name: &str, fifo: bool) -> (MotoContainer, String, String) {
    let moto = MotoContainer::start().await;
    let (topic, queue) = create_topic_with_queue(&moto.endpoint(), name, fifo).await;
    (moto, topic, queue)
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
async fn redeliver_until_ok(sink: &SnsSink, batch: &[Change], mut outcome: BatchOutcome) {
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
    let (moto, topic, _queue) = moto_with_topic("conf", true).await;
    let sink = sink(&moto, &topic, json!({}));
    run_all(
        &sink,
        SnsSinkFactory::default().capabilities(),
        sample_changes(),
    )
    .await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn record_shape_through_raw_sqs_subscription() {
    let (moto, topic, queue) = moto_with_topic("shape", true).await;
    let sink = sink(&moto, &topic, json!({}));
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

    let received = read_all(&moto.endpoint(), &queue).await;
    assert_eq!(received.len(), batch.len());
    for (c, offset) in batch.iter().zip(&offsets) {
        let m = received
            .iter()
            .find(|m| m.attributes.get(HEADER_IDEMPOTENCY_KEY) == Some(&id(c)))
            .expect("message of the change");
        // The body is the Kafka value, byte for byte (raw delivery adds no envelope).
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
    }
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn per_key_order_fifo_topic_to_fifo_queue() {
    let (moto, topic, queue) = moto_with_topic("order", true).await;
    let sink = sink(&moto, &topic, json!({}));
    let batch: Vec<Change> = (0..200u64)
        .map(|i| change("src", i + 1, (i % 10) as i64))
        .collect();
    let started = Instant::now();
    assert_all_ok(&sink.deliver(&batch).await);
    eprintln!("200 changes over 10 keys in {:?}", started.elapsed());
    let received = read_all(&moto.endpoint(), &queue).await;
    assert_eq!(received.len(), batch.len());
    let groups = by_group(&received);
    assert_eq!(groups.len(), 10);
    assert_eq!(groups, sent_by_key(&batch));
}

/// A message above the SNS limit (body plus attributes over 262,144 bytes) is `Fatal` before it
/// is sent, even when the body alone fits; one of exactly 262,144 bytes is delivered.
#[tokio::test]
#[ignore = "needs Docker"]
async fn oversize_change_is_fatal_alone() {
    let (moto, topic, queue) = moto_with_topic("big", true).await;
    // The default limit is the SNS maximum.
    let sink = sink(&moto, &topic, json!({}));
    assert_size_limit(&sink, &moto, &queue, 262_144).await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn missing_topic_is_retryable() {
    let moto = MotoContainer::start().await;
    let topic = "arn:aws:sns:us-east-1:123456789012:later.fifo";
    let sink = sink(&moto, topic, json!({}));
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
    // The topic appears (with its queue): the redelivery lands, in order.
    let (created, queue) = create_topic_with_queue(&moto.endpoint(), "later", true).await;
    assert_eq!(created, topic);
    redeliver_until_ok(&sink, &batch, outcome).await;
    let received = read_all(&moto.endpoint(), &queue).await;
    assert_eq!(by_group(&received), sent_by_key(&batch));
}

/// Every message that reaches the subscriber has at most 10 attributes, the cap past which SNS
/// would drop the message: a change whose route attributes would make 11 is `Fatal` alone.
#[tokio::test]
#[ignore = "needs Docker"]
async fn attribute_cap_never_exceeds_ten() {
    let (moto, topic, queue) = moto_with_topic("attrs", true).await;
    let sink = sink(&moto, &topic, json!({}));
    let mut batch: Vec<Change> = (0..6u64).map(|i| change("src", i + 1, i as i64)).collect();
    let names: Vec<(String, String)> = (0..6).map(|i| (format!("a{i}"), "v".into())).collect();
    let pairs: Vec<(&str, &str)> = names
        .iter()
        .map(|(k, v)| (k.as_str(), v.as_str()))
        .collect();
    // A fenced delivery carries 7 walle attributes: 3 route attributes make 10, 4 make 11.
    routed(&mut batch[1], &[("attributes", attributes(&pairs[..4]))]);
    routed(
        &mut batch[3],
        &[("attributes", attributes(&[("aws.x", "v")]))],
    );
    routed(&mut batch[4], &[("attributes", attributes(&pairs[..3]))]);
    let offsets: Vec<u64> = (0..batch.len() as u64).collect();
    let delivery = Delivery {
        pipeline: "p",
        partition: 0,
        epoch: 1,
        offsets: &offsets,
        fence: &AlwaysValid,
    };
    let outcome = sink.deliver_fenced(&batch, delivery).await;
    for (i, o) in outcome.iter().enumerate() {
        if i == 1 || i == 3 {
            let e = o.as_ref().unwrap_err();
            assert_eq!(e.class, ErrorClass::Fatal, "{i}");
            assert!(e.message.contains("attribute"), "{}", e.message);
        } else {
            assert!(o.is_ok(), "{i}: {o:?}");
        }
    }
    let received = read_all(&moto.endpoint(), &queue).await;
    let mut got = ids(&received);
    got.sort();
    let mut sent: Vec<String> = [0, 2, 4, 5].iter().map(|&i| id(&batch[i])).collect();
    sent.sort();
    assert_eq!(got, sent);
    for m in &received {
        assert!(m.attributes.len() <= 10, "{:?}", m.attributes);
    }
    let with_three = received
        .iter()
        .find(|m| m.attributes[HEADER_IDEMPOTENCY_KEY] == id(&batch[4]))
        .unwrap();
    assert_eq!(with_three.attributes.len(), 10);
}

#[test]
fn factory_builds_from_json() {
    let sink = SnsSinkFactory::default()
        .build(json!({"topic_arn": "arn:aws:sns:us-east-1:123456789012:t.fifo"}))
        .expect("built without a network");
    assert_eq!(sink.kind(), "sns");
}
