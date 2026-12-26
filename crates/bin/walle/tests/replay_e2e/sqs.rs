//! A replay into an SQS FIFO queue (moto), which drops a message whose deduplication id it has seen
//! within five minutes.

use walle_sink_aws::testing::{QueueOpts, create_queue, read_all};
use walle_testkit::moto::{MotoContainer, REGION};

use super::*;

/// Moto's test credentials, and no lookup of instance metadata.
const ENV: &[(&str, &str)] = &[
    ("AWS_ACCESS_KEY_ID", MotoContainer::ACCESS_KEY),
    ("AWS_SECRET_ACCESS_KEY", MotoContainer::SECRET_KEY),
    ("AWS_EC2_METADATA_DISABLED", "true"),
];

/// Sends `body` as anybody else would, with a deduplication id of its own choice.
async fn send(endpoint: &str, queue: &str, group: &str, dedup: &str, body: &str) {
    let message = serde_json::json!({
        "QueueUrl": queue,
        "MessageBody": body,
        "MessageGroupId": group,
        "MessageDeduplicationId": dedup,
    });
    // As the SDK signs it; moto takes the service and region from it and checks nothing.
    let credential = format!("AWS4-HMAC-SHA256 Credential=test/20260101/{REGION}/sqs/aws4_request");
    let client = reqwest::Client::builder().no_proxy().build();
    let request = (client.expect("a client").post(endpoint))
        .header("content-type", "application/x-amz-json-1.0")
        .header("x-amz-target", "AmazonSQS.SendMessage")
        .header("authorization", credential);
    let answer = request
        .body(message.to_string())
        .send()
        .await
        .expect("moto");
    let status = answer.status();
    let text = answer.text().await.expect("a body");
    assert!(status.is_success(), "{status}: {text}");
}

/// The replay starts right after live delivery of the same changes. Every one of them is in the
/// queue twice then, under two deduplication ids, live first. A message with the id of a live one
/// is dropped, so the queue does remember them.
#[tokio::test]
#[ignore = "needs Docker"]
async fn e2e_sqs_fifo_replay_not_deduplicated() {
    const ROWS: i64 = 20;
    let _slot = heavy_slot();
    let moto = MotoContainer::start().await;
    let fifo = QueueOpts {
        fifo: true,
        max_message_size: None,
    };
    let queue = create_queue(&moto.endpoint(), "changes.fifo", fifo).await;
    let h = Harness::with(Setup {
        sink: Some(format!(
            r#"{{ kind: sqs, config: {{ queue_url: "{queue}", endpoint_url: "{}", region: {REGION} }} }}"#,
            moto.endpoint()
        )),
        env: ENV,
        ..Setup::new(Mode::Single)
    })
    .await;
    let mut walle = h.start().await;
    let started = Instant::now();
    h.insert(1..=ROWS).await;
    exec(&h.src, "update items set v = 1").await;
    let all = 2 * ROWS as u64;
    let deadline = Instant::now() + WAIT;
    while h.everything().await.iter().map(|r| r.to.0).sum::<u64>() < all {
        assert!(Instant::now() < deadline, "the log does not get them");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    h.live_settled().await;
    let id = h.replay(None, h.everything().await, 1000).await;
    let replay = h.completed(&id, &mut walle).await;
    assert_eq!(replay.counters.delivered, all);

    // Moto forgets a message that was deleted, so nothing has been read until here.
    let entry = &h
        .log
        .read(replay.ranges[0].partition, Offset(0), 1)
        .await
        .expect("the log")[0];
    let seen = walle_core::payload::hex(&entry.change.idempotency_key());
    send(&moto.endpoint(), &queue, "control", &seen, "again").await;
    send(&moto.endpoint(), &queue, "control", "another", "new").await;
    let (control, messages): (Vec<_>, Vec<_>) = (read_all(&moto.endpoint(), &queue).await)
        .into_iter()
        .partition(|m| m.group_id.as_deref() == Some("control"));
    let control: Vec<&str> = control.iter().map(|m| m.body.as_str()).collect();
    assert_eq!(control, ["new"], "the queue drops what it has seen");
    assert!(
        started.elapsed() < Duration::from_secs(300),
        "too slow: the queue may have forgotten the live ones before the replay"
    );

    // Per change, by its live key: the messages in the order of the queue.
    let mut changes: BTreeMap<String, Vec<(bool, String)>> = BTreeMap::new();
    for message in &messages {
        let change: Json = serde_json::from_str(&message.body).expect("a change");
        let key = change["idempotency_key"].as_str().expect("a key");
        let of = change["replay"]["of"].as_str();
        let dedup = message.dedup_id.clone().expect("an id");
        assert_eq!(dedup, key);
        let marked = message.attributes.get("walle-replay-id");
        assert_eq!(marked, of.map(|_| &id.0), "{change}");
        assert_eq!(message.attributes.contains_key("walle-epoch"), of.is_none());
        let entry = changes.entry(of.unwrap_or(key).to_owned()).or_default();
        entry.push((of.is_some(), dedup));
    }
    assert_eq!(changes.len() as u64, all);
    for (key, messages) in &changes {
        let [(false, live), (true, replayed)] = &messages[..] else {
            panic!("not live, then replayed: {messages:?}");
        };
        assert_eq!(live, key);
        assert_ne!(replayed, live);
    }
    walle.terminate().await;
}
