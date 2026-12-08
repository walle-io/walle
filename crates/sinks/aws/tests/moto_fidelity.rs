//! Moto fidelity check: the behaviours of SQS and SNS the later suites rely on, run against the
//! real AWS SDK and a moto container. Each test starts its own container (Docker needed:
//! `cargo test -p walle-sink-aws -- --ignored`).

use std::time::Duration;

use aws_sdk_sns::types::PublishBatchRequestEntry;
use aws_sdk_sqs::types::{MessageAttributeValue, QueueAttributeName, SendMessageBatchRequestEntry};
use walle_sink_aws::testing::static_sdk_config;
use walle_testkit::moto::MotoContainer;

struct Env {
    _moto: MotoContainer,
    sqs: aws_sdk_sqs::Client,
    sns: aws_sdk_sns::Client,
}

async fn env() -> Env {
    let moto = MotoContainer::start().await;
    let cfg = static_sdk_config(
        &moto.endpoint(),
        walle_testkit::moto::REGION,
        MotoContainer::ACCESS_KEY,
        MotoContainer::SECRET_KEY,
    )
    .await;
    Env {
        sqs: aws_sdk_sqs::Client::new(&cfg),
        sns: aws_sdk_sns::Client::new(&cfg),
        _moto: moto,
    }
}

fn sqs_attr(value: &str) -> MessageAttributeValue {
    MessageAttributeValue::builder()
        .data_type("String")
        .string_value(value)
        .build()
        .unwrap()
}

fn sqs_entry(
    id: &str,
    body: &str,
    group: Option<&str>,
    dedup: Option<&str>,
) -> SendMessageBatchRequestEntry {
    let mut b = SendMessageBatchRequestEntry::builder()
        .id(id)
        .message_body(body);
    if let Some(g) = group {
        b = b.message_group_id(g);
    }
    if let Some(d) = dedup {
        b = b.message_deduplication_id(d);
    }
    b.build().unwrap()
}

async fn create_fifo_queue(sqs: &aws_sdk_sqs::Client, name: &str) -> (String, String) {
    let url = sqs
        .create_queue()
        .queue_name(name)
        .attributes(QueueAttributeName::FifoQueue, "true")
        .attributes(QueueAttributeName::ContentBasedDeduplication, "false")
        .send()
        .await
        .expect("create fifo queue")
        .queue_url
        .unwrap();
    let arn = queue_arn(sqs, &url).await;
    (url, arn)
}

async fn queue_arn(sqs: &aws_sdk_sqs::Client, url: &str) -> String {
    sqs.get_queue_attributes()
        .queue_url(url)
        .attribute_names(QueueAttributeName::QueueArn)
        .send()
        .await
        .expect("queue attributes")
        .attributes
        .unwrap()
        .remove(&QueueAttributeName::QueueArn)
        .unwrap()
}

/// Receive and delete until the queue stays empty for a few polls.
async fn drain(sqs: &aws_sdk_sqs::Client, url: &str) -> Vec<aws_sdk_sqs::types::Message> {
    let mut all = Vec::new();
    let mut empty = 0;
    while empty < 3 {
        let r = sqs
            .receive_message()
            .queue_url(url)
            .max_number_of_messages(10)
            .message_attribute_names("All")
            .wait_time_seconds(0)
            .send()
            .await
            .expect("receive");
        let msgs = r.messages.unwrap_or_default();
        if msgs.is_empty() {
            empty += 1;
            tokio::time::sleep(Duration::from_millis(100)).await;
            continue;
        }
        empty = 0;
        for m in msgs {
            sqs.delete_message()
                .queue_url(url)
                .receipt_handle(m.receipt_handle.clone().unwrap())
                .send()
                .await
                .expect("delete");
            all.push(m);
        }
    }
    all
}

/// Point 1: a FIFO `SendMessageBatch` with a repeated `MessageDeduplicationId` stores one message.
#[tokio::test]
#[ignore = "needs docker"]
async fn fifo_batch_repeated_dedup_id_stores_one() {
    let e = env().await;
    let (url, _) = create_fifo_queue(&e.sqs, "dedup.fifo").await;
    let r = e
        .sqs
        .send_message_batch()
        .queue_url(&url)
        .entries(sqs_entry("0", "a", Some("g"), Some("same")))
        .entries(sqs_entry("1", "b", Some("g"), Some("same")))
        .send()
        .await
        .expect("send batch");
    assert_eq!(r.successful.len(), 2, "{r:?}");
    assert!(r.failed().is_empty(), "{r:?}");
    let got = drain(&e.sqs, &url).await;
    assert_eq!(got.len(), 1, "{got:?}");
    assert_eq!(got[0].body(), Some("a"));
}

/// Point 2: a FIFO queue returns the messages of one group in send order.
#[tokio::test]
#[ignore = "needs docker"]
async fn fifo_group_keeps_send_order() {
    let e = env().await;
    let (url, _) = create_fifo_queue(&e.sqs, "order.fifo").await;
    let mut n = 0;
    for _ in 0..3 {
        let mut b = e.sqs.send_message_batch().queue_url(&url);
        for i in 0..5 {
            b = b.entries(sqs_entry(
                &i.to_string(),
                &format!("m{n}"),
                Some("g"),
                Some(&format!("d{n}")),
            ));
            n += 1;
        }
        let r = b.send().await.expect("send batch");
        assert!(r.failed().is_empty(), "{r:?}");
    }
    let got: Vec<String> = drain(&e.sqs, &url)
        .await
        .into_iter()
        .map(|m| m.body.unwrap())
        .collect();
    let want: Vec<String> = (0..15).map(|i| format!("m{i}")).collect();
    assert_eq!(got, want);
}

/// Point 3, the emulator gap: real SQS returns an entry naming an attribute `aws.x` in `Failed`
/// with `SenderFault: true`; moto accepts it (and every other bad attribute name, empty value or
/// control character, see the probe in the task report). This test pins moto's behaviour so no
/// suite relies on server-side per-entry rejection: walle's own local checks reject such
/// entries before anything is sent, and the mapping of per-entry `Failed` is tested against
/// canned wire responses (`wire_tests` in the crate).
#[tokio::test]
#[ignore = "needs docker"]
async fn moto_accepts_reserved_attribute_names() {
    let e = env().await;
    let url = e
        .sqs
        .create_queue()
        .queue_name("plain")
        .send()
        .await
        .unwrap()
        .queue_url
        .unwrap();
    let bad = SendMessageBatchRequestEntry::builder()
        .id("1")
        .message_body("bad")
        .message_attributes("aws.x", sqs_attr("v"))
        .build()
        .unwrap();
    let r = e
        .sqs
        .send_message_batch()
        .queue_url(&url)
        .entries(sqs_entry("0", "ok0", None, None))
        .entries(bad)
        .entries(sqs_entry("2", "ok2", None, None))
        .send()
        .await
        .expect("send batch");
    let ok: Vec<_> = r.successful.iter().map(|s| s.id.as_str()).collect();
    assert_eq!(ok, ["0", "1", "2"], "{r:?}");
    assert!(r.failed().is_empty(), "{r:?}");
}

/// Point 4, the emulator gap: real SQS rejects a body over `MaximumMessageSize` per request or
/// entry; moto fails the whole request with `InvalidParameterValue` (sender error). The size
/// check is local in walle, so no suite depends on either.
#[tokio::test]
#[ignore = "needs docker"]
async fn moto_fails_the_whole_request_for_an_oversized_body() {
    let e = env().await;
    let url = e
        .sqs
        .create_queue()
        .queue_name("small")
        .attributes(QueueAttributeName::MaximumMessageSize, "1024")
        .send()
        .await
        .unwrap()
        .queue_url
        .unwrap();
    let err = e
        .sqs
        .send_message_batch()
        .queue_url(&url)
        .entries(sqs_entry("0", "small", None, None))
        .entries(sqs_entry("1", &"x".repeat(2000), None, None))
        .send()
        .await
        .expect_err("the whole request fails");
    assert_eq!(
        aws_sdk_sqs::error::ProvideErrorMetadata::code(&err),
        Some("InvalidParameterValue"),
        "{err:?}"
    );
}

async fn fifo_topic_to_queue(e: &Env) -> (String, String) {
    let (url, arn) = create_fifo_queue(&e.sqs, "sub.fifo").await;
    let topic = e
        .sns
        .create_topic()
        .name("t.fifo")
        .attributes("FifoTopic", "true")
        .attributes("ContentBasedDeduplication", "false")
        .send()
        .await
        .expect("create topic")
        .topic_arn
        .unwrap();
    e.sns
        .subscribe()
        .topic_arn(&topic)
        .protocol("sqs")
        .endpoint(&arn)
        .attributes("RawMessageDelivery", "true")
        .send()
        .await
        .expect("subscribe");
    (topic, url)
}

fn sns_attr(value: &str) -> aws_sdk_sns::types::MessageAttributeValue {
    aws_sdk_sns::types::MessageAttributeValue::builder()
        .data_type("String")
        .string_value(value)
        .build()
        .unwrap()
}

fn sns_entry(id: &str, body: &str, dedup: &str) -> PublishBatchRequestEntry {
    PublishBatchRequestEntry::builder()
        .id(id)
        .message(body)
        .message_group_id("g")
        .message_deduplication_id(dedup)
        .message_attributes("walle-op", sns_attr("insert"))
        .message_attributes("team_id", sns_attr("7"))
        .build()
        .unwrap()
}

/// Point 5: SNS FIFO topic to SQS FIFO queue with `RawMessageDelivery: true` delivers the body
/// and the attributes unchanged.
#[tokio::test]
#[ignore = "needs docker"]
async fn sns_fifo_raw_delivery_keeps_body_and_attributes() {
    let e = env().await;
    let (topic, url) = fifo_topic_to_queue(&e).await;
    let body = r#"{"a":"\uffff","b":[1,2]}"#;
    let r = e
        .sns
        .publish_batch()
        .topic_arn(&topic)
        .publish_batch_request_entries(sns_entry("0", body, "d0"))
        .send()
        .await
        .expect("publish batch");
    assert!(r.failed().is_empty(), "{r:?}");
    let got = drain(&e.sqs, &url).await;
    assert_eq!(got.len(), 1, "{got:?}");
    assert_eq!(got[0].body(), Some(body));
    let attrs = got[0].message_attributes.as_ref().expect("attributes");
    assert_eq!(attrs["walle-op"].string_value(), Some("insert"));
    assert_eq!(attrs["walle-op"].data_type(), "String");
    assert_eq!(attrs["team_id"].string_value(), Some("7"));
}

/// Point 6: `PublishBatch` with a duplicate dedup id within the window publishes once (within one
/// request and across two).
#[tokio::test]
#[ignore = "needs docker"]
async fn sns_publish_batch_dedups_within_window() {
    let e = env().await;
    let (topic, url) = fifo_topic_to_queue(&e).await;
    let r = e
        .sns
        .publish_batch()
        .topic_arn(&topic)
        .publish_batch_request_entries(sns_entry("0", "one", "same"))
        .publish_batch_request_entries(sns_entry("1", "two", "same"))
        .send()
        .await
        .expect("publish batch");
    assert!(r.failed().is_empty(), "{r:?}");
    let r = e
        .sns
        .publish_batch()
        .topic_arn(&topic)
        .publish_batch_request_entries(sns_entry("0", "three", "same"))
        .send()
        .await
        .expect("publish batch");
    assert!(r.failed().is_empty(), "{r:?}");
    let got = drain(&e.sqs, &url).await;
    assert_eq!(got.len(), 1, "{got:?}");
    assert_eq!(got[0].body(), Some("one"));
}
