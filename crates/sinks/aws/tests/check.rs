//! `SinkFactory::check` (what `walle check --connect` runs) against moto (Docker). Run with
//! `cargo test -p walle-sink-aws --test check -- --ignored`. One moto container per test.

use std::time::Duration;

use serde_json::json;
use walle_core::preflight::{Finding, Severity};
use walle_core::sink::{DeliveryGuarantee, SinkCheck, SinkFactory};
use walle_sink_aws::testing::{
    QueueOpts, create_queue, create_topic_with_queue, static_sdk_config,
};
use walle_sink_aws::{SnsSinkFactory, SqsSinkFactory};
use walle_testkit::moto::{MotoContainer, REGION};

async fn run(factory: &dyn SinkFactory, config: serde_json::Value) -> Vec<Finding> {
    factory
        .check(SinkCheck {
            pipeline: "p1",
            delivery: DeliveryGuarantee::AtLeastOnce,
            config,
            routed_fields: &[],
            retry_max: Duration::from_secs(60),
        })
        .expect("the kind has a check")
        .await
}

async fn sqs_check(
    moto: &MotoContainer,
    queue_url: &str,
    extra: serde_json::Value,
) -> Vec<Finding> {
    let mut config = json!({
        "queue_url": queue_url,
        "endpoint_url": moto.endpoint(),
        "region": REGION,
    });
    for (k, v) in extra.as_object().cloned().unwrap_or_default() {
        config[k] = v;
    }
    let factory = SqsSinkFactory::default()
        .with_static_credentials(MotoContainer::ACCESS_KEY, MotoContainer::SECRET_KEY)
        .with_sts_endpoint(&moto.endpoint());
    run(&factory, config).await
}

async fn sns_check(moto: &MotoContainer, topic_arn: &str) -> Vec<Finding> {
    let factory = SnsSinkFactory::default()
        .with_static_credentials(MotoContainer::ACCESS_KEY, MotoContainer::SECRET_KEY)
        .with_sts_endpoint(&moto.endpoint());
    run(
        &factory,
        json!({
            "topic_arn": topic_arn,
            "endpoint_url": moto.endpoint(),
            "region": REGION,
        }),
    )
    .await
}

fn find<'a>(findings: &'a [Finding], check: &str) -> &'a Finding {
    let all: Vec<_> = findings.iter().filter(|f| f.check == check).collect();
    assert_eq!(all.len(), 1, "{check}: {findings:?}");
    all[0]
}

fn assert_connected(findings: &[Finding]) {
    let connect = find(findings, "connect");
    assert_eq!(connect.severity, Severity::Ok, "{connect:?}");
    assert!(connect.message.contains("region us-east-1"), "{connect:?}");
    assert!(findings.iter().all(|f| f.subject == "pipeline p1"));
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn sqs_check_reports_fifo_attributes() {
    let moto = MotoContainer::start().await;
    let queue = create_queue(
        &moto.endpoint(),
        "cdc.fifo",
        QueueOpts {
            fifo: true,
            max_message_size: Some(4096),
        },
    )
    .await;
    let findings = sqs_check(&moto, &queue, json!({"max_message_bytes": 2048})).await;
    assert_connected(&findings);
    // moto's STS names the caller.
    assert!(
        find(&findings, "connect").message.contains("identity arn:"),
        "{findings:?}"
    );
    let q = find(&findings, "queue");
    assert_eq!(q.severity, Severity::Ok, "{q:?}");
    for part in [
        "FIFO",
        "ContentBasedDeduplication false",
        "MaximumMessageSize 4096",
        "KmsMasterKeyId",
    ] {
        assert!(q.message.contains(part), "{part}: {}", q.message);
    }
    assert_eq!(find(&findings, "max_message_bytes").severity, Severity::Ok);
    assert_eq!(find(&findings, "order").severity, Severity::Ok);
    assert!(
        findings.iter().all(|f| f.severity == Severity::Ok),
        "{findings:?}"
    );
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn sqs_check_warns_standard_queue() {
    let moto = MotoContainer::start().await;
    let queue = create_queue(
        &moto.endpoint(),
        "cdc",
        QueueOpts {
            fifo: false,
            max_message_size: Some(2048),
        },
    )
    .await;
    // The default max_message_bytes (1 MiB) is above the queue's 2048.
    let findings = sqs_check(&moto, &queue, json!({})).await;
    assert_connected(&findings);
    let order = find(&findings, "order");
    assert_eq!(order.severity, Severity::Warn, "{order:?}");
    assert!(order.message.contains("not ordered"), "{order:?}");
    let max = find(&findings, "max_message_bytes");
    assert_eq!(max.severity, Severity::Warn, "{max:?}");
    assert!(
        max.message.contains("1048576") && max.message.contains("2048"),
        "{max:?}"
    );
    assert!(find(&findings, "queue").message.contains("standard"));
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn sqs_check_fails_missing_queue() {
    let moto = MotoContainer::start().await;
    // The URL moto would give a queue named `gone`; it was never created.
    let url = format!("{}/123456789012/gone", moto.endpoint());
    let findings = sqs_check(&moto, &url, json!({})).await;
    assert_connected(&findings);
    let q = find(&findings, "queue");
    assert_eq!(q.severity, Severity::Fail, "{q:?}");
    assert!(q.message.contains("does not exist"), "{q:?}");
    // Nothing was created by looking.
    let sqs = aws_sdk_sqs::Client::new(
        &static_sdk_config(&moto.endpoint(), REGION, "test", "test").await,
    );
    let queues = sqs.list_queues().send().await.unwrap();
    assert!(queues.queue_urls().is_empty(), "{queues:?}");
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn sns_check_warns_no_subscriptions() {
    let moto = MotoContainer::start().await;
    // A topic with no subscription: created through the SDK directly.
    let config = static_sdk_config(&moto.endpoint(), REGION, "test", "test").await;
    let topic = aws_sdk_sns::Client::new(&config)
        .create_topic()
        .name("lonely")
        .send()
        .await
        .unwrap()
        .topic_arn
        .unwrap();
    let findings = sns_check(&moto, &topic).await;
    assert_connected(&findings);
    assert_eq!(find(&findings, "topic").severity, Severity::Ok);
    let subs = find(&findings, "subscriptions");
    assert_eq!(subs.severity, Severity::Warn, "{subs:?}");
    assert!(subs.message.contains("dropped"), "{subs:?}");
    let order = find(&findings, "order");
    assert_eq!(order.severity, Severity::Warn, "{order:?}");
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn sns_check_reports_a_fifo_topic() {
    let moto = MotoContainer::start().await;
    let (topic, _queue) = create_topic_with_queue(&moto.endpoint(), "cdc", true).await;
    let findings = sns_check(&moto, &topic).await;
    assert_connected(&findings);
    let t = find(&findings, "topic");
    assert!(t.message.contains("FIFO"), "{t:?}");
    // (moto reports SubscriptionsConfirmed 0 for an SQS subscription, real SNS confirms it:
    // the confirmed-count verdicts are covered by the wire tests.)
    assert_eq!(find(&findings, "order").severity, Severity::Ok);
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn sns_check_fails_missing_topic() {
    let moto = MotoContainer::start().await;
    let findings = sns_check(&moto, "arn:aws:sns:us-east-1:123456789012:gone").await;
    assert_connected(&findings);
    let t = find(&findings, "topic");
    assert_eq!(t.severity, Severity::Fail, "{t:?}");
    assert!(t.message.contains("does not exist"), "{t:?}");
}
