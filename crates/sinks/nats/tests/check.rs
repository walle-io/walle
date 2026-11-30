//! `SinkFactory::check` (what `walle check --connect` runs) against a real server (Docker). Run
//! with `cargo test -p walle-sink-nats --test check -- --ignored`. One container per test.

use std::time::Duration;

use serde_json::json;
use walle_core::preflight::{Finding, Severity};
use walle_core::sink::{DeliveryGuarantee, SinkCheck, SinkFactory};
use walle_sink_nats::NatsSinkFactory;
use walle_sink_nats::testing::{StreamOpts, connect, create_stream};
use walle_testkit::nats::NatsContainer;

async fn check(
    url: &str,
    delivery: DeliveryGuarantee,
    retry_max: Duration,
    routed: &[&str],
) -> Vec<Finding> {
    let factory = NatsSinkFactory::default();
    factory
        .check(SinkCheck {
            pipeline: "p1",
            delivery,
            config: json!({"servers": url, "subject": "cdc.{table}"}),
            routed_fields: routed,
            retry_max,
        })
        .expect("nats has a check")
        .await
}

fn find<'a>(findings: &'a [Finding], check: &str) -> Vec<&'a Finding> {
    findings.iter().filter(|f| f.check == check).collect()
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn check_reports_stream_settings() {
    let nats = NatsContainer::start().await;
    let c = connect(&nats.url()).await;
    let opts = StreamOpts {
        duplicate_window: Duration::from_secs(600),
        discard_new: true,
        allow_atomic: true,
        ..StreamOpts::default()
    };
    create_stream(c.jetstream(), "cdc", &["cdc.*"], opts).await;
    let findings = check(
        &nats.url(),
        DeliveryGuarantee::AtLeastOnce,
        Duration::from_secs(300),
        &[],
    )
    .await;
    assert!(
        findings.iter().all(|f| f.severity == Severity::Ok),
        "{findings:?}"
    );
    assert!(findings.iter().all(|f| f.subject == "pipeline p1"));
    assert_eq!(find(&findings, "connect").len(), 1);
    assert_eq!(find(&findings, "jetstream").len(), 1);
    let stream = find(&findings, "stream");
    assert_eq!(stream.len(), 1, "{findings:?}");
    for part in [
        "cdc.* is bound by stream cdc",
        "discard New",
        "duplicate_window 600s",
        "allow_atomic true",
        "retention",
        "max_msg_size",
        "num_replicas",
        "storage",
    ] {
        assert!(
            stream[0].message.contains(part),
            "{part}: {}",
            stream[0].message
        );
    }
    let window = find(&findings, "duplicate_window");
    assert_eq!(window.len(), 1, "{findings:?}");
    assert_eq!(window[0].severity, Severity::Ok);
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn check_warns_without_stream() {
    let nats = NatsContainer::start().await;
    let findings = check(
        &nats.url(),
        DeliveryGuarantee::AtLeastOnce,
        Duration::from_secs(60),
        &[],
    )
    .await;
    let stream = find(&findings, "stream");
    assert_eq!(stream.len(), 1, "{findings:?}");
    assert_eq!(stream[0].severity, Severity::Warn);
    assert!(
        stream[0].message.contains("no stream binds cdc.*"),
        "{}",
        stream[0].message
    );
    assert_eq!(find(&findings, "connect")[0].severity, Severity::Ok);
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn check_fails_exactly_once_without_allow_atomic() {
    let nats = NatsContainer::start().await;
    let c = connect(&nats.url()).await;
    create_stream(
        c.jetstream(),
        "cdc",
        &["cdc.*", "walle.offsets.p1.*"],
        StreamOpts::default(),
    )
    .await;
    let findings = check(
        &nats.url(),
        DeliveryGuarantee::ExactlyOnce,
        Duration::from_secs(60),
        &[],
    )
    .await;
    let eos = find(&findings, "exactly_once");
    assert_eq!(eos.len(), 1, "{findings:?}");
    assert_eq!(eos[0].severity, Severity::Fail);
    assert!(
        eos[0].message.contains("allow_atomic"),
        "{}",
        eos[0].message
    );
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn check_exactly_once_ok_and_missing_offsets_stream() {
    let nats = NatsContainer::start().await;
    let c = connect(&nats.url()).await;
    // Data subjects only: no stream binds the offset markers.
    let atomic = StreamOpts {
        allow_atomic: true,
        ..StreamOpts::default()
    };
    create_stream(c.jetstream(), "cdc", &["cdc.*"], atomic.clone()).await;
    let findings = check(
        &nats.url(),
        DeliveryGuarantee::ExactlyOnce,
        Duration::from_secs(60),
        &[],
    )
    .await;
    let eos = find(&findings, "exactly_once");
    assert_eq!(eos.len(), 1, "{findings:?}");
    assert_eq!(eos[0].severity, Severity::Fail);
    assert!(
        eos[0]
            .message
            .contains("no stream binds walle.offsets.p1.*"),
        "{}",
        eos[0].message
    );

    let nats = NatsContainer::start().await;
    let c = connect(&nats.url()).await;
    create_stream(c.jetstream(), "cdc", &["cdc.*", "walle.offsets.>"], atomic).await;
    let findings = check(
        &nats.url(),
        DeliveryGuarantee::ExactlyOnce,
        Duration::from_secs(60),
        &[],
    )
    .await;
    assert!(
        findings.iter().all(|f| f.severity == Severity::Ok),
        "{findings:?}"
    );
    assert_eq!(find(&findings, "exactly_once").len(), 1);
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn check_warns_short_duplicate_window() {
    let nats = NatsContainer::start().await;
    let c = connect(&nats.url()).await;
    let opts = StreamOpts {
        duplicate_window: Duration::from_secs(30),
        ..StreamOpts::default()
    };
    create_stream(c.jetstream(), "cdc", &["cdc.*"], opts).await;
    let findings = check(
        &nats.url(),
        DeliveryGuarantee::AtLeastOnce,
        Duration::from_secs(300),
        &[],
    )
    .await;
    let window = find(&findings, "duplicate_window");
    assert_eq!(window.len(), 1, "{findings:?}");
    assert_eq!(window[0].severity, Severity::Warn);
    assert!(
        window[0].message.contains("shorter than"),
        "{}",
        window[0].message
    );
}
