//! Cluster telemetry: the `ClusterMetrics` instruments, the coordinator observer and the
//! `service.instance.id` resource attribute (distributed mode only).

use std::collections::BTreeMap;
use std::time::Duration;

use uuid::Uuid;
use walle_core::cluster::{
    ClusterView, CoordinatorObserver, LeaseEvent, LeaseName, LeaseRow, LeaseStore as _, MemberId,
    MemberRow,
};
use walle_telemetry::testing::MetricsCapture;
use walle_telemetry::{ClusterMetrics, TelemetryConfig, resource};

const EVENTS: &str = "walle.cluster.lease.events";

fn partition(n: u32) -> LeaseName {
    LeaseName::Partition {
        pipeline: "orders".into(),
        partition: n,
    }
}

#[tokio::test]
async fn cluster_metrics_record_lease_events() {
    let capture = MetricsCapture::new();
    let metrics = ClusterMetrics::new(&capture.meter());
    let scope = "workers:orders";
    metrics.lease_event(scope, LeaseEvent::Acquired, &partition(0), 1);
    metrics.lease_event(scope, LeaseEvent::Acquired, &partition(1), 1);
    metrics.lease_event(scope, LeaseEvent::Released, &partition(0), 1);
    metrics.lease_event(scope, LeaseEvent::Lost, &partition(1), 1);
    metrics.lease_event(scope, LeaseEvent::ExpiredTaken, &partition(2), 4);
    metrics.walsender_terminated("pg");
    metrics.renew(Duration::from_millis(12), true);
    metrics.rebalanced(scope, "orders", Duration::from_secs(3));

    let snapshot = capture.collect().await;
    let count = |event: &str| snapshot.counter(EVENTS, &[("scope", scope), ("event", event)]);
    assert_eq!(count("acquired"), Some(2.0));
    assert_eq!(count("released"), Some(1.0));
    assert_eq!(count("lost"), Some(1.0));
    assert_eq!(count("expired_taken"), Some(1.0));
    assert_eq!(
        snapshot.counter(
            EVENTS,
            &[
                ("scope", "readers"),
                ("event", "walsender_terminated"),
                ("source", "pg")
            ]
        ),
        Some(1.0)
    );
    assert_eq!(
        snapshot.histogram_count("walle.cluster.renew.duration", &[]),
        Some(1)
    );
    assert_eq!(
        snapshot.histogram_sum(
            "walle.cluster.rebalance.duration",
            &[("pipeline", "orders")]
        ),
        Some(3.0)
    );
}

#[tokio::test]
async fn cluster_metrics_emit_nothing_until_recorded() {
    // Single mode builds no `ClusterMetrics`; building one still emits no series by itself.
    let capture = MetricsCapture::new();
    let _metrics = ClusterMetrics::new(&capture.meter());
    let snapshot = capture.collect().await;
    for name in [
        EVENTS,
        "walle.cluster.members",
        "walle.cluster.leases.held",
        "walle.cluster.renew.duration",
        "walle.cluster.rebalance.duration",
        "walle.cluster.config_drift",
        "walle.cluster.partition.halted",
        "walle.reader.leader",
    ] {
        assert_eq!(snapshot.counter(name, &[]), None, "{name}");
        assert_eq!(snapshot.gauge(name, &[]), None, "{name}");
        assert_eq!(snapshot.histogram_count(name, &[]), None, "{name}");
    }
}

fn member(scope: &str, n: u128, expires_at: i64, digest: &str) -> MemberRow {
    MemberRow {
        scope: scope.into(),
        member: MemberId(Uuid::from_u128(n)),
        joined_at: 0,
        expires_at,
        items: Vec::new(),
        digest: digest.into(),
    }
}

#[tokio::test]
async fn view_feeds_members_leases_and_config_drift() {
    let capture = MetricsCapture::new();
    let metrics = ClusterMetrics::new(&capture.meter());
    let view = ClusterView {
        token: walle_testkit::MemoryLeases::new().change_token(),
        members: vec![
            member("readers", 1, 100, "r"),
            member("workers:orders", 1, 100, "a"),
            member("workers:orders", 2, 100, "b"),
            // Expired: not live, so its digest does not count.
            member("workers:orders", 3, 5, "c"),
            member("workers:users", 1, 100, "a"),
            member("workers:users", 2, 100, "a"),
        ],
        leases: Vec::<LeaseRow>::new(),
        now: 10,
    };
    let held = BTreeMap::from([
        ("readers".to_owned(), 1),
        ("workers:orders".to_owned(), 3),
        ("workers:users".to_owned(), 0),
    ]);
    metrics.record_view(&view, &held);
    metrics.set_reader_leader("pg", true);
    metrics.set_reader_leader("mysql", false);
    metrics.set_partitions_halted("orders", 2);

    let snapshot = capture.collect().await;
    let members = |scope: &str| snapshot.gauge("walle.cluster.members", &[("scope", scope)]);
    assert_eq!(members("readers"), Some(1.0));
    assert_eq!(members("workers:orders"), Some(2.0));
    assert_eq!(members("workers:users"), Some(2.0));
    let held = |scope: &str| snapshot.gauge("walle.cluster.leases.held", &[("scope", scope)]);
    assert_eq!(held("workers:orders"), Some(3.0));
    assert_eq!(held("workers:users"), Some(0.0));
    let drift = |p: &str| snapshot.gauge("walle.cluster.config_drift", &[("pipeline", p)]);
    assert_eq!(drift("orders"), Some(1.0));
    assert_eq!(drift("users"), Some(0.0));
    assert_eq!(
        snapshot.gauge("walle.reader.leader", &[("source", "pg")]),
        Some(1.0)
    );
    assert_eq!(
        snapshot.gauge("walle.reader.leader", &[("source", "mysql")]),
        Some(0.0)
    );
    assert_eq!(
        snapshot.gauge("walle.cluster.partition.halted", &[("pipeline", "orders")]),
        Some(2.0)
    );
}

#[test]
fn distributed_resource_has_service_instance_id() {
    let id = Uuid::from_u128(0xabc);
    let resource = resource(&TelemetryConfig::default(), Some(id));
    let got = resource
        .get(&opentelemetry::Key::new("service.instance.id"))
        .map(|v| v.to_string());
    assert_eq!(got, Some(id.to_string()));
}

#[test]
fn single_resource_is_unchanged() {
    let resource = resource(&TelemetryConfig::default(), None);
    assert!(
        resource
            .get(&opentelemetry::Key::new("service.instance.id"))
            .is_none()
    );
    // Only the SDK's own default attributes plus service.name (what `start` built before).
    let before = opentelemetry_sdk::Resource::builder()
        .with_service_name("walle")
        .build();
    assert_eq!(resource.len(), before.len());
    assert_eq!(
        resource
            .get(&opentelemetry::Key::new("service.name"))
            .map(|v| v.to_string()),
        Some("walle".into())
    );
}
