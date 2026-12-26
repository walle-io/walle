//! The replay instruments: names, attributes, and gauges that follow what runs.

use std::sync::atomic::Ordering;
use std::time::Duration;

use walle_core::replay::{ReplayCounters, ReplayState};
use walle_telemetry::ReplayMetrics;
use walle_telemetry::testing::MetricsCapture;

#[tokio::test]
async fn replay_metrics_count_and_observe() {
    let capture = MetricsCapture::new();
    let pipelines = ["orders".to_owned(), "audit".to_owned()];
    let metrics = ReplayMetrics::new(&capture.meter(), pipelines);
    let orders = [("pipeline", "orders")];
    let gauges = async || {
        let snapshot = capture.collect().await;
        (
            snapshot.gauge("walle.replay.running", &orders),
            snapshot.gauge("walle.replay.remaining.changes", &orders),
        )
    };
    assert_eq!(gauges().await, (Some(0.0), Some(0.0)));
    let first = metrics.start("orders");
    let second = metrics.start("orders");
    first.remaining().store(5, Ordering::Relaxed);
    second.remaining().store(7, Ordering::Relaxed);
    assert_eq!(gauges().await, (Some(2.0), Some(12.0)));
    drop(first);
    assert_eq!(gauges().await, (Some(1.0), Some(7.0)));
    drop(second);
    assert_eq!(gauges().await, (Some(0.0), Some(0.0)));

    let delta = ReplayCounters {
        delivered: 3,
        filtered: 2,
        skipped: 0,
    };
    metrics.changes("orders", Some("side"), delta);
    metrics.changes("orders", None, delta);
    metrics.undelivered("orders", Some("side"), 4);
    metrics.undelivered("orders", None, 0);
    metrics.finished("orders", ReplayState::Cancelled, Duration::from_secs(90));
    let snapshot = capture.collect().await;
    let changes = |target: &str, outcome: &str| {
        let attributes = [
            ("pipeline", "orders"),
            ("target", target),
            ("outcome", outcome),
        ];
        snapshot.counter("walle.replay.changes", &attributes)
    };
    assert_eq!(changes("side", "delivered"), Some(3.0));
    assert_eq!(changes("side", "filtered"), Some(2.0));
    assert_eq!(changes("side", "skipped"), None);
    assert_eq!(changes("", "delivered"), Some(3.0));
    assert_eq!(changes("side", "undelivered"), Some(4.0));
    assert_eq!(changes("", "undelivered"), None);
    let ended = [("pipeline", "orders"), ("state", "cancelled")];
    assert_eq!(snapshot.counter("walle.replay.finished", &ended), Some(1.0));
    assert_eq!(
        snapshot.histogram_sum("walle.replay.duration", &orders),
        Some(90.0)
    );
}
