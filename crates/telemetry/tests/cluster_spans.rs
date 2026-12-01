//! The spans of lease acquire and release. Its own test binary: tracing caches whether a callsite
//! is enabled, and a test in another thread that records the same event with no subscriber
//! installed can disable the callsite for the whole process.

use opentelemetry::metrics::MeterProvider as _;
use walle_core::cluster::{CoordinatorObserver, LeaseEvent, LeaseName};
use walle_telemetry::ClusterMetrics;
use walle_telemetry::testing::TraceCapture;

fn partition(n: u32) -> LeaseName {
    LeaseName::Partition {
        pipeline: "orders".into(),
        partition: n,
    }
}

#[test]
fn acquire_and_release_make_spans() {
    let capture = TraceCapture::new(1.0);
    let metrics =
        ClusterMetrics::new(&opentelemetry::metrics::noop::NoopMeterProvider::new().meter("walle"));
    tracing::subscriber::with_default(capture.subscriber(), || {
        metrics.lease_event("workers:orders", LeaseEvent::Acquired, &partition(3), 7);
        metrics.lease_event("workers:orders", LeaseEvent::ExpiredTaken, &partition(4), 9);
        metrics.lease_event("workers:orders", LeaseEvent::Released, &partition(3), 7);
        // Losses are not spans.
        metrics.lease_event("workers:orders", LeaseEvent::Lost, &partition(4), 9);
    });
    let spans = capture.finished_spans();
    let names: Vec<&str> = spans.iter().map(|s| s.name.as_ref()).collect();
    assert_eq!(
        names,
        ["cluster.acquire", "cluster.acquire", "cluster.release"]
    );
    let attr = |span: &walle_telemetry::testing::SpanData, key: &str| {
        span.attributes
            .iter()
            .find(|kv| kv.key.as_str() == key)
            .map(|kv| kv.value.to_string())
    };
    assert_eq!(
        attr(&spans[0], "lease").as_deref(),
        Some("partition:orders:3")
    );
    assert_eq!(attr(&spans[0], "epoch").as_deref(), Some("7"));
    assert_eq!(
        attr(&spans[2], "lease").as_deref(),
        Some("partition:orders:3")
    );
}
