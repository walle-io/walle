use std::time::Duration;

use opentelemetry::KeyValue;
use walle_core::log::{AppendObserver, AppendPhase};
use walle_telemetry::testing::MetricsCapture;
use walle_telemetry::{
    LATENCY_BOUNDARIES, LogMetrics, OtlpProtocol, SourceMetrics, Telemetry, TelemetryConfig,
    TelemetryError, WorkerMetrics,
};

fn parse(yaml: &str) -> Result<TelemetryConfig, serde_saphyr::Error> {
    serde_saphyr::from_str(yaml)
}

#[test]
fn config_defaults_are_off() {
    let config: TelemetryConfig = parse("{}").unwrap();
    assert_eq!(config, TelemetryConfig::default());
    assert_eq!(config.service_name, "walle");
    assert!(config.otlp.is_none());
    assert!(config.prometheus.is_none());
    assert_eq!(config.traces.sample_ratio, 0.0);
    assert_eq!(config.sample_interval, Duration::from_secs(5));
    config.validate().unwrap();
}

#[test]
fn config_full_block_parses() {
    let config = parse(
        "service_name: walle-eu\n\
         otlp: { endpoint: 'http://localhost:4318', protocol: http, export_interval: 30s }\n\
         traces: { sample_ratio: 0.01 }\n\
         prometheus: { listen: '0.0.0.0:9464' }\n\
         sample_interval: 2s\n",
    )
    .unwrap();
    config.validate().unwrap();
    assert_eq!(config.service_name, "walle-eu");
    let otlp = config.otlp.unwrap();
    assert_eq!(otlp.endpoint, "http://localhost:4318");
    assert_eq!(otlp.protocol, OtlpProtocol::Http);
    assert_eq!(otlp.export_interval, Duration::from_secs(30));
    assert_eq!(config.traces.sample_ratio, 0.01);
    assert_eq!(config.prometheus.unwrap().listen.port(), 9464);
    assert_eq!(config.sample_interval, Duration::from_secs(2));

    let minimal = parse("otlp: { endpoint: 'http://localhost:4317' }").unwrap();
    let otlp = minimal.otlp.unwrap();
    assert_eq!(otlp.protocol, OtlpProtocol::Grpc);
    assert_eq!(otlp.export_interval, Duration::from_secs(10));
}

#[test]
fn sample_ratio_out_of_range_rejected() {
    for ratio in ["1.5", "-0.1"] {
        let config = parse(&format!(
            "otlp: {{ endpoint: 'http://x:4317' }}\ntraces: {{ sample_ratio: {ratio} }}"
        ))
        .unwrap();
        let error = config.validate().unwrap_err().to_string();
        assert!(error.contains("sample_ratio"), "{error}");
    }
}

#[test]
fn traces_without_otlp_rejected() {
    let config = parse("traces: { sample_ratio: 0.5 }").unwrap();
    let error = config.validate().unwrap_err().to_string();
    assert!(error.contains("requires telemetry.otlp"), "{error}");
}

#[test]
fn unknown_protocol_rejected() {
    assert!(parse("otlp: { endpoint: 'http://x', protocol: carrier-pigeon }").is_err());
    assert!(parse("surprise: 1").is_err());
}

#[tokio::test]
async fn none_config_gives_noop_meter() {
    let telemetry = Telemetry::start(None).await.unwrap();
    assert!(telemetry.prometheus_addr().is_none());
    let worker = WorkerMetrics::new(&telemetry.meter());
    worker.deliveries.add(1, &[KeyValue::new("pipeline", "p")]);
    worker.delivery_latency.record(0.5, &[]);
    worker.partitions_stalled.add(1, &[]);
    assert!(
        telemetry
            .tracing_layer::<tracing_subscriber::Registry>()
            .is_none()
    );
    telemetry.shutdown().await;
}

fn prometheus_config(listen: &str) -> TelemetryConfig {
    parse(&format!("prometheus: {{ listen: '{listen}' }}")).unwrap()
}

#[tokio::test]
async fn prometheus_serves_recorded_metrics() {
    let telemetry = Telemetry::start(Some(&prometheus_config("127.0.0.1:0")))
        .await
        .unwrap();
    let addr = telemetry.prometheus_addr().expect("bound address");
    assert_ne!(addr.port(), 0);

    let worker = WorkerMetrics::new(&telemetry.meter());
    worker.deliveries.add(
        3,
        &[
            KeyValue::new("pipeline", "p"),
            KeyValue::new("sink", "stdout"),
            KeyValue::new("outcome", "ok"),
        ],
    );

    let response = reqwest::get(format!("http://{addr}/metrics"))
        .await
        .unwrap();
    assert!(response.status().is_success());
    let body = response.text().await.unwrap();
    assert!(body.contains("walle_deliveries_total"), "{body}");
    assert!(body.contains("outcome=\"ok\""), "{body}");
    telemetry.shutdown().await;
}

#[tokio::test]
async fn prometheus_port_in_use_is_a_startup_error() {
    let first = Telemetry::start(Some(&prometheus_config("127.0.0.1:0")))
        .await
        .unwrap();
    let addr = first.prometheus_addr().unwrap();

    let error = Telemetry::start(Some(&prometheus_config(&addr.to_string())))
        .await
        .unwrap_err();
    assert!(matches!(error, TelemetryError::PrometheusBind { .. }));
    assert!(error.to_string().contains(&addr.to_string()), "{error}");
    first.shutdown().await;
}

#[tokio::test]
async fn otlp_endpoint_down_does_not_delay_startup_or_shutdown() {
    let config = parse(
        "otlp: { endpoint: 'http://127.0.0.1:1', export_interval: 1s }\n\
         traces: { sample_ratio: 1.0 }",
    )
    .unwrap();
    let started = std::time::Instant::now();
    let telemetry = Telemetry::start(Some(&config)).await.unwrap();
    WorkerMetrics::new(&telemetry.meter()).retries.add(1, &[]);
    assert!(
        telemetry
            .tracing_layer::<tracing_subscriber::Registry>()
            .is_some()
    );
    telemetry.shutdown().await;
    assert!(started.elapsed() < Duration::from_secs(8));
}

#[tokio::test]
async fn capture_reads_counter_gauge_histogram() {
    let capture = MetricsCapture::new();
    let meter = capture.meter();
    let source = SourceMetrics::new(&meter);
    let worker = WorkerMetrics::new(&meter);
    let a = [KeyValue::new("source", "a")];
    let b = [KeyValue::new("source", "b")];

    source.changes.add(2, &a);
    source.changes.add(5, &b);
    source.slot_lag.record(1024, &a);
    source.slot_lag.record(7, &a);
    for value in [0.004, 0.004, 0.04, 0.4] {
        source.receive_latency.record(value, &a);
    }
    worker
        .partitions_stalled
        .add(2, &[KeyValue::new("pipeline", "p")]);

    let snapshot = capture.collect().await;
    assert_eq!(
        snapshot.counter("walle.source.changes", &[("source", "a")]),
        Some(2.0)
    );
    assert_eq!(snapshot.counter("walle.source.changes", &[]), Some(7.0));
    assert_eq!(
        snapshot.counter("walle.source.changes", &[("source", "zzz")]),
        None
    );
    assert_eq!(
        snapshot.gauge("walle.source.slot.lag", &[("source", "a")]),
        Some(7.0)
    );
    assert_eq!(
        snapshot.counter("walle.partitions.stalled", &[("pipeline", "p")]),
        Some(2.0)
    );
    let name = "walle.source.receive.latency";
    assert_eq!(snapshot.histogram_count(name, &[("source", "a")]), Some(4));
    let sum = snapshot.histogram_sum(name, &[("source", "a")]).unwrap();
    assert!((sum - 0.448).abs() < 1e-9, "{sum}");
    // Ranks: 2 of 4 observations sit in (0.0025, 0.005], so the median is at that bucket's top.
    let median = snapshot.histogram_quantile(name, &[], 0.5).unwrap();
    assert!((median - 0.005).abs() < 1e-9, "{median}");
    let p100 = snapshot.histogram_quantile(name, &[], 1.0).unwrap();
    assert!(p100 > 0.3 && p100 <= 0.5, "{p100}");
    assert_eq!(snapshot.histogram_count("walle.nope", &[]), None);

    // A capture-backed Telemetry records into the same capture.
    let telemetry = capture.telemetry();
    SourceMetrics::new(&telemetry.meter()).changes.add(1, &a);
    let snapshot = capture.collect().await;
    assert_eq!(
        snapshot.counter("walle.source.changes", &[("source", "a")]),
        Some(3.0)
    );
}

#[tokio::test]
async fn histogram_uses_latency_boundaries() {
    let capture = MetricsCapture::new();
    let worker = WorkerMetrics::new(&capture.meter());
    worker.delivery_latency.record(0.01, &[]);
    let source = SourceMetrics::new(&capture.meter());
    source.batch_events.record(50.0, &[]);

    let snapshot = capture.collect().await;
    assert_eq!(
        snapshot
            .histogram_bounds("walle.delivery.latency", &[])
            .unwrap(),
        LATENCY_BOUNDARIES.to_vec()
    );
    assert_eq!(
        snapshot
            .histogram_bounds("walle.source.batch.events", &[])
            .unwrap(),
        vec![1.0, 10.0, 100.0, 1_000.0, 10_000.0, 100_000.0]
    );
}

/// A collector stand-in that only accepts connections: seeing one proves the periodic reader's
/// thread can drive the exporter's transport.
async fn exporter_connects(protocol: &str) -> bool {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let config = parse(&format!(
        "otlp: {{ endpoint: 'http://{}', protocol: {protocol}, export_interval: 1s }}",
        listener.local_addr().unwrap()
    ))
    .unwrap();
    let telemetry = Telemetry::start(Some(&config)).await.unwrap();
    WorkerMetrics::new(&telemetry.meter()).retries.add(1, &[]);
    let connected = tokio::time::timeout(Duration::from_secs(5), listener.accept())
        .await
        .is_ok();
    telemetry.shutdown().await;
    connected
}

#[tokio::test]
async fn otlp_grpc_exporter_connects() {
    assert!(exporter_connects("grpc").await);
}

#[tokio::test]
async fn otlp_http_exporter_connects() {
    assert!(exporter_connects("http").await);
}

#[test]
fn non_http_endpoint_scheme_rejected() {
    for endpoint in ["localhost:4317", "ftp://x:4317", "grpc://x"] {
        let config = parse(&format!("otlp: {{ endpoint: '{endpoint}' }}")).unwrap();
        let error = config.validate().unwrap_err().to_string();
        assert!(error.contains("http:// or https://"), "{error}");
    }
    parse("otlp: { endpoint: 'https://x:4317' }")
        .unwrap()
        .validate()
        .unwrap();
}

#[tokio::test]
async fn https_endpoint_builds_exporters_without_delaying_startup() {
    for protocol in ["grpc", "http"] {
        let config = parse(&format!(
            "otlp: {{ endpoint: 'https://127.0.0.1:1', protocol: {protocol}, export_interval: 1s }}\n\
             traces: {{ sample_ratio: 1.0 }}"
        ))
        .unwrap();
        let started = std::time::Instant::now();
        let telemetry = Telemetry::start(Some(&config)).await.unwrap();
        assert!(started.elapsed() < Duration::from_secs(2), "{protocol}");
        telemetry.shutdown().await;
    }
}

#[tokio::test]
async fn append_phases_are_recorded_per_phase() {
    let capture = MetricsCapture::new();
    let metrics = LogMetrics::new(&capture.meter());
    metrics.phase(AppendPhase::Fence, Duration::from_millis(3));

    let snapshot = capture.collect().await;
    let name = "walle.log.append.phase.duration";
    assert_eq!(
        snapshot.histogram_count(name, &[("phase", "fence")]),
        Some(1)
    );
    assert_eq!(snapshot.histogram_count(name, &[("phase", "write")]), None);
}
