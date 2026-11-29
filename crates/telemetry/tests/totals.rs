//! `Telemetry::totals`: walle's own counters, read back with or without a `telemetry` section.

use opentelemetry::KeyValue;
use walle_telemetry::{
    LogMetrics, PipelineTotals, SourceMetrics, Telemetry, TelemetryConfig, Totals, WorkerMetrics,
};

/// The counters `totals` reads, recorded with the attributes the components use.
fn record(telemetry: &Telemetry) {
    let meter = telemetry.meter();
    let worker = WorkerMetrics::new(&meter);
    let delivery = |outcome: &'static str| {
        [
            KeyValue::new("pipeline", "p"),
            KeyValue::new("sink", "stdout"),
            KeyValue::new("outcome", outcome),
        ]
    };
    worker.deliveries.add(2, &delivery("ok"));
    worker.deliveries.add(1, &delivery("ok"));
    worker.deliveries.add(1, &delivery("retryable"));
    worker.filtered.add(
        4,
        &[
            KeyValue::new("pipeline", "p"),
            KeyValue::new("reason", "table"),
        ],
    );
    worker.parked.add(
        2,
        &[
            KeyValue::new("pipeline", "q"),
            KeyValue::new("status", "dead"),
        ],
    );
    let source = SourceMetrics::new(&meter);
    source.changes.add(5, &[KeyValue::new("source", "src")]);
    LogMetrics::new(&meter).append_changes.add(5, &[]);
    // Not a total: never read.
    worker.retries.add(7, &[KeyValue::new("pipeline", "p")]);
}

fn expected() -> Totals {
    Totals {
        sources: [("src".to_owned(), 5)].into(),
        appended: 5,
        pipelines: [
            (
                "p".to_owned(),
                PipelineTotals {
                    delivered: 3,
                    failed: 1,
                    filtered: 4,
                    parked: 0,
                },
            ),
            (
                "q".to_owned(),
                PipelineTotals {
                    parked: 2,
                    ..PipelineTotals::default()
                },
            ),
        ]
        .into(),
    }
}

#[tokio::test]
async fn totals_without_telemetry_section() {
    let telemetry = Telemetry::start(None).await.unwrap();
    assert_eq!(telemetry.totals(), Totals::default());
    record(&telemetry);
    let totals = telemetry.totals();
    assert_eq!(totals.pipelines["p"].delivered, 3);
    assert_eq!(totals.pipelines["p"].failed, 1);
    assert_eq!(totals.sources["src"], 5);
    assert_eq!(totals, expected());
    // Cumulative: a second read is the same, and grows with new measurements.
    assert_eq!(telemetry.totals(), expected());
    WorkerMetrics::new(&telemetry.meter()).deliveries.add(
        1,
        &[
            KeyValue::new("pipeline", "p"),
            KeyValue::new("outcome", "fatal"),
        ],
    );
    assert_eq!(telemetry.totals().pipelines["p"].failed, 2);
    telemetry.shutdown().await;
}

/// The `value` of the exposition line for `metric` whose labels include every one of `labels`,
/// summed over the matching lines.
fn exposed(body: &str, metric: &str, labels: &[&str]) -> u64 {
    body.lines()
        .filter(|line| !line.starts_with('#'))
        .filter(|line| {
            line.split(['{', ' '])
                .next()
                .is_some_and(|name| name == metric)
        })
        .filter(|line| labels.iter().all(|label| line.contains(label)))
        .map(|line| {
            let value = line.rsplit(' ').next().unwrap();
            value.parse::<f64>().unwrap() as u64
        })
        .sum()
}

#[tokio::test]
async fn totals_with_prometheus_match_exposition() {
    let config: TelemetryConfig = serde_saphyr::from_str("prometheus: true").unwrap();
    let telemetry = Telemetry::start(Some(&config)).await.unwrap();
    let encoder = telemetry.metrics_encoder().expect("prometheus is on");
    record(&telemetry);
    let totals = telemetry.totals();
    assert_eq!(totals, expected());

    let body = encoder.encode().unwrap();
    let p = "pipeline=\"p\"";
    assert_eq!(
        exposed(&body, "walle_deliveries_total", &[p, "outcome=\"ok\""]),
        totals.pipelines["p"].delivered
    );
    assert_eq!(
        exposed(&body, "walle_deliveries_total", &[p]) - totals.pipelines["p"].delivered,
        totals.pipelines["p"].failed
    );
    assert_eq!(
        exposed(&body, "walle_filtered_total", &[p]),
        totals.pipelines["p"].filtered
    );
    assert_eq!(
        exposed(&body, "walle_parked_total", &["pipeline=\"q\""]),
        totals.pipelines["q"].parked
    );
    assert_eq!(
        exposed(&body, "walle_source_changes_total", &["source=\"src\""]),
        totals.sources["src"]
    );
    assert_eq!(
        exposed(&body, "walle_log_append_changes_total", &[]),
        totals.appended
    );
    telemetry.shutdown().await;
}
