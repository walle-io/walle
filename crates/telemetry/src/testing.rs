//! In-memory metrics and span capture for tests and benches (feature `testing`).

use opentelemetry::KeyValue;
use opentelemetry::metrics::{Meter, MeterProvider as _};
use opentelemetry::trace::TracerProvider as _;
use opentelemetry_sdk::metrics::data::{AggregatedMetrics, MetricData, ResourceMetrics};
use opentelemetry_sdk::metrics::{InMemoryMetricExporter, PeriodicReader, SdkMeterProvider};
pub use opentelemetry_sdk::trace::SpanData;
use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider};
use tracing_subscriber::Layer;
use tracing_subscriber::layer::SubscriberExt as _;
use tracing_subscriber::registry::LookupSpan;

use crate::Telemetry;

/// A meter provider whose measurements can be read back with [`MetricsCapture::collect`].
#[derive(Debug)]
pub struct MetricsCapture {
    provider: SdkMeterProvider,
    exporter: InMemoryMetricExporter,
}

impl Default for MetricsCapture {
    fn default() -> Self {
        Self::new()
    }
}

impl MetricsCapture {
    pub fn new() -> Self {
        let exporter = InMemoryMetricExporter::default();
        // The interval is irrelevant: `collect` flushes on demand.
        let reader = PeriodicReader::builder(exporter.clone())
            .with_interval(std::time::Duration::from_secs(3600))
            .build();
        let provider = SdkMeterProvider::builder().with_reader(reader).build();
        Self { provider, exporter }
    }

    pub fn meter(&self) -> Meter {
        self.provider.meter("walle")
    }

    /// A [`Telemetry`] recording into this capture, with no exporters.
    pub fn telemetry(&self) -> Telemetry {
        Telemetry::with_meter(self.meter())
    }

    /// Like [`telemetry`](Self::telemetry), with the gauge sampler period set to `interval`.
    pub fn telemetry_sampled(&self, interval: std::time::Duration) -> Telemetry {
        let mut telemetry = self.telemetry();
        telemetry.sample_interval = interval;
        telemetry
    }

    /// Flushes and returns the current cumulative values.
    pub async fn collect(&self) -> Snapshot {
        let provider = self.provider.clone();
        let exporter = self.exporter.clone();
        tokio::task::spawn_blocking(move || {
            exporter.reset();
            if let Err(error) = provider.force_flush() {
                panic!("metrics flush failed: {error}");
            }
            let finished = exporter
                .get_finished_metrics()
                .unwrap_or_else(|error| panic!("reading captured metrics failed: {error}"));
            Snapshot {
                metrics: finished.into_iter().last(),
            }
        })
        .await
        .expect("collect task panicked")
    }
}

/// A tracer provider with walle's sampler that keeps finished spans in memory, read back with
/// [`TraceCapture::finished_spans`]. Install [`TraceCapture::subscriber`] per test
/// (`tracing::subscriber::with_default` or `set_default`), never globally.
#[derive(Debug)]
pub struct TraceCapture {
    provider: SdkTracerProvider,
    exporter: InMemorySpanExporter,
}

impl TraceCapture {
    /// Samples `sample_ratio` of new traces, as `traces.sample_ratio` does.
    pub fn new(sample_ratio: f64) -> Self {
        let exporter = InMemorySpanExporter::default();
        let provider = SdkTracerProvider::builder()
            .with_sampler(crate::sampler(sample_ratio))
            .with_simple_exporter(exporter.clone())
            .build();
        Self { provider, exporter }
    }

    /// The `tracing` layer exporting into this capture.
    pub fn layer<S>(&self) -> impl Layer<S> + use<S>
    where
        S: tracing::Subscriber + for<'span> LookupSpan<'span>,
    {
        tracing_opentelemetry::layer().with_tracer(self.provider.tracer("walle"))
    }

    /// A subscriber with only [`TraceCapture::layer`].
    pub fn subscriber(&self) -> impl tracing::Subscriber + Send + Sync + use<> {
        tracing_subscriber::registry().with(self.layer())
    }

    /// The spans ended so far, in end order.
    pub fn finished_spans(&self) -> Vec<SpanData> {
        self.exporter
            .get_finished_spans()
            .unwrap_or_else(|error| panic!("reading captured spans failed: {error}"))
    }
}

/// Cumulative metric values at one point in time. Attribute filters match when the listed
/// pairs are a subset of a series' attributes; several matching series are summed.
#[derive(Debug)]
pub struct Snapshot {
    metrics: Option<ResourceMetrics>,
}

trait Number: Copy {
    fn as_f64(self) -> f64;
}

impl Number for f64 {
    fn as_f64(self) -> f64 {
        self
    }
}

impl Number for u64 {
    fn as_f64(self) -> f64 {
        self as f64
    }
}

impl Number for i64 {
    fn as_f64(self) -> f64 {
        self as f64
    }
}

fn matches<'a>(
    mut attributes: impl Iterator<Item = &'a KeyValue>,
    wanted: &[(&str, &str)],
) -> bool {
    let present: Vec<&KeyValue> = attributes.by_ref().collect();
    wanted.iter().all(|(key, value)| {
        present
            .iter()
            .any(|kv| kv.key.as_str() == *key && kv.value.as_str() == *value)
    })
}

/// Histogram series matching the filter: (bounds, bucket counts, count, sum, min, max).
type Series = (Vec<f64>, Vec<u64>, u64, f64, Option<f64>, Option<f64>);

fn sum_points<T: Number>(
    data: &MetricData<T>,
    wanted: &[(&str, &str)],
    gauge: bool,
) -> Option<f64> {
    let values: Vec<f64> = match data {
        MetricData::Sum(sum) if !gauge => sum
            .data_points()
            .filter(|p| matches(p.attributes(), wanted))
            .map(|p| p.value().as_f64())
            .collect(),
        MetricData::Gauge(g) if gauge => g
            .data_points()
            .filter(|p| matches(p.attributes(), wanted))
            .map(|p| p.value().as_f64())
            .collect(),
        _ => return None,
    };
    (!values.is_empty()).then(|| values.iter().sum())
}

fn histogram_series<T: Number>(data: &MetricData<T>, wanted: &[(&str, &str)]) -> Vec<Series> {
    let MetricData::Histogram(histogram) = data else {
        return Vec::new();
    };
    histogram
        .data_points()
        .filter(|p| matches(p.attributes(), wanted))
        .map(|p| {
            (
                p.bounds().collect(),
                p.bucket_counts().collect(),
                p.count(),
                p.sum().as_f64(),
                p.min().map(Number::as_f64),
                p.max().map(Number::as_f64),
            )
        })
        .collect()
}

impl Snapshot {
    fn find(&self, name: &str) -> Option<&AggregatedMetrics> {
        self.metrics
            .as_ref()?
            .scope_metrics()
            .flat_map(|scope| scope.metrics())
            .find(|metric| metric.name() == name)
            .map(|metric| metric.data())
    }

    fn scalar(&self, name: &str, wanted: &[(&str, &str)], gauge: bool) -> Option<f64> {
        match self.find(name)? {
            AggregatedMetrics::F64(data) => sum_points(data, wanted, gauge),
            AggregatedMetrics::U64(data) => sum_points(data, wanted, gauge),
            AggregatedMetrics::I64(data) => sum_points(data, wanted, gauge),
        }
    }

    fn series(&self, name: &str, wanted: &[(&str, &str)]) -> Vec<Series> {
        match self.find(name) {
            Some(AggregatedMetrics::F64(data)) => histogram_series(data, wanted),
            Some(AggregatedMetrics::U64(data)) => histogram_series(data, wanted),
            Some(AggregatedMetrics::I64(data)) => histogram_series(data, wanted),
            None => Vec::new(),
        }
    }

    /// Counter (or up-down counter) value.
    pub fn counter(&self, name: &str, attributes: &[(&str, &str)]) -> Option<f64> {
        self.scalar(name, attributes, false)
    }

    /// Gauge value; several matching series are summed.
    pub fn gauge(&self, name: &str, attributes: &[(&str, &str)]) -> Option<f64> {
        self.scalar(name, attributes, true)
    }

    pub fn histogram_count(&self, name: &str, attributes: &[(&str, &str)]) -> Option<u64> {
        let series = self.series(name, attributes);
        (!series.is_empty()).then(|| series.iter().map(|s| s.2).sum())
    }

    pub fn histogram_sum(&self, name: &str, attributes: &[(&str, &str)]) -> Option<f64> {
        let series = self.series(name, attributes);
        (!series.is_empty()).then(|| series.iter().map(|s| s.3).sum())
    }

    /// Smallest recorded value across the matching series.
    pub fn histogram_min(&self, name: &str, attributes: &[(&str, &str)]) -> Option<f64> {
        self.series(name, attributes)
            .iter()
            .filter_map(|s| s.4)
            .reduce(f64::min)
    }

    /// Largest recorded value across the matching series.
    pub fn histogram_max(&self, name: &str, attributes: &[(&str, &str)]) -> Option<f64> {
        self.series(name, attributes)
            .iter()
            .filter_map(|s| s.5)
            .reduce(f64::max)
    }

    /// Bucket upper bounds of the first matching series.
    pub fn histogram_bounds(&self, name: &str, attributes: &[(&str, &str)]) -> Option<Vec<f64>> {
        self.series(name, attributes)
            .into_iter()
            .next()
            .map(|s| s.0)
    }

    /// The `q` quantile (0..=1), interpolated linearly within the bucket that holds it.
    /// Observations above the last bound report that bound.
    pub fn histogram_quantile(
        &self,
        name: &str,
        attributes: &[(&str, &str)],
        q: f64,
    ) -> Option<f64> {
        let series = self.series(name, attributes);
        let first = series.first()?;
        let bounds = first.0.clone();
        let mut counts = vec![0u64; first.1.len()];
        for (_, buckets, ..) in &series {
            for (total, count) in counts.iter_mut().zip(buckets) {
                *total += count;
            }
        }
        let total: u64 = counts.iter().sum();
        if total == 0 {
            return None;
        }
        let rank = q.clamp(0.0, 1.0) * total as f64;
        let mut cumulative = 0.0;
        for (index, count) in counts.iter().enumerate() {
            let count = *count as f64;
            if count > 0.0 && cumulative + count >= rank {
                let Some(&upper) = bounds.get(index) else {
                    return bounds.last().copied();
                };
                let lower = if index == 0 { 0.0 } else { bounds[index - 1] };
                return Some(lower + (upper - lower) * ((rank - cumulative) / count));
            }
            cumulative += count;
        }
        bounds.last().copied()
    }
}
