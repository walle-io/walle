//! walle telemetry: OTLP and Prometheus metric export, optional trace export, and the
//! instrument set the other crates record into.
//!
//! Telemetry never blocks or fails the data path: exporter errors are logged by the SDK,
//! never returned to the recording call sites.

mod cluster;
mod config;
mod encoder;
mod instruments;
mod metered_log;
mod replay;
mod retention;
#[cfg(feature = "testing")]
pub mod testing;
mod totals;
pub mod trace;

use std::time::Duration;

use opentelemetry::KeyValue;
use opentelemetry::metrics::{Meter, MeterProvider as _};
use opentelemetry::trace::TracerProvider as _;
use opentelemetry_otlp::{Protocol, WithExportConfig};
use opentelemetry_sdk::Resource;
use opentelemetry_sdk::metrics::{PeriodicReader, SdkMeterProvider};
use opentelemetry_sdk::trace::{Sampler, SdkTracer, SdkTracerProvider};
use tracing_subscriber::Layer;
use tracing_subscriber::registry::LookupSpan;
use uuid::Uuid;

pub use cluster::ClusterMetrics;
pub use config::{OtlpConfig, OtlpProtocol, TelemetryConfig, TraceConfig};
pub use encoder::MetricsEncoder;
pub use instruments::{
    BATCH_EVENT_BOUNDARIES, BackfillMetrics, DevloopMetrics, LATENCY_BOUNDARIES, LogMetrics,
    NatsMetrics, PoolMetrics, PythonMetrics, SinkRequestMetrics, SourceMetrics, WorkerMetrics,
};
pub use metered_log::MeteredLog;
pub use replay::{ReplayMetrics, RunningReplay};
pub use retention::RetentionMetrics;
pub use totals::TotalsReader;
pub use walle_core::instances::{PipelineTotals, Totals};

const METER_NAME: &str = "walle";
const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Debug, thiserror::Error)]
pub enum TelemetryError {
    #[error("invalid telemetry config: {0}")]
    Config(String),
    #[error("cannot build the OTLP {signal} exporter for {endpoint}: {message}")]
    Exporter {
        signal: &'static str,
        endpoint: String,
        message: String,
    },
}

/// Running telemetry: the providers, the Prometheus registry, the meter and the counter totals.
#[derive(Debug)]
pub struct Telemetry {
    meter: Meter,
    meter_provider: Option<SdkMeterProvider>,
    totals: TotalsReader,
    tracer_provider: Option<SdkTracerProvider>,
    tracer: Option<SdkTracer>,
    encoder: Option<MetricsEncoder>,
    sample_interval: Duration,
    instance: Option<Uuid>,
}

impl Telemetry {
    /// Starts the configured exporters. Every provider also carries the cumulative reader behind
    /// [`Telemetry::totals`]; `None` builds a provider with only that reader, so nothing is
    /// exported.
    ///
    /// Nothing listens: the Prometheus text is served by the caller's listener through
    /// [`Telemetry::metrics_encoder`]. OTLP exporters connect lazily, so an unreachable
    /// collector never delays startup. Must run inside a tokio runtime.
    pub async fn start(config: Option<&TelemetryConfig>) -> Result<Self, TelemetryError> {
        Self::start_instance(config, None).await
    }

    /// [`start`](Self::start) for a process with instance id `instance`: in distributed mode the
    /// metric and trace resource carries `service.instance.id = <instance>` (single mode passes
    /// `None`: a new id per restart would only churn series). The id is kept for
    /// [`Telemetry::instance_id`], so the process registers under the same id.
    pub async fn start_instance(
        config: Option<&TelemetryConfig>,
        instance: Option<Uuid>,
    ) -> Result<Self, TelemetryError> {
        let (totals, totals_reader) = TotalsReader::new();
        let Some(config) = config else {
            let meter_provider = SdkMeterProvider::builder()
                .with_reader(totals_reader)
                .build();
            let mut telemetry = Self::with_meter(meter_provider.meter(METER_NAME));
            telemetry.meter_provider = Some(meter_provider);
            telemetry.totals = totals;
            telemetry.instance = instance;
            return Ok(telemetry);
        };
        config.validate()?;

        let resource = resource(config, instance);
        let mut meters = SdkMeterProvider::builder()
            .with_resource(resource.clone())
            .with_reader(totals_reader);
        if let Some(otlp) = &config.otlp {
            let exporter = metric_exporter(otlp)?;
            let reader = PeriodicReader::builder(exporter)
                .with_interval(otlp.export_interval)
                .build();
            meters = meters.with_reader(reader);
        }
        let mut encoder = None;
        if config.prometheus {
            let created = ::prometheus::Registry::new();
            let exporter = opentelemetry_prometheus::exporter()
                .with_registry(created.clone())
                .build()
                .map_err(|error| TelemetryError::Config(format!("prometheus exporter: {error}")))?;
            meters = meters.with_reader(exporter);
            encoder = Some(MetricsEncoder::new(created));
        }
        let meter_provider = meters.build();
        let meter = meter_provider.meter(METER_NAME);

        let (tracer_provider, tracer) = match (&config.otlp, config.traces.sample_ratio) {
            (Some(otlp), ratio) if ratio > 0.0 => {
                let provider = SdkTracerProvider::builder()
                    .with_resource(resource)
                    .with_sampler(sampler(ratio))
                    .with_batch_exporter(span_exporter(otlp)?)
                    .build();
                let tracer = provider.tracer(METER_NAME);
                (Some(provider), Some(tracer))
            }
            _ => (None, None),
        };

        Ok(Self {
            meter,
            meter_provider: Some(meter_provider),
            totals,
            tracer_provider,
            tracer,
            encoder,
            sample_interval: config.sample_interval,
            instance,
        })
    }

    /// A telemetry that only hands out `meter`, with no exporters of its own; its totals are
    /// always empty.
    pub(crate) fn with_meter(meter: Meter) -> Self {
        Self {
            meter,
            meter_provider: None,
            totals: TotalsReader::default(),
            tracer_provider: None,
            tracer: None,
            encoder: None,
            sample_interval: Duration::from_secs(5),
            instance: None,
        }
    }

    /// The instance id given to [`Telemetry::start_instance`] (distributed mode).
    pub fn instance_id(&self) -> Option<Uuid> {
        self.instance
    }

    pub fn meter(&self) -> Meter {
        self.meter.clone()
    }

    /// The totals of walle's own counters since `start` (see [`TotalsReader::totals`]).
    pub fn totals(&self) -> Totals {
        self.totals.totals()
    }

    /// A handle that reads [`Telemetry::totals`], for tasks that outlive a borrow of `self`.
    pub fn totals_reader(&self) -> TotalsReader {
        self.totals.clone()
    }

    /// The `tracing` layer that exports spans, when traces are enabled.
    pub fn tracing_layer<S>(&self) -> Option<impl Layer<S> + use<S>>
    where
        S: tracing::Subscriber + for<'span> LookupSpan<'span>,
    {
        self.tracer
            .clone()
            .map(|tracer| tracing_opentelemetry::layer().with_tracer(tracer))
    }

    /// Renders the Prometheus text exposition; `Some` when `telemetry.prometheus` is on.
    pub fn metrics_encoder(&self) -> Option<MetricsEncoder> {
        self.encoder.clone()
    }

    /// Period of the gauge sampler.
    pub fn sample_interval(&self) -> Duration {
        self.sample_interval
    }

    /// Flushes the exporters, waiting at most five seconds.
    pub async fn shutdown(self) {
        // One deadline for both flushes, each on its own blocking task, so a slow metrics
        // flush cannot starve the trace flush.
        let deadline = tokio::time::Instant::now() + SHUTDOWN_TIMEOUT;
        let meters = self.meter_provider.map(|meters| {
            tokio::task::spawn_blocking(move || {
                if let Err(error) = meters.shutdown_with_timeout(SHUTDOWN_TIMEOUT) {
                    tracing::warn!(%error, "metrics flush on shutdown failed");
                }
            })
        });
        let tracers = self.tracer_provider.map(|tracers| {
            tokio::task::spawn_blocking(move || {
                if let Err(error) = tracers.shutdown_with_timeout(SHUTDOWN_TIMEOUT) {
                    tracing::warn!(%error, "trace flush on shutdown failed");
                }
            })
        });
        for flush in [meters, tracers].into_iter().flatten() {
            if tokio::time::timeout_at(deadline, flush).await.is_err() {
                tracing::warn!("telemetry flush timed out on shutdown");
            }
        }
    }
}

/// The OpenTelemetry resource of the metric and trace providers: `service.name`, plus
/// `service.instance.id` when `instance` is given (distributed mode only).
pub fn resource(config: &TelemetryConfig, instance: Option<Uuid>) -> Resource {
    let mut builder = Resource::builder().with_service_name(config.service_name.clone());
    if let Some(instance) = instance {
        builder =
            builder.with_attribute(KeyValue::new("service.instance.id", instance.to_string()));
    }
    builder.build()
}

/// Samples `ratio` of new traces and follows the parent's decision for continued ones.
pub(crate) fn sampler(ratio: f64) -> Sampler {
    Sampler::ParentBased(Box::new(Sampler::TraceIdRatioBased(ratio)))
}

/// OTLP/HTTP signal endpoint: the configured endpoint is the collector base URL.
fn http_endpoint(endpoint: &str, signal: &str) -> String {
    format!("{}/v1/{signal}", endpoint.trim_end_matches('/'))
}

fn metric_exporter(
    otlp: &OtlpConfig,
) -> Result<opentelemetry_otlp::MetricExporter, TelemetryError> {
    let builder = opentelemetry_otlp::MetricExporter::builder();
    let built = match otlp.protocol {
        OtlpProtocol::Grpc => builder
            .with_tonic()
            .with_endpoint(otlp.endpoint.clone())
            .build(),
        OtlpProtocol::Http => builder
            .with_http()
            .with_protocol(Protocol::HttpBinary)
            .with_endpoint(http_endpoint(&otlp.endpoint, "metrics"))
            .build(),
    };
    built.map_err(|error| TelemetryError::Exporter {
        signal: "metrics",
        endpoint: otlp.endpoint.clone(),
        message: error.to_string(),
    })
}

fn span_exporter(otlp: &OtlpConfig) -> Result<opentelemetry_otlp::SpanExporter, TelemetryError> {
    let builder = opentelemetry_otlp::SpanExporter::builder();
    let built = match otlp.protocol {
        OtlpProtocol::Grpc => builder
            .with_tonic()
            .with_endpoint(otlp.endpoint.clone())
            .build(),
        OtlpProtocol::Http => builder
            .with_http()
            .with_protocol(Protocol::HttpBinary)
            .with_endpoint(http_endpoint(&otlp.endpoint, "traces"))
            .build(),
    };
    built.map_err(|error| TelemetryError::Exporter {
        signal: "traces",
        endpoint: otlp.endpoint.clone(),
        message: error.to_string(),
    })
}
