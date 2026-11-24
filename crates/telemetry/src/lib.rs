//! walle telemetry: OTLP and Prometheus metric export, optional trace export, and the
//! instrument set the other crates record into.
//!
//! Telemetry never blocks or fails the data path: exporter errors are logged by the SDK,
//! never returned to the recording call sites.

mod config;
mod instruments;
mod metered_log;
mod prometheus;
#[cfg(feature = "testing")]
pub mod testing;
pub mod trace;

use std::net::SocketAddr;
use std::time::Duration;

use opentelemetry::metrics::{Meter, MeterProvider as _};
use opentelemetry::trace::TracerProvider as _;
use opentelemetry_otlp::{Protocol, WithExportConfig};
use opentelemetry_sdk::Resource;
use opentelemetry_sdk::metrics::{PeriodicReader, SdkMeterProvider};
use opentelemetry_sdk::trace::{Sampler, SdkTracer, SdkTracerProvider};
use tracing_subscriber::Layer;
use tracing_subscriber::registry::LookupSpan;

pub use config::{OtlpConfig, OtlpProtocol, PrometheusConfig, TelemetryConfig, TraceConfig};
pub use instruments::{
    BATCH_EVENT_BOUNDARIES, BackfillMetrics, LATENCY_BOUNDARIES, LogMetrics, SourceMetrics,
    WorkerMetrics,
};
pub use metered_log::MeteredLog;

const METER_NAME: &str = "walle";
const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Debug, thiserror::Error)]
pub enum TelemetryError {
    #[error("invalid telemetry config: {0}")]
    Config(String),
    #[error("cannot bind the prometheus listener on {addr}: {source}")]
    PrometheusBind {
        addr: SocketAddr,
        source: std::io::Error,
    },
    #[error("cannot build the OTLP {signal} exporter for {endpoint}: {message}")]
    Exporter {
        signal: &'static str,
        endpoint: String,
        message: String,
    },
}

/// Running telemetry: the providers, the optional Prometheus endpoint and the meter.
#[derive(Debug)]
pub struct Telemetry {
    meter: Meter,
    meter_provider: Option<SdkMeterProvider>,
    tracer_provider: Option<SdkTracerProvider>,
    tracer: Option<SdkTracer>,
    prometheus_addr: Option<SocketAddr>,
    server: Option<prometheus::Server>,
    sample_interval: Duration,
}

impl Telemetry {
    /// Starts the configured exporters. `None` yields a no-op meter and nothing listens.
    ///
    /// The Prometheus listener is bound before this returns. OTLP exporters connect lazily, so
    /// an unreachable collector never delays startup. Must run inside a tokio runtime.
    pub async fn start(config: Option<&TelemetryConfig>) -> Result<Self, TelemetryError> {
        let Some(config) = config else {
            return Ok(Self::noop());
        };
        config.validate()?;

        let bound = match &config.prometheus {
            Some(prometheus) => Some(prometheus::bind(prometheus.listen).await?),
            None => None,
        };

        let resource = Resource::builder()
            .with_service_name(config.service_name.clone())
            .build();
        let mut meters = SdkMeterProvider::builder().with_resource(resource.clone());
        if let Some(otlp) = &config.otlp {
            let exporter = metric_exporter(otlp)?;
            let reader = PeriodicReader::builder(exporter)
                .with_interval(otlp.export_interval)
                .build();
            meters = meters.with_reader(reader);
        }
        let mut registry = None;
        if bound.is_some() {
            let created = ::prometheus::Registry::new();
            let exporter = opentelemetry_prometheus::exporter()
                .with_registry(created.clone())
                .build()
                .map_err(|error| TelemetryError::Config(format!("prometheus exporter: {error}")))?;
            meters = meters.with_reader(exporter);
            registry = Some(created);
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

        let (prometheus_addr, server) = match (bound, registry) {
            (Some(bound), Some(registry)) => {
                (Some(bound.addr), Some(prometheus::serve(bound, registry)))
            }
            _ => (None, None),
        };

        Ok(Self {
            meter,
            meter_provider: Some(meter_provider),
            tracer_provider,
            tracer,
            prometheus_addr,
            server,
            sample_interval: config.sample_interval,
        })
    }

    fn noop() -> Self {
        let provider = opentelemetry::metrics::noop::NoopMeterProvider::new();
        Self::with_meter(provider.meter(METER_NAME))
    }

    /// A telemetry that only hands out `meter`, with no exporters of its own.
    pub(crate) fn with_meter(meter: Meter) -> Self {
        Self {
            meter,
            meter_provider: None,
            tracer_provider: None,
            tracer: None,
            prometheus_addr: None,
            server: None,
            sample_interval: Duration::from_secs(5),
        }
    }

    pub fn meter(&self) -> Meter {
        self.meter.clone()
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

    /// The bound address of the Prometheus endpoint (resolves a port 0 `listen`).
    pub fn prometheus_addr(&self) -> Option<SocketAddr> {
        self.prometheus_addr
    }

    /// Period of the gauge sampler.
    pub fn sample_interval(&self) -> Duration {
        self.sample_interval
    }

    /// Stops the endpoint and flushes the exporters, waiting at most five seconds.
    pub async fn shutdown(self) {
        if let Some(server) = self.server {
            server.stop().await;
        }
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
