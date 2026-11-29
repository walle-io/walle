//! [`Totals`] of walle's own counters, read from a cumulative `ManualReader` that every
//! [`Telemetry`](crate::Telemetry) provider carries (D14), so they match what Prometheus or OTLP
//! show for the same process.

use std::sync::{Arc, Weak};
use std::time::Duration;

use opentelemetry::KeyValue;
use opentelemetry_sdk::error::OTelSdkResult;
use opentelemetry_sdk::metrics::data::{AggregatedMetrics, MetricData, ResourceMetrics};
use opentelemetry_sdk::metrics::reader::MetricReader;
use opentelemetry_sdk::metrics::{InstrumentKind, ManualReader, Pipeline, Temporality};
use walle_core::instances::{PipelineTotals, Totals};

const SOURCE_CHANGES: &str = "walle.source.changes";
const APPENDED: &str = "walle.log.append.changes";
const DELIVERIES: &str = "walle.deliveries";
const FILTERED: &str = "walle.filtered";
const PARKED: &str = "walle.parked";

/// Reads [`Totals`] on demand; cheap to clone. The default reader (that of a telemetry with no
/// provider of its own) always reads empty totals.
#[derive(Clone, Debug, Default)]
pub struct TotalsReader {
    reader: Option<Arc<ManualReader>>,
}

/// The [`MetricReader`] handed to the provider; it shares its `ManualReader` with the
/// [`TotalsReader`].
#[derive(Debug)]
pub(crate) struct SharedReader(Arc<ManualReader>);

impl MetricReader for SharedReader {
    fn register_pipeline(&self, pipeline: Weak<Pipeline>) {
        self.0.register_pipeline(pipeline);
    }

    fn collect(&self, rm: &mut ResourceMetrics) -> OTelSdkResult {
        self.0.collect(rm)
    }

    fn force_flush(&self) -> OTelSdkResult {
        self.0.force_flush()
    }

    fn shutdown_with_timeout(&self, timeout: Duration) -> OTelSdkResult {
        self.0.shutdown_with_timeout(timeout)
    }

    fn temporality(&self, _kind: InstrumentKind) -> Temporality {
        Temporality::Cumulative
    }
}

impl TotalsReader {
    /// A reader and the provider half to register with `SdkMeterProvider::with_reader`.
    pub(crate) fn new() -> (Self, SharedReader) {
        let reader = Arc::new(
            ManualReader::builder()
                .with_temporality(Temporality::Cumulative)
                .build(),
        );
        (
            Self {
                reader: Some(Arc::clone(&reader)),
            },
            SharedReader(reader),
        )
    }

    /// The totals since the provider was built. Empty when collection fails (the provider is
    /// shut down); never an error, so a heartbeat always has something to report.
    ///
    /// `walle.deliveries` outcomes (see `walle-worker`'s recorder) map as `ok` to `delivered`
    /// and every other one (`retryable`, `fatal`) to `failed`.
    pub fn totals(&self) -> Totals {
        let Some(reader) = &self.reader else {
            return Totals::default();
        };
        let mut metrics = ResourceMetrics::default();
        if let Err(error) = reader.collect(&mut metrics) {
            tracing::debug!(%error, "cannot collect counter totals");
            return Totals::default();
        }
        let mut totals = Totals::default();
        for metric in metrics.scope_metrics().flat_map(|scope| scope.metrics()) {
            let AggregatedMetrics::U64(MetricData::Sum(sum)) = metric.data() else {
                continue;
            };
            for point in sum.data_points() {
                let value = point.value();
                let attribute = |key: &str| attribute(point.attributes(), key);
                match metric.name() {
                    SOURCE_CHANGES => {
                        if let Some(source) = attribute("source") {
                            *totals.sources.entry(source).or_default() += value;
                        }
                    }
                    APPENDED => totals.appended += value,
                    DELIVERIES | FILTERED | PARKED => {
                        let Some(pipeline) = attribute("pipeline") else {
                            continue;
                        };
                        let entry: &mut PipelineTotals =
                            totals.pipelines.entry(pipeline).or_default();
                        match metric.name() {
                            DELIVERIES if attribute("outcome").as_deref() == Some("ok") => {
                                entry.delivered += value;
                            }
                            DELIVERIES => entry.failed += value,
                            FILTERED => entry.filtered += value,
                            _ => entry.parked += value,
                        }
                    }
                    _ => {}
                }
            }
        }
        totals
    }
}

fn attribute<'a>(mut attributes: impl Iterator<Item = &'a KeyValue>, key: &str) -> Option<String> {
    attributes
        .find(|kv| kv.key.as_str() == key)
        .map(|kv| kv.value.as_str().into_owned())
}
