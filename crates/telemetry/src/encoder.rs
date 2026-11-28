//! Prometheus text exposition of the registry fed by the OTel reader.

use prometheus::{Registry, TextEncoder};

/// Renders the metrics registry; the caller decides where to serve it.
#[derive(Clone, Debug)]
pub struct MetricsEncoder {
    registry: Registry,
}

impl MetricsEncoder {
    pub(crate) fn new(registry: Registry) -> Self {
        Self { registry }
    }

    /// The metrics in the Prometheus text format 0.0.4.
    pub fn encode(&self) -> Result<String, String> {
        TextEncoder::new()
            .encode_to_string(&self.registry.gather())
            .map_err(|error| error.to_string())
    }
}
