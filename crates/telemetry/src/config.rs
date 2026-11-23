//! Telemetry configuration: the `telemetry:` block of `walle.yaml`.

use std::net::SocketAddr;
use std::time::Duration;

use serde::{Deserialize, Deserializer};

use crate::TelemetryError;

/// The whole `telemetry:` block. Omitted from the config, everything is off.
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TelemetryConfig {
    #[serde(default = "default_service_name")]
    pub service_name: String,
    /// Omitted: no OTLP export.
    #[serde(default)]
    pub otlp: Option<OtlpConfig>,
    #[serde(default)]
    pub traces: TraceConfig,
    /// Omitted: no Prometheus endpoint.
    #[serde(default)]
    pub prometheus: Option<PrometheusConfig>,
    /// Period of the gauge sampler (slot and log lag).
    #[serde(default = "default_sample_interval", deserialize_with = "duration")]
    pub sample_interval: Duration,
}

impl Default for TelemetryConfig {
    fn default() -> Self {
        Self {
            service_name: default_service_name(),
            otlp: None,
            traces: TraceConfig::default(),
            prometheus: None,
            sample_interval: default_sample_interval(),
        }
    }
}

impl TelemetryConfig {
    /// Checks cross-field rules the types cannot express.
    pub fn validate(&self) -> Result<(), TelemetryError> {
        let ratio = self.traces.sample_ratio;
        if !(0.0..=1.0).contains(&ratio) {
            return Err(TelemetryError::Config(format!(
                "telemetry.traces.sample_ratio must be within [0, 1], got {ratio}"
            )));
        }
        if ratio > 0.0 && self.otlp.is_none() {
            return Err(TelemetryError::Config(
                "telemetry.traces.sample_ratio > 0 requires telemetry.otlp".into(),
            ));
        }
        if self.sample_interval.is_zero() {
            return Err(TelemetryError::Config(
                "telemetry.sample_interval must be positive".into(),
            ));
        }
        if let Some(otlp) = &self.otlp {
            if otlp.export_interval.is_zero() {
                return Err(TelemetryError::Config(
                    "telemetry.otlp.export_interval must be positive".into(),
                ));
            }
            let endpoint = otlp.endpoint.as_str();
            if !(endpoint.starts_with("http://") || endpoint.starts_with("https://")) {
                return Err(TelemetryError::Config(format!(
                    "telemetry.otlp.endpoint must start with http:// or https://, got {endpoint:?}"
                )));
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OtlpConfig {
    pub endpoint: String,
    #[serde(default)]
    pub protocol: OtlpProtocol,
    /// Metrics push interval.
    #[serde(default = "default_export_interval", deserialize_with = "duration")]
    pub export_interval: Duration,
}

/// OTLP transport.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum OtlpProtocol {
    #[default]
    Grpc,
    /// HTTP with protobuf bodies.
    Http,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TraceConfig {
    /// Fraction of root spans sampled, within [0, 1]. Above 0 requires `otlp`.
    #[serde(default)]
    pub sample_ratio: f64,
}

impl Default for TraceConfig {
    fn default() -> Self {
        Self { sample_ratio: 0.0 }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PrometheusConfig {
    /// Address of the `GET /metrics` listener; port 0 binds an ephemeral port.
    pub listen: SocketAddr,
}

fn default_service_name() -> String {
    "walle".into()
}

fn default_sample_interval() -> Duration {
    Duration::from_secs(5)
}

fn default_export_interval() -> Duration {
    Duration::from_secs(10)
}

fn duration<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Duration, D::Error> {
    let text = String::deserialize(deserializer)?;
    humantime::parse_duration(&text).map_err(serde::de::Error::custom)
}
