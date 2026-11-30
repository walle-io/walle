//! Telemetry configuration: the `telemetry:` block of `walle.yaml`.

use std::time::Duration;

use serde::{Deserialize, Deserializer};

use crate::TelemetryError;

/// The whole `telemetry:` block. Omitted from the config, everything is off.
#[derive(Debug, Clone, PartialEq, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct TelemetryConfig {
    /// The `service.name` resource attribute of exported metrics and traces.
    #[serde(default = "default_service_name")]
    pub service_name: String,
    /// Omitted: no OTLP export.
    #[serde(default)]
    pub otlp: Option<OtlpConfig>,
    /// Trace sampling.
    #[serde(default)]
    pub traces: TraceConfig,
    /// Feeds `GET /metrics` on the admin listener. Default: off.
    #[serde(default)]
    pub prometheus: bool,
    /// Period of the gauge sampler (slot and log lag). A humantime duration, e.g. `30s`.
    #[serde(
        default = "default_sample_interval",
        deserialize_with = "duration",
        serialize_with = "walle_core::config_schema::ser_duration"
    )]
    #[schemars(with = "String")]
    pub sample_interval: Duration,
}

impl Default for TelemetryConfig {
    fn default() -> Self {
        Self {
            service_name: default_service_name(),
            otlp: None,
            traces: TraceConfig::default(),
            prometheus: false,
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

/// OTLP export of metrics and traces.
// `Debug` shows the endpoint without its userinfo and query (they can hold credentials).
#[derive(Clone, PartialEq, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct OtlpConfig {
    /// The collector's URL: `http://` or `https://`.
    pub endpoint: String,
    /// The OTLP transport.
    #[serde(default)]
    pub protocol: OtlpProtocol,
    /// Metrics push interval. A humantime duration, e.g. `30s`.
    #[serde(
        default = "default_export_interval",
        deserialize_with = "duration",
        serialize_with = "walle_core::config_schema::ser_duration"
    )]
    #[schemars(with = "String")]
    pub export_interval: Duration,
}

impl std::fmt::Debug for OtlpConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OtlpConfig")
            .field("endpoint", &redact_endpoint(&self.endpoint))
            .field("protocol", &self.protocol)
            .field("export_interval", &self.export_interval)
            .finish()
    }
}

/// `endpoint` as scheme, host, port and path: no userinfo, query or fragment, all of which can
/// carry a credential. (The binary's `redact::redact_url` keeps the user name and `sslmode`, and
/// depends on this crate, so it cannot be used here.)
///
/// Userinfo is cut before any other parsing: everything up to the last `@` is dropped, so a
/// password holding an unencoded `/`, `?` or `#` never shows. (An `@` in a path or query loses
/// the text before it too; this is a display, and losing text beats leaking a secret.)
fn redact_endpoint(endpoint: &str) -> String {
    let (scheme, rest) = endpoint.split_once("://").unwrap_or(("", endpoint));
    let rest = rest.rsplit_once('@').map_or(rest, |(_, after)| after);
    let rest = rest.split(['?', '#']).next().unwrap_or_default();
    match scheme.is_empty() {
        true => rest.to_owned(),
        false => format!("{scheme}://{rest}"),
    }
}

/// OTLP transport.
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize, serde::Serialize, schemars::JsonSchema,
)]
#[serde(rename_all = "lowercase")]
pub enum OtlpProtocol {
    /// gRPC.
    #[default]
    Grpc,
    /// HTTP with protobuf bodies.
    Http,
}

/// `telemetry.traces`: trace sampling.
#[derive(Debug, Clone, PartialEq, Deserialize, schemars::JsonSchema)]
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn otlp_debug_hides_credentials() {
        let otlp = OtlpConfig {
            endpoint: "https://u:pw@c:4317/v1?token=x#frag".into(),
            protocol: OtlpProtocol::Grpc,
            export_interval: Duration::from_secs(10),
        };
        let shown = format!("{otlp:?}");
        assert!(!shown.contains("pw"), "{shown}");
        assert!(!shown.contains("token=x"), "{shown}");
        assert!(!shown.contains("u:"), "{shown}");
        assert!(shown.contains("https://c:4317/v1"), "{shown}");
        // A whole telemetry block is covered through its derive.
        let config = TelemetryConfig {
            otlp: Some(otlp),
            ..TelemetryConfig::default()
        };
        assert!(!format!("{config:?}").contains("pw"));
    }

    #[test]
    fn redact_endpoint_never_shows_userinfo() {
        let cases = [
            ("https://u:p/w@h", "https://h"),
            ("https://u:p?x@h", "https://h"),
            ("https://u:p#x@h:4317/v1", "https://h:4317/v1"),
            ("https://u:p@w@h/v1?q=1", "https://h/v1"),
            ("https://h:4317/v1/traces", "https://h:4317/v1/traces"),
            ("http://h:4318", "http://h:4318"),
            ("https://u:pw@c:4317/v1?token=x#frag", "https://c:4317/v1"),
            ("h:4317/v1?token=x", "h:4317/v1"),
        ];
        for (input, want) in cases {
            let shown = redact_endpoint(input);
            assert_eq!(shown, want, "{input}");
            for secret in ["u:", ":p", "pw", "token"] {
                assert!(!shown.contains(secret), "{input} -> {shown}");
            }
        }
    }
}
