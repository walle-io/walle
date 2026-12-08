//! The configuration every AWS sink shares (`sink.config`, flattened into each kind's config).

use std::fmt;

use serde::Deserialize;
use url::Url;
use walle_core::sink::SinkError;

/// Settings common to the `sqs` and `sns` sinks. Credentials are never configured here (no static
/// keys): the SDK's default chain provides them, optionally a named profile and an assumed role.
#[derive(Debug, Clone, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct AwsConfig {
    /// The region. Omitted: the region inside the queue URL or topic ARN, else the SDK chain
    /// (`AWS_REGION`, the profile). A region that differs from the one in the queue URL or topic
    /// ARN is refused.
    pub region: Option<String>,
    /// An `http://` or `https://` endpoint, for emulators, VPC endpoints and FIPS endpoints.
    #[schemars(with = "Option<String>")]
    pub endpoint_url: Option<Url>,
    /// Omitted: the default credential chain.
    pub auth: Option<AwsAuth>,
    /// The SDK's `operation_attempt_timeout`, 1 to 600000.
    #[serde(default = "default_request_timeout_ms")]
    pub request_timeout_ms: u64,
    /// The connect timeout, 1 to 600000.
    #[serde(default = "default_connect_timeout_ms")]
    pub connect_timeout_ms: u64,
    /// Attempts per batch request inside one `deliver` (fence-checked; whole-request retryable
    /// errors only), 1 to 10. The SDK's own retries are off.
    #[serde(default = "default_max_attempts")]
    pub max_attempts: u32,
    /// Batch requests in flight in one `deliver`, 1 to 256.
    #[serde(default = "default_max_in_flight")]
    pub max_in_flight: usize,
}

fn default_request_timeout_ms() -> u64 {
    10_000
}
fn default_connect_timeout_ms() -> u64 {
    5_000
}
fn default_max_attempts() -> u32 {
    3
}
fn default_max_in_flight() -> usize {
    16
}
fn default_session_name() -> String {
    "walle".into()
}
fn default_duration_s() -> u32 {
    3600
}

impl Default for AwsConfig {
    fn default() -> Self {
        Self {
            region: None,
            endpoint_url: None,
            auth: None,
            request_timeout_ms: default_request_timeout_ms(),
            connect_timeout_ms: default_connect_timeout_ms(),
            max_attempts: default_max_attempts(),
            max_in_flight: default_max_in_flight(),
        }
    }
}

/// `sink.config.auth`: where the credentials come from.
#[derive(Debug, Clone, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct AwsAuth {
    /// A named profile of the shared AWS config and credentials files.
    pub profile: Option<String>,
    /// Assume a role on top of the base credentials.
    pub assume_role: Option<AssumeRole>,
}

/// `auth.assume_role`.
#[derive(Clone, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct AssumeRole {
    /// The ARN of the role.
    pub role_arn: String,
    /// The external id, when the role's trust policy requires one; normally `${VAR}`.
    pub external_id: Option<String>,
    /// The session name, as shown in CloudTrail.
    #[serde(default = "default_session_name")]
    pub session_name: String,
    /// The session length in seconds, 900 to 43200.
    #[serde(default = "default_duration_s")]
    pub duration_s: u32,
}

impl fmt::Debug for AssumeRole {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AssumeRole")
            .field("role_arn", &self.role_arn)
            .field("external_id", &self.external_id.as_ref().map(|_| "***"))
            .field("session_name", &self.session_name)
            .field("duration_s", &self.duration_s)
            .finish()
    }
}

fn check_range(name: &str, value: u64, min: u64, max: u64) -> Result<(), SinkError> {
    if (min..=max).contains(&value) {
        Ok(())
    } else {
        Err(SinkError::fatal(format!(
            "{name} is {value}, not in {min} to {max}"
        )))
    }
}

impl AwsConfig {
    /// The checks a config must pass before a sink is built.
    pub fn validate(&self) -> Result<(), SinkError> {
        check_range("request_timeout_ms", self.request_timeout_ms, 1, 600_000)?;
        check_range("connect_timeout_ms", self.connect_timeout_ms, 1, 600_000)?;
        check_range("max_attempts", self.max_attempts.into(), 1, 10)?;
        check_range("max_in_flight", self.max_in_flight as u64, 1, 256)?;
        if let Some(region) = &self.region
            && region.trim().is_empty()
        {
            return Err(SinkError::fatal("region is empty"));
        }
        if let Some(url) = &self.endpoint_url {
            if !matches!(url.scheme(), "http" | "https") || url.host_str().is_none() {
                return Err(SinkError::fatal(
                    "endpoint_url must be an http:// or https:// URL with a host",
                ));
            }
            if !url.username().is_empty() || url.password().is_some() {
                return Err(SinkError::fatal(
                    "endpoint_url must not carry credentials; credentials come from `auth` or the \
                     AWS credential chain",
                ));
            }
        }
        if let Some(auth) = &self.auth {
            if auth.profile.as_deref().is_some_and(|p| p.trim().is_empty()) {
                return Err(SinkError::fatal("auth.profile is empty"));
            }
            if let Some(role) = &auth.assume_role {
                if !role.role_arn.starts_with("arn:") {
                    return Err(SinkError::fatal(
                        "auth.assume_role.role_arn must be an ARN (arn:...)",
                    ));
                }
                if role.session_name.is_empty() || role.session_name.len() > 64 {
                    return Err(SinkError::fatal(
                        "auth.assume_role.session_name must be 1 to 64 characters",
                    ));
                }
                check_range(
                    "auth.assume_role.duration_s",
                    role.duration_s.into(),
                    900,
                    43_200,
                )?;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(json: &str) -> Result<AwsConfig, serde_json::Error> {
        serde_json::from_str(json)
    }

    #[test]
    fn config_defaults() {
        let c = parse("{}").unwrap();
        assert_eq!(c.region, None);
        assert_eq!(c.endpoint_url, None);
        assert!(c.auth.is_none());
        assert_eq!(c.request_timeout_ms, 10_000);
        assert_eq!(c.connect_timeout_ms, 5_000);
        assert_eq!(c.max_attempts, 3);
        assert_eq!(c.max_in_flight, 16);
        c.validate().unwrap();
        let role = parse(r#"{"auth":{"assume_role":{"role_arn":"arn:aws:iam::1:role/r"}}}"#)
            .unwrap()
            .auth
            .unwrap()
            .assume_role
            .unwrap();
        assert_eq!(role.session_name, "walle");
        assert_eq!(role.duration_s, 3600);
        assert_eq!(role.external_id, None);
    }

    #[test]
    fn unknown_field_rejected() {
        assert!(parse(r#"{"regoin":"x"}"#).is_err());
        assert!(parse(r#"{"auth":{"password":"x"}}"#).is_err());
        assert!(parse(r#"{"auth":{"assume_role":{"role_arn":"arn:x","token":"x"}}}"#).is_err());
    }

    #[test]
    fn ranges_enforced() {
        let bad = |json: &str| parse(json).unwrap().validate().unwrap_err().message;
        assert!(bad(r#"{"max_attempts":0}"#).contains("max_attempts"));
        assert!(bad(r#"{"max_attempts":11}"#).contains("max_attempts"));
        assert!(bad(r#"{"max_in_flight":0}"#).contains("max_in_flight"));
        assert!(bad(r#"{"max_in_flight":257}"#).contains("max_in_flight"));
        assert!(bad(r#"{"request_timeout_ms":0}"#).contains("request_timeout_ms"));
        assert!(bad(r#"{"connect_timeout_ms":600001}"#).contains("connect_timeout_ms"));
        let role = |d: u32| {
            format!(
                r#"{{"auth":{{"assume_role":{{"role_arn":"arn:aws:iam::1:role/r","duration_s":{d}}}}}}}"#
            )
        };
        assert!(bad(&role(899)).contains("duration_s"));
        assert!(bad(&role(43_201)).contains("duration_s"));
        parse(&role(900)).unwrap().validate().unwrap();
        parse(&role(43_200)).unwrap().validate().unwrap();
        assert!(bad(r#"{"endpoint_url":"ftp://x"}"#).contains("endpoint_url"));
        assert!(bad(r#"{"endpoint_url":"http://u:p@h"}"#).contains("credentials"));
    }

    #[test]
    fn debug_hides_external_id() {
        let c = parse(
            r#"{"auth":{"assume_role":{"role_arn":"arn:aws:iam::1:role/r","external_id":"s3cr3t-id"}}}"#,
        )
        .unwrap();
        let shown = format!("{c:?}");
        assert!(!shown.contains("s3cr3t-id"), "{shown}");
        assert!(shown.contains("***"), "{shown}");
    }
}
