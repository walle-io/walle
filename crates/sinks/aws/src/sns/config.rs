//! `sink.config` of `kind: sns`.

use serde::Deserialize;
use walle_core::sink::SinkError;

use crate::client::{check_config_region, region_from_arn};
use crate::config::AwsConfig;
use crate::redact::redact_userinfo;

/// The largest SNS message, and the default `max_message_bytes`.
const MAX_MESSAGE_BYTES: usize = 262_144;
/// The smallest `max_message_bytes`.
const MIN_MESSAGE_BYTES: usize = 1024;

fn default_max_message_bytes() -> usize {
    MAX_MESSAGE_BYTES
}

/// The `sns` sink's settings: the topic, the message size limit and the common AWS settings.
#[derive(Debug, Clone, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SnsConfig {
    /// The topic ARN, `arn:<partition>:sns:<region>:<account>:<name>`. FIFO when the name ends in
    /// `.fifo`.
    pub topic_arn: String,
    /// The largest message (body plus attributes, as AWS counts them) and request, 1024 to
    /// 262144. A larger change is `Fatal`.
    #[serde(default = "default_max_message_bytes")]
    pub max_message_bytes: usize,
    #[serde(flatten)]
    pub aws: AwsConfig,
}

impl SnsConfig {
    /// Parse `sink.config`; a malformed config is `Fatal`.
    pub fn from_value(value: serde_json::Value) -> Result<Self, SinkError> {
        // A serde error may quote the value it refused (an unparsable `endpoint_url`).
        serde_json::from_value(value).map_err(|e| {
            SinkError::fatal(format!(
                "invalid sns config: {}",
                redact_userinfo(&e.to_string())
            ))
        })
    }

    /// The checks a config must pass before the sink is built.
    pub fn validate(&self) -> Result<(), SinkError> {
        check_topic_arn(&self.topic_arn)?;
        if !(MIN_MESSAGE_BYTES..=MAX_MESSAGE_BYTES).contains(&self.max_message_bytes) {
            return Err(SinkError::fatal(format!(
                "max_message_bytes is {}, not in {MIN_MESSAGE_BYTES} to {MAX_MESSAGE_BYTES}",
                self.max_message_bytes
            )));
        }
        check_config_region(
            self.aws.region.as_deref(),
            region_from_arn(&self.topic_arn).as_deref(),
            "topic_arn",
        )?;
        self.aws.validate()
    }
}

/// A topic ARN, configured or routed: `arn:<partition>:sns:<region>:<account>:<name>`, with a
/// 12-digit account and a name of 1 to 256 letters, digits, `-` and `_`, optionally ending in
/// `.fifo`. The ARN is only ever quoted with credentials redacted.
pub(crate) fn check_topic_arn(arn: &str) -> Result<(), SinkError> {
    let bad = |why: &str| SinkError::fatal(format!("topic_arn {:?} {why}", redact_userinfo(arn)));
    let parts: Vec<&str> = arn.split(':').collect();
    let [prefix, partition, service, _region, account, name] = parts.as_slice() else {
        return Err(bad("is not arn:<partition>:sns:<region>:<account>:<name>"));
    };
    if *prefix != "arn" || *service != "sns" {
        return Err(bad("is not arn:<partition>:sns:<region>:<account>:<name>"));
    }
    if partition.is_empty()
        || !partition
            .chars()
            .all(|c| c.is_ascii_lowercase() || c == '-')
    {
        return Err(bad("has an invalid partition"));
    }
    if region_from_arn(arn).is_none() {
        return Err(bad("has an invalid region"));
    }
    if account.len() != 12 || !account.chars().all(|c| c.is_ascii_digit()) {
        return Err(bad("has an invalid account (12 digits)"));
    }
    let base = name.strip_suffix(".fifo").unwrap_or(name);
    if base.is_empty()
        || name.len() > 256
        || !base
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
    {
        return Err(bad("has an invalid topic name"));
    }
    Ok(())
}

/// Whether `topic_arn` names a FIFO topic: its name ends in `.fifo`.
pub(crate) fn is_fifo(topic_arn: &str) -> bool {
    topic_arn
        .rsplit(':')
        .next()
        .is_some_and(|name| name.ends_with(".fifo"))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(json: serde_json::Value) -> Result<SnsConfig, SinkError> {
        SnsConfig::from_value(json)
    }

    const ARN: &str = "arn:aws:sns:us-east-1:123456789012:cdc.fifo";

    #[test]
    fn config_defaults_and_flattened_aws_fields() {
        let c = parse(serde_json::json!({"topic_arn": ARN})).unwrap();
        assert_eq!(c.max_message_bytes, 262_144);
        assert_eq!(c.aws.max_attempts, 3);
        c.validate().unwrap();
        let c = parse(serde_json::json!({
            "topic_arn": ARN, "region": "us-east-1", "max_in_flight": 4, "max_message_bytes": 2048
        }))
        .unwrap();
        assert_eq!(c.aws.max_in_flight, 4);
        assert_eq!(c.max_message_bytes, 2048);
        c.validate().unwrap();
    }

    #[test]
    fn unknown_field_rejected() {
        let err = parse(serde_json::json!({"topic_arn": ARN, "regoin": "x"})).unwrap_err();
        assert!(err.message.contains("regoin"), "{}", err.message);
        assert!(
            parse(serde_json::json!({"region": "x"})).is_err(),
            "topic_arn is required"
        );
    }

    #[test]
    fn validation() {
        let bad = |json: serde_json::Value| parse(json).unwrap().validate().unwrap_err().message;
        assert!(
            bad(serde_json::json!({"topic_arn": ARN, "max_message_bytes": 1023}))
                .contains("max_message_bytes")
        );
        assert!(
            bad(serde_json::json!({"topic_arn": ARN, "max_message_bytes": 262_145}))
                .contains("max_message_bytes")
        );
        assert!(
            bad(serde_json::json!({"topic_arn": ARN, "region": "eu-west-1"})).contains("eu-west-1")
        );
        assert!(
            bad(serde_json::json!({"topic_arn": ARN, "max_attempts": 0})).contains("max_attempts")
        );
        for arn in [
            "nope",
            "arn:aws:sqs:us-east-1:123456789012:q",
            "arn:aws:sns:us-east-1:123456789012",
            "arn:aws:sns:us-east-1:123456789012:t:extra",
            "arn:aws:sns:nowhere:123456789012:t",
            "arn:aws:sns:us-east-1:12345:t",
            "arn:aws:sns:us-east-1:123456789012:",
            "arn:aws:sns:us-east-1:123456789012:.fifo",
            "arn:aws:sns:us-east-1:123456789012:a b",
            "arn:aws:sns:us-east-1:123456789012:a.b",
            "arn:AWS:sns:us-east-1:123456789012:t",
            "x:pw4321@arn:aws:sns:us-east-1:123456789012:t",
            "https://u:pa/ss@h/q",
            "https://u:pa?ss@h/q",
            "https://u:pa#ss@h/q",
            "https://u:pa\\ss@h/q",
        ] {
            let message = bad(serde_json::json!({ "topic_arn": arn }));
            assert!(message.contains("topic_arn"), "{arn}: {message}");
            assert!(
                !message.contains("pw4321") && !message.contains("ss@") && !message.contains("pa/"),
                "{arn}: {message}"
            );
        }
        // An unparsable endpoint_url is refused by serde, which quotes it.
        let err = parse(serde_json::json!({
            "topic_arn": ARN, "endpoint_url": "https://u:pw4321@h:99999"
        }))
        .unwrap_err()
        .message;
        assert!(!err.contains("pw4321"), "{err}");
    }

    #[test]
    fn accepted_arns() {
        for arn in [
            "arn:aws:sns:us-east-1:123456789012:t",
            "arn:aws-cn:sns:cn-north-1:123456789012:my_topic-1",
            "arn:aws-us-gov:sns:us-gov-west-1:123456789012:t.fifo",
        ] {
            check_topic_arn(arn).unwrap_or_else(|e| panic!("{arn}: {}", e.message));
        }
        check_topic_arn(&format!(
            "arn:aws:sns:us-east-1:123456789012:{}",
            "a".repeat(257)
        ))
        .unwrap_err();
        check_topic_arn(&format!(
            "arn:aws:sns:us-east-1:123456789012:{}",
            "a".repeat(256)
        ))
        .unwrap();
    }

    #[test]
    fn fifo_detection_from_arn() {
        assert!(is_fifo(ARN));
        assert!(!is_fifo("arn:aws:sns:us-east-1:123456789012:cdc"));
        assert!(!is_fifo("arn:aws:sns:us-east-1:123456789012:cdc.fifo.x"));
    }
}
