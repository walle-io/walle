//! `sink.config` of `kind: sqs`.

use serde::Deserialize;
use url::Url;
use walle_core::sink::SinkError;

use crate::client::{check_config_region, region_from_queue_url};
use crate::config::AwsConfig;
use crate::redact::redact_userinfo;

/// The largest SQS message, and the default `max_message_bytes`.
const MAX_MESSAGE_BYTES: usize = 1_048_576;
/// The smallest `max_message_bytes` (the smallest SQS queue limit).
const MIN_MESSAGE_BYTES: usize = 1024;

fn default_max_message_bytes() -> usize {
    MAX_MESSAGE_BYTES
}

/// The `sqs` sink's settings: the queue, the message size limit and the common AWS settings.
#[derive(Debug, Clone, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SqsConfig {
    /// The queue URL (`https://` or `http://`). FIFO when its last path segment ends in `.fifo`.
    pub queue_url: String,
    /// The largest message (body plus attributes, as AWS counts them) and request, 1024 to
    /// 1048576. A larger change is `Fatal`.
    #[serde(default = "default_max_message_bytes")]
    pub max_message_bytes: usize,
    #[serde(flatten)]
    pub aws: AwsConfig,
}

impl SqsConfig {
    /// Parse `sink.config`; a malformed config is `Fatal`.
    pub fn from_value(value: serde_json::Value) -> Result<Self, SinkError> {
        // A serde error may quote the value it refused (an unparsable `endpoint_url`).
        serde_json::from_value(value).map_err(|e| {
            SinkError::fatal(format!(
                "invalid sqs config: {}",
                redact_userinfo(&e.to_string())
            ))
        })
    }

    /// The checks a config must pass before the sink is built.
    pub fn validate(&self) -> Result<(), SinkError> {
        check_queue_url(&self.queue_url)?;
        if !(MIN_MESSAGE_BYTES..=MAX_MESSAGE_BYTES).contains(&self.max_message_bytes) {
            return Err(SinkError::fatal(format!(
                "max_message_bytes is {}, not in {MIN_MESSAGE_BYTES} to {MAX_MESSAGE_BYTES}",
                self.max_message_bytes
            )));
        }
        check_config_region(
            self.aws.region.as_deref(),
            region_from_queue_url(&self.queue_url).as_deref(),
            "queue_url",
        )?;
        self.aws.validate()
    }
}

/// A queue URL, configured or routed: `http://` or `https://`, a host, no credentials, and a path
/// naming the queue.
pub(crate) fn check_queue_url(queue_url: &str) -> Result<(), SinkError> {
    // The URL is only ever quoted with its credentials redacted, parsable or not.
    let bad =
        |why: &str| SinkError::fatal(format!("queue_url {:?} {why}", redact_userinfo(queue_url)));
    let url = Url::parse(queue_url).map_err(|_| bad("is not a URL"))?;
    if !url.username().is_empty() || url.password().is_some() {
        return Err(bad("must not carry credentials"));
    }
    if !matches!(url.scheme(), "http" | "https") || url.host_str().is_none() {
        return Err(bad("must be an http:// or https:// URL with a host"));
    }
    if queue_name(&url).is_none() {
        return Err(bad("has no queue name in its path"));
    }
    Ok(())
}

fn queue_name(url: &Url) -> Option<&str> {
    url.path_segments()?.next_back().filter(|s| !s.is_empty())
}

/// Whether `queue_url` names a FIFO queue: its last path segment ends in `.fifo`.
pub(crate) fn is_fifo(queue_url: &str) -> bool {
    Url::parse(queue_url)
        .ok()
        .as_ref()
        .and_then(queue_name)
        .is_some_and(|name| name.ends_with(".fifo"))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(json: serde_json::Value) -> Result<SqsConfig, SinkError> {
        SqsConfig::from_value(json)
    }

    const URL: &str = "https://sqs.us-east-1.amazonaws.com/123456789012/cdc.fifo";

    #[test]
    fn config_defaults_and_flattened_aws_fields() {
        let c = parse(serde_json::json!({"queue_url": URL})).unwrap();
        assert_eq!(c.max_message_bytes, 1_048_576);
        assert_eq!(c.aws.max_attempts, 3);
        c.validate().unwrap();
        let c = parse(serde_json::json!({
            "queue_url": URL, "region": "eu-west-1", "max_in_flight": 4, "max_message_bytes": 2048
        }))
        .unwrap();
        assert_eq!(c.aws.region.as_deref(), Some("eu-west-1"));
        assert_eq!(c.aws.max_in_flight, 4);
        assert_eq!(c.max_message_bytes, 2048);
    }

    #[test]
    fn unknown_field_rejected() {
        let err = parse(serde_json::json!({"queue_url": URL, "regoin": "x"})).unwrap_err();
        assert!(err.message.contains("regoin"), "{}", err.message);
        assert!(
            parse(serde_json::json!({"region": "x"})).is_err(),
            "queue_url is required"
        );
    }

    #[test]
    fn validation() {
        let bad = |json: serde_json::Value| parse(json).unwrap().validate().unwrap_err().message;
        assert!(
            bad(serde_json::json!({"queue_url": URL, "max_message_bytes": 1023}))
                .contains("max_message_bytes")
        );
        assert!(
            bad(serde_json::json!({"queue_url": URL, "max_message_bytes": 1_048_577}))
                .contains("max_message_bytes")
        );
        // A configured region other than the one in the queue URL.
        let m = bad(serde_json::json!({"queue_url": URL, "region": "eu-west-1"}));
        assert!(m.contains("eu-west-1") && m.contains("us-east-1"), "{m}");
        assert!(bad(serde_json::json!({"queue_url": "ftp://h/1/q"})).contains("http"));
        assert!(bad(serde_json::json!({"queue_url": "nope"})).contains("not a URL"));
        assert!(bad(serde_json::json!({"queue_url": "http://h/"})).contains("queue name"));
        for url in [
            "http://u:pw4321@h/1/q",
            "ftp://u:pw4321@h/1/q",
            "https://u:pw4321@h:99999/q",
            "u:pw4321@h/q",
            "https://u:pa/ss@h/q",
            "https://u:pa?ss@h/q",
            "https://u:pa#ss@h/q",
            "https://u:pa\\ss@h/q",
        ] {
            let secret = bad(serde_json::json!({ "queue_url": url }));
            assert!(!secret.contains("pw4321"), "{secret}");
            assert!(
                !secret.contains("pa") && !secret.contains("ss@"),
                "{secret}"
            );
            assert!(secret.contains("queue_url"), "{secret}");
        }
        // An unparsable endpoint_url is refused by serde, which quotes it.
        let err = parse(serde_json::json!({
            "queue_url": URL, "endpoint_url": "https://u:pw4321@h:99999"
        }))
        .unwrap_err()
        .message;
        assert!(!err.contains("pw4321"), "{err}");
        assert!(err.contains("endpoint_url") || err.contains("***"), "{err}");
        assert!(
            bad(serde_json::json!({"queue_url": URL, "max_attempts": 0})).contains("max_attempts")
        );
    }

    #[test]
    fn fifo_detection_from_url() {
        assert!(is_fifo(URL));
        assert!(is_fifo("http://127.0.0.1:5000/123456789012/a.fifo"));
        assert!(!is_fifo(
            "https://sqs.us-east-1.amazonaws.com/123456789012/cdc"
        ));
        assert!(!is_fifo(
            "https://sqs.us-east-1.amazonaws.com/123456789012/cdc.fifo.x"
        ));
        assert!(!is_fifo("https://h.fifo/123456789012/cdc"));
        assert!(!is_fifo("not a url.fifo"));
    }
}
