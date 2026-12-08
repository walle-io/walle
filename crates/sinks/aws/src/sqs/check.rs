//! `walle check --connect` for an `sqs` pipeline: one short-lived client, read-only requests,
//! findings that mirror what the sink does at build and at send.

use std::collections::HashMap;

use aws_sdk_sqs::types::QueueAttributeName as Attr;
use walle_core::preflight::{Finding, Severity};
use walle_core::sink::SinkCheck;

use super::config::{SqsConfig, is_fifo};
use crate::check::{CheckEnv, Refusal, Subject, connect, refusal};
use crate::client::region_from_queue_url;

/// What the check owns, so its future is `'static`.
pub(crate) struct Target {
    subject: Subject,
    config: Result<SqsConfig, String>,
    env: CheckEnv,
}

impl Target {
    pub(crate) fn new(target: SinkCheck<'_>, env: CheckEnv) -> Self {
        let config = SqsConfig::from_value(target.config)
            .and_then(|c| c.validate().map(|()| c))
            .map_err(|e| e.message);
        Target {
            subject: Subject::new(target.pipeline, config.as_ref().ok().map(|c| &c.aws)),
            config,
            env,
        }
    }
}

pub(crate) async fn check(target: Target) -> Vec<Finding> {
    let subject = &target.subject;
    let config = match target.config {
        Ok(config) => config,
        // Also a configured `region` that differs from the one in `queue_url`: the message names
        // both.
        Err(message) => return vec![subject.finding("connect", Severity::Fail, message)],
    };
    let (sdk, connected) = match connect(
        subject,
        config.aws.clone(),
        region_from_queue_url(&config.queue_url),
        target.env,
    )
    .await
    {
        Ok(ok) => ok,
        Err(finding) => return vec![finding],
    };
    let mut findings = vec![connected];

    let client = aws_sdk_sqs::Client::new(&sdk);
    let attributes = client
        .get_queue_attributes()
        .queue_url(&config.queue_url)
        .attribute_names(Attr::FifoQueue)
        .attribute_names(Attr::ContentBasedDeduplication)
        .attribute_names(Attr::DeduplicationScope)
        .attribute_names(Attr::FifoThroughputLimit)
        .attribute_names(Attr::MaximumMessageSize)
        .attribute_names(Attr::KmsMasterKeyId)
        .send()
        .await;
    // `None` when the attributes cannot be read.
    let attributes: Option<HashMap<Attr, String>> = match attributes {
        Ok(out) => Some(out.attributes.unwrap_or_default()),
        Err(e) => {
            match refusal(&e) {
                Refusal::Missing => {
                    findings.push(subject.finding(
                        "queue",
                        Severity::Fail,
                        format!(
                            "queue {} does not exist (walle never creates one): create it, \
                             or fix queue_url",
                            config.queue_url
                        ),
                    ));
                    return findings;
                }
                Refusal::Denied(why) => findings.push(subject.finding(
                    "queue",
                    Severity::Warn,
                    format!(
                        "cannot read the attributes of {}: sqs:GetQueueAttributes is not \
                         allowed ({why}); sending needs only sqs:SendMessage",
                        config.queue_url
                    ),
                )),
                Refusal::Other(why) => {
                    findings.push(subject.finding(
                        "queue",
                        Severity::Fail,
                        format!("cannot read the attributes of {}: {why}", config.queue_url),
                    ));
                    return findings;
                }
            }
            None
        }
    };

    let get = |a: &Attr| {
        attributes
            .as_ref()
            .and_then(|m| m.get(a))
            .map(String::as_str)
    };
    let fifo = match get(&Attr::FifoQueue) {
        Some(v) => v == "true",
        None => is_fifo(&config.queue_url),
    };
    if attributes.is_some() {
        let shown = |a: Attr, name: &str| format!("{name} {}", get(&a).unwrap_or("unset"));
        let mut parts = vec![if fifo { "FIFO" } else { "standard" }.to_owned()];
        if fifo {
            parts.push(shown(
                Attr::ContentBasedDeduplication,
                "ContentBasedDeduplication",
            ));
            parts.push(shown(Attr::DeduplicationScope, "DeduplicationScope"));
            parts.push(shown(Attr::FifoThroughputLimit, "FifoThroughputLimit"));
        }
        parts.push(shown(Attr::MaximumMessageSize, "MaximumMessageSize"));
        parts.push(shown(Attr::KmsMasterKeyId, "KmsMasterKeyId"));
        findings.push(subject.finding(
            "queue",
            Severity::Ok,
            format!("{}: {}", config.queue_url, parts.join(", ")),
        ));
    }

    if let Some(limit) = get(&Attr::MaximumMessageSize).and_then(|v| v.parse::<usize>().ok()) {
        findings.push(if config.max_message_bytes > limit {
            subject.finding(
                "max_message_bytes",
                Severity::Warn,
                format!(
                    "max_message_bytes {} is above the queue's MaximumMessageSize {limit}: a \
                     larger change is refused by SQS and parked; lower max_message_bytes or \
                     raise MaximumMessageSize",
                    config.max_message_bytes
                ),
            )
        } else {
            subject.finding(
                "max_message_bytes",
                Severity::Ok,
                format!(
                    "max_message_bytes {} is within the queue's MaximumMessageSize {limit}",
                    config.max_message_bytes
                ),
            )
        });
    }

    findings.push(if fifo {
        subject.finding(
            "order",
            Severity::Ok,
            "FIFO queue: messages of one key keep their order (MessageGroupId)",
        )
    } else {
        subject.finding(
            "order",
            Severity::Warn,
            "standard queue: messages are not ordered, not even those of one key; use a .fifo \
             queue for per-key order",
        )
    });
    findings
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use serde_json::json;
    use walle_core::sink::DeliveryGuarantee;
    use wiremock::matchers::{any, header};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    use super::*;
    use crate::check::tests::{env, server_denying_sts};

    async fn run(config: serde_json::Value) -> Vec<Finding> {
        let sts = server_denying_sts().await;
        run_with(config, &sts).await
    }

    async fn run_with(config: serde_json::Value, sts: &MockServer) -> Vec<Finding> {
        check(Target::new(
            SinkCheck {
                pipeline: "p1",
                delivery: DeliveryGuarantee::AtLeastOnce,
                config,
                routed_fields: &[],
                retry_max: Duration::from_secs(60),
            },
            env(sts),
        ))
        .await
    }

    fn json_error(status: u16, kind: &str) -> ResponseTemplate {
        ResponseTemplate::new(status).set_body_raw(
            format!(r#"{{"__type":"com.amazonaws.sqs#{kind}","message":"scripted"}}"#),
            "application/x-amz-json-1.0",
        )
    }

    /// A configured `region` against a queue URL of another region fails at once, naming both.
    #[tokio::test]
    async fn region_that_disagrees_with_the_queue_url_fails() {
        let findings = run(json!({
            "queue_url": "https://sqs.us-east-1.amazonaws.com/123456789012/q.fifo",
            "region": "eu-west-1",
        }))
        .await;
        assert_eq!(findings.len(), 1, "{findings:?}");
        let f = &findings[0];
        assert_eq!((f.check, f.severity), ("connect", Severity::Fail));
        assert!(
            f.message.contains("eu-west-1") && f.message.contains("us-east-1"),
            "{f:?}"
        );
    }

    #[tokio::test]
    async fn invalid_config_fails_without_any_request() {
        let findings = run(json!({"queue_url": "not a url"})).await;
        assert_eq!(findings.len(), 1, "{findings:?}");
        assert_eq!(findings[0].severity, Severity::Fail);
    }

    /// `GetQueueAttributes` denied is a warning, not a failure (the permission is optional); the
    /// order verdict then comes from the queue's name.
    #[tokio::test]
    async fn access_denied_on_the_attributes_is_a_warning() {
        let server = server_denying_sts().await;
        Mock::given(header("x-amz-target", "AmazonSQS.GetQueueAttributes"))
            .respond_with(json_error(403, "AccessDeniedException"))
            .mount(&server)
            .await;
        let findings = run(json!({
            "queue_url": format!("{}/123456789012/q", server.uri()),
            "endpoint_url": server.uri(),
            "region": "us-east-1",
        }))
        .await;
        let queue = findings.iter().find(|f| f.check == "queue").unwrap();
        assert_eq!(queue.severity, Severity::Warn, "{findings:?}");
        assert!(queue.message.contains("sqs:SendMessage"), "{queue:?}");
        assert!(findings.iter().all(|f| f.check != "max_message_bytes"));
        let order = findings.iter().find(|f| f.check == "order").unwrap();
        assert_eq!(order.severity, Severity::Warn, "{order:?}");
    }

    #[tokio::test]
    async fn an_unreachable_endpoint_fails_the_queue_check() {
        let server = MockServer::start().await;
        Mock::given(any())
            .respond_with(json_error(500, "InternalError"))
            .mount(&server)
            .await;
        let findings = run(json!({
            "queue_url": format!("{}/123456789012/q", server.uri()),
            "endpoint_url": server.uri(),
            "region": "us-east-1",
            "request_timeout_ms": 2000,
        }))
        .await;
        let queue = findings.iter().find(|f| f.check == "queue").unwrap();
        assert_eq!(queue.severity, Severity::Fail, "{findings:?}");
    }

    /// A STS that never answers costs the identity only: the queue findings still come, well
    /// inside the binary's check budget.
    #[tokio::test]
    async fn a_black_holed_sts_does_not_take_the_queue_findings_with_it() {
        let service = MockServer::start().await;
        Mock::given(header("x-amz-target", "AmazonSQS.GetQueueAttributes"))
            .respond_with(ResponseTemplate::new(200).set_body_raw(
                r#"{"Attributes":{"FifoQueue":"true","MaximumMessageSize":"262144"}}"#,
                "application/x-amz-json-1.0",
            ))
            .mount(&service)
            .await;
        let sts = MockServer::start().await;
        Mock::given(any())
            .respond_with(ResponseTemplate::new(200).set_delay(Duration::from_secs(30)))
            .mount(&sts)
            .await;
        let started = std::time::Instant::now();
        let findings = run_with(
            json!({
                "queue_url": format!("{}/123456789012/q.fifo", service.uri()),
                "endpoint_url": service.uri(),
                "region": "us-east-1",
                "request_timeout_ms": 60000,
            }),
            &sts,
        )
        .await;
        assert!(
            started.elapsed() < std::time::Duration::from_secs(6),
            "{:?}",
            started.elapsed()
        );
        let connect = findings.iter().find(|f| f.check == "connect").unwrap();
        assert_eq!(connect.severity, Severity::Ok, "{findings:?}");
        assert!(connect.message.contains("identity unknown"), "{connect:?}");
        assert!(
            findings
                .iter()
                .any(|f| f.check == "queue" && f.severity == Severity::Ok)
        );
        assert!(findings.iter().any(|f| f.check == "order"));
        // STS was never asked at the service endpoint.
        let asked: Vec<_> = service.received_requests().await.unwrap();
        assert!(
            asked.iter().all(|r| r.headers.contains_key("x-amz-target")),
            "{asked:?}"
        );
    }
}
