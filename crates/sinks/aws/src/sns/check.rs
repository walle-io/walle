//! `walle check --connect` for an `sns` pipeline: one short-lived client, read-only requests,
//! findings that mirror what the sink does at build and at publish.

use std::collections::HashMap;

use walle_core::preflight::{Finding, Severity};
use walle_core::sink::SinkCheck;

use super::config::{SnsConfig, is_fifo};
use crate::check::{CheckEnv, Refusal, Subject, connect, refusal};
use crate::client::region_from_arn;

/// What the check owns, so its future is `'static`.
pub(crate) struct Target {
    subject: Subject,
    config: Result<SnsConfig, String>,
    env: CheckEnv,
}

impl Target {
    pub(crate) fn new(target: SinkCheck<'_>, env: CheckEnv) -> Self {
        let config = SnsConfig::from_value(target.config)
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
        // Also a configured `region` that differs from the one in `topic_arn`: the message names
        // both.
        Err(message) => return vec![subject.finding("connect", Severity::Fail, message)],
    };
    let (sdk, connected) = match connect(
        subject,
        config.aws.clone(),
        region_from_arn(&config.topic_arn),
        target.env,
    )
    .await
    {
        Ok(ok) => ok,
        Err(finding) => return vec![finding],
    };
    let mut findings = vec![connected];

    let client = aws_sdk_sns::Client::new(&sdk);
    let attributes: Option<HashMap<String, String>> = match client
        .get_topic_attributes()
        .topic_arn(&config.topic_arn)
        .send()
        .await
    {
        Ok(out) => Some(out.attributes.unwrap_or_default()),
        Err(e) => {
            match refusal(&e) {
                Refusal::Missing => {
                    findings.push(subject.finding(
                        "topic",
                        Severity::Fail,
                        format!(
                            "topic {} does not exist (walle never creates one): create it, \
                                 or fix topic_arn",
                            config.topic_arn
                        ),
                    ));
                    return findings;
                }
                Refusal::Denied(why) => findings.push(subject.finding(
                    "topic",
                    Severity::Warn,
                    format!(
                        "cannot read the attributes of {}: sns:GetTopicAttributes is not \
                             allowed ({why}); publishing needs only sns:Publish",
                        config.topic_arn
                    ),
                )),
                Refusal::Other(why) => {
                    findings.push(subject.finding(
                        "topic",
                        Severity::Fail,
                        format!("cannot read the attributes of {}: {why}", config.topic_arn),
                    ));
                    return findings;
                }
            }
            None
        }
    };

    let get = |name: &str| {
        attributes
            .as_ref()
            .and_then(|m| m.get(name))
            .map(String::as_str)
    };
    let fifo = match get("FifoTopic") {
        Some(v) => v == "true",
        None => is_fifo(&config.topic_arn),
    };
    if attributes.is_some() {
        findings.push(subject.finding(
            "topic",
            Severity::Ok,
            format!(
                "{}: {}, SubscriptionsConfirmed {}, KmsMasterKeyId {}",
                config.topic_arn,
                if fifo { "FIFO" } else { "standard" },
                get("SubscriptionsConfirmed").unwrap_or("unknown"),
                get("KmsMasterKeyId").unwrap_or("unset"),
            ),
        ));
        if let Some(n) = get("SubscriptionsConfirmed").and_then(|v| v.parse::<u64>().ok()) {
            findings.push(if n == 0 {
                subject.finding(
                    "subscriptions",
                    Severity::Warn,
                    format!(
                        "topic {} has no confirmed subscription: published messages are \
                         dropped; subscribe a queue or endpoint",
                        config.topic_arn
                    ),
                )
            } else {
                subject.finding(
                    "subscriptions",
                    Severity::Ok,
                    format!("{n} confirmed subscription(s)"),
                )
            });
        }
    }

    findings.push(if fifo {
        subject.finding(
            "order",
            Severity::Ok,
            "FIFO topic: messages of one key keep their order (MessageGroupId)",
        )
    } else {
        subject.finding(
            "order",
            Severity::Warn,
            "standard topic: messages are not ordered, not even those of one key; use a .fifo \
             topic for per-key order",
        )
    });
    findings
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use serde_json::json;
    use walle_core::sink::DeliveryGuarantee;
    use wiremock::matchers::body_string_contains;
    use wiremock::{Mock, MockServer, ResponseTemplate};

    use super::*;
    use crate::check::tests::{env, server_denying_sts, xml_error};

    const ARN: &str = "arn:aws:sns:us-east-1:123456789012:cdc.fifo";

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

    fn attributes(pairs: &[(&str, &str)]) -> ResponseTemplate {
        let entries: String = pairs
            .iter()
            .map(|(k, v)| format!("<entry><key>{k}</key><value>{v}</value></entry>"))
            .collect();
        ResponseTemplate::new(200).set_body_raw(
            format!(
                "<GetTopicAttributesResponse><GetTopicAttributesResult><Attributes>{entries}\
                 </Attributes></GetTopicAttributesResult><ResponseMetadata><RequestId>r\
                 </RequestId></ResponseMetadata></GetTopicAttributesResponse>"
            ),
            "text/xml",
        )
    }

    async fn check_with(response: ResponseTemplate) -> Vec<Finding> {
        let server = server_denying_sts().await;
        Mock::given(body_string_contains("GetTopicAttributes"))
            .respond_with(response)
            .mount(&server)
            .await;
        run(json!({
            "topic_arn": ARN, "endpoint_url": server.uri(), "region": "us-east-1",
        }))
        .await
    }

    fn find<'a>(findings: &'a [Finding], check: &str) -> &'a Finding {
        findings
            .iter()
            .find(|f| f.check == check)
            .unwrap_or_else(|| panic!("no {check}: {findings:?}"))
    }

    #[tokio::test]
    async fn confirmed_subscriptions_and_fifo_are_ok() {
        let findings = check_with(attributes(&[
            ("FifoTopic", "true"),
            ("SubscriptionsConfirmed", "2"),
            ("KmsMasterKeyId", "alias/walle"),
        ]))
        .await;
        assert!(
            findings.iter().all(|f| f.severity == Severity::Ok),
            "{findings:?}"
        );
        let topic = find(&findings, "topic");
        for part in ["FIFO", "SubscriptionsConfirmed 2", "alias/walle"] {
            assert!(topic.message.contains(part), "{topic:?}");
        }
    }

    #[tokio::test]
    async fn no_confirmed_subscription_and_standard_topic_warn() {
        let findings = check_with(attributes(&[
            ("FifoTopic", "false"),
            ("SubscriptionsConfirmed", "0"),
        ]))
        .await;
        assert_eq!(find(&findings, "subscriptions").severity, Severity::Warn);
        assert!(find(&findings, "subscriptions").message.contains("dropped"));
        assert_eq!(find(&findings, "order").severity, Severity::Warn);
    }

    #[tokio::test]
    async fn authorization_error_is_a_warning() {
        let findings = check_with(xml_error(403, "AuthorizationError")).await;
        let topic = find(&findings, "topic");
        assert_eq!(topic.severity, Severity::Warn, "{findings:?}");
        assert!(topic.message.contains("sns:Publish"), "{topic:?}");
        assert!(findings.iter().all(|f| f.check != "subscriptions"));
    }

    #[tokio::test]
    async fn region_that_disagrees_with_the_topic_arn_fails() {
        let findings = run(json!({"topic_arn": ARN, "region": "eu-west-1"})).await;
        assert_eq!(findings.len(), 1, "{findings:?}");
        let f = &findings[0];
        assert_eq!((f.check, f.severity), ("connect", Severity::Fail));
        assert!(
            f.message.contains("eu-west-1") && f.message.contains("us-east-1"),
            "{f:?}"
        );
    }

    #[tokio::test]
    async fn a_black_holed_sts_does_not_take_the_topic_findings_with_it() {
        let service = MockServer::start().await;
        Mock::given(body_string_contains("GetTopicAttributes"))
            .respond_with(attributes(&[
                ("FifoTopic", "true"),
                ("SubscriptionsConfirmed", "1"),
            ]))
            .mount(&service)
            .await;
        let sts = MockServer::start().await;
        Mock::given(wiremock::matchers::any())
            .respond_with(ResponseTemplate::new(200).set_delay(Duration::from_secs(30)))
            .mount(&sts)
            .await;
        let started = std::time::Instant::now();
        let findings = run_with(
            json!({
                "topic_arn": ARN, "endpoint_url": service.uri(), "region": "us-east-1",
                "request_timeout_ms": 60000,
            }),
            &sts,
        )
        .await;
        assert!(
            started.elapsed() < Duration::from_secs(6),
            "{:?}",
            started.elapsed()
        );
        assert!(
            find(&findings, "connect")
                .message
                .contains("identity unknown")
        );
        assert_eq!(find(&findings, "topic").severity, Severity::Ok);
        assert_eq!(find(&findings, "subscriptions").severity, Severity::Ok);
        let asked = service.received_requests().await.unwrap();
        assert!(
            asked
                .iter()
                .all(|r| !String::from_utf8_lossy(&r.body).contains("GetCallerIdentity")),
            "STS request reached the topic endpoint"
        );
    }
}
