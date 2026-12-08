//! The parts of `walle check --connect` that the `sqs` and `sns` checks share: the `connect`
//! finding (region, credentials, caller identity) and the error text of a failed request. Each
//! check opens its own short-lived client; nothing here creates or changes anything.

use std::time::Duration;

use aws_config::SdkConfig;
use aws_credential_types::provider::{ProvideCredentials, SharedCredentialsProvider};
use aws_smithy_runtime_api::client::orchestrator::HttpResponse;
use aws_smithy_runtime_api::client::result::SdkError;
use aws_smithy_types::error::display::DisplayErrorContext;
use aws_smithy_types::error::metadata::ProvideErrorMetadata;
use walle_core::preflight::{Finding, Severity};

use crate::classify::{missing_target, operator_fixable};
use crate::client::LazySdk;
use crate::config::AwsConfig;
use crate::redact::redact_userinfo;

/// What the check owns, so its future is `'static`: the pipeline's subject line and the values
/// that must never be shown.
pub(crate) struct Subject {
    pub(crate) line: String,
    secrets: Vec<String>,
}

impl Subject {
    pub(crate) fn new(pipeline: &str, aws: Option<&AwsConfig>) -> Self {
        let secrets = aws
            .and_then(|a| a.auth.as_ref())
            .and_then(|a| a.assume_role.as_ref())
            .and_then(|r| r.external_id.clone())
            .filter(|id| !id.is_empty())
            .into_iter()
            .collect();
        Self {
            line: format!("pipeline {pipeline}"),
            secrets,
        }
    }

    /// A finding of this pipeline, its text without URL credentials or the external id.
    pub(crate) fn finding(
        &self,
        check: &'static str,
        severity: Severity,
        message: impl AsRef<str>,
    ) -> Finding {
        let mut text = message.as_ref().to_owned();
        for secret in &self.secrets {
            text = text.replace(secret.as_str(), "***");
        }
        Finding::new(&self.line, check, severity, redact_userinfo(&text))
    }
}

/// What the factory hands a check besides the config: tests replace the credential chain and
/// give the identity lookup an endpoint of its own. Production leaves both `None`.
#[derive(Clone, Default)]
pub(crate) struct CheckEnv {
    pub(crate) credentials: Option<SharedCredentialsProvider>,
    /// STS never uses the service's `endpoint_url` (a VPC or FIPS SQS endpoint does not serve
    /// STS); the SDK's own `AWS_ENDPOINT_URL_STS` still applies. Tests set this.
    pub(crate) sts_endpoint: Option<String>,
}

/// The longest the optional identity lookup may take.
const IDENTITY_LIMIT: Duration = Duration::from_secs(2);

/// What a failed read-only request means for the check.
pub(crate) enum Refusal {
    /// The queue or topic does not exist.
    Missing,
    /// The caller may not read the attributes (the permission is optional).
    Denied(String),
    /// Anything else (no route, timeout, a service error).
    Other(String),
}

pub(crate) fn refusal<E: ProvideErrorMetadata + std::error::Error + 'static>(
    e: &SdkError<E, HttpResponse>,
) -> Refusal {
    let code = e.code().unwrap_or("");
    if missing_target(code) {
        Refusal::Missing
    } else if operator_fixable(code) {
        Refusal::Denied(DisplayErrorContext(e).to_string())
    } else {
        Refusal::Other(DisplayErrorContext(e).to_string())
    }
}

/// The `connect` finding, and the SDK configuration the other requests use. `fallback` is the
/// region inside the queue URL or topic ARN. The checks in order: the region resolves (config,
/// then the target, then the environment and profile), credentials resolve, and
/// `sts:GetCallerIdentity` names the caller when it is allowed (otherwise the finding says so and
/// stays `Ok`: the permission is not needed to send).
pub(crate) async fn connect(
    subject: &Subject,
    aws: AwsConfig,
    fallback: Option<String>,
    env: CheckEnv,
) -> Result<(SdkConfig, Finding), Finding> {
    let limit = Duration::from_millis(aws.request_timeout_ms);
    let sdk = LazySdk::new(aws, fallback).with_credentials(env.credentials);
    let config = sdk
        .get()
        .await
        .map_err(|e| subject.finding("connect", Severity::Fail, e.message))?
        .clone();
    let region = config
        .region()
        .map_or_else(|| "unknown".to_owned(), ToString::to_string);

    let Some(provider) = config.credentials_provider() else {
        return Err(subject.finding("connect", Severity::Fail, "no credentials provider"));
    };
    match tokio::time::timeout(limit, provider.provide_credentials()).await {
        Ok(Ok(_)) => {}
        Ok(Err(e)) => {
            return Err(subject.finding(
                "connect",
                Severity::Fail,
                format!(
                    "region {region}, but no usable credentials: {}",
                    DisplayErrorContext(&e)
                ),
            ));
        }
        Err(_) => {
            return Err(subject.finding(
                "connect",
                Severity::Fail,
                format!("region {region}, but resolving credentials took more than {limit:?}"),
            ));
        }
    }

    // The service endpoint never serves STS: the client gets the config without it. The lookup
    // is optional, so it has a short bound of its own and degrades to "identity unknown".
    let mut sts_config = config.to_builder();
    sts_config.set_endpoint_url(env.sts_endpoint);
    let sts_config = sts_config.build();
    let lookup = aws_sdk_sts::Client::new(&sts_config)
        .get_caller_identity()
        .send();
    let identity = match tokio::time::timeout(limit.min(IDENTITY_LIMIT), lookup).await {
        Ok(Ok(r)) => r.arn,
        _ => None,
    };
    let message = match identity {
        Some(arn) => format!("region {region}, credentials resolve, identity {arn}"),
        None => format!(
            "region {region}, credentials resolve (identity unknown: sts:GetCallerIdentity \
             is not allowed, not reachable or too slow)"
        ),
    };
    Ok((config, subject.finding("connect", Severity::Ok, message)))
}

#[cfg(test)]
pub(crate) mod tests {
    use std::time::Duration;

    use aws_credential_types::Credentials;
    use aws_credential_types::provider::error::CredentialsError;
    use aws_credential_types::provider::{ProvideCredentials, SharedCredentialsProvider, future};
    use walle_core::preflight::Severity;
    use wiremock::matchers::{any, body_string_contains};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    use super::*;
    use crate::config::{AwsAuth, AwsConfig};

    pub(crate) fn static_credentials() -> SharedCredentialsProvider {
        SharedCredentialsProvider::new(Credentials::new("test", "test", None, None, "walle-test"))
    }

    /// Test credentials, and `sts` as the identity endpoint.
    pub(crate) fn env(sts: &MockServer) -> CheckEnv {
        CheckEnv {
            credentials: Some(static_credentials()),
            sts_endpoint: Some(sts.uri()),
        }
    }

    /// The query-protocol (XML) error STS and SNS answer with.
    pub(crate) fn xml_error(status: u16, code: &str) -> ResponseTemplate {
        ResponseTemplate::new(status).set_body_raw(
            format!(
                "<ErrorResponse><Error><Type>Sender</Type><Code>{code}</Code>\
                 <Message>scripted</Message></Error><RequestId>r</RequestId></ErrorResponse>"
            ),
            "text/xml",
        )
    }

    /// A server that refuses `GetCallerIdentity`.
    pub(crate) async fn server_denying_sts() -> MockServer {
        let server = MockServer::start().await;
        Mock::given(body_string_contains("GetCallerIdentity"))
            .respond_with(xml_error(403, "AccessDenied"))
            .mount(&server)
            .await;
        server
    }

    fn at(server: &MockServer) -> AwsConfig {
        AwsConfig {
            region: Some("us-east-1".into()),
            endpoint_url: Some(server.uri().parse().unwrap()),
            ..AwsConfig::default()
        }
    }

    const IDENTITY_XML: &str = "<GetCallerIdentityResponse><GetCallerIdentityResult>\
         <Arn>arn:aws:iam::123456789012:role/walle</Arn><UserId>u</UserId>\
         <Account>123456789012</Account></GetCallerIdentityResult>\
         <ResponseMetadata><RequestId>r</RequestId></ResponseMetadata>\
         </GetCallerIdentityResponse>";

    async fn sts_answering(response: ResponseTemplate) -> MockServer {
        let server = MockServer::start().await;
        Mock::given(any())
            .respond_with(response)
            .mount(&server)
            .await;
        server
    }

    #[tokio::test]
    async fn without_the_sts_permission_connect_is_ok_without_an_identity() {
        let service = MockServer::start().await;
        let sts = server_denying_sts().await;
        let subject = Subject::new("p1", None);
        let (_, finding) = connect(&subject, at(&service), None, env(&sts))
            .await
            .unwrap();
        assert_eq!(finding.severity, Severity::Ok, "{finding:?}");
        assert!(finding.message.contains("region us-east-1"), "{finding:?}");
        assert!(finding.message.contains("identity unknown"), "{finding:?}");
    }

    /// The identity comes from STS's own endpoint; the service endpoint (a VPC or FIPS SQS
    /// endpoint does not serve STS) never sees the request.
    #[tokio::test]
    async fn the_caller_identity_is_asked_off_the_service_endpoint() {
        let service = MockServer::start().await;
        let sts =
            sts_answering(ResponseTemplate::new(200).set_body_raw(IDENTITY_XML, "text/xml")).await;
        let subject = Subject::new("p1", None);
        let (_, finding) = connect(&subject, at(&service), None, env(&sts))
            .await
            .unwrap();
        assert!(
            finding
                .message
                .contains("identity arn:aws:iam::123456789012:role/walle"),
            "{finding:?}"
        );
        assert_eq!(sts.received_requests().await.unwrap().len(), 1);
        assert!(
            service.received_requests().await.unwrap().is_empty(),
            "STS request reached the service endpoint"
        );
    }

    /// A STS that never answers costs the identity, not the check: the lookup has its own short
    /// bound, far below `request_timeout_ms`.
    #[tokio::test]
    async fn a_black_holed_sts_degrades_to_identity_unknown() {
        let service = MockServer::start().await;
        let sts = sts_answering(
            ResponseTemplate::new(200)
                .set_body_raw(IDENTITY_XML, "text/xml")
                .set_delay(Duration::from_secs(30)),
        )
        .await;
        let subject = Subject::new("p1", None);
        let mut aws = at(&service);
        aws.request_timeout_ms = 60_000;
        let started = std::time::Instant::now();
        let (_, finding) = connect(&subject, aws, None, env(&sts)).await.unwrap();
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "{:?}",
            started.elapsed()
        );
        assert_eq!(finding.severity, Severity::Ok, "{finding:?}");
        assert!(finding.message.contains("identity unknown"), "{finding:?}");
    }

    #[derive(Debug)]
    struct NoCredentials;

    impl ProvideCredentials for NoCredentials {
        fn provide_credentials<'a>(&'a self) -> future::ProvideCredentials<'a>
        where
            Self: 'a,
        {
            future::ProvideCredentials::ready(Err(CredentialsError::not_loaded("no keys here")))
        }
    }

    #[tokio::test]
    async fn credentials_that_do_not_resolve_fail() {
        let server = server_denying_sts().await;
        let subject = Subject::new("p1", None);
        let provider = SharedCredentialsProvider::new(NoCredentials);
        let finding = connect(
            &subject,
            at(&server),
            None,
            CheckEnv {
                credentials: Some(provider),
                sts_endpoint: Some(server.uri()),
            },
        )
        .await
        .unwrap_err();
        assert_eq!(finding.severity, Severity::Fail, "{finding:?}");
        assert!(finding.message.contains("credentials"), "{finding:?}");
        assert!(finding.message.contains("region us-east-1"), "{finding:?}");
    }

    /// A profile that names no region (the build accepts a profile as a region source, since the
    /// profile files are read at first use) is a `Fail` naming `region`. The environment's own
    /// `AWS_REGION` would satisfy it, so the test only asserts without one.
    #[tokio::test]
    async fn a_region_found_nowhere_fails() {
        if ["AWS_REGION", "AWS_DEFAULT_REGION"]
            .iter()
            .any(|v| std::env::var_os(v).is_some())
        {
            return;
        }
        let aws = AwsConfig {
            auth: Some(AwsAuth {
                profile: Some("walle-no-such-profile".into()),
                assume_role: None,
            }),
            request_timeout_ms: 2000,
            ..AwsConfig::default()
        };
        let subject = Subject::new("p1", Some(&aws));
        let sts = MockServer::start().await;
        let finding = connect(&subject, aws, None, env(&sts)).await.unwrap_err();
        assert_eq!(finding.severity, Severity::Fail, "{finding:?}");
        assert!(finding.message.contains("region"), "{finding:?}");
    }

    #[test]
    fn findings_never_show_the_external_id_or_url_credentials() {
        let aws: AwsConfig = serde_json::from_value(serde_json::json!({
            "auth": {"assume_role": {"role_arn": "arn:aws:iam::1:role/r", "external_id": "xid-s3cret"}}
        }))
        .unwrap();
        let subject = Subject::new("p1", Some(&aws));
        let f = subject.finding(
            "connect",
            Severity::Fail,
            "bad external id xid-s3cret at https://u:pw4321@host/q",
        );
        assert!(!f.message.contains("xid-s3cret"), "{f:?}");
        assert!(!f.message.contains("pw4321"), "{f:?}");
    }
}
