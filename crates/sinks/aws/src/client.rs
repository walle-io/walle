//! The lazily built AWS SDK configuration and the region fallbacks.

use std::future::Future;
use std::time::Duration;

use aws_config::environment::region::EnvironmentVariableRegionProvider;
use aws_config::meta::region::RegionProviderChain;
use aws_config::profile::ProfileFileRegionProvider;
// aws-config marks the profile file types deprecated for `aws_runtime::env_config` types that its
// provider builders do not accept yet.
#[allow(deprecated)]
use aws_config::profile::profile_file::ProfileFiles;
use aws_config::retry::RetryConfig;
use aws_config::sts::AssumeRoleProvider;
use aws_config::timeout::TimeoutConfig;
use aws_config::{BehaviorVersion, Region, SdkConfig};
use aws_credential_types::provider::SharedCredentialsProvider;
use tokio::sync::OnceCell;
use walle_core::sink::SinkError;

use crate::config::AwsConfig;

/// The SDK behavior version this crate is written against: the latest at implementation time
/// (aws-sdk 1.x, `v2026_11_17`). Pinned rather than `latest()` so an SDK upgrade does not change
/// behavior silently.
pub(crate) fn behavior_version() -> BehaviorVersion {
    BehaviorVersion::v2026_11_17()
}

/// The region of an SQS queue URL (`https://sqs.<region>.amazonaws.com/<account>/<name>`, also the
/// FIPS, `.amazonaws.com.cn`, `.api.aws` and legacy `<region>.queue.amazonaws.com` hosts).
#[cfg(any(test, feature = "sqs"))]
pub(crate) fn region_from_queue_url(url: &str) -> Option<String> {
    use url::Url;
    let url = Url::parse(url).ok()?;
    let host = url.host_str()?;
    let labels: Vec<&str> = host.split('.').collect();
    let region = match labels.as_slice() {
        [service, region, _, ..] if service.starts_with("sqs") => region,
        [region, "queue", _, ..] => region,
        _ => return None,
    };
    looks_like_region(region).then(|| (*region).to_owned())
}

/// The region of an ARN (`arn:<partition>:<service>:<region>:<account>:<resource>`).
#[cfg(any(test, feature = "sns"))]
pub(crate) fn region_from_arn(arn: &str) -> Option<String> {
    let mut parts = arn.split(':');
    if parts.next()? != "arn" {
        return None;
    }
    let region = parts.nth(2)?;
    looks_like_region(region).then(|| region.to_owned())
}

fn looks_like_region(s: &str) -> bool {
    !s.is_empty()
        && s.contains('-')
        && s.chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-')
}

/// The region to use, in this order: the configured one; the region inside the configured queue
/// URL or topic ARN (`fallback`); what the SDK chain finds (`chain` is only awaited when neither
/// exists, so `AWS_REGION` or a profile never overrides a target that names its region, and
/// cannot disagree with it). None at all is `Fatal`.
pub(crate) async fn resolve_region<F>(
    configured: Option<&str>,
    chain: F,
    fallback: Option<&str>,
) -> Result<String, SinkError>
where
    F: Future<Output = Option<String>>,
{
    if let Some(region) = configured.or(fallback) {
        return Ok(region.to_owned());
    }
    chain.await.ok_or_else(|| SinkError::fatal(NO_REGION))
}

/// A configured `region` that differs from the region inside the configured queue URL or topic
/// ARN (`target`) is `Fatal` at build: the one regional client cannot reach the target, and
/// every request would fail as a missing one. A target without a region (a custom endpoint) is
/// not checked.
pub(crate) fn check_config_region(
    configured: Option<&str>,
    target: Option<&str>,
    what: &str,
) -> Result<(), SinkError> {
    match (configured, target) {
        (Some(configured), Some(target)) if configured != target => Err(SinkError::fatal(format!(
            "region is {configured}, but {what} is in {target}; one sink sends to one region"
        ))),
        _ => Ok(()),
    }
}

const NO_REGION: &str = "no AWS region: set `region` in the sink config, or AWS_REGION, or a \
                         region in the profile";

/// The build-time region check, without the network: some region source must exist, else the
/// sink is `Fatal` (naming `region`) at build rather than at its first delivery. A source is the
/// configured `region`; `fallback` (the region inside the queue URL or topic ARN); `AWS_REGION`
/// or `AWS_DEFAULT_REGION`; or a named profile (`auth.profile` or `AWS_PROFILE`), whose region
/// the asynchronous chain reads at first use. `resolve_region` takes them in that order (config,
/// URL or ARN, then the chain), so the environment only matters for a target without a region.
/// `env` reads an environment variable.
pub(crate) fn region_precheck(
    config: &AwsConfig,
    fallback: Option<&str>,
    env: impl Fn(&str) -> Option<String>,
) -> Result<(), SinkError> {
    let set = |name: &str| env(name).is_some_and(|v| !v.trim().is_empty());
    let profile = config.auth.as_ref().and_then(|a| a.profile.as_ref());
    if config.region.is_some()
        || fallback.is_some()
        || set("AWS_REGION")
        || set("AWS_DEFAULT_REGION")
        || profile.is_some()
        || set("AWS_PROFILE")
    {
        Ok(())
    } else {
        Err(SinkError::fatal(NO_REGION))
    }
}

/// The SDK configuration of one sink, built on first use: building a sink never touches the
/// network or the credential chain. A failed build leaves it empty, so the next use tries again.
pub(crate) struct LazySdk {
    config: AwsConfig,
    fallback_region: Option<String>,
    /// Replaces the credential chain (tests: static or failing credentials).
    credentials: Option<SharedCredentialsProvider>,
    cell: OnceCell<SdkConfig>,
}

impl LazySdk {
    pub(crate) fn new(config: AwsConfig, fallback_region: Option<String>) -> Self {
        Self {
            config,
            fallback_region,
            credentials: None,
            cell: OnceCell::new(),
        }
    }

    /// Use `provider`, when given, instead of the default credential chain (tests: static or
    /// failing credentials).
    pub(crate) fn with_credentials(mut self, provider: Option<SharedCredentialsProvider>) -> Self {
        self.credentials = provider;
        self
    }

    pub(crate) fn config(&self) -> &AwsConfig {
        &self.config
    }

    pub(crate) async fn get(&self) -> Result<&SdkConfig, SinkError> {
        self.cell.get_or_try_init(|| self.build()).await
    }

    async fn build(&self) -> Result<SdkConfig, SinkError> {
        let c = &self.config;
        let profile = c.auth.as_ref().and_then(|a| a.profile.as_deref());
        let chain = async {
            region_chain(profile, None)
                .region()
                .await
                .map(|r| r.to_string())
        };
        let region =
            resolve_region(c.region.as_deref(), chain, self.fallback_region.as_deref()).await?;
        let base = self.base(&region, profile).await;
        let mut config = base.clone().into_builder();
        if let Some(role) = c.auth.as_ref().and_then(|a| a.assume_role.as_ref()) {
            let mut provider = AssumeRoleProvider::builder(&role.role_arn)
                .session_name(&role.session_name)
                .session_length(Duration::from_secs(role.duration_s.into()))
                .region(Region::new(region))
                .configure(&base);
            if let Some(id) = &role.external_id {
                provider = provider.external_id(id);
            }
            let provider = provider.build().await;
            config = config.credentials_provider(SharedCredentialsProvider::new(provider));
        }
        // The endpoint goes on the configuration the service clients get, never on `base`: the
        // STS client of the role provider (and the credential chain) is built from `base`, and an
        // SQS or SNS endpoint (a VPC or FIPS endpoint) does not serve STS.
        if let Some(url) = &c.endpoint_url {
            config = config.endpoint_url(url.as_str());
        }
        Ok(config.build())
    }

    /// The configuration the credential providers are built from: region, profile, timeouts and
    /// no SDK retries, but no `endpoint_url`.
    async fn base(&self, region: &str, profile: Option<&str>) -> SdkConfig {
        let c = &self.config;
        let timeouts = TimeoutConfig::builder()
            .operation_attempt_timeout(Duration::from_millis(c.request_timeout_ms))
            .connect_timeout(Duration::from_millis(c.connect_timeout_ms))
            .build();
        let mut loader = aws_config::defaults(behavior_version())
            .region(Region::new(region.to_owned()))
            .retry_config(RetryConfig::disabled())
            .timeout_config(timeouts);
        if let Some(p) = profile {
            loader = loader.profile_name(p);
        }
        if let Some(provider) = &self.credentials {
            loader = loader.credentials_provider(provider.clone());
        }
        loader.load().await
    }
}

/// The region chain: the environment (`AWS_REGION`), then the profile (`profile`, else the
/// SDK's selected one). Not the SDK's default chain, which also asks the EC2 instance metadata
/// service: that waits off EC2, and on EC2 it would override the region inside a queue URL or
/// topic ARN. `files` replaces the profile files (tests).
#[allow(deprecated)]
fn region_chain(profile: Option<&str>, files: Option<ProfileFiles>) -> RegionProviderChain {
    let mut builder = ProfileFileRegionProvider::builder();
    if let Some(p) = profile {
        builder = builder.profile_name(p);
    }
    if let Some(files) = files {
        builder = builder.profile_files(files);
    }
    RegionProviderChain::first_try(EnvironmentVariableRegionProvider::new())
        .or_else(builder.build())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn region_resolution_order() {
        let chain = |r: Option<&'static str>| async move { r.map(str::to_owned) };
        // Config wins over the URL or ARN and the chain.
        assert_eq!(
            resolve_region(
                Some("eu-west-1"),
                chain(Some("us-east-2")),
                Some("ap-south-1")
            )
            .await
            .unwrap(),
            "eu-west-1"
        );
        // Then the URL or ARN: the environment (an injected chain) does not override it.
        assert_eq!(
            resolve_region(None, chain(Some("eu-west-1")), Some("us-east-1"))
                .await
                .unwrap(),
            "us-east-1"
        );
        // Then the chain, for a target without a region.
        assert_eq!(
            resolve_region(None, chain(Some("us-east-2")), None)
                .await
                .unwrap(),
            "us-east-2"
        );
        // None at all: Fatal, naming `region`.
        let err = resolve_region(None, chain(None), None).await.unwrap_err();
        assert_eq!(err.class, walle_core::sink::ErrorClass::Fatal);
        assert!(err.message.contains("region"), "{}", err.message);
    }

    #[test]
    fn configured_region_must_match_the_target() {
        check_config_region(None, Some("us-east-1"), "queue_url").unwrap();
        check_config_region(Some("us-east-1"), None, "queue_url").unwrap();
        check_config_region(Some("us-east-1"), Some("us-east-1"), "queue_url").unwrap();
        let e = check_config_region(Some("eu-west-1"), Some("us-east-1"), "queue_url").unwrap_err();
        assert_eq!(e.class, walle_core::sink::ErrorClass::Fatal);
        assert!(
            e.message.contains("eu-west-1") && e.message.contains("us-east-1"),
            "{}",
            e.message
        );
    }

    #[test]
    fn region_precheck_needs_some_source() {
        let none = |_: &str| None;
        let env = |set: &'static str| move |name: &str| (name == set).then(|| "x".to_owned());
        let bare = AwsConfig::default();
        // Nothing at all: Fatal at build, naming `region`.
        let err = region_precheck(&bare, None, none).unwrap_err();
        assert_eq!(err.class, walle_core::sink::ErrorClass::Fatal);
        assert!(err.message.contains("region"), "{}", err.message);
        // An empty variable is not a region.
        let empty = |name: &str| (name == "AWS_REGION").then(String::new);
        assert!(region_precheck(&bare, None, empty).is_err());
        // Any one source is enough.
        let configured = AwsConfig {
            region: Some("eu-west-1".into()),
            ..AwsConfig::default()
        };
        region_precheck(&configured, None, none).unwrap();
        region_precheck(&bare, Some("us-east-1"), none).unwrap();
        region_precheck(&bare, None, env("AWS_REGION")).unwrap();
        region_precheck(&bare, None, env("AWS_DEFAULT_REGION")).unwrap();
        region_precheck(&bare, None, env("AWS_PROFILE")).unwrap();
        let profiled = AwsConfig {
            auth: Some(crate::config::AwsAuth {
                profile: Some("prod".into()),
                assume_role: None,
            }),
            ..AwsConfig::default()
        };
        region_precheck(&profiled, None, none).unwrap();
        // Other variables do not count.
        assert!(region_precheck(&bare, None, env("AWS_ACCESS_KEY_ID")).is_err());
    }

    #[tokio::test]
    async fn chain_is_not_consulted_when_configured() {
        let chain = async { panic!("the chain must not run") };
        let region = resolve_region(Some("eu-west-1"), chain, None)
            .await
            .unwrap();
        assert_eq!(region, "eu-west-1");
        let chain = async { panic!("the chain must not run") };
        let region = resolve_region(None, chain, Some("us-east-1"))
            .await
            .unwrap();
        assert_eq!(region, "us-east-1");
    }

    #[test]
    fn regions_from_urls_and_arns() {
        for (url, want) in [
            (
                "https://sqs.us-east-1.amazonaws.com/123456789012/q",
                Some("us-east-1"),
            ),
            (
                "https://sqs-fips.us-gov-west-1.amazonaws.com/1/q.fifo",
                Some("us-gov-west-1"),
            ),
            (
                "https://sqs.cn-north-1.amazonaws.com.cn/1/q",
                Some("cn-north-1"),
            ),
            ("https://sqs.eu-west-2.api.aws/1/q", Some("eu-west-2")),
            (
                "https://eu-central-1.queue.amazonaws.com/1/q",
                Some("eu-central-1"),
            ),
            ("http://localhost:4566/000000000000/q", None),
            ("http://sqs.localhost:4566/000000000000/q", None),
            ("not a url", None),
        ] {
            assert_eq!(region_from_queue_url(url).as_deref(), want, "{url}");
        }
        for (arn, want) in [
            (
                "arn:aws:sns:us-west-2:123456789012:topic",
                Some("us-west-2"),
            ),
            ("arn:aws-cn:sns:cn-north-1:1:t.fifo", Some("cn-north-1")),
            ("arn:aws:sns::1:t", None),
            ("arn:aws:iam::1:role/r", None),
            ("nope", None),
        ] {
            assert_eq!(region_from_arn(arn).as_deref(), want, "{arn}");
        }
    }

    #[tokio::test]
    async fn sdk_config_has_retries_off_and_timeouts() {
        let config = AwsConfig {
            region: Some("us-east-1".into()),
            endpoint_url: Some("http://127.0.0.1:1".parse().unwrap()),
            request_timeout_ms: 1234,
            connect_timeout_ms: 567,
            ..AwsConfig::default()
        };
        let sdk = LazySdk::new(config, None);
        let cfg = sdk.get().await.unwrap();
        assert_eq!(cfg.region().map(|r| r.as_ref()), Some("us-east-1"));
        assert_eq!(cfg.endpoint_url(), Some("http://127.0.0.1:1/"));
        assert_eq!(cfg.retry_config().unwrap().max_attempts(), 1);
        let t = cfg.timeout_config().unwrap();
        assert_eq!(
            t.operation_attempt_timeout(),
            Some(Duration::from_millis(1234))
        );
        assert_eq!(t.connect_timeout(), Some(Duration::from_millis(567)));
        // The same configuration is returned afterwards.
        assert!(std::ptr::eq(cfg, sdk.get().await.unwrap()));
    }

    #[tokio::test]
    async fn endpoint_is_for_the_service_clients_not_the_credential_providers() {
        let config = AwsConfig {
            region: Some("us-east-1".into()),
            endpoint_url: Some(
                "https://vpce-1.sqs.us-east-1.vpce.amazonaws.com"
                    .parse()
                    .unwrap(),
            ),
            auth: Some(crate::config::AwsAuth {
                profile: None,
                assume_role: Some(crate::config::AssumeRole {
                    role_arn: "arn:aws:iam::123456789012:role/r".into(),
                    external_id: None,
                    session_name: "walle".into(),
                    duration_s: 3600,
                }),
            }),
            ..AwsConfig::default()
        };
        let sdk = LazySdk::new(config, None);
        // What the AssumeRole provider's STS client is built from: no endpoint.
        let base = sdk.base("us-east-1", None).await;
        assert_eq!(base.endpoint_url(), None);
        // What the service clients get: the endpoint, and the assumed-role credentials.
        let cfg = sdk.get().await.unwrap();
        assert_eq!(
            cfg.endpoint_url(),
            Some("https://vpce-1.sqs.us-east-1.vpce.amazonaws.com/")
        );
        assert!(cfg.credentials_provider().is_some());
    }

    /// A profile file with `region = eu-north-1` for the profile `walle-test`.
    #[allow(deprecated)]
    fn profile_files(dir: &std::path::Path) -> ProfileFiles {
        use aws_config::profile::profile_file::ProfileFileKind;
        let path = dir.join("config");
        std::fs::write(&path, "[profile walle-test]\nregion = eu-north-1\n").unwrap();
        ProfileFiles::builder()
            .with_file(ProfileFileKind::Config, path)
            .build()
    }

    #[tokio::test]
    async fn region_chain_is_environment_then_profile_without_imds() {
        let dir = std::env::temp_dir().join(format!("walle-aws-region-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let files = profile_files(&dir);
        let found = region_chain(Some("walle-test"), Some(files.clone()))
            .region()
            .await
            .map(|r| r.to_string());
        // AWS_REGION, when the test machine sets it, comes first.
        match std::env::var("AWS_REGION") {
            Ok(env) if !env.is_empty() => assert_eq!(found.as_deref(), Some(env.as_str())),
            _ => assert_eq!(found.as_deref(), Some("eu-north-1")),
        }
        // A profile without a region: the chain ends at once. The SDK's default chain would go on
        // to the instance metadata service and wait for its connect timeout off EC2.
        if std::env::var_os("AWS_REGION").is_none() {
            let started = std::time::Instant::now();
            let none = region_chain(Some("missing-profile"), Some(files))
                .region()
                .await;
            assert_eq!(none, None);
            assert!(
                started.elapsed() < Duration::from_millis(500),
                "{:?}",
                started.elapsed()
            );
        }
        let _ = std::fs::remove_dir_all(&dir);
    }
}
