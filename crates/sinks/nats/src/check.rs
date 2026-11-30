//! `walle check --connect` for a NATS pipeline: one short-lived connection, read-only lookups,
//! findings that mirror what the sink does at start and at publish.

use std::time::Duration;

use async_nats::jetstream::{self, stream};
use walle_core::preflight::{Finding, Severity};
use walle_core::sink::{DeliveryGuarantee, SinkCheck};

use crate::config::{NatsConfig, redact_url};
use crate::conn::{context, install_crypto_provider, stream_names};
use crate::subject::SubjectTemplate;
use crate::txn::{check_server_version, stream_problems};

/// What the check owns, so its future is `'static`.
pub(crate) struct Target {
    subject: String,
    delivery: DeliveryGuarantee,
    config: Result<NatsConfig, String>,
    /// `route.subject` is set: the template alone does not decide the subjects.
    routed_subject: bool,
    retry_max: Duration,
    pipeline: String,
}

impl Target {
    pub(crate) fn new(target: SinkCheck<'_>) -> Target {
        Target {
            subject: format!("pipeline {}", target.pipeline),
            delivery: target.delivery,
            config: NatsConfig::from_value(target.config).map_err(|e| e.message),
            routed_subject: target.routed_fields.contains(&"subject"),
            retry_max: target.retry_max,
            pipeline: target.pipeline.to_owned(),
        }
    }
}

/// How long one JetStream API request of the check may take.
const API_TIMEOUT: Duration = Duration::from_secs(5);

pub(crate) async fn check(target: Target) -> Vec<Finding> {
    let mut findings = Vec::new();
    let finding =
        |check, severity, message: String| Finding::new(&target.subject, check, severity, message);
    let config = match &target.config {
        Ok(config) => config,
        Err(message) => return vec![finding("connect", Severity::Fail, message.clone())],
    };
    let servers = config.server_list();
    let shown = servers
        .iter()
        .map(|s| redact_url(s))
        .collect::<Vec<_>>()
        .join(",");
    install_crypto_provider();
    let options = match config.connect_options().await {
        Ok(options) => options,
        Err(e) => return vec![finding("connect", Severity::Fail, e.message)],
    };
    let client = match options.connect(servers.as_slice()).await {
        Ok(client) => client,
        Err(e) => {
            return vec![finding(
                "connect",
                Severity::Fail,
                format!("cannot connect to {shown}: {e}"),
            )];
        }
    };
    let version = client.server_info().version;
    findings.push(finding(
        "connect",
        Severity::Ok,
        format!("{shown}, nats-server {version}"),
    ));
    let js = context(client, API_TIMEOUT, 1);
    match js.query_account().await {
        Ok(_) => findings.push(finding("jetstream", Severity::Ok, "enabled".into())),
        Err(e) => {
            findings.push(finding(
                "jetstream",
                Severity::Fail,
                format!("JetStream is not available to this account: {e}"),
            ));
            return findings;
        }
    }

    let exactly_once = target.delivery == DeliveryGuarantee::ExactlyOnce;
    let data_pattern = match SubjectTemplate::parse(&config.subject) {
        Ok(template) => template.pattern(),
        Err(e) => {
            findings.push(finding("stream", Severity::Fail, e.message));
            return findings;
        }
    };
    let marker_pattern = format!(
        "{}.{}.*",
        config.transactions().offsets_prefix,
        target.pipeline
    );

    // The streams that bind the data subjects (not checked when `route.subject` decides them).
    let mut data_streams = Vec::new();
    if target.routed_subject && !exactly_once {
        findings.push(finding(
            "stream",
            Severity::Ok,
            "subjects are set by route.subject: not checked".into(),
        ));
    } else {
        data_streams =
            stream_findings(&js, &data_pattern, &target, &mut findings, !exactly_once).await;
    }

    match target.delivery {
        DeliveryGuarantee::AtLeastOnce => {
            for (name, config) in &data_streams {
                let window = config.duplicate_window;
                let (severity, message) = if window < target.retry_max {
                    (
                        Severity::Warn,
                        format!(
                            "stream {name}: duplicate_window {window:?} is shorter than \
                             on_failure.retry.max {:?}; a retried change can be stored twice",
                            target.retry_max
                        ),
                    )
                } else {
                    (
                        Severity::Ok,
                        format!(
                            "stream {name}: duplicate_window {window:?} covers \
                             on_failure.retry.max {:?}",
                            target.retry_max
                        ),
                    )
                };
                findings.push(finding("duplicate_window", severity, message));
            }
        }
        DeliveryGuarantee::ExactlyOnce => {
            exactly_once_findings(
                &js,
                &version,
                [data_pattern, marker_pattern],
                config,
                &target,
                &mut findings,
            )
            .await;
        }
        DeliveryGuarantee::AtMostOnce => {}
    }
    findings
}

/// The `stream` findings for the streams binding `pattern`: Ok with each one's settings, or a
/// Warn (when `warn_missing`) when none does. Returns the streams' configs.
async fn stream_findings(
    js: &jetstream::Context,
    pattern: &str,
    target: &Target,
    findings: &mut Vec<Finding>,
    warn_missing: bool,
) -> Vec<(String, stream::Config)> {
    let finding =
        |severity, message: String| Finding::new(&target.subject, "stream", severity, message);
    let names = match stream_names(js, pattern).await {
        Ok(names) => names,
        Err(e) => {
            findings.push(finding(
                Severity::Warn,
                format!("stream lookup for {pattern} failed: {e}"),
            ));
            return Vec::new();
        }
    };
    if names.is_empty() {
        if warn_missing {
            findings.push(finding(
                Severity::Warn,
                format!("no stream binds {pattern}; publishes fail until one does"),
            ));
        }
        return Vec::new();
    }
    let mut out = Vec::new();
    for name in names {
        match js.get_stream(&name).await {
            Ok(stream) => {
                let c = stream.cached_info().config.clone();
                findings.push(finding(
                    Severity::Ok,
                    format!(
                        "{pattern} is bound by stream {name}: subjects {:?}, retention {:?}, \
                         discard {:?}, duplicate_window {:?}, max_msg_size {}, num_replicas {}, \
                         storage {:?}, allow_atomic {}",
                        c.subjects,
                        c.retention,
                        c.discard,
                        c.duplicate_window,
                        c.max_message_size,
                        c.num_replicas,
                        c.storage,
                        c.allow_atomic_publish
                    ),
                ));
                out.push((name, c));
            }
            Err(e) => findings.push(finding(
                Severity::Warn,
                format!("stream info of {name} failed: {e}"),
            )),
        }
    }
    out
}

/// The exactly_once requirements, as `open` checks them: server version, a stream binding the
/// offset markers, atomic publish, synchronous persistence and every subject bound.
async fn exactly_once_findings(
    js: &jetstream::Context,
    version: &str,
    patterns: [String; 2],
    config: &NatsConfig,
    target: &Target,
    findings: &mut Vec<Finding>,
) {
    let finding = |severity, message: String| {
        Finding::new(&target.subject, "exactly_once", severity, message)
    };
    let before = findings.len();
    if let Err(e) = check_server_version(version) {
        findings.push(finding(Severity::Fail, e.message));
    }
    let marker_pattern = &patterns[1];
    let marker_streams = match stream_names(js, marker_pattern).await {
        Ok(names) => names,
        Err(e) => {
            findings.push(finding(
                Severity::Fail,
                format!("stream lookup for {marker_pattern} failed: {e}"),
            ));
            return;
        }
    };
    if marker_streams.is_empty() {
        findings.push(finding(
            Severity::Fail,
            format!(
                "no stream binds {marker_pattern}; exactly_once needs one stream that binds \
                 it and every data subject"
            ),
        ));
        return;
    }
    for name in &marker_streams {
        if let Some(expected) = &config.stream
            && expected != name
        {
            findings.push(finding(
                Severity::Fail,
                format!(
                    "{marker_pattern} is bound by stream {name}, not by the configured stream \
                     {expected}"
                ),
            ));
            continue;
        }
        match js.get_stream(name).await {
            Ok(stream) => {
                for problem in stream_problems(name, &stream.cached_info().config, &patterns) {
                    findings.push(finding(Severity::Fail, problem));
                }
            }
            Err(e) => findings.push(finding(
                Severity::Fail,
                format!("stream info of {name} failed: {e}"),
            )),
        }
    }
    if findings.len() == before {
        findings.push(finding(
            Severity::Ok,
            format!(
                "stream {} meets the requirements",
                marker_streams.join(", ")
            ),
        ));
    }
}
