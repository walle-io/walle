//! Webhook sink: one HTTP POST per delivered batch.
//!
//! The body is payload v1: `{"version": 1, "changes": [...]}`, each element a
//! [`ChangeV1`](walle_core::payload::ChangeV1) (rows as objects keyed by column name, plus
//! `"idempotency_key"`, the lowercase hex of `Change::idempotency_key()`, which is the same on
//! every redelivery of that change). The `idempotency-key` header is the hex blake3 digest of the
//! batch's per-change idempotency keys in order, so redelivering the same batch repeats the key.
//! The outcome is all-Ok or all-Err with one class; there is no per-change result over HTTP.
//! A change's route (`path`, `headers`) sends it to `url` + `path` with the route headers added;
//! consecutive changes with an equal route share a POST, runs go in order and the first failure
//! fails the batch.
//! Inside a sampled trace (the worker's delivery span), the W3C `traceparent` header continues
//! it at the receiver.

use std::collections::BTreeMap;
use std::time::Duration;

use async_trait::async_trait;
use reqwest::StatusCode;
use reqwest::header::{CONTENT_TYPE, HeaderMap, HeaderName, HeaderValue};
use serde::{Deserialize, Serialize};
use walle_core::payload::ChangeV1;
use walle_core::sink::{
    BatchOutcome, DeliveryGuarantee, Sink, SinkCapabilities, SinkError, SinkFactory,
};
use walle_core::{Change, RouteField, RouteKind};
use walle_telemetry::trace::current_traceparent;

/// Bytes of a failing response body kept in a `Fatal` error message.
const ERROR_BODY_LIMIT: usize = 512;

const IDEMPOTENCY_KEY_HEADER: &str = "idempotency-key";
const TRACEPARENT_HEADER: &str = "traceparent";

/// `sink.config` of a `kind: webhook` sink: one HTTP POST per delivered batch.
#[derive(Debug, Clone, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct WebhookConfig {
    /// The `http` or `https` URL batches are posted to; a route's `path` is appended to it.
    pub url: String,
    /// Headers sent with every request.
    #[serde(default)]
    pub headers: BTreeMap<String, String>,
    /// Request timeout; greater than 0.
    #[serde(default = "default_timeout_ms")]
    pub timeout_ms: u64,
}

fn default_timeout_ms() -> u64 {
    10_000
}

#[derive(Serialize)]
struct Body<'a> {
    version: u32,
    changes: Vec<ChangeV1<'a>>,
}

/// Where one run of changes is posted.
struct Target {
    url: url::Url,
    headers: HeaderMap,
}

/// The route fields of a change, the key that groups consecutive changes into one POST.
type RouteKey<'a> = (Option<&'a str>, Option<&'a BTreeMap<String, String>>);

fn route_key(change: &Change) -> RouteKey<'_> {
    match change.route.as_deref() {
        Some(route) => (
            route.text("path"),
            route.map("headers").filter(|m| !m.is_empty()),
        ),
        None => (None, None),
    }
}

pub struct WebhookSink {
    client: reqwest::Client,
    url: url::Url,
    headers: HeaderMap,
}

impl WebhookSink {
    /// Invalid URL, scheme or header, or a zero timeout → `Fatal`.
    pub fn new(config: WebhookConfig) -> Result<Self, SinkError> {
        if config.timeout_ms == 0 {
            // A zero timeout fails every request, retrying forever.
            return Err(SinkError::fatal(
                "webhook timeout_ms must be greater than 0",
            ));
        }
        let url = url::Url::parse(&config.url)
            .map_err(|e| SinkError::fatal(format!("webhook url {:?}: {e}", config.url)))?;
        if !matches!(url.scheme(), "http" | "https") {
            return Err(SinkError::fatal(format!(
                "webhook url must be http or https, got scheme {:?}",
                url.scheme()
            )));
        }
        let mut headers = HeaderMap::new();
        for (name, value) in &config.headers {
            let header_name = HeaderName::try_from(name.as_str())
                .map_err(|e| SinkError::fatal(format!("webhook header name {name:?}: {e}")))?;
            let mut header_value = HeaderValue::try_from(value.as_str())
                .map_err(|e| SinkError::fatal(format!("webhook header {name:?} value: {e}")))?;
            header_value.set_sensitive(true);
            headers.insert(header_name, header_value);
        }
        let client = reqwest::Client::builder()
            .timeout(Duration::from_millis(config.timeout_ms))
            // A followed 301/302/303 turns the POST into a body-less GET: a 200 there would ack
            // changes the receiver never saw. 3xx is reported as Fatal instead.
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map_err(|e| SinkError::fatal(format!("build http client: {e}")))?;
        Ok(Self {
            client,
            url,
            headers,
        })
    }

    /// The URL and headers for one run of equal routes; `None` fields use the sink's own.
    fn target(
        &self,
        path: Option<&str>,
        headers: Option<&BTreeMap<String, String>>,
    ) -> Result<Target, SinkError> {
        let mut url = self.url.clone();
        if let Some(path) = path {
            if !path.starts_with('/') || path.contains(['?', '#', '\\']) {
                return Err(SinkError::fatal(format!(
                    "webhook route path {path:?} must start with '/' and contain no '?', '#' or '\\'"
                )));
            }
            let lower_path = path.to_ascii_lowercase();
            if lower_path.contains("%2f") || lower_path.contains("%5c") {
                return Err(SinkError::fatal(format!(
                    "webhook route path {path:?} must not contain an encoded '/' or '\\'"
                )));
            }
            if path.split('/').any(|seg| {
                // The url crate also reads percent-encoded dots as dot segments.
                let seg = seg.to_ascii_lowercase().replace("%2e", ".");
                seg == "." || seg == ".."
            }) {
                return Err(SinkError::fatal(format!(
                    "webhook route path {path:?} must not contain '.' or '..' segments"
                )));
            }
            let base = url.path().trim_end_matches('/').to_owned();
            url.set_path(&format!("{base}{path}"));
            // Structural check: whatever the url crate normalised, the result stays under the base.
            let resolved = url.path();
            if !resolved.starts_with(&format!("{base}/"))
                || resolved.split('/').any(|seg| seg == "." || seg == "..")
            {
                return Err(SinkError::fatal(format!(
                    "route path {path:?} leaves the webhook base path"
                )));
            }
        }
        let mut merged = self.headers.clone();
        for (name, value) in headers.into_iter().flatten() {
            let lower = name.to_ascii_lowercase();
            if [
                IDEMPOTENCY_KEY_HEADER,
                TRACEPARENT_HEADER,
                CONTENT_TYPE.as_str(),
                "content-length",
                "transfer-encoding",
                "host",
                "connection",
            ]
            .contains(&lower.as_str())
            {
                return Err(SinkError::fatal(format!("header {name} is set by walle")));
            }
            let header_name = HeaderName::try_from(name.as_str()).map_err(|e| {
                SinkError::fatal(format!("webhook route header name {name:?}: {e}"))
            })?;
            let mut header_value = HeaderValue::try_from(value.as_str()).map_err(|e| {
                SinkError::fatal(format!("webhook route header {name:?} value: {e}"))
            })?;
            header_value.set_sensitive(true);
            merged.insert(header_name, header_value);
        }
        Ok(Target {
            url,
            headers: merged,
        })
    }

    async fn post(&self, target: &Target, batch: &[Change]) -> Result<(), SinkError> {
        let mut hasher = blake3::Hasher::new();
        for change in batch {
            hasher.update(&change.idempotency_key());
        }
        let key = hasher.finalize().to_hex();

        let mut request = self
            .client
            .post(target.url.clone())
            .headers(target.headers.clone())
            .header(IDEMPOTENCY_KEY_HEADER, key.as_str())
            .header(CONTENT_TYPE, "application/json");
        if let Some(traceparent) = current_traceparent() {
            request = request.header(TRACEPARENT_HEADER, traceparent);
        }
        let response = request
            .body(
                serde_json::to_vec(&Body {
                    version: 1,
                    changes: batch.iter().map(ChangeV1).collect(),
                })
                .map_err(|e| SinkError::fatal(format!("serialize batch: {e}")))?,
            )
            .send()
            .await
            .map_err(|e| {
                // The URL may carry secrets in its path or query; keep it out of errors and logs.
                let e = e.without_url();
                let message = format!("webhook request: {e}");
                if e.is_builder() {
                    SinkError::fatal(message)
                } else {
                    // Timeouts, connect errors and mid-flight failures: the same batch may succeed.
                    SinkError::retryable(message)
                }
            })?;

        let status = response.status();
        if status.is_success() {
            Ok(())
        } else if is_retryable_status(status) {
            Err(SinkError::retryable(format!("webhook returned {status}"))
                .with_status(status.as_u16()))
        } else {
            let body = read_body_prefix(response).await;
            Err(
                SinkError::fatal(format!("webhook returned {status}: {body}"))
                    .with_status(status.as_u16()),
            )
        }
    }
}

fn is_retryable_status(status: StatusCode) -> bool {
    status == StatusCode::REQUEST_TIMEOUT
        || status == StatusCode::TOO_MANY_REQUESTS
        || status.is_server_error()
}

/// First `ERROR_BODY_LIMIT` bytes of the body, lossily decoded; read errors end the read.
async fn read_body_prefix(mut response: reqwest::Response) -> String {
    let mut buf = Vec::new();
    while buf.len() < ERROR_BODY_LIMIT {
        match response.chunk().await {
            Ok(Some(chunk)) => buf.extend_from_slice(&chunk),
            Ok(None) | Err(_) => break,
        }
    }
    buf.truncate(ERROR_BODY_LIMIT);
    String::from_utf8_lossy(&buf).into_owned()
}

#[async_trait]
impl Sink for WebhookSink {
    fn kind(&self) -> &'static str {
        "webhook"
    }

    async fn deliver(&self, batch: &[Change]) -> BatchOutcome {
        if batch.is_empty() {
            return Vec::new();
        }
        // Consecutive changes with an equal route share one POST; with no route that is the
        // whole batch.
        let mut runs: Vec<(&[Change], Target)> = Vec::new();
        let mut start = 0;
        while start < batch.len() {
            let key = route_key(&batch[start]);
            let len = batch[start..]
                .iter()
                .take_while(|c| route_key(c) == key)
                .count();
            match self.target(key.0, key.1) {
                Ok(target) => runs.push((&batch[start..start + len], target)),
                // A bad route fails the batch before anything is posted.
                Err(e) => return vec![Err(e); batch.len()],
            }
            start += len;
        }
        for (run, target) in &runs {
            if let Err(e) = self.post(target, run).await {
                return vec![Err(e); batch.len()];
            }
        }
        vec![Ok(()); batch.len()]
    }
}

/// Builds `WebhookSink` from `{url, headers?, timeout_ms?}`.
pub struct WebhookSinkFactory;

impl SinkFactory for WebhookSinkFactory {
    fn kind(&self) -> &'static str {
        "webhook"
    }

    fn capabilities(&self) -> SinkCapabilities {
        SinkCapabilities {
            guarantees: &[
                DeliveryGuarantee::AtMostOnce,
                DeliveryGuarantee::AtLeastOnce,
            ],
            // One POST per batch: all messages succeed or fail together.
            per_message_outcome: false,
        }
    }

    fn config_schema(&self, generator: &mut schemars::SchemaGenerator) -> schemars::Schema {
        generator.subschema_for::<WebhookConfig>()
    }

    fn route_fields(&self) -> &'static [RouteField] {
        &[
            RouteField {
                name: "path",
                kind: RouteKind::Text,
            },
            RouteField {
                name: "headers",
                kind: RouteKind::Map,
            },
        ]
    }

    fn build(&self, config: serde_json::Value) -> Result<Box<dyn Sink>, SinkError> {
        let config: WebhookConfig = serde_json::from_value(config)
            .map_err(|e| SinkError::fatal(format!("invalid webhook config: {e}")))?;
        Ok(Box::new(WebhookSink::new(config)?))
    }
}
