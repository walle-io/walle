//! Webhook sink: one HTTP POST per delivered batch.
//!
//! The body is `{"changes": [...]}`: each element is the change's JSON fields plus
//! `"idempotency_key"`, the lowercase hex of `Change::idempotency_key()` (32 characters), which is
//! the same on every redelivery of that change. Rows are positional (schema column order); column
//! names are not sent yet. The `idempotency-key` header is the hex blake3 digest of the batch's
//! per-change idempotency keys in order, so redelivering the same batch repeats the key.
//! The outcome is all-Ok or all-Err with one class; there is no per-change result over HTTP.

use std::collections::BTreeMap;
use std::time::Duration;

use async_trait::async_trait;
use reqwest::StatusCode;
use reqwest::header::{CONTENT_TYPE, HeaderMap, HeaderName, HeaderValue};
use serde::{Deserialize, Serialize};
use walle_core::Change;
use walle_core::sink::{
    BatchOutcome, DeliveryGuarantee, Sink, SinkCapabilities, SinkError, SinkFactory,
};

/// Bytes of a failing response body kept in a `Fatal` error message.
const ERROR_BODY_LIMIT: usize = 512;

const IDEMPOTENCY_KEY_HEADER: &str = "idempotency-key";

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WebhookConfig {
    pub url: String,
    #[serde(default)]
    pub headers: BTreeMap<String, String>,
    #[serde(default = "default_timeout_ms")]
    pub timeout_ms: u64,
}

fn default_timeout_ms() -> u64 {
    10_000
}

#[derive(Serialize)]
struct Body<'a> {
    changes: Vec<Element<'a>>,
}

/// One change with its idempotency key alongside its own fields.
#[derive(Serialize)]
struct Element<'a> {
    idempotency_key: String,
    #[serde(flatten)]
    change: &'a Change,
}

impl<'a> Element<'a> {
    fn new(change: &'a Change) -> Self {
        Self {
            idempotency_key: hex(&change.idempotency_key()),
            change,
        }
    }
}

fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write;
    bytes
        .iter()
        .fold(String::with_capacity(bytes.len() * 2), |mut s, b| {
            let _ = write!(s, "{b:02x}");
            s
        })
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

    async fn post(&self, batch: &[Change]) -> Result<(), SinkError> {
        let mut hasher = blake3::Hasher::new();
        for change in batch {
            hasher.update(&change.idempotency_key());
        }
        let key = hasher.finalize().to_hex();

        let response = self
            .client
            .post(self.url.clone())
            .headers(self.headers.clone())
            .header(IDEMPOTENCY_KEY_HEADER, key.as_str())
            .header(CONTENT_TYPE, "application/json")
            .body(
                serde_json::to_vec(&Body {
                    changes: batch.iter().map(Element::new).collect(),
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
            Err(SinkError::retryable(format!("webhook returned {status}")))
        } else {
            let body = read_body_prefix(response).await;
            Err(SinkError::fatal(format!(
                "webhook returned {status}: {body}"
            )))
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
        match self.post(batch).await {
            Ok(()) => vec![Ok(()); batch.len()],
            Err(e) => vec![Err(e); batch.len()],
        }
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

    fn build(&self, config: serde_json::Value) -> Result<Box<dyn Sink>, SinkError> {
        let config: WebhookConfig = serde_json::from_value(config)
            .map_err(|e| SinkError::fatal(format!("invalid webhook config: {e}")))?;
        Ok(Box::new(WebhookSink::new(config)?))
    }
}
