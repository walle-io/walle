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
//!
//! A fenced delivery ([`Sink::deliver_fenced`]) also sends `walle-pipeline`, `walle-partition`
//! and `walle-epoch` and each change's log `offset`, and streams the body in 64 KiB chunks with an
//! exact `content-length`, checking the fence before every chunk, the last included: once the
//! fence is invalid (or the delivery is dropped) the request is cut off mid-body, so the receiver
//! never gets it complete, and the batch fails retryable. A body of at most 64 KiB is one chunk,
//! checked once, before it is sent.
//!
//! A request of replayed changes sends `walle-replay-id` in place of `walle-epoch`, and
//! `walle-replay-epoch`, fenced or not; `walle-replay-of` is in each change's `replay` field
//! only. Live and replayed changes never share a request. Headers starting with `walle-`, and the others walle sets
//! ([`is_denied`]), are walle's own: a configured one stops the sink at startup (except `host`, which
//! the config may override), a route one fails the batch fatally.

mod fenced;

use std::collections::BTreeMap;
use std::time::Duration;

use async_trait::async_trait;
use reqwest::StatusCode;
use reqwest::header::{CONTENT_LENGTH, CONTENT_TYPE, HeaderMap, HeaderName, HeaderValue};
use serde::{Deserialize, Serialize};
use walle_core::payload::{ChangeV1, HEADER_REPLAY_OF};
use walle_core::sink::{
    BatchOutcome, Delivery, DeliveryGuarantee, Sink, SinkCapabilities, SinkError, SinkFactory,
    delivery_headers,
};
use walle_core::{Change, RouteField, RouteKind};
use walle_telemetry::trace::current_traceparent;

/// Bytes of a failing response body kept in a `Fatal` error message.
const ERROR_BODY_LIMIT: usize = 512;

const IDEMPOTENCY_KEY_HEADER: &str = "idempotency-key";
const TRACEPARENT_HEADER: &str = "traceparent";
/// Header names with this (lowercase) prefix are walle's own.
const RESERVED_PREFIX: &str = "walle-";

/// Whether `name` starts with [`RESERVED_PREFIX`], ignoring case.
fn is_reserved(name: &str) -> bool {
    name.get(..RESERVED_PREFIX.len())
        .is_some_and(|p| p.eq_ignore_ascii_case(RESERVED_PREFIX))
}

/// Whether walle sets the header `name` itself (any case), so neither the config nor a route may:
/// the `walle-` headers, the idempotency key, `traceparent`, the body's type and framing
/// (`content-type`, `content-length`, `transfer-encoding`) and the connection's (`host`,
/// `connection`).
fn is_denied(name: &str) -> bool {
    is_reserved(name)
        || [
            IDEMPOTENCY_KEY_HEADER,
            TRACEPARENT_HEADER,
            CONTENT_TYPE.as_str(),
            CONTENT_LENGTH.as_str(),
            "transfer-encoding",
            "host",
            "connection",
        ]
        .iter()
        .any(|denied| denied.eq_ignore_ascii_case(name))
}

/// Whether `config.headers` may not set `name`: everything [`is_denied`] refuses except `host`,
/// which a configured sink may override (virtual hosts, routing through a proxy). Routes still
/// may not set it per change.
fn is_denied_in_config(name: &str) -> bool {
    is_denied(name) && !name.eq_ignore_ascii_case("host")
}

/// `sink.config` of a `kind: webhook` sink: one HTTP POST per delivered batch.
#[derive(Debug, Clone, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct WebhookConfig {
    /// The `http` or `https` URL batches are posted to; a route's `path` is appended to it.
    pub url: String,
    /// Headers sent with every request. Names starting with `walle-` are reserved, and so are
    /// `content-type`, `content-length`, `transfer-encoding`, `connection`, `idempotency-key`
    /// and `traceparent` (walle sets them). `host` may be set here to override the URL's host
    /// (a route may not set it).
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
            if is_reserved(name) {
                return Err(SinkError::fatal(format!(
                    "webhook header {name:?} is reserved: walle sets the {RESERVED_PREFIX}* headers"
                )));
            }
            if is_denied_in_config(name) {
                return Err(SinkError::fatal(format!(
                    "webhook header {name:?} is set by walle"
                )));
            }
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
            if is_denied(name) {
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

    /// POSTs one run. `fenced`: the delivery and the index of the run's first change in the
    /// delivered batch (its offsets start there).
    async fn post(
        &self,
        target: &Target,
        batch: &[Change],
        fenced: Option<(Delivery<'_>, usize)>,
    ) -> Result<(), SinkError> {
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
        if let Some(first) = batch.first() {
            let fencing = fenced.map(|(delivery, start)| delivery.fencing(start, first));
            for (name, value) in delivery_headers(first, fencing) {
                // `walle-replay-of` is per change and the webhook sends no per-change key as a
                // header (`idempotency-key` is the batch's digest): the payload has it.
                if name != HEADER_REPLAY_OF {
                    request = request.header(name, value);
                }
            }
        }
        let changes = match fenced {
            None => batch.iter().map(ChangeV1::new).collect(),
            // `get`: a short `offsets` (a caller bug) omits the missing ones instead of panicking.
            Some((delivery, start)) => batch
                .iter()
                .enumerate()
                .map(|(i, c)| ChangeV1::with_offset(c, delivery.offsets.get(start + i).copied()))
                .collect(),
        };
        let body = serde_json::to_vec(&Body {
            version: 1,
            changes,
        })
        .map_err(|e| SinkError::fatal(format!("serialize batch: {e}")))?;
        let sent = match fenced {
            None => request.body(body).send().await,
            Some((delivery, _)) => {
                if !delivery.fence.is_valid() {
                    return Err(fence_lost());
                }
                let length = body.len();
                let (body, approvals) = fenced::body(body.into());
                // Explicit: hyper frames a body of unknown size as chunked otherwise. With it, a
                // body cut off by the fence is shorter than announced, never complete.
                let send = request.header(CONTENT_LENGTH, length).body(body).send();
                let answer = approvals.answer(delivery.fence);
                futures::pin_mut!(send, answer);
                let sent = match futures::future::select(send, answer).await {
                    futures::future::Either::Left((sent, _)) => sent,
                    // The body is done asking (sent, or failed); the response is still to come.
                    futures::future::Either::Right(((), send)) => send.await,
                };
                // A failed send under an invalid fence is the fence's doing; a request that could
                // not be built (a builder error) stays `Fatal` whatever the fence says.
                if sent.as_ref().is_err_and(|e| !e.is_builder()) && !delivery.fence.is_valid() {
                    return Err(fence_lost());
                }
                sent
            }
        };
        let response = sent.map_err(|e| {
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

/// A fenced delivery stopped (or never started) because its fence is invalid: the partition
/// changed owner; the new owner redelivers.
fn fence_lost() -> SinkError {
    SinkError::retryable("webhook delivery aborted: the delivery fence is no longer valid")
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
        self.deliver_runs(batch, None).await
    }

    async fn deliver_fenced(&self, batch: &[Change], delivery: Delivery<'_>) -> BatchOutcome {
        self.deliver_runs(batch, Some(delivery)).await
    }
}

impl WebhookSink {
    /// `deliver` and `deliver_fenced`: `delivery` adds the fencing headers, the offsets and the
    /// fenced body.
    async fn deliver_runs(&self, batch: &[Change], delivery: Option<Delivery<'_>>) -> BatchOutcome {
        if batch.is_empty() {
            return Vec::new();
        }
        // Consecutive changes with an equal route share one POST; with no route that is the
        // whole batch. Each run keeps the index of its first change.
        let mut runs: Vec<(usize, &[Change], Target)> = Vec::new();
        let mut start = 0;
        while start < batch.len() {
            let key = route_key(&batch[start]);
            // A request's headers speak for all of its changes, so it never mixes replay marks.
            let replay = &batch[start].replay;
            let len = batch[start..]
                .iter()
                .take_while(|c| route_key(c) == key && c.replay == *replay)
                .count();
            match self.target(key.0, key.1) {
                Ok(target) => runs.push((start, &batch[start..start + len], target)),
                // A bad route fails the batch before anything is posted.
                Err(e) => return vec![Err(e); batch.len()],
            }
            start += len;
        }
        for (start, run, target) in &runs {
            let fenced = delivery.map(|d| (d, *start));
            if let Err(e) = self.post(target, run, fenced).await {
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
