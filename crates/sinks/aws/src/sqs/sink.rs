//! The `sqs` sink and its factory.

use std::sync::Arc;

use async_trait::async_trait;
use aws_credential_types::provider::SharedCredentialsProvider;
use aws_sdk_sqs::operation::send_message_batch::SendMessageBatchOutput;
use aws_sdk_sqs::types::{MessageAttributeValue, SendMessageBatchRequestEntry};
use futures::future::BoxFuture;
use opentelemetry::metrics::Meter;
use tokio::sync::{OnceCell, Semaphore};
use walle_core::payload::hex;
use walle_core::preflight::Finding;
use walle_core::sink::SinkCheck;
use walle_core::sink::waves::{WaveLimits, WaveSender, deliver_in_waves};
use walle_core::sink::{
    BatchOutcome, Delivery, DeliveryFence, DeliveryGuarantee, Fencing, Sink, SinkCapabilities,
    SinkError, SinkFactory,
};
use walle_core::{Change, RouteField, RouteKind};
use walle_telemetry::SinkRequestMetrics;
use walle_telemetry::trace::current_traceparent;

use super::config::{SqsConfig, check_queue_url, is_fifo};
use crate::attrs::{add_route_attributes, attributes_bytes, walle_attributes};
use crate::batch::{
    EntryFailure, EntryResults, RequestContext, check_same_region, check_size, group_id,
    split_by_target,
};
use crate::body::json_body;
use crate::client::{LazySdk, region_from_queue_url, region_precheck};
use crate::logging::ErrorLog;

/// The sink kind, also the `sink` attribute of the retry metric.
const KIND: &str = "sqs";
/// The most entries in one `SendMessageBatch`.
const MAX_ENTRIES: usize = 10;

/// The meter of the installed global provider (a no-op one unless the binary installs one).
fn global_meter() -> Meter {
    opentelemetry::global::meter("walle")
}

/// Sends each change as one SQS message (see the module docs).
pub struct SqsSink {
    queue_url: Arc<str>,
    /// Whether `queue_url` is a FIFO queue.
    fifo: bool,
    max_message_bytes: usize,
    sdk: LazySdk,
    client: OnceCell<aws_sdk_sqs::Client>,
    metrics: SinkRequestMetrics,
    error_log: ErrorLog,
}

impl SqsSink {
    /// Validate `config`; retries are counted in `metrics`. Invalid config, or no region source
    /// at all, is `Fatal`. Nothing is contacted: the first delivery builds the client (and runs
    /// the credential chain).
    pub fn new(config: SqsConfig, metrics: SinkRequestMetrics) -> Result<SqsSink, SinkError> {
        Self::build(config, metrics, None)
    }

    /// [`new`](Self::new) with static credentials instead of the credential chain, for tests
    /// against an emulator (feature `testing`).
    #[cfg(feature = "testing")]
    pub fn with_static_credentials(
        config: SqsConfig,
        metrics: SinkRequestMetrics,
        access_key: &str,
        secret_key: &str,
    ) -> Result<SqsSink, SinkError> {
        let credentials = aws_credential_types::Credentials::new(
            access_key,
            secret_key,
            None,
            None,
            "walle-test",
        );
        Self::with_credentials_provider(
            config,
            metrics,
            SharedCredentialsProvider::new(credentials),
        )
    }

    /// [`new`](Self::new) with `provider` instead of the credential chain.
    #[cfg(any(test, feature = "testing"))]
    pub(crate) fn with_credentials_provider(
        config: SqsConfig,
        metrics: SinkRequestMetrics,
        provider: SharedCredentialsProvider,
    ) -> Result<SqsSink, SinkError> {
        Self::build(config, metrics, Some(provider))
    }

    fn build(
        config: SqsConfig,
        metrics: SinkRequestMetrics,
        credentials: Option<SharedCredentialsProvider>,
    ) -> Result<SqsSink, SinkError> {
        config.validate()?;
        let fallback = region_from_queue_url(&config.queue_url);
        region_precheck(&config.aws, fallback.as_deref(), |name| {
            std::env::var(name).ok()
        })?;
        Ok(SqsSink {
            fifo: is_fifo(&config.queue_url),
            sdk: LazySdk::new(config.aws, fallback).with_credentials(credentials),
            queue_url: config.queue_url.into(),
            max_message_bytes: config.max_message_bytes,
            client: OnceCell::new(),
            metrics,
            error_log: ErrorLog::new(KIND),
        })
    }

    /// The client, built on first use; a failed build is tried again next time.
    async fn client(&self) -> Result<&aws_sdk_sqs::Client, SinkError> {
        self.client
            .get_or_try_init(|| async { self.sdk.get().await.map(aws_sdk_sqs::Client::new) })
            .await
    }

    async fn deliver_inner(
        &self,
        batch: &[Change],
        delivery: Option<Delivery<'_>>,
    ) -> BatchOutcome {
        if batch.is_empty() {
            return Vec::new();
        }
        let client = match self.client().await {
            Ok(client) => client,
            // No region after all (the build-time check saw a profile or a variable that does
            // not name one): an operator fixes it, so the changes wait rather than dead-park.
            Err(e) => {
                self.error_log.error(&e.message);
                return vec![Err(SinkError::retryable(e.message)); batch.len()];
            }
        };
        let max_in_flight = self.sdk.config().max_in_flight;
        // Built with the client, so cached by now.
        let region = self
            .sdk
            .get()
            .await
            .ok()
            .and_then(|c| c.region().map(|r| r.as_ref().to_owned()));
        let sender = Sender {
            sink: self,
            client,
            region,
            batch_len: batch.len(),
            traceparent: current_traceparent(),
            in_flight: Semaphore::new(max_in_flight),
        };
        let limits = WaveLimits {
            max_entries: MAX_ENTRIES,
            max_request_bytes: self.max_message_bytes,
            max_in_flight,
        };
        deliver_in_waves(&sender, batch, limits, delivery).await
    }
}

#[async_trait]
impl Sink for SqsSink {
    fn kind(&self) -> &'static str {
        KIND
    }

    async fn deliver(&self, batch: &[Change]) -> BatchOutcome {
        self.deliver_inner(batch, None).await
    }

    /// Like `deliver`, but every message carries `walle-pipeline`, `walle-partition`,
    /// `walle-epoch` and its `offset`, and the fence is checked before each request and each
    /// in-sink retry: once it is invalid, nothing more is sent and the rest is `Retryable`.
    /// A replayed change has `walle-replay-id` in `walle-epoch`'s place.
    async fn deliver_fenced(&self, batch: &[Change], delivery: Delivery<'_>) -> BatchOutcome {
        self.deliver_inner(batch, Some(delivery)).await
    }
}

/// One change, ready to send to its queue.
struct Entry {
    queue_url: Arc<str>,
    entry: SendMessageBatchRequestEntry,
    bytes: usize,
}

/// The wave sender of one delivery.
struct Sender<'a> {
    sink: &'a SqsSink,
    client: &'a aws_sdk_sqs::Client,
    /// The client's region: a routed queue URL naming another region is refused.
    region: Option<String>,
    batch_len: usize,
    traceparent: Option<String>,
    /// `max_in_flight` permits, one per `SendMessageBatch` in flight. A packed request that
    /// holds changes of several queues is sent as one request per queue.
    in_flight: Semaphore,
}

impl Sender<'_> {
    /// The queue of `c`: `route.queue_url`, checked like the configured one, or the configured.
    /// A routed URL whose host names a region other than the client's is `Fatal`; a URL without a
    /// region in its host (a custom endpoint) is not checked.
    fn queue_url(&self, c: &Change) -> Result<Arc<str>, SinkError> {
        match c.route.as_deref().and_then(|r| r.text("queue_url")) {
            Some(url) => {
                check_queue_url(url)
                    .map_err(|e| SinkError::fatal(format!("route {}", e.message)))?;
                check_same_region(
                    region_from_queue_url(url).as_deref(),
                    self.region.as_deref(),
                    "queue_url",
                )?;
                Ok(url.into())
            }
            None => Ok(self.sink.queue_url.clone()),
        }
    }

    fn context<'a>(&'a self, fence: Option<&'a dyn DeliveryFence>) -> RequestContext<'a> {
        RequestContext {
            kind: KIND,
            metrics: &self.sink.metrics,
            log: &self.sink.error_log,
            attempts: self.sink.sdk.config().max_attempts,
            in_flight: &self.in_flight,
            fence,
            batch_len: self.batch_len,
        }
    }

    /// Send `entries` (all for `queue_url`) as one `SendMessageBatch`, with the in-sink retry.
    async fn send_to(
        &self,
        queue_url: Arc<str>,
        entries: Vec<(usize, SendMessageBatchRequestEntry)>,
        fence: Option<&dyn DeliveryFence>,
    ) -> EntryResults {
        let (indexes, entries): (Vec<usize>, Vec<SendMessageBatchRequestEntry>) =
            entries.into_iter().unzip();
        self.context(fence)
            .send(
                &indexes,
                || {
                    self.client
                        .send_message_batch()
                        .queue_url(&*queue_url)
                        .set_entries(Some(entries.clone()))
                        .send()
                },
                |ctx, indexes, output: &SendMessageBatchOutput| {
                    ctx.entry_results(
                        indexes,
                        output.successful().iter().map(|s| s.id()),
                        output.failed().iter().map(|f| EntryFailure {
                            id: f.id(),
                            code: f.code(),
                            message: f.message(),
                            sender_fault: f.sender_fault(),
                        }),
                    )
                },
            )
            .await
    }
}

impl WaveSender for Sender<'_> {
    type Entry = Entry;

    fn entry(
        &self,
        index: usize,
        c: &Change,
        fencing: Option<Fencing<'_>>,
    ) -> Result<Entry, SinkError> {
        let route = c.route.as_deref();
        let queue_url = self.queue_url(c)?;
        let fifo = if Arc::ptr_eq(&queue_url, &self.sink.queue_url) {
            self.sink.fifo
        } else {
            is_fifo(&queue_url)
        };
        let body = json_body(c, fencing.and_then(|f| f.offset))?;
        let mut attrs = walle_attributes(c, fencing, self.traceparent.as_deref());
        add_route_attributes(&mut attrs, route.and_then(|r| r.map("attributes")))?;
        let group_id = group_id(c, route.and_then(|r| r.text("message_group_id")), fifo)?;
        let bytes = body.len() + attributes_bytes(&attrs);
        check_size(bytes, self.sink.max_message_bytes)?;
        let mut entry = SendMessageBatchRequestEntry::builder()
            .id(index.to_string())
            .message_body(body)
            .set_message_group_id(group_id)
            .set_message_deduplication_id(fifo.then(|| hex(&c.idempotency_key())));
        for attr in attrs {
            let value = MessageAttributeValue::builder()
                .data_type("String")
                .string_value(attr.value)
                .build()
                .map_err(|e| SinkError::fatal(format!("{KIND}: attribute: {e}")))?;
            entry = entry.message_attributes(attr.name, value);
        }
        let entry = entry
            .build()
            .map_err(|e| SinkError::fatal(format!("{KIND}: entry: {e}")))?;
        Ok(Entry {
            queue_url,
            entry,
            bytes,
        })
    }

    fn entry_bytes(&self, e: &Entry) -> usize {
        e.bytes
    }

    /// Requests never mix queues: the entries are grouped by queue, in order, and each group is
    /// one `SendMessageBatch`.
    async fn send(
        &self,
        request: Vec<(usize, Entry)>,
        fence: Option<&dyn DeliveryFence>,
    ) -> EntryResults {
        let by_queue = split_by_target(request.into_iter().map(|(i, e)| (i, e.queue_url, e.entry)));
        futures::future::join_all(
            by_queue
                .into_iter()
                .map(|(url, entries)| self.send_to(url, entries, fence)),
        )
        .await
        .into_iter()
        .flatten()
        .collect()
    }
}

/// Builds [`SqsSink`]s from `sink.config` of `kind: sqs`.
pub struct SqsSinkFactory {
    metrics: SinkRequestMetrics,
    /// Replaces the credential chain of the sinks and checks (tests against an emulator).
    credentials: Option<SharedCredentialsProvider>,
    /// The identity lookup of the check goes here (tests against an emulator).
    sts_endpoint: Option<String>,
}

impl SqsSinkFactory {
    /// A factory whose sinks count their request retries into `meter`.
    pub fn new(meter: &Meter) -> Self {
        Self {
            metrics: SinkRequestMetrics::new(meter),
            credentials: None,
            sts_endpoint: None,
        }
    }

    /// The check's `GetCallerIdentity` goes to `endpoint` (an emulator) instead of AWS STS
    /// (feature `testing`).
    #[cfg(feature = "testing")]
    #[must_use]
    pub fn with_sts_endpoint(mut self, endpoint: &str) -> Self {
        self.sts_endpoint = Some(endpoint.to_owned());
        self
    }

    /// Sinks and checks of this factory use static credentials instead of the credential chain,
    /// for tests against an emulator (feature `testing`).
    #[cfg(feature = "testing")]
    #[must_use]
    pub fn with_static_credentials(mut self, access_key: &str, secret_key: &str) -> Self {
        self.credentials = Some(SharedCredentialsProvider::new(
            aws_credential_types::Credentials::new(
                access_key,
                secret_key,
                None,
                None,
                "walle-test",
            ),
        ));
        self
    }
}

impl Default for SqsSinkFactory {
    /// Sinks record into the global meter.
    fn default() -> Self {
        Self::new(&global_meter())
    }
}

impl SinkFactory for SqsSinkFactory {
    fn kind(&self) -> &'static str {
        KIND
    }

    fn capabilities(&self) -> SinkCapabilities {
        SinkCapabilities {
            guarantees: &[
                DeliveryGuarantee::AtMostOnce,
                DeliveryGuarantee::AtLeastOnce,
            ],
            per_message_outcome: true,
        }
    }

    fn config_schema(&self, generator: &mut schemars::SchemaGenerator) -> schemars::Schema {
        generator.subschema_for::<SqsConfig>()
    }

    fn address_fields(&self) -> &'static [&'static str] {
        &["queue_url"]
    }

    fn route_fields(&self) -> &'static [RouteField] {
        &[
            RouteField {
                name: "queue_url",
                kind: RouteKind::Text,
            },
            RouteField {
                name: "message_group_id",
                kind: RouteKind::Text,
            },
            RouteField {
                name: "attributes",
                kind: RouteKind::Map,
            },
        ]
    }

    fn build(&self, config: serde_json::Value) -> Result<Box<dyn Sink>, SinkError> {
        Ok(Box::new(SqsSink::build(
            SqsConfig::from_value(config)?,
            self.metrics.clone(),
            self.credentials.clone(),
        )?))
    }

    fn check(&self, target: SinkCheck<'_>) -> Option<BoxFuture<'static, Vec<Finding>>> {
        Some(Box::pin(super::check::check(super::check::Target::new(
            target,
            crate::check::CheckEnv {
                credentials: self.credentials.clone(),
                sts_endpoint: self.sts_endpoint.clone(),
            },
        ))))
    }
}

#[cfg(test)]
mod tests {
    // Unit and wire tests of the `sqs` sink: the real SDK client against scripted SQS responses
    // (wiremock, AWS JSON 1.0). aws-smithy-mocks is not used: it turns on serde_json's
    // `preserve_order` for the whole workspace build.

    use std::collections::{BTreeMap, HashMap};
    use std::sync::Arc;

    use aws_credential_types::Credentials;
    use aws_credential_types::provider::error::CredentialsError;
    use aws_credential_types::provider::{ProvideCredentials, SharedCredentialsProvider, future};
    use serde_json::{Value as Json, json};
    use walle_core::group_key::key_token;
    use walle_core::payload::hex;
    use walle_core::sink::{EARLIER_KEY_FAILED, ErrorClass, Sink, SinkError, SinkFactory};
    use walle_core::{Change, Route, RouteKind, RouteValue, Row, Value};
    use walle_telemetry::SinkRequestMetrics;
    use walle_telemetry::testing::MetricsCapture;
    use walle_testkit::change;
    use wiremock::matchers::method;
    use wiremock::{Mock, MockServer, Request, Respond, ResponseTemplate};

    use super::*;

    fn json_response(status: u16, body: &str) -> ResponseTemplate {
        ResponseTemplate::new(status).set_body_raw(body.to_owned(), "application/x-amz-json-1.0")
    }

    /// Answers `SendMessageBatch`: every entry `Successful`, except the ids in `fail` (`Id`, `Code`,
    /// `SenderFault`).
    struct Batch {
        fail: Vec<(&'static str, &'static str, bool)>,
    }

    impl Respond for Batch {
        fn respond(&self, request: &Request) -> ResponseTemplate {
            let body: Json = serde_json::from_slice(&request.body).expect("a JSON request");
            let mut successful = Vec::new();
            let mut failed = Vec::new();
            for entry in body["Entries"].as_array().expect("entries") {
                let id = entry["Id"].as_str().expect("an id");
                match self.fail.iter().find(|(f, _, _)| *f == id) {
                    Some((_, code, sender_fault)) => failed.push(json!({
                        "Id": id, "Code": code, "Message": "scripted", "SenderFault": sender_fault
                    })),
                    None => successful.push(json!({
                        "Id": id, "MessageId": format!("m{id}"), "MD5OfMessageBody": "x"
                    })),
                }
            }
            json_response(
                200,
                &json!({"Successful": successful, "Failed": failed}).to_string(),
            )
        }
    }

    async fn server_answering(fail: Vec<(&'static str, &'static str, bool)>) -> MockServer {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(Batch { fail })
            .mount(&server)
            .await;
        server
    }

    fn queue_url(server: &MockServer, name: &str) -> String {
        format!("{}/000000000000/{name}", server.uri())
    }

    fn static_credentials() -> SharedCredentialsProvider {
        SharedCredentialsProvider::new(Credentials::new("test", "test", None, None, "walle-test"))
    }

    fn config(server: &MockServer, queue: &str, extra: Json) -> SqsConfig {
        let mut config = json!({
            "queue_url": queue_url(server, queue),
            "endpoint_url": server.uri(),
            "region": "us-east-1",
        });
        for (k, v) in extra.as_object().cloned().unwrap_or_default() {
            config[k] = v;
        }
        SqsConfig::from_value(config).unwrap()
    }

    fn sink(server: &MockServer, queue: &str, extra: Json) -> SqsSink {
        let metrics = SinkRequestMetrics::new(&MetricsCapture::new().meter());
        SqsSink::with_credentials_provider(
            config(server, queue, extra),
            metrics,
            static_credentials(),
        )
        .unwrap()
    }

    /// The `SendMessageBatch` requests the server received, as JSON.
    async fn requests(server: &MockServer) -> Vec<Json> {
        server
            .received_requests()
            .await
            .unwrap()
            .iter()
            .map(|r| serde_json::from_slice(&r.body).unwrap())
            .collect()
    }

    /// The entries of every request, by `Id`.
    async fn entries(server: &MockServer) -> HashMap<String, Json> {
        requests(server)
            .await
            .into_iter()
            .flat_map(|r| r["Entries"].as_array().unwrap().clone())
            .map(|e| (e["Id"].as_str().unwrap().to_owned(), e))
            .collect()
    }

    fn routed(c: &mut Change, fields: &[(&str, RouteValue)]) {
        c.route = Some(Arc::new(Route(
            fields
                .iter()
                .map(|(k, v)| ((*k).to_owned(), v.clone()))
                .collect(),
        )));
    }

    fn text(s: &str) -> RouteValue {
        RouteValue::Text(s.to_owned())
    }

    fn class(o: &Result<(), SinkError>) -> Option<ErrorClass> {
        o.as_ref().err().map(|e| e.class)
    }

    #[test]
    fn factory_declares_capabilities_and_route_fields() {
        let factory = SqsSinkFactory::default();
        assert_eq!(factory.kind(), "sqs");
        let caps = factory.capabilities();
        assert_eq!(
            caps.guarantees,
            &[
                DeliveryGuarantee::AtMostOnce,
                DeliveryGuarantee::AtLeastOnce
            ]
        );
        assert!(caps.per_message_outcome);
        let fields: Vec<(&str, RouteKind)> = factory
            .route_fields()
            .iter()
            .map(|f| (f.name, f.kind))
            .collect();
        assert_eq!(
            fields,
            vec![
                ("queue_url", RouteKind::Text),
                ("message_group_id", RouteKind::Text),
                ("attributes", RouteKind::Map),
            ]
        );
        assert!(
            factory
                .build_transactional(
                    "p",
                    json!({"queue_url": "https://sqs.us-east-1.amazonaws.com/1/q"})
                )
                .is_none(),
            "no exactly_once form"
        );
        let mut generator = schemars::SchemaGenerator::default();
        let schema = factory.config_schema(&mut generator);
        assert!(
            serde_json::to_string(&schema)
                .unwrap()
                .contains("SqsConfig"),
            "{schema:?}"
        );
    }

    #[test]
    fn build_needs_no_network_and_validates() {
        let factory = SqsSinkFactory::default();
        // The region comes from the queue URL; nothing is contacted.
        let sink = factory
            .build(json!({"queue_url": "https://sqs.eu-west-1.amazonaws.com/123456789012/q.fifo"}))
            .expect("built without a network");
        assert_eq!(sink.kind(), "sqs");
        for bad in [
            json!({"queue_url": "ftp://h/1/q"}),
            json!({"queue_url": "https://sqs.eu-west-1.amazonaws.com/1/q", "bogus": 1}),
            json!({"queue_url": "https://sqs.eu-west-1.amazonaws.com/1/q", "max_message_bytes": 10}),
        ] {
            let err = factory.build(bad.clone()).err().expect("invalid");
            assert_eq!(err.class, ErrorClass::Fatal, "{bad}");
        }
    }

    #[test]
    fn build_without_any_region_is_fatal() {
        // Only checkable when the test machine sets none of the variables the check reads; the rule
        // itself is `region_precheck_needs_some_source`.
        if ["AWS_REGION", "AWS_DEFAULT_REGION", "AWS_PROFILE"]
            .iter()
            .any(|v| std::env::var_os(v).is_some())
        {
            return;
        }
        let err = SqsSinkFactory::default()
            .build(json!({"queue_url": "http://localhost:4566/000000000000/q"}))
            .err()
            .expect("no region anywhere");
        assert_eq!(err.class, ErrorClass::Fatal);
        assert!(err.message.contains("region"), "{}", err.message);
    }

    /// Ten changes of distinct keys, then two more changes of the key of index 3.
    fn ten_keys_and_two_more_of_key_3() -> Vec<Change> {
        let mut batch: Vec<Change> = (0..10).map(|i| change("src", i + 1, i as i64)).collect();
        batch.push(change("src", 11, 3));
        batch.push(change("src", 12, 3));
        batch
    }

    #[tokio::test]
    async fn partial_failure_maps_by_id() {
        let server = server_answering(vec![("3", "InvalidParameterValue", true)]).await;
        let sink = sink(&server, "q.fifo", json!({}));
        let batch = ten_keys_and_two_more_of_key_3();
        let outcome = sink.deliver(&batch).await;
        assert_eq!(outcome.len(), 12);
        for (i, o) in outcome.iter().enumerate() {
            match i {
                3 => {
                    let e = o.as_ref().unwrap_err();
                    assert_eq!(e.class, ErrorClass::Fatal);
                    assert!(e.message.contains("InvalidParameterValue"), "{}", e.message);
                }
                10 | 11 => {
                    let e = o.as_ref().unwrap_err();
                    assert_eq!(e.class, ErrorClass::Retryable);
                    assert_eq!(e.message, EARLIER_KEY_FAILED);
                }
                _ => assert!(o.is_ok(), "{i}: {o:?}"),
            }
        }
        // One request of ten: the key's later changes were never sent.
        let sent = requests(&server).await;
        assert_eq!(sent.len(), 1);
        assert_eq!(sent[0]["Entries"].as_array().unwrap().len(), 10);
    }

    #[tokio::test]
    async fn sender_fault_false_is_retryable() {
        let server = server_answering(vec![("0", "InternalError", false)]).await;
        let sink = sink(&server, "q.fifo", json!({}));
        let outcome = sink
            .deliver(&[change("src", 1, 1), change("src", 2, 2)])
            .await;
        assert_eq!(class(&outcome[0]), Some(ErrorClass::Retryable));
        assert!(outcome[1].is_ok());
        assert_eq!(requests(&server).await.len(), 1, "not retried in-sink");
    }

    #[tokio::test]
    async fn kms_error_is_retryable() {
        let server = server_answering(vec![("0", "KMS.DisabledException", true)]).await;
        let sink = sink(&server, "q.fifo", json!({}));
        let outcome = sink.deliver(&[change("src", 1, 1)]).await;
        assert_eq!(class(&outcome[0]), Some(ErrorClass::Retryable));
        assert_eq!(requests(&server).await.len(), 1);
    }

    #[tokio::test]
    async fn non_existent_queue_is_retryable_for_all() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(json_response(
                400,
                r#"{"__type":"com.amazonaws.sqs#QueueDoesNotExist","message":"no queue"}"#,
            ))
            .mount(&server)
            .await;
        let sink = sink(&server, "q.fifo", json!({}));
        let batch: Vec<Change> = (0..3).map(|i| change("src", i + 1, i as i64)).collect();
        let outcome = sink.deliver(&batch).await;
        for o in &outcome {
            let e = o.as_ref().unwrap_err();
            assert_eq!(e.class, ErrorClass::Retryable);
            assert!(e.message.contains("QueueDoesNotExist"), "{}", e.message);
            assert_eq!(e.status, Some(400));
        }
        assert_eq!(requests(&server).await.len(), 1, "not retried in-sink");
    }

    #[tokio::test]
    async fn fifo_sets_group_and_dedup_ids() {
        let server = server_answering(vec![]).await;
        let sink = sink(&server, "q.fifo", json!({}));
        let batch = vec![change("src", 1, 1), change("src", 2, 2)];
        assert!(sink.deliver(&batch).await.iter().all(Result::is_ok));
        let sent = entries(&server).await;
        for (i, c) in batch.iter().enumerate() {
            let e = &sent[&i.to_string()];
            assert_eq!(e["MessageGroupId"], key_token(c));
            assert_eq!(e["MessageGroupId"].as_str().unwrap().len(), 26);
            assert_eq!(e["MessageDeduplicationId"], hex(&c.idempotency_key()));
            assert_eq!(e["MessageDeduplicationId"].as_str().unwrap().len(), 32);
            let body: Json = serde_json::from_str(e["MessageBody"].as_str().unwrap()).unwrap();
            assert_eq!(
                body,
                serde_json::to_value(walle_core::payload::ChangeV1::new(c)).unwrap()
            );
            assert_eq!(
                e["MessageAttributes"]["walle-idempotency-key"],
                json!({"DataType": "String", "StringValue": hex(&c.idempotency_key())})
            );
        }
        assert_eq!(
            requests(&server).await[0]["QueueUrl"],
            queue_url(&server, "q.fifo")
        );
    }

    #[tokio::test]
    async fn standard_sets_no_fifo_ids() {
        let server = server_answering(vec![]).await;
        let sink = sink(&server, "q", json!({}));
        assert!(sink.deliver(&[change("src", 1, 1)]).await[0].is_ok());
        let e = &entries(&server).await["0"];
        assert!(e.get("MessageGroupId").is_none(), "{e}");
        assert!(e.get("MessageDeduplicationId").is_none(), "{e}");
    }

    #[tokio::test]
    async fn route_group_id_overrides() {
        let server = server_answering(vec![]).await;
        let fifo = sink(&server, "q.fifo", json!({}));
        let mut c = change("src", 1, 1);
        routed(&mut c, &[("message_group_id", text("tenant-7"))]);
        assert!(fifo.deliver(std::slice::from_ref(&c)).await[0].is_ok());
        let e = &entries(&server).await["0"];
        assert_eq!(e["MessageGroupId"], "tenant-7");
        assert_eq!(e["MessageDeduplicationId"], hex(&c.idempotency_key()));

        // A standard queue sends a routed group id (fair queues), still without a dedup id.
        let server = server_answering(vec![]).await;
        let standard = sink(&server, "q", json!({}));
        assert!(standard.deliver(std::slice::from_ref(&c)).await[0].is_ok());
        let e = &entries(&server).await["0"];
        assert_eq!(e["MessageGroupId"], "tenant-7");
        assert!(e.get("MessageDeduplicationId").is_none(), "{e}");

        // An invalid group id fails its change alone, and stops its key.
        let mut bad = change("src", 2, 1);
        routed(&mut bad, &[("message_group_id", text("has space"))]);
        let batch = [bad, change("src", 3, 1), change("src", 4, 2)];
        let outcome = standard.deliver(&batch).await;
        let e = outcome[0].as_ref().unwrap_err();
        assert_eq!(e.class, ErrorClass::Fatal);
        assert!(e.message.contains("message_group_id"), "{}", e.message);
        assert_eq!(outcome[1].as_ref().unwrap_err().message, EARLIER_KEY_FAILED);
        assert!(outcome[2].is_ok());
    }

    #[tokio::test]
    async fn invalid_routed_queue_url_is_fatal_alone() {
        let server = server_answering(vec![]).await;
        let sink = sink(&server, "q.fifo", json!({}));
        let mut bad = change("src", 1, 1);
        routed(&mut bad, &[("queue_url", text("ftp://h/1/q"))]);
        let batch = [bad, change("src", 2, 1), change("src", 3, 2)];
        let outcome = sink.deliver(&batch).await;
        let e = outcome[0].as_ref().unwrap_err();
        assert_eq!(e.class, ErrorClass::Fatal);
        assert!(e.message.contains("queue_url"), "{}", e.message);
        assert_eq!(outcome[1].as_ref().unwrap_err().message, EARLIER_KEY_FAILED);
        assert!(outcome[2].is_ok());
    }

    #[tokio::test]
    async fn routed_queue_url_in_another_region_is_fatal_alone() {
        let server = server_answering(vec![]).await;
        let sink = sink(&server, "q.fifo", json!({}));
        let mut away = change("src", 1, 1);
        routed(
            &mut away,
            &[(
                "queue_url",
                text("https://sqs.eu-west-1.amazonaws.com/123456789012/q.fifo"),
            )],
        );
        let mut home = change("src", 3, 2);
        routed(
            &mut home,
            &[(
                "queue_url",
                text("https://sqs.us-east-1.amazonaws.com/123456789012/q.fifo"),
            )],
        );
        let batch = [away, change("src", 2, 1), home, change("src", 4, 3)];
        let outcome = sink.deliver(&batch).await;
        let e = outcome[0].as_ref().unwrap_err();
        assert_eq!(e.class, ErrorClass::Fatal);
        assert!(
            e.message.contains("eu-west-1") && e.message.contains("us-east-1"),
            "{}",
            e.message
        );
        assert_eq!(outcome[1].as_ref().unwrap_err().message, EARLIER_KEY_FAILED);
        // Same region, and a URL without a region (the configured custom endpoint): sent.
        assert!(outcome[2].is_ok(), "{:?}", outcome[2]);
        assert!(outcome[3].is_ok(), "{:?}", outcome[3]);
        let mut sent: Vec<String> = entries(&server).await.into_keys().collect();
        sent.sort();
        assert_eq!(sent, ["2", "3"]);
    }

    #[tokio::test]
    async fn requests_never_mix_targets() {
        let server = server_answering(vec![]).await;
        let sink = sink(&server, "a.fifo", json!({}));
        let other = queue_url(&server, "b.fifo");
        // One wave of 12 keys alternating between the configured and a routed queue.
        let batch: Vec<Change> = (0..12)
            .map(|i| {
                let mut c = change("src", i + 1, i as i64);
                if i % 2 == 1 {
                    routed(&mut c, &[("queue_url", text(&other))]);
                }
                c
            })
            .collect();
        assert!(sink.deliver(&batch).await.iter().all(Result::is_ok));
        let mut by_queue: BTreeMap<String, Vec<String>> = BTreeMap::new();
        for r in requests(&server).await {
            let entries = r["Entries"].as_array().unwrap();
            assert!((1..=10).contains(&entries.len()), "{r}");
            by_queue
                .entry(r["QueueUrl"].as_str().unwrap().to_owned())
                .or_default()
                .extend(entries.iter().map(|e| e["Id"].as_str().unwrap().to_owned()));
        }
        let ids = |odd: bool| -> Vec<String> {
            (0..12)
                .filter(|i| (i % 2 == 1) == odd)
                .map(|i: usize| i.to_string())
                .collect()
        };
        let mut a = by_queue.remove(&queue_url(&server, "a.fifo")).unwrap();
        let mut b = by_queue.remove(&other).unwrap();
        a.sort_by_key(|s| s.parse::<usize>().unwrap());
        b.sort_by_key(|s| s.parse::<usize>().unwrap());
        assert_eq!(a, ids(false));
        assert_eq!(b, ids(true));
        assert!(by_queue.is_empty());
    }

    #[tokio::test]
    async fn oversize_change_is_fatal_alone_before_sending() {
        use crate::batch::test_support::at_and_over;
        let server = server_answering(vec![]).await;
        let sink = sink(&server, "q.fifo", json!({"max_message_bytes": 1024}));
        // The body of `over` fits 1024 alone; its attributes push the message one byte over. A
        // message of exactly 1024 bytes is sent.
        let (exact, mut over) = at_and_over(1024);
        over.key = Row(vec![Value::Int(2)]);
        let outcome = sink
            .deliver(&[over, exact.clone(), change("src", 3, 3)])
            .await;
        let e = outcome[0].as_ref().unwrap_err();
        assert_eq!(e.class, ErrorClass::Fatal);
        assert!(
            e.message.contains("1025") && e.message.contains("1024"),
            "{}",
            e.message
        );
        assert!(outcome[1].is_ok(), "{:?}", outcome[1]);
        assert!(outcome[2].is_ok());
        let mut sent: Vec<String> = entries(&server).await.into_keys().collect();
        sent.sort();
        assert_eq!(sent, ["1", "2"]);
    }

    /// Credentials that never load (no credentials anywhere, STS refused).
    #[derive(Debug)]
    struct NoCredentials;

    impl ProvideCredentials for NoCredentials {
        fn provide_credentials<'a>(&'a self) -> future::ProvideCredentials<'a>
        where
            Self: 'a,
        {
            future::ProvideCredentials::ready(Err(CredentialsError::not_loaded(
                "no credentials in this test",
            )))
        }
    }

    #[tokio::test]
    async fn credential_failure_is_retryable_and_logged_once() {
        let server = server_answering(vec![]).await;
        let metrics = SinkRequestMetrics::new(&MetricsCapture::new().meter());
        let sink = SqsSink::with_credentials_provider(
            config(&server, "q.fifo", json!({})),
            metrics,
            SharedCredentialsProvider::new(NoCredentials),
        )
        .unwrap();
        let batch: Vec<Change> = (0..3).map(|i| change("src", i + 1, i as i64)).collect();
        for _ in 0..2 {
            let outcome = sink.deliver(&batch).await;
            assert_eq!(outcome.len(), 3);
            for o in &outcome {
                assert_eq!(class(o), Some(ErrorClass::Retryable), "{o:?}");
            }
        }
        assert_eq!(requests(&server).await.len(), 0, "nothing was sent");
        assert_eq!(sink.error_log.emitted(), 1, "logged at ERROR once in 10 s");
    }

    fn replayed(mut c: walle_core::Change) -> walle_core::Change {
        c.replay = Some(std::sync::Arc::new(walle_core::replay::ReplayMark {
            id: walle_core::replay::ReplayId("rp-7".into()),
            epoch: 5,
        }));
        c
    }

    fn hooks_delivery() -> Delivery<'static> {
        Delivery {
            pipeline: "hooks",
            partition: 3,
            epoch: 9,
            offsets: &[41, 42],
            fence: &walle_core::sink::AlwaysValid,
        }
    }

    /// The attributes of a message for `c`, by name.
    fn expected(c: &Change, extra: &[(&str, &str)]) -> std::collections::BTreeMap<String, String> {
        let mut want = std::collections::BTreeMap::from([
            (
                "walle-idempotency-key".to_owned(),
                hex(&c.idempotency_key()),
            ),
            ("walle-op".to_owned(), "insert".to_owned()),
            ("walle-source".to_owned(), "src".to_owned()),
            ("walle-payload-version".to_owned(), "1".to_owned()),
        ]);
        want.extend(
            extra
                .iter()
                .map(|(k, v)| ((*k).to_owned(), (*v).to_owned())),
        );
        want
    }

    const REPLAY_FENCING: [(&str, &str); 3] = [
        ("walle-pipeline", "hooks"),
        ("walle-partition", "3"),
        ("walle-replay-id", "rp-7"),
    ];

    #[test]
    fn sqs_replay_attributes_stay_at_eight() {
        const TP: &str = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
        let c = replayed(change("src", 1, 1));
        let mark = c.replay.clone();
        let fencing = Fencing {
            replay: mark.as_deref(),
            pipeline: "hooks",
            partition: 3,
            epoch: 9,
            offset: Some(41),
        };
        let attrs = crate::attrs::walle_attributes(&c, Some(fencing), Some(TP));
        let names: Vec<&str> = attrs.iter().map(|a| &*a.name).collect();
        assert_eq!(
            names,
            [
                "walle-idempotency-key",
                "walle-op",
                "walle-source",
                "walle-payload-version",
                "walle-pipeline",
                "walle-partition",
                "walle-replay-id",
                "traceparent",
            ]
        );
        // The room left for `route.attributes` is what a live delivery leaves.
        let route = |n: usize| {
            (0..n)
                .map(|i| (format!("a{i}"), "v".to_owned()))
                .collect::<std::collections::BTreeMap<_, _>>()
        };
        let mut two = attrs.clone();
        add_route_attributes(&mut two, Some(&route(2))).unwrap();
        let mut three = attrs;
        assert!(add_route_attributes(&mut three, Some(&route(3))).is_err());
    }

    /// The only entry sent for `c`: its attributes by name and its deduplication id.
    async fn sent(
        c: &Change,
        fenced: bool,
    ) -> (std::collections::BTreeMap<String, String>, String) {
        let server = server_answering(vec![]).await;
        let sink = sink(&server, "q.fifo", json!({}));
        let batch = std::slice::from_ref(c);
        let outcome = if fenced {
            sink.deliver_fenced(batch, hooks_delivery()).await
        } else {
            sink.deliver(batch).await
        };
        assert!(outcome[0].is_ok(), "{outcome:?}");
        let e = &entries(&server).await["0"];
        let attrs = e["MessageAttributes"]
            .as_object()
            .unwrap()
            .iter()
            .map(|(k, v)| (k.clone(), v["StringValue"].as_str().unwrap().to_owned()))
            .collect();
        (
            attrs,
            e["MessageDeduplicationId"].as_str().unwrap().to_owned(),
        )
    }

    #[tokio::test]
    async fn replay_headers_never_carry_walle_epoch() {
        let mut c = replayed(change("src", 1, 1));
        assert_eq!(sent(&c, true).await.0, expected(&c, &REPLAY_FENCING));
        assert_eq!(
            sent(&c, false).await.0,
            expected(&c, &[("walle-replay-id", "rp-7")])
        );
        // A fanned-out output has its own key.
        let key = hex(&c.idempotency_key());
        c.output_index = 2;
        let (attrs, dedup) = sent(&c, true).await;
        assert_ne!(dedup, key);
        assert_eq!(attrs, expected(&c, &REPLAY_FENCING));
    }

    #[tokio::test]
    async fn replay_dedup_id_differs_from_live_and_repeats_on_redelivery() {
        let live = change("src", 1, 1);
        let c = replayed(live.clone());
        let first = sent(&c, true).await.1;
        assert_ne!(first, sent(&live, true).await.1);
        assert_eq!(first, sent(&c, true).await.1);
    }
}
