//! The `sns` sink and its factory.

use std::sync::Arc;

use async_trait::async_trait;
use aws_credential_types::provider::SharedCredentialsProvider;
use aws_sdk_sns::operation::publish_batch::PublishBatchOutput;
use aws_sdk_sns::types::{MessageAttributeValue, PublishBatchRequestEntry};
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

use super::config::{SnsConfig, check_topic_arn, is_fifo};
use crate::attrs::{add_route_attributes, attributes_bytes, walle_attributes};
use crate::batch::{
    EntryFailure, EntryResults, RequestContext, check_same_region, check_size, group_id,
    split_by_target,
};
use crate::body::json_body;
use crate::client::{LazySdk, region_from_arn, region_precheck};
use crate::logging::ErrorLog;

/// The sink kind, also the `sink` attribute of the retry metric.
const KIND: &str = "sns";
/// The most entries in one `PublishBatch`.
const MAX_ENTRIES: usize = 10;

/// The meter of the installed global provider (a no-op one unless the binary installs one).
fn global_meter() -> Meter {
    opentelemetry::global::meter("walle")
}

/// Publishes each change as one SNS message (see the module docs).
pub struct SnsSink {
    topic_arn: Arc<str>,
    /// Whether `topic_arn` is a FIFO topic.
    fifo: bool,
    max_message_bytes: usize,
    sdk: LazySdk,
    client: OnceCell<aws_sdk_sns::Client>,
    metrics: SinkRequestMetrics,
    error_log: ErrorLog,
}

impl SnsSink {
    /// Validate `config`; retries are counted in `metrics`. Invalid config, or no region source
    /// at all, is `Fatal`. Nothing is contacted: the first delivery builds the client (and runs
    /// the credential chain).
    pub fn new(config: SnsConfig, metrics: SinkRequestMetrics) -> Result<SnsSink, SinkError> {
        Self::build(config, metrics, None)
    }

    /// [`new`](Self::new) with static credentials instead of the credential chain, for tests
    /// against an emulator (feature `testing`).
    #[cfg(feature = "testing")]
    pub fn with_static_credentials(
        config: SnsConfig,
        metrics: SinkRequestMetrics,
        access_key: &str,
        secret_key: &str,
    ) -> Result<SnsSink, SinkError> {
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
        config: SnsConfig,
        metrics: SinkRequestMetrics,
        provider: SharedCredentialsProvider,
    ) -> Result<SnsSink, SinkError> {
        Self::build(config, metrics, Some(provider))
    }

    fn build(
        config: SnsConfig,
        metrics: SinkRequestMetrics,
        credentials: Option<SharedCredentialsProvider>,
    ) -> Result<SnsSink, SinkError> {
        config.validate()?;
        let fallback = region_from_arn(&config.topic_arn);
        region_precheck(&config.aws, fallback.as_deref(), |name| {
            std::env::var(name).ok()
        })?;
        Ok(SnsSink {
            fifo: is_fifo(&config.topic_arn),
            sdk: LazySdk::new(config.aws, fallback).with_credentials(credentials),
            topic_arn: config.topic_arn.into(),
            max_message_bytes: config.max_message_bytes,
            client: OnceCell::new(),
            metrics,
            error_log: ErrorLog::new(KIND),
        })
    }

    /// The client, built on first use; a failed build is tried again next time.
    async fn client(&self) -> Result<&aws_sdk_sns::Client, SinkError> {
        self.client
            .get_or_try_init(|| async { self.sdk.get().await.map(aws_sdk_sns::Client::new) })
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
impl Sink for SnsSink {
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

/// One change, ready to publish to its topic.
struct Entry {
    topic_arn: Arc<str>,
    entry: PublishBatchRequestEntry,
    bytes: usize,
}

/// The wave sender of one delivery.
struct Sender<'a> {
    sink: &'a SnsSink,
    client: &'a aws_sdk_sns::Client,
    /// The client's region: a routed topic ARN naming another region is refused.
    region: Option<String>,
    batch_len: usize,
    traceparent: Option<String>,
    /// `max_in_flight` permits, one per `PublishBatch` in flight. A packed request that holds
    /// changes of several topics is sent as one request per topic.
    in_flight: Semaphore,
}

impl Sender<'_> {
    /// The topic of `c`: `route.topic_arn`, checked like the configured one, or the configured.
    /// A routed ARN in a region other than the client's is `Fatal`.
    fn topic_arn(&self, c: &Change) -> Result<Arc<str>, SinkError> {
        match c.route.as_deref().and_then(|r| r.text("topic_arn")) {
            Some(arn) => {
                check_topic_arn(arn)
                    .map_err(|e| SinkError::fatal(format!("route {}", e.message)))?;
                check_same_region(
                    region_from_arn(arn).as_deref(),
                    self.region.as_deref(),
                    "topic_arn",
                )?;
                Ok(arn.into())
            }
            None => Ok(self.sink.topic_arn.clone()),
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

    /// Publish `entries` (all for `topic_arn`) as one `PublishBatch`, with the in-sink retry.
    async fn send_to(
        &self,
        topic_arn: Arc<str>,
        entries: Vec<(usize, PublishBatchRequestEntry)>,
        fence: Option<&dyn DeliveryFence>,
    ) -> EntryResults {
        let (indexes, entries): (Vec<usize>, Vec<PublishBatchRequestEntry>) =
            entries.into_iter().unzip();
        self.context(fence)
            .send(
                &indexes,
                || {
                    self.client
                        .publish_batch()
                        .topic_arn(&*topic_arn)
                        .set_publish_batch_request_entries(Some(entries.clone()))
                        .send()
                },
                |ctx, indexes, output: &PublishBatchOutput| {
                    ctx.entry_results(
                        indexes,
                        output.successful().iter().filter_map(|s| s.id()),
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
        let topic_arn = self.topic_arn(c)?;
        let fifo = if Arc::ptr_eq(&topic_arn, &self.sink.topic_arn) {
            self.sink.fifo
        } else {
            is_fifo(&topic_arn)
        };
        let route_group = route.and_then(|r| r.text("message_group_id"));
        // SNS standard topics reject a MessageGroupId, so the message could never be accepted.
        if route_group.is_some() && !fifo {
            return Err(SinkError::fatal(
                "route message_group_id is set, but the topic is a standard topic (its name does \
                 not end in .fifo) and SNS rejects a message group there",
            ));
        }
        let body = json_body(c, fencing.and_then(|f| f.offset))?;
        let mut attrs = walle_attributes(c, fencing, self.traceparent.as_deref());
        add_route_attributes(&mut attrs, route.and_then(|r| r.map("attributes")))?;
        let group_id = group_id(c, route_group, fifo)?;
        let bytes = body.len() + attributes_bytes(&attrs);
        check_size(bytes, self.sink.max_message_bytes)?;
        let mut entry = PublishBatchRequestEntry::builder()
            .id(index.to_string())
            .message(body)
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
            topic_arn,
            entry,
            bytes,
        })
    }

    fn entry_bytes(&self, e: &Entry) -> usize {
        e.bytes
    }

    /// Requests never mix topics: the entries are grouped by topic, in order, and each group is
    /// one `PublishBatch`.
    async fn send(
        &self,
        request: Vec<(usize, Entry)>,
        fence: Option<&dyn DeliveryFence>,
    ) -> EntryResults {
        let by_topic = split_by_target(request.into_iter().map(|(i, e)| (i, e.topic_arn, e.entry)));
        futures::future::join_all(
            by_topic
                .into_iter()
                .map(|(arn, entries)| self.send_to(arn, entries, fence)),
        )
        .await
        .into_iter()
        .flatten()
        .collect()
    }
}

/// Builds [`SnsSink`]s from `sink.config` of `kind: sns`.
pub struct SnsSinkFactory {
    metrics: SinkRequestMetrics,
    /// Replaces the credential chain of the sinks and checks (tests against an emulator).
    credentials: Option<SharedCredentialsProvider>,
    /// The identity lookup of the check goes here (tests against an emulator).
    sts_endpoint: Option<String>,
}

impl SnsSinkFactory {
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

impl Default for SnsSinkFactory {
    /// Sinks record into the global meter.
    fn default() -> Self {
        Self::new(&global_meter())
    }
}

impl SinkFactory for SnsSinkFactory {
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
        generator.subschema_for::<SnsConfig>()
    }

    fn address_fields(&self) -> &'static [&'static str] {
        &["topic_arn"]
    }

    fn route_fields(&self) -> &'static [RouteField] {
        &[
            RouteField {
                name: "topic_arn",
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
        Ok(Box::new(SnsSink::build(
            SnsConfig::from_value(config)?,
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
    // Unit and wire tests of the `sns` sink: the real SDK client against scripted SNS responses
    // (wiremock, query protocol, XML). aws-smithy-mocks is not used: it turns on serde_json's
    // `preserve_order` for the whole workspace build.

    use std::collections::{BTreeMap, HashMap};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    use aws_credential_types::Credentials;
    use serde_json::{Value as Json, json};
    use url::form_urlencoded;
    use walle_core::group_key::key_token;
    use walle_core::payload::hex;
    use walle_core::sink::waves::FENCE_LOST_NOT_SENT;
    use walle_core::sink::{
        DeliveryFence, EARLIER_KEY_FAILED, ErrorClass, Sink, SinkError, SinkFactory,
    };
    use walle_core::{Change, Route, RouteKind, RouteValue, Row, Value};
    use walle_telemetry::SinkRequestMetrics;
    use walle_telemetry::testing::MetricsCapture;
    use walle_testkit::change;
    use wiremock::matchers::method;
    use wiremock::{Mock, MockServer, Request, Respond, ResponseTemplate};

    use super::*;

    fn xml(status: u16, body: &str) -> ResponseTemplate {
        ResponseTemplate::new(status).set_body_raw(body.to_owned(), "text/xml")
    }

    fn error_xml(status: u16, code: &str) -> ResponseTemplate {
        xml(
            status,
            &format!(
                "<ErrorResponse xmlns=\"http://sns.amazonaws.com/doc/2010-03-31/\"><Error>\
                 <Type>Sender</Type><Code>{code}</Code><Message>scripted</Message></Error>\
                 <RequestId>r</RequestId></ErrorResponse>"
            ),
        )
    }

    /// One `PublishBatchRequestEntry` as the SDK sent it (query protocol).
    #[derive(Debug, Default, Clone)]
    struct Sent {
        id: String,
        message: String,
        group_id: Option<String>,
        dedup_id: Option<String>,
        /// Attribute name to (`DataType`, `StringValue`).
        attributes: BTreeMap<String, (String, String)>,
    }

    /// The request's topic and entries, in the order of their member numbers.
    fn parse(request: &Request) -> (String, Vec<Sent>) {
        let mut topic = String::new();
        let mut members: BTreeMap<usize, Sent> = BTreeMap::new();
        // (member, attribute entry) -> [name, data type, value]
        let mut attrs: BTreeMap<(usize, usize), [String; 3]> = BTreeMap::new();
        for (key, value) in form_urlencoded::parse(&request.body) {
            let key = key.into_owned();
            let value = value.into_owned();
            if key == "TopicArn" {
                topic = value;
                continue;
            }
            let Some(rest) = key.strip_prefix("PublishBatchRequestEntries.member.") else {
                continue;
            };
            let (n, field) = rest.split_once('.').expect("a member field");
            let n: usize = n.parse().unwrap();
            let member = members.entry(n).or_default();
            match field {
                "Id" => member.id = value,
                "Message" => member.message = value,
                "MessageGroupId" => member.group_id = Some(value),
                "MessageDeduplicationId" => member.dedup_id = Some(value),
                _ => {
                    let rest = field
                        .strip_prefix("MessageAttributes.entry.")
                        .unwrap_or_else(|| panic!("unexpected field {field}"));
                    let (m, what) = rest.split_once('.').expect("an attribute field");
                    let slot = attrs.entry((n, m.parse().unwrap())).or_default();
                    match what {
                        "Name" => slot[0] = value,
                        "Value.DataType" => slot[1] = value,
                        "Value.StringValue" => slot[2] = value,
                        other => panic!("unexpected attribute field {other}"),
                    }
                }
            }
        }
        for ((n, _), [name, data_type, value]) in attrs {
            members
                .get_mut(&n)
                .unwrap()
                .attributes
                .insert(name, (data_type, value));
        }
        (topic, members.into_values().collect())
    }

    /// Answers `PublishBatch`: every entry `Successful`, except the ids in `fail` (`Id`, `Code`,
    /// `SenderFault`).
    struct Batch {
        fail: Vec<(&'static str, &'static str, bool)>,
    }

    impl Respond for Batch {
        fn respond(&self, request: &Request) -> ResponseTemplate {
            let (_, entries) = parse(request);
            let mut successful = String::new();
            let mut failed = String::new();
            for e in entries {
                match self.fail.iter().find(|(f, _, _)| *f == e.id) {
                    Some((_, code, sender_fault)) => failed.push_str(&format!(
                        "<member><Id>{}</Id><Code>{code}</Code><Message>scripted</Message>\
                         <SenderFault>{sender_fault}</SenderFault></member>",
                        e.id
                    )),
                    None => successful.push_str(&format!(
                        "<member><Id>{0}</Id><MessageId>m{0}</MessageId></member>",
                        e.id
                    )),
                }
            }
            xml(
                200,
                &format!(
                    "<PublishBatchResponse xmlns=\"http://sns.amazonaws.com/doc/2010-03-31/\">\
                     <PublishBatchResult><Successful>{successful}</Successful>\
                     <Failed>{failed}</Failed></PublishBatchResult>\
                     <ResponseMetadata><RequestId>r</RequestId></ResponseMetadata>\
                     </PublishBatchResponse>"
                ),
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

    fn arn(name: &str) -> String {
        format!("arn:aws:sns:us-east-1:000000000000:{name}")
    }

    fn static_credentials() -> SharedCredentialsProvider {
        SharedCredentialsProvider::new(Credentials::new("test", "test", None, None, "walle-test"))
    }

    fn config(server: &MockServer, topic: &str, extra: Json) -> SnsConfig {
        let mut config = json!({
            "topic_arn": arn(topic),
            "endpoint_url": server.uri(),
            "region": "us-east-1",
        });
        for (k, v) in extra.as_object().cloned().unwrap_or_default() {
            config[k] = v;
        }
        SnsConfig::from_value(config).unwrap()
    }

    fn sink(server: &MockServer, topic: &str, extra: Json) -> SnsSink {
        let metrics = SinkRequestMetrics::new(&MetricsCapture::new().meter());
        SnsSink::with_credentials_provider(
            config(server, topic, extra),
            metrics,
            static_credentials(),
        )
        .unwrap()
    }

    /// The `PublishBatch` requests the server received: (topic, entries).
    async fn requests(server: &MockServer) -> Vec<(String, Vec<Sent>)> {
        server
            .received_requests()
            .await
            .unwrap()
            .iter()
            .map(parse)
            .collect()
    }

    /// The entries of every request, by `Id`.
    async fn entries(server: &MockServer) -> HashMap<String, Sent> {
        requests(server)
            .await
            .into_iter()
            .flat_map(|(_, entries)| entries)
            .map(|e| (e.id.clone(), e))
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
        let factory = SnsSinkFactory::default();
        assert_eq!(factory.kind(), "sns");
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
                ("topic_arn", RouteKind::Text),
                ("message_group_id", RouteKind::Text),
                ("attributes", RouteKind::Map),
            ]
        );
        assert!(
            factory
                .build_transactional("p", json!({"topic_arn": arn("t")}))
                .is_none(),
            "no exactly_once form"
        );
        let mut generator = schemars::SchemaGenerator::default();
        let schema = factory.config_schema(&mut generator);
        assert!(
            serde_json::to_string(&schema)
                .unwrap()
                .contains("SnsConfig"),
            "{schema:?}"
        );
    }

    #[test]
    fn build_needs_no_network_and_validates() {
        let factory = SnsSinkFactory::default();
        // The region comes from the topic ARN; nothing is contacted.
        let sink = factory
            .build(json!({"topic_arn": "arn:aws:sns:eu-west-1:123456789012:t.fifo"}))
            .expect("built without a network");
        assert_eq!(sink.kind(), "sns");
        for bad in [
            json!({"topic_arn": "https://sqs.us-east-1.amazonaws.com/1/q"}),
            json!({"topic_arn": arn("t"), "bogus": 1}),
            json!({"topic_arn": arn("t"), "max_message_bytes": 10}),
            json!({"topic_arn": arn("t"), "max_message_bytes": 262_145}),
            json!({"topic_arn": arn("t"), "region": "eu-west-1"}),
        ] {
            let err = factory.build(bad.clone()).err().expect("invalid");
            assert_eq!(err.class, ErrorClass::Fatal, "{bad}");
        }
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
        let server = server_answering(vec![("3", "InvalidParameter", true)]).await;
        let sink = sink(&server, "t.fifo", json!({}));
        let batch = ten_keys_and_two_more_of_key_3();
        let outcome = sink.deliver(&batch).await;
        assert_eq!(outcome.len(), 12);
        for (i, o) in outcome.iter().enumerate() {
            match i {
                3 => {
                    let e = o.as_ref().unwrap_err();
                    assert_eq!(e.class, ErrorClass::Fatal);
                    assert!(e.message.contains("InvalidParameter"), "{}", e.message);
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
        assert_eq!(sent[0].1.len(), 10);
    }

    #[tokio::test]
    async fn entry_error_classes() {
        // SenderFault false and KMS are retryable and not retried in-sink; others stay sent.
        let server = server_answering(vec![
            ("0", "InternalFailure", false),
            ("1", "KMSDisabled", true),
            ("2", "Throttled", true),
            ("3", "NotFound", true),
        ])
        .await;
        let sink = sink(&server, "t.fifo", json!({}));
        let batch: Vec<Change> = (0..5).map(|i| change("src", i + 1, i as i64)).collect();
        let outcome = sink.deliver(&batch).await;
        for (i, o) in outcome.iter().take(4).enumerate() {
            assert_eq!(class(o), Some(ErrorClass::Retryable), "{i}");
        }
        assert!(outcome[4].is_ok());
        assert_eq!(requests(&server).await.len(), 1, "not retried in-sink");
    }

    #[tokio::test]
    async fn authorization_error_is_retryable_and_logged_once() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(error_xml(403, "AuthorizationError"))
            .mount(&server)
            .await;
        let sink = sink(&server, "t.fifo", json!({}));
        let batch: Vec<Change> = (0..3).map(|i| change("src", i + 1, i as i64)).collect();
        for _ in 0..2 {
            let outcome = sink.deliver(&batch).await;
            assert_eq!(outcome.len(), 3);
            for o in &outcome {
                let e = o.as_ref().unwrap_err();
                assert_eq!(e.class, ErrorClass::Retryable);
                assert!(e.message.contains("AuthorizationError"), "{}", e.message);
                assert_eq!(e.status, Some(403));
            }
        }
        assert_eq!(
            requests(&server).await.len(),
            2,
            "one request per deliver: not retried in-sink"
        );
        assert_eq!(sink.error_log.emitted(), 1, "logged at ERROR once in 10 s");
    }

    #[tokio::test]
    async fn missing_topic_is_retryable_for_all() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(error_xml(404, "NotFound"))
            .mount(&server)
            .await;
        let sink = sink(&server, "t.fifo", json!({}));
        let batch: Vec<Change> = (0..3).map(|i| change("src", i + 1, i as i64)).collect();
        for o in &sink.deliver(&batch).await {
            let e = o.as_ref().unwrap_err();
            assert_eq!(e.class, ErrorClass::Retryable);
            assert_eq!(e.status, Some(404));
        }
        assert_eq!(requests(&server).await.len(), 1);
    }

    #[tokio::test]
    async fn group_id_on_standard_topic_is_fatal() {
        let server = server_answering(vec![]).await;
        let sink = sink(&server, "t", json!({}));
        let mut bad = change("src", 1, 1);
        routed(&mut bad, &[("message_group_id", text("tenant-7"))]);
        let batch = [bad, change("src", 2, 1), change("src", 3, 2)];
        let outcome = sink.deliver(&batch).await;
        let e = outcome[0].as_ref().unwrap_err();
        assert_eq!(e.class, ErrorClass::Fatal);
        assert!(e.message.contains("message_group_id"), "{}", e.message);
        assert_eq!(outcome[1].as_ref().unwrap_err().message, EARLIER_KEY_FAILED);
        assert!(outcome[2].is_ok());
        // Only the other key's change was sent, and without any FIFO id.
        let sent = entries(&server).await;
        assert_eq!(sent.keys().collect::<Vec<_>>(), ["2"]);
        assert!(sent["2"].group_id.is_none() && sent["2"].dedup_id.is_none());
    }

    #[tokio::test]
    async fn fifo_ids_set() {
        let server = server_answering(vec![]).await;
        let fifo = sink(&server, "t.fifo", json!({}));
        let mut routed_group = change("src", 3, 3);
        routed(&mut routed_group, &[("message_group_id", text("tenant-7"))]);
        let batch = vec![change("src", 1, 1), change("src", 2, 2), routed_group];
        assert!(fifo.deliver(&batch).await.iter().all(Result::is_ok));
        let sent = entries(&server).await;
        for (i, c) in batch.iter().enumerate() {
            let e = &sent[&i.to_string()];
            let group = if i == 2 {
                "tenant-7".to_owned()
            } else {
                key_token(c)
            };
            assert_eq!(e.group_id.as_deref(), Some(group.as_str()));
            assert_eq!(
                e.dedup_id.as_deref(),
                Some(hex(&c.idempotency_key()).as_str())
            );
            assert_eq!(e.dedup_id.as_ref().unwrap().len(), 32);
            let body: Json = serde_json::from_str(&e.message).unwrap();
            assert_eq!(
                body,
                serde_json::to_value(walle_core::payload::ChangeV1::new(c)).unwrap()
            );
            assert_eq!(
                e.attributes["walle-idempotency-key"],
                ("String".to_owned(), hex(&c.idempotency_key()))
            );
        }
        assert_eq!(requests(&server).await[0].0, arn("t.fifo"));

        // A standard topic gets neither id.
        let server = server_answering(vec![]).await;
        let standard = sink(&server, "t", json!({}));
        assert!(standard.deliver(&batch[..1]).await[0].is_ok());
        let e = &entries(&server).await["0"];
        assert!(e.group_id.is_none() && e.dedup_id.is_none(), "{e:?}");
    }

    #[tokio::test]
    async fn invalid_routed_topic_arn_is_fatal_alone_and_never_echoes_credentials() {
        let server = server_answering(vec![]).await;
        let sink = sink(&server, "t.fifo", json!({}));
        for arn in [
            "arn:aws:sqs:us-east-1:000000000000:q",
            "https://u:pw4321@h/q",
            "nope",
        ] {
            let mut bad = change("src", 1, 1);
            routed(&mut bad, &[("topic_arn", text(arn))]);
            let batch = [bad, change("src", 2, 1), change("src", 3, 2)];
            let outcome = sink.deliver(&batch).await;
            let e = outcome[0].as_ref().unwrap_err();
            assert_eq!(e.class, ErrorClass::Fatal);
            assert!(e.message.contains("topic_arn"), "{}", e.message);
            assert!(!e.message.contains("pw4321"), "{}", e.message);
            assert_eq!(outcome[1].as_ref().unwrap_err().message, EARLIER_KEY_FAILED);
            assert!(outcome[2].is_ok());
        }
    }

    #[tokio::test]
    async fn routed_topic_arn_in_another_region_is_fatal_alone() {
        let server = server_answering(vec![]).await;
        let sink = sink(&server, "t.fifo", json!({}));
        let mut away = change("src", 1, 1);
        routed(
            &mut away,
            &[(
                "topic_arn",
                text("arn:aws:sns:eu-west-1:000000000000:t.fifo"),
            )],
        );
        let mut home = change("src", 3, 2);
        routed(&mut home, &[("topic_arn", text(&arn("other.fifo")))]);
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
        let other = arn("b.fifo");
        // One wave of 12 keys alternating between the configured and a routed topic.
        let batch: Vec<Change> = (0..12)
            .map(|i| {
                let mut c = change("src", i + 1, i as i64);
                if i % 2 == 1 {
                    routed(&mut c, &[("topic_arn", text(&other))]);
                }
                c
            })
            .collect();
        assert!(sink.deliver(&batch).await.iter().all(Result::is_ok));
        let mut by_topic: BTreeMap<String, Vec<usize>> = BTreeMap::new();
        for (topic, entries) in requests(&server).await {
            assert!((1..=10).contains(&entries.len()));
            by_topic
                .entry(topic)
                .or_default()
                .extend(entries.iter().map(|e| e.id.parse::<usize>().unwrap()));
        }
        let ids = |odd: bool| -> Vec<usize> { (0..12).filter(|i| (i % 2 == 1) == odd).collect() };
        let mut a = by_topic.remove(&arn("a.fifo")).unwrap();
        let mut b = by_topic.remove(&other).unwrap();
        a.sort_unstable();
        b.sort_unstable();
        assert_eq!(a, ids(false));
        assert_eq!(b, ids(true));
        assert!(by_topic.is_empty());
    }

    #[tokio::test]
    async fn requests_stay_within_ten_entries_and_the_byte_limit() {
        let server = server_answering(vec![]).await;
        let sink = sink(&server, "t.fifo", json!({"max_message_bytes": 1024}));
        // 30 keys, each about 700 bytes: one entry per request fits 1024, never two.
        let batch: Vec<Change> = (0..30)
            .map(|i| {
                let mut c = change("src", i + 1, i as i64);
                c.after = Some(Row(vec![
                    Value::Int(i as i64),
                    Value::Text("x".repeat(200)),
                ]));
                c
            })
            .collect();
        let outcome = sink.deliver(&batch).await;
        assert!(outcome.iter().all(Result::is_ok), "{outcome:?}");
        for (_, entries) in requests(&server).await {
            assert!(entries.len() <= 10);
            let bytes: usize = entries
                .iter()
                .map(|e| {
                    e.message.len()
                        + e.attributes
                            .iter()
                            .map(|(k, (t, v))| k.len() + t.len() + v.len())
                            .sum::<usize>()
                })
                .sum();
            assert!(bytes <= 1024, "{bytes}");
        }
    }

    #[tokio::test]
    async fn oversize_change_is_fatal_alone_before_sending() {
        use crate::batch::test_support::at_and_over;
        let server = server_answering(vec![]).await;
        let sink = sink(&server, "t.fifo", json!({"max_message_bytes": 1024}));
        // The body of `over` fits 1024 alone; its attributes push the message one byte over. A
        // message of exactly 1024 bytes is sent.
        let (exact, mut over) = at_and_over(1024);
        over.key = walle_core::Row(vec![walle_core::Value::Int(2)]);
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

    /// Valid until the server has seen its first request.
    struct FlipsOnRequest(Arc<AtomicBool>, Batch);

    impl Respond for FlipsOnRequest {
        fn respond(&self, request: &Request) -> ResponseTemplate {
            self.0.store(false, Ordering::SeqCst);
            self.1.respond(request)
        }
    }

    struct Flag(Arc<AtomicBool>);

    impl DeliveryFence for Flag {
        fn is_valid(&self) -> bool {
            self.0.load(Ordering::SeqCst)
        }
    }

    #[tokio::test]
    async fn fence_lost_while_waiting_for_a_permit_sends_nothing_more() {
        let valid = Arc::new(AtomicBool::new(true));
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(FlipsOnRequest(valid.clone(), Batch { fail: vec![] }))
            .mount(&server)
            .await;
        // One packed request holding two topics: two sub-requests, one permit.
        let sink = sink(&server, "a.fifo", json!({"max_in_flight": 1}));
        let mut second = change("src", 2, 2);
        routed(&mut second, &[("topic_arn", text(&arn("b.fifo")))]);
        let batch = [change("src", 1, 1), second];
        let fence = Flag(valid);
        let offsets = [1, 2];
        let delivery = Delivery {
            pipeline: "p",
            partition: 0,
            epoch: 1,
            offsets: &offsets,
            fence: &fence,
        };
        let outcome = sink.deliver_fenced(&batch, delivery).await;
        assert!(outcome[0].is_ok(), "{:?}", outcome[0]);
        let e = outcome[1].as_ref().unwrap_err();
        assert_eq!(e.class, ErrorClass::Retryable);
        assert_eq!(e.message, FENCE_LOST_NOT_SENT);
        assert_eq!(requests(&server).await.len(), 1, "the second was not sent");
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
    fn sns_replay_attributes_stay_at_eight() {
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

    /// The only entry published for `c`: its attributes by name and its deduplication id.
    async fn sent(
        c: &Change,
        fenced: bool,
    ) -> (std::collections::BTreeMap<String, String>, String) {
        let server = server_answering(vec![]).await;
        let sink = sink(&server, "t.fifo", json!({}));
        let batch = std::slice::from_ref(c);
        let outcome = if fenced {
            sink.deliver_fenced(batch, hooks_delivery()).await
        } else {
            sink.deliver(batch).await
        };
        assert!(outcome[0].is_ok(), "{outcome:?}");
        let e = &entries(&server).await["0"];
        let attrs = e
            .attributes
            .iter()
            .map(|(k, (_, v))| (k.clone(), v.clone()))
            .collect();
        (attrs, e.dedup_id.clone().unwrap())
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
