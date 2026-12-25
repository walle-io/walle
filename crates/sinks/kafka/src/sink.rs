//! The producer: one Kafka record per change, per-change delivery outcomes.

use std::collections::BTreeMap;
use std::sync::{Arc, PoisonError, RwLock};
use std::time::Duration;

use async_trait::async_trait;
use rdkafka::ClientContext;
use rdkafka::config::{ClientConfig, RDKafkaLogLevel};
use rdkafka::consumer::ConsumerContext;
use rdkafka::error::{KafkaError, RDKafkaErrorCode};
use rdkafka::producer::{FutureProducer, Producer as _};
use walle_core::sink::{
    BatchOutcome, Delivery, DeliveryGuarantee, ErrorClass, Sink, SinkCapabilities, SinkError,
    SinkFactory, TransactionalSink,
};
use walle_core::{Change, RouteField, RouteKind};
use walle_telemetry::trace::current_traceparent;

use crate::produce::{KeyOrder, produce_all};
use crate::record::TopicTemplate;
use crate::{KafkaConfig, KafkaTransactionalSink};

/// `tracing` target of librdkafka's own logs and errors.
const LIBRDKAFKA_TARGET: &str = "walle_sink_kafka::librdkafka";

/// Routes librdkafka's log and error callbacks to `tracing` (target `walle_sink_kafka::librdkafka`).
pub(crate) struct WalleContext;

/// The offset-reading consumer and the admin client log the same way; no rebalance hooks.
impl ConsumerContext for WalleContext {}

impl ClientContext for WalleContext {
    fn log(&self, level: RDKafkaLogLevel, fac: &str, log_message: &str) {
        match level {
            RDKafkaLogLevel::Emerg
            | RDKafkaLogLevel::Alert
            | RDKafkaLogLevel::Critical
            | RDKafkaLogLevel::Error => {
                tracing::error!(target: LIBRDKAFKA_TARGET, facility = fac, "{log_message}")
            }
            RDKafkaLogLevel::Warning => {
                tracing::warn!(target: LIBRDKAFKA_TARGET, facility = fac, "{log_message}")
            }
            RDKafkaLogLevel::Notice | RDKafkaLogLevel::Info => {
                tracing::info!(target: LIBRDKAFKA_TARGET, facility = fac, "{log_message}")
            }
            RDKafkaLogLevel::Debug => {
                tracing::debug!(target: LIBRDKAFKA_TARGET, facility = fac, "{log_message}")
            }
        }
    }

    fn error(&self, error: KafkaError, reason: &str) {
        if is_transport_error(&error) {
            // Reconnects are routine; they log on every attempt while a broker is down.
            tracing::warn!(target: LIBRDKAFKA_TARGET, %error, "{reason}");
        } else {
            tracing::error!(target: LIBRDKAFKA_TARGET, %error, "{reason}");
        }
    }
}

/// A broker connection error, logged at `warn` rather than `error`.
fn is_transport_error(e: &KafkaError) -> bool {
    matches!(
        e.rdkafka_error_code(),
        Some(RDKafkaErrorCode::BrokerTransportFailure | RDKafkaErrorCode::AllBrokersDown)
    )
}

pub(crate) type Producer = FutureProducer<WalleContext>;

/// The most verbose librdkafka level the current `tracing` subscriber keeps.
fn log_level() -> RDKafkaLogLevel {
    if tracing::enabled!(target: LIBRDKAFKA_TARGET, tracing::Level::DEBUG) {
        RDKafkaLogLevel::Debug
    } else if tracing::enabled!(target: LIBRDKAFKA_TARGET, tracing::Level::INFO) {
        RDKafkaLogLevel::Info
    } else if tracing::enabled!(target: LIBRDKAFKA_TARGET, tracing::Level::WARN) {
        RDKafkaLogLevel::Warning
    } else {
        RDKafkaLogLevel::Error
    }
}

/// Build a producer from librdkafka properties. Local only: no broker is contacted.
pub(crate) fn build_producer(props: &BTreeMap<String, String>) -> Result<Producer, SinkError> {
    let mut config = ClientConfig::new();
    for (k, v) in props {
        config.set(k, v);
    }
    config.set_log_level(log_level());
    config
        .create_with_context(WalleContext)
        .map_err(|e| SinkError::fatal(format!("kafka producer: {e}")))
}

/// Error class of a Kafka produce error (design decision 6). Anything not listed is `Retryable`.
///
/// A broker that rejects a whole produce batch (for example `MessageSizeTooLarge` when the topic's
/// `max.message.bytes` is below `message_max_bytes`) fails every record in it with that code, so
/// changes of other keys are dead-parked too; the docs (Kafka sink page) tell operators to keep the sizes aligned.
pub(crate) fn classify(e: &KafkaError) -> ErrorClass {
    use RDKafkaErrorCode as C;
    match e.rdkafka_error_code() {
        Some(
            C::MessageSizeTooLarge
            | C::InvalidMessage
            | C::InvalidMessageSize
            | C::InvalidRecord
            // Kafka's RECORD_LIST_TOO_LARGE (code 18).
            | C::MessageBatchTooLarge
            // Kafka's TopicException (code 17).
            | C::InvalidTopic
            | C::TopicAuthorizationFailed
            | C::ClusterAuthorizationFailed
            | C::InvalidRequiredAcks
            | C::UnsupportedForMessageFormat
            | C::PolicyViolation,
        ) => ErrorClass::Fatal,
        _ => ErrorClass::Retryable,
    }
}

/// Produces each change as one record (see the crate docs).
pub struct KafkaSink {
    /// Cloned out per `deliver`; replaced when the client reaches a fatal state.
    producer: RwLock<Arc<Producer>>,
    template: TopicTemplate,
    /// How long one change may wait for room in the local queue (`message_timeout_ms`).
    queue_full_timeout: Duration,
    /// The properties the producer was built from, kept to rebuild it.
    props: BTreeMap<String, String>,
    /// The producer [`force_rebuild_for_test`](Self::force_rebuild_for_test) marked as failed:
    /// librdkafka offers no safe way to put a client into a fatal state on demand.
    #[cfg(test)]
    forced_fatal: std::sync::Mutex<Option<Arc<Producer>>>,
    #[cfg(test)]
    rebuilds: std::sync::atomic::AtomicUsize,
}

impl KafkaSink {
    /// Validate `config`, parse the topic template and build the producer. Invalid config is
    /// `Fatal`. No broker is contacted.
    pub fn new(config: KafkaConfig) -> Result<KafkaSink, SinkError> {
        if config.transactions.is_some() {
            return Err(SinkError::fatal(
                "sink.config.transactions is only valid with delivery: exactly_once",
            ));
        }
        let props = config.client_properties()?;
        let template = TopicTemplate::parse(&config.topic)?;
        let producer = build_producer(&props)?;
        Ok(KafkaSink {
            producer: RwLock::new(Arc::new(producer)),
            template,
            queue_full_timeout: Duration::from_millis(config.message_timeout_ms),
            props,
            #[cfg(test)]
            forced_fatal: std::sync::Mutex::default(),
            #[cfg(test)]
            rebuilds: std::sync::atomic::AtomicUsize::new(0),
        })
    }

    fn producer(&self) -> Arc<Producer> {
        // A poisoned lock still holds a usable producer.
        self.producer
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    async fn produce(&self, batch: &[Change], delivery: Option<Delivery<'_>>) -> BatchOutcome {
        let producer = match self.healthy(self.producer()) {
            Ok(p) => p,
            Err(message) => return vec![Err(SinkError::retryable(message)); batch.len()],
        };
        produce_all(
            &*producer,
            &self.template,
            batch,
            current_traceparent().as_deref(),
            self.queue_full_timeout,
            delivery,
            KeyOrder::StopAndWait,
        )
        .await
    }

    /// The fatal error `producer` is in, if any.
    fn fatal_error(&self, producer: &Arc<Producer>) -> Option<(RDKafkaErrorCode, String)> {
        #[cfg(test)]
        if self
            .forced_fatal
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .as_ref()
            .is_some_and(|forced| Arc::ptr_eq(forced, producer))
        {
            return Some((RDKafkaErrorCode::Fatal, "forced by test".into()));
        }
        producer.client().fatal_error()
    }

    /// `seen` if it is usable. If it failed fatally, make sure a fresh producer replaces it and
    /// return the message to fail the batch with (`Retryable`). Of several callers that saw the
    /// same failed producer, only the first rebuilds; the others find it already replaced.
    fn healthy(&self, seen: Arc<Producer>) -> Result<Arc<Producer>, String> {
        let Some((code, reason)) = self.fatal_error(&seen) else {
            return Ok(seen);
        };
        let mut current = self
            .producer
            .write()
            .unwrap_or_else(PoisonError::into_inner);
        if !Arc::ptr_eq(&current, &seen) {
            return Err(format!(
                "kafka producer failed fatally ({code}): {reason}; rebuilt"
            ));
        }
        tracing::error!(
            error = %code,
            "kafka producer failed fatally: {reason}; building a new producer"
        );
        let fresh = match build_producer(&self.props) {
            Ok(p) => Arc::new(p),
            Err(e) => {
                // It was built from the same properties before; keep the failed one and try
                // again on the next batch.
                tracing::error!("rebuilding the kafka producer: {}", e.message);
                return Err(format!(
                    "kafka producer failed fatally ({code}): {reason}; rebuild failed: {}",
                    e.message
                ));
            }
        };
        let old = std::mem::replace(&mut *current, fresh);
        drop(current);
        #[cfg(test)]
        self.rebuilds
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        drop_off_runtime((old, seen));
        Err(format!(
            "kafka producer failed fatally ({code}): {reason}; rebuilt"
        ))
    }

    /// Mark the current producer as fatally failed, as if `fatal_error()` reported it.
    #[cfg(test)]
    fn force_rebuild_for_test(&self) {
        *self
            .forced_fatal
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(self.producer());
    }
}

/// Drop librdkafka clients on a blocking thread: dropping the last reference to a producer purges
/// and flushes it (up to 500 ms) and destroys the librdkafka client, which must not stall the
/// async runtime. A `deliver` still holding a reference drops it when it finishes.
pub(crate) fn drop_off_runtime<T: Send + 'static>(clients: T) {
    match tokio::runtime::Handle::try_current() {
        Ok(rt) => {
            rt.spawn_blocking(move || drop(clients));
        }
        Err(_) => drop(clients),
    }
}

#[async_trait]
impl Sink for KafkaSink {
    fn kind(&self) -> &'static str {
        "kafka"
    }

    async fn deliver(&self, batch: &[Change]) -> BatchOutcome {
        self.produce(batch, None).await
    }

    /// Like `deliver`, but every record carries `walle-pipeline`, `walle-partition`, `walle-epoch`
    /// and its `offset`, and the fence is checked before each produce: once it is invalid the rest of the
    /// batch is not produced and is `Retryable`. Records already handed to librdkafka's queue
    /// before the loss can still be sent afterwards (see [`produce_all`]). A replayed change
    /// carries the replay headers in place of `walle-epoch`.
    async fn deliver_fenced(&self, batch: &[Change], delivery: Delivery<'_>) -> BatchOutcome {
        self.produce(batch, Some(delivery)).await
    }
}

/// Builds [`KafkaSink`]s from `sink.config` of `kind: kafka`.
pub struct KafkaSinkFactory;

impl SinkFactory for KafkaSinkFactory {
    fn kind(&self) -> &'static str {
        "kafka"
    }

    fn capabilities(&self) -> SinkCapabilities {
        SinkCapabilities {
            guarantees: &[
                DeliveryGuarantee::AtMostOnce,
                DeliveryGuarantee::AtLeastOnce,
                DeliveryGuarantee::ExactlyOnce,
            ],
            per_message_outcome: true,
        }
    }

    fn config_schema(&self, generator: &mut schemars::SchemaGenerator) -> schemars::Schema {
        generator.subschema_for::<KafkaConfig>()
    }

    fn address_fields(&self) -> &'static [&'static str] {
        &["topic"]
    }

    fn route_fields(&self) -> &'static [RouteField] {
        &[
            RouteField {
                name: "topic",
                kind: RouteKind::Text,
            },
            RouteField {
                name: "headers",
                kind: RouteKind::Map,
            },
            RouteField {
                name: "key",
                kind: RouteKind::Text,
            },
        ]
    }

    fn build(&self, config: serde_json::Value) -> Result<Box<dyn Sink>, SinkError> {
        Ok(Box::new(KafkaSink::new(KafkaConfig::from_value(config)?)?))
    }

    fn build_transactional(
        &self,
        pipeline: &str,
        config: serde_json::Value,
    ) -> Option<Result<Arc<dyn TransactionalSink>, SinkError>> {
        Some(
            KafkaConfig::from_value(config)
                .and_then(|c| KafkaTransactionalSink::new(pipeline, c))
                .map(|s| Arc::new(s) as Arc<dyn TransactionalSink>),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::produce::QUEUE_FULL;
    use rdkafka::producer::FutureRecord;
    use std::sync::atomic::Ordering;
    use std::time::Instant;
    use walle_testkit::change;

    fn produce(code: RDKafkaErrorCode) -> KafkaError {
        KafkaError::MessageProduction(code)
    }

    #[test]
    fn classify_table() {
        use RDKafkaErrorCode as C;
        for code in [
            C::MessageSizeTooLarge,
            C::InvalidMessage,
            C::InvalidMessageSize,
            C::InvalidRecord,
            C::MessageBatchTooLarge,
            C::InvalidTopic,
            C::TopicAuthorizationFailed,
            C::ClusterAuthorizationFailed,
            C::InvalidRequiredAcks,
            C::UnsupportedForMessageFormat,
            C::PolicyViolation,
        ] {
            assert_eq!(classify(&produce(code)), ErrorClass::Fatal, "{code:?}");
        }
        for code in [
            C::MessageTimedOut,
            C::BrokerTransportFailure,
            C::UnknownTopicOrPartition,
            C::NotEnoughReplicas,
            C::LeaderNotAvailable,
            C::AllBrokersDown,
            C::QueueFull,
        ] {
            assert_eq!(classify(&produce(code)), ErrorClass::Retryable, "{code:?}");
        }
        assert_eq!(classify(&KafkaError::Canceled), ErrorClass::Retryable);
    }

    #[test]
    fn factory_declares_capabilities() {
        let caps = KafkaSinkFactory.capabilities();
        assert_eq!(
            caps.guarantees,
            &[
                DeliveryGuarantee::AtMostOnce,
                DeliveryGuarantee::AtLeastOnce,
                DeliveryGuarantee::ExactlyOnce
            ]
        );
        assert!(caps.per_message_outcome);
        assert_eq!(KafkaSinkFactory.kind(), "kafka");
    }

    #[test]
    fn build_needs_no_broker() {
        let sink = KafkaSinkFactory
            .build(serde_json::json!({"brokers": "127.0.0.1:1", "topic": "cdc.{table}"}))
            .expect("built without a broker");
        assert_eq!(sink.kind(), "kafka");
        let err = KafkaSinkFactory
            .build(serde_json::json!({"brokers": "127.0.0.1:1", "topic": "cdc.{nope}"}))
            .err()
            .expect("bad template");
        assert_eq!(err.class, ErrorClass::Fatal);
    }

    #[test]
    fn transactions_block_requires_exactly_once() {
        let err = KafkaSinkFactory
            .build(serde_json::json!({
                "brokers": "127.0.0.1:1", "topic": "cdc", "transactions": {}}))
            .err()
            .expect("transactions block under a plain delivery");
        assert_eq!(err.class, ErrorClass::Fatal);
        assert_eq!(
            err.message,
            "sink.config.transactions is only valid with delivery: exactly_once"
        );
    }

    #[tokio::test]
    async fn queue_full_past_the_deadline_is_retryable() {
        // No broker: a record held outside the batch keeps the one-message queue full.
        let mut sink = KafkaSink::new(
            KafkaConfig::from_value(serde_json::json!({
                "brokers": "127.0.0.1:1",
                "topic": "cdc",
                "queue_max_messages": 1,
            }))
            .unwrap(),
        )
        .unwrap();
        sink.queue_full_timeout = Duration::from_millis(200);
        let producer = sink.producer();
        let _held = producer
            .send_result(FutureRecord::<[u8], [u8]>::to("cdc").payload(b"held"))
            .map_err(|(e, _)| e)
            .expect("first record fits");

        let batch: Vec<Change> = (1..=3).map(|i| change("main", i, i as i64)).collect();
        let started = Instant::now();
        let outcome = sink.deliver(&batch).await;
        assert!(started.elapsed() >= Duration::from_millis(200));
        assert!(started.elapsed() < Duration::from_secs(5));
        assert_eq!(outcome, vec![Err(SinkError::retryable(QUEUE_FULL)); 3]);
    }

    fn unreachable_sink() -> KafkaSink {
        KafkaSink::new(
            KafkaConfig::from_value(serde_json::json!({
                "brokers": "127.0.0.1:1",
                "topic": "cdc",
                "message_timeout_ms": 200,
            }))
            .unwrap(),
        )
        .unwrap()
    }

    #[tokio::test]
    async fn fatal_producer_state_rebuilds() {
        let sink = unreachable_sink();
        let before = sink.producer();
        sink.force_rebuild_for_test();

        let batch: Vec<Change> = (1..=3).map(|i| change("main", i, i as i64)).collect();
        let outcome = sink.deliver(&batch).await;
        assert_eq!(outcome.len(), 3);
        for o in &outcome {
            let e = o.as_ref().unwrap_err();
            assert_eq!(e.class, ErrorClass::Retryable);
            assert!(e.message.contains("failed fatally"), "{}", e.message);
            assert!(e.message.ends_with("; rebuilt"), "{}", e.message);
        }
        let after = sink.producer();
        assert!(!Arc::ptr_eq(&before, &after), "producer was not rebuilt");
        assert_eq!(sink.rebuilds.load(Ordering::SeqCst), 1);

        // The next deliver uses the new producer: no broker, so its own timeouts, no rebuild.
        let outcome = sink.deliver(&batch).await;
        for o in &outcome {
            let e = o.as_ref().unwrap_err();
            assert_eq!(e.class, ErrorClass::Retryable);
            assert!(!e.message.contains("failed fatally"), "{}", e.message);
        }
        assert!(Arc::ptr_eq(&after, &sink.producer()));
        assert_eq!(sink.rebuilds.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn only_one_caller_rebuilds_a_failed_producer() {
        let sink = unreachable_sink();
        let stale = sink.producer();
        sink.force_rebuild_for_test();
        // Two callers both took the failed producer before either rebuilt.
        let first = sink
            .healthy(Arc::clone(&stale))
            .err()
            .expect("failed producer");
        let second = sink
            .healthy(Arc::clone(&stale))
            .err()
            .expect("failed producer");
        assert_eq!(first, second);
        assert_eq!(sink.rebuilds.load(Ordering::SeqCst), 1);
        assert!(!Arc::ptr_eq(&stale, &sink.producer()));
        // The current producer is healthy.
        let current = sink.producer();
        assert!(Arc::ptr_eq(
            &sink.healthy(Arc::clone(&current)).unwrap(),
            &current
        ));
    }

    #[tokio::test]
    async fn real_fatal_idempotence_error_rebuilds() {
        use rdkafka::mocking::MockCluster;
        use rdkafka::types::{RDKafkaApiKey, RDKafkaRespErr};

        // librdkafka's in-process mock broker: a sequence desync is fatal for an idempotent
        // producer.
        let mock = MockCluster::new(1).unwrap();
        mock.create_topic("cdc", 1, 1).unwrap();
        let sink = KafkaSink::new(
            KafkaConfig::from_value(serde_json::json!({
                "brokers": mock.bootstrap_servers(),
                "topic": "cdc",
                "message_timeout_ms": 5000,
            }))
            .unwrap(),
        )
        .unwrap();
        let batch: Vec<Change> = (1..=3).map(|i| change("main", i, 1)).collect();
        assert!(sink.deliver(&batch).await.iter().all(Result::is_ok));

        mock.request_errors(
            RDKafkaApiKey::Produce,
            &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_OUT_OF_ORDER_SEQUENCE_NUMBER],
        );
        let failed = sink.producer();
        let outcome = sink.deliver(&batch).await;
        assert!(
            outcome
                .iter()
                .all(|o| o.as_ref().is_err_and(|e| e.class == ErrorClass::Retryable)),
            "{outcome:?}"
        );
        let (code, _) = failed.client().fatal_error().expect("fatal state");
        assert_eq!(code, RDKafkaErrorCode::OutOfOrderSequenceNumber);

        let outcome = sink.deliver(&batch).await;
        for o in &outcome {
            let e = o.as_ref().unwrap_err();
            assert_eq!(e.class, ErrorClass::Retryable);
            assert!(e.message.contains("failed fatally"), "{}", e.message);
            assert!(e.message.ends_with("; rebuilt"), "{}", e.message);
        }
        assert!(!Arc::ptr_eq(&failed, &sink.producer()));
        assert_eq!(sink.rebuilds.load(Ordering::SeqCst), 1);

        // The new producer delivers the same changes.
        let outcome = sink.deliver(&batch).await;
        assert!(outcome.iter().all(Result::is_ok), "{outcome:?}");
    }

    #[test]
    fn transport_errors_are_told_apart() {
        use RDKafkaErrorCode as C;
        assert!(is_transport_error(&KafkaError::Global(
            C::BrokerTransportFailure
        )));
        assert!(is_transport_error(&KafkaError::Global(C::AllBrokersDown)));
        assert!(!is_transport_error(&KafkaError::Global(C::Authentication)));
        assert!(!is_transport_error(&KafkaError::Global(C::Fatal)));
    }
}
