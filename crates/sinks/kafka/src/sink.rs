//! The producer: one Kafka record per change, per-change delivery outcomes.

use std::collections::{BTreeMap, HashSet, VecDeque};
use std::sync::{Arc, PoisonError, RwLock};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use bytes::Bytes;
use rdkafka::ClientContext;
use rdkafka::config::{ClientConfig, RDKafkaLogLevel};
use rdkafka::error::{KafkaError, RDKafkaErrorCode};
use rdkafka::message::{Header, OwnedHeaders};
use rdkafka::producer::future_producer::OwnedDeliveryResult;
use rdkafka::producer::{DeliveryFuture, FutureProducer, FutureRecord, Producer as _};
use walle_core::Change;
use walle_core::sink::{
    BatchOutcome, DeliveryGuarantee, ErrorClass, Sink, SinkCapabilities, SinkError, SinkFactory,
};
use walle_telemetry::trace::current_traceparent;

use crate::KafkaConfig;
use crate::record::{TopicTemplate, encode};

/// `tracing` target of librdkafka's own logs and errors.
const LIBRDKAFKA_TARGET: &str = "walle_sink_kafka::librdkafka";

/// Reported for a change after an earlier change of its key failed in the same batch.
const EARLIER_KEY_FAILED: &str = "not delivered: an earlier change of its key failed";

/// Reported for changes not enqueued because the local queue stayed full past the deadline.
const QUEUE_FULL: &str = "kafka producer queue full";

/// Routes librdkafka's log and error callbacks to `tracing` (target `walle_sink_kafka::librdkafka`).
pub(crate) struct WalleContext;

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

type Producer = FutureProducer<WalleContext>;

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
fn build_producer(props: &BTreeMap<String, String>) -> Result<Producer, SinkError> {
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
/// changes of other keys are dead-parked too; the README tells operators to keep the sizes aligned.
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

fn produce_error(topic: &str, e: &KafkaError) -> SinkError {
    SinkError {
        class: classify(e),
        message: format!("kafka produce to {topic:?}: {e}"),
    }
}

/// The outcome of a delivery report. `Err(_)` of the future is oneshot `Canceled`: the producer
/// was dropped before reporting.
fn delivery_outcome<Canceled>(
    result: Result<OwnedDeliveryResult, Canceled>,
    topic: &str,
) -> Result<(), SinkError> {
    match result {
        Ok(Ok(_)) => Ok(()),
        Ok(Err((e, _))) => Err(produce_error(topic, &e)),
        Err(_) => Err(SinkError::retryable(format!(
            "kafka produce to {topic:?}: delivery canceled (producer closed)"
        ))),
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
        drop_off_runtime(old, seen);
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

/// Drop the replaced producer on a blocking thread: dropping the last reference purges and
/// flushes it (up to 500 ms) and destroys the librdkafka client, which must not stall the async
/// runtime. A `deliver` still holding a reference drops it when it finishes.
fn drop_off_runtime(old: Arc<Producer>, seen: Arc<Producer>) {
    match tokio::runtime::Handle::try_current() {
        Ok(rt) => {
            rt.spawn_blocking(move || drop((old, seen)));
        }
        Err(_) => drop((old, seen)),
    }
}

/// An enqueued change waiting for its delivery report.
struct InFlight {
    index: usize,
    topic: String,
    future: DeliveryFuture,
}

impl InFlight {
    async fn outcome(self) -> (usize, Result<(), SinkError>) {
        let result = self.future.await;
        (self.index, delivery_outcome(result, &self.topic))
    }
}

#[async_trait]
impl Sink for KafkaSink {
    fn kind(&self) -> &'static str {
        "kafka"
    }

    async fn deliver(&self, batch: &[Change]) -> BatchOutcome {
        let producer = match self.healthy(self.producer()) {
            Ok(p) => p,
            Err(message) => return vec![Err(SinkError::retryable(message)); batch.len()],
        };
        let traceparent = current_traceparent();
        let mut outcomes: Vec<Option<Result<(), SinkError>>> = vec![None; batch.len()];
        let mut in_flight: VecDeque<InFlight> = VecDeque::new();

        // Keys whose change failed before reaching Kafka: their later changes are not sent at
        // all, so Kafka never holds them out of order. Empty on the happy path.
        let mut failed_at_enqueue: HashSet<Bytes> = HashSet::new();

        'changes: for (index, change) in batch.iter().enumerate() {
            if !failed_at_enqueue.is_empty() && failed_at_enqueue.contains(&change.group_key()) {
                outcomes[index] = Some(Err(SinkError::retryable(EARLIER_KEY_FAILED)));
                continue;
            }
            let encoded = match encode(&self.template, change, traceparent.as_deref()) {
                Ok(e) => e,
                Err(e) => {
                    outcomes[index] = Some(Err(e));
                    failed_at_enqueue.insert(change.group_key());
                    continue;
                }
            };
            let headers = encoded.headers.iter().fold(
                OwnedHeaders::new_with_capacity(encoded.headers.len()),
                |h, (key, value)| {
                    h.insert(Header {
                        key,
                        value: Some(value.as_slice()),
                    })
                },
            );
            let mut record = FutureRecord::to(&encoded.topic)
                .key(encoded.key.as_ref())
                .payload(encoded.value.as_slice())
                .headers(headers);
            let mut queue_full_since: Option<Instant> = None;
            loop {
                match producer.send_result(record) {
                    Ok(future) => {
                        in_flight.push_back(InFlight {
                            index,
                            topic: encoded.topic.clone(),
                            future,
                        });
                        break;
                    }
                    Err((KafkaError::MessageProduction(RDKafkaErrorCode::QueueFull), back)) => {
                        record = back;
                        let since = *queue_full_since.get_or_insert_with(Instant::now);
                        if since.elapsed() >= self.queue_full_timeout {
                            // Other deliveries keep the queue full: give up on this change and
                            // the rest of the batch; what is enqueued is still awaited below.
                            for outcome in &mut outcomes[index..] {
                                if outcome.is_none() {
                                    *outcome = Some(Err(SinkError::retryable(QUEUE_FULL)));
                                }
                            }
                            break 'changes;
                        }
                        // Make room: wait for the oldest outstanding delivery, then retry.
                        match in_flight.pop_front() {
                            Some(oldest) => {
                                let (i, outcome) = oldest.outcome().await;
                                outcomes[i] = Some(outcome);
                            }
                            None => tokio::time::sleep(Duration::from_millis(1)).await,
                        }
                    }
                    Err((e, _)) => {
                        outcomes[index] = Some(Err(produce_error(&encoded.topic, &e)));
                        failed_at_enqueue.insert(change.group_key());
                        break;
                    }
                }
            }
        }
        for pending in in_flight {
            let (i, outcome) = pending.outcome().await;
            outcomes[i] = Some(outcome);
        }

        enforce_key_order(
            batch,
            outcomes
                .into_iter()
                .map(|o| o.expect("every change has an outcome"))
                .collect(),
        )
    }
}

/// The `BatchOutcome` ordering contract: after the first failed change of a group key, later
/// changes of that key are reported `Retryable` (a later change's own `Fatal` is kept).
fn enforce_key_order(batch: &[Change], outcomes: BatchOutcome) -> BatchOutcome {
    let mut failed: HashSet<Bytes> = HashSet::new();
    batch
        .iter()
        .zip(outcomes)
        .map(|(change, outcome)| {
            if failed.is_empty() && outcome.is_ok() {
                return outcome;
            }
            let key = change.group_key();
            if failed.contains(&key) {
                match outcome {
                    Err(e) if e.class == ErrorClass::Fatal => Err(e),
                    _ => Err(SinkError::retryable(EARLIER_KEY_FAILED)),
                }
            } else {
                if outcome.is_err() {
                    failed.insert(key);
                }
                outcome
            }
        })
        .collect()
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
            ],
            per_message_outcome: true,
        }
    }

    fn build(&self, config: serde_json::Value) -> Result<Box<dyn Sink>, SinkError> {
        Ok(Box::new(KafkaSink::new(KafkaConfig::from_value(config)?)?))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::Ordering;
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
    fn canceled_delivery_is_retryable() {
        let e = delivery_outcome(Err(()), "t").unwrap_err();
        assert_eq!(e.class, ErrorClass::Retryable);
        assert!(e.message.contains("canceled"), "{}", e.message);
    }

    #[test]
    fn later_changes_of_a_failed_key_are_retryable() {
        // Keys: k1, k1, k2, k1, k1, k2.
        let batch: Vec<Change> = [1, 1, 2, 1, 1, 2]
            .iter()
            .enumerate()
            .map(|(i, k)| change("main", i as u64 + 1, *k))
            .collect();
        let outcomes = vec![
            Ok(()),
            Err(SinkError::fatal("too large")),
            Ok(()),
            Ok(()),
            Err(SinkError::fatal("own fatal")),
            Err(SinkError::retryable("timed out")),
        ];
        let got = enforce_key_order(&batch, outcomes);
        assert_eq!(
            got,
            vec![
                Ok(()),
                Err(SinkError::fatal("too large")),
                Ok(()),
                Err(SinkError::retryable(EARLIER_KEY_FAILED)),
                Err(SinkError::fatal("own fatal")),
                // The first failure of k2 keeps its own error.
                Err(SinkError::retryable("timed out")),
            ]
        );
    }

    #[test]
    fn factory_declares_capabilities() {
        let caps = KafkaSinkFactory.capabilities();
        assert_eq!(
            caps.guarantees,
            &[
                DeliveryGuarantee::AtMostOnce,
                DeliveryGuarantee::AtLeastOnce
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
