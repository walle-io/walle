//! The `at_most_once` and `at_least_once` sink and its factory.

use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use futures::future::BoxFuture;
use opentelemetry::metrics::Meter;
use walle_core::preflight::Finding;
use walle_core::sink::{
    BatchOutcome, Delivery, DeliveryGuarantee, Sink, SinkCapabilities, SinkCheck, SinkError,
    SinkFactory, TransactionalSink,
};
use walle_core::{Change, RouteField, RouteKind};
use walle_telemetry::NatsMetrics;
use walle_telemetry::trace::current_traceparent;

use crate::config::{Auth, NatsConfig};
use crate::conn::Conn;
use crate::publish::{PublishOptions, publish_all};
use crate::subject::SubjectTemplate;
use crate::txn::NatsTransactionalSink;

/// A failed connect is logged at ERROR at most this often per sink.
const CONNECT_ERROR_LOG_INTERVAL: Duration = Duration::from_secs(10);

/// The meter of the installed global provider (a no-op one unless the binary installs one).
fn global_meter() -> Meter {
    opentelemetry::global::meter("walle")
}

/// Publishes each change as one JetStream message, awaiting every ack (see the crate docs).
pub struct NatsSink {
    conn: Conn,
    template: SubjectTemplate,
    stream: Option<String>,
    ack_timeout: Duration,
    max_in_flight: usize,
    metrics: NatsMetrics,
    /// When a failed connect was last logged.
    connect_error_logged: Mutex<Option<Instant>>,
}

impl NatsSink {
    /// Validate `config` and parse the subject template; metrics go to the global meter. Invalid
    /// config is `Fatal`. No server is contacted: the first `deliver` connects.
    pub fn new(config: NatsConfig) -> Result<NatsSink, SinkError> {
        Self::with_metrics(config, NatsMetrics::new(&global_meter()))
    }

    /// [`new`](Self::new), recording into `metrics`.
    pub fn with_metrics(config: NatsConfig, metrics: NatsMetrics) -> Result<NatsSink, SinkError> {
        if config.transactions.is_some() {
            return Err(SinkError::fatal(
                "sink.config.transactions is only valid with delivery: exactly_once",
            ));
        }
        check_connect_config(&config)?;
        let template = SubjectTemplate::parse(&config.subject)?;
        Ok(NatsSink {
            stream: config.stream.clone(),
            ack_timeout: Duration::from_millis(config.ack_timeout_ms),
            max_in_flight: config.max_in_flight,
            conn: Conn::new(config, metrics.clone(), template.pattern()),
            template,
            metrics,
            connect_error_logged: Mutex::new(None),
        })
    }

    fn log_connect_error(&self, e: &SinkError) {
        let mut last = self
            .connect_error_logged
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if last.is_none_or(|at| at.elapsed() >= CONNECT_ERROR_LOG_INTERVAL) {
            *last = Some(Instant::now());
            tracing::error!("{}", e.message);
        }
    }
}

#[async_trait]
impl Sink for NatsSink {
    fn kind(&self) -> &'static str {
        "nats"
    }

    async fn deliver(&self, batch: &[Change]) -> BatchOutcome {
        self.publish(batch, None).await
    }

    /// Like `deliver`, but every message carries `walle-pipeline`, `walle-partition`, `walle-epoch`
    /// and its `offset`, and the fence is checked before each publish: once it is invalid the rest of the
    /// batch is not published and is `Retryable`. Messages already handed to async-nats before the
    /// loss can still be stored afterwards (see [`crate::publish::publish_with`]). A replayed
    /// change carries the replay headers in place of `walle-epoch`.
    async fn deliver_fenced(&self, batch: &[Change], delivery: Delivery<'_>) -> BatchOutcome {
        self.publish(batch, Some(delivery)).await
    }
}

impl NatsSink {
    async fn publish(&self, batch: &[Change], delivery: Option<Delivery<'_>>) -> BatchOutcome {
        if batch.is_empty() {
            return Vec::new();
        }
        let connected = match self.conn.get().await {
            Ok(c) => c,
            Err(e) => {
                self.log_connect_error(&e);
                return vec![Err(SinkError::retryable(e.message)); batch.len()];
            }
        };
        publish_all(
            &connected.js,
            &self.template,
            batch,
            PublishOptions {
                traceparent: current_traceparent().as_deref(),
                expected_stream: self.stream.as_deref(),
                max_payload: connected.client.server_info().max_payload,
                max_in_flight: self.max_in_flight,
                ack_timeout: self.ack_timeout,
                metrics: &self.metrics,
                delivery,
            },
        )
        .await
    }
}

/// The checks every NATS sink makes at build: `config` is valid and its nkey seed parses.
pub(crate) fn check_connect_config(config: &NatsConfig) -> Result<(), SinkError> {
    config.validate()?;
    if let Some(Auth::NkeySeed { nkey_seed }) = &config.auth {
        // async-nats panics on a bad seed at connect, so refuse it at build.
        nkeys::KeyPair::from_seed(nkey_seed).map_err(|_| {
            SinkError::fatal("invalid nats config: auth.nkey_seed is not a valid seed")
        })?;
    }
    Ok(())
}

/// Builds [`NatsSink`]s and [`NatsTransactionalSink`]s from `sink.config` of `kind: nats`.
pub struct NatsSinkFactory {
    metrics: NatsMetrics,
}

impl NatsSinkFactory {
    /// A factory whose sinks record `walle.nats.*` into `meter`.
    pub fn new(meter: &Meter) -> Self {
        Self {
            metrics: NatsMetrics::new(meter),
        }
    }
}

impl Default for NatsSinkFactory {
    /// Sinks record into the global meter.
    fn default() -> Self {
        Self::new(&global_meter())
    }
}

impl SinkFactory for NatsSinkFactory {
    fn kind(&self) -> &'static str {
        "nats"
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
        generator.subschema_for::<NatsConfig>()
    }

    fn address_fields(&self) -> &'static [&'static str] {
        &["subject"]
    }

    fn route_fields(&self) -> &'static [RouteField] {
        &[
            RouteField {
                name: "subject",
                kind: RouteKind::Text,
            },
            RouteField {
                name: "headers",
                kind: RouteKind::Map,
            },
        ]
    }

    fn build(&self, config: serde_json::Value) -> Result<Box<dyn Sink>, SinkError> {
        Ok(Box::new(NatsSink::with_metrics(
            NatsConfig::from_value(config)?,
            self.metrics.clone(),
        )?))
    }

    fn build_transactional(
        &self,
        pipeline: &str,
        config: serde_json::Value,
    ) -> Option<Result<Arc<dyn TransactionalSink>, SinkError>> {
        Some(NatsConfig::from_value(config).and_then(|config| {
            let sink = NatsTransactionalSink::with_metrics(pipeline, config, self.metrics.clone())?;
            Ok(Arc::new(sink) as Arc<dyn TransactionalSink>)
        }))
    }

    fn check(&self, target: SinkCheck<'_>) -> Option<BoxFuture<'static, Vec<Finding>>> {
        Some(Box::pin(crate::check::check(crate::check::Target::new(
            target,
        ))))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use opentelemetry::KeyValue;
    use walle_core::sink::ErrorClass;
    use walle_testkit::change;

    #[tokio::test]
    async fn factory_records_into_its_meter() {
        let capture = walle_telemetry::testing::MetricsCapture::new();
        let factory = NatsSinkFactory::new(&capture.meter());
        factory
            .metrics
            .duplicates
            .add(2, &[KeyValue::new("stream", "CDC")]);
        let snapshot = capture.collect().await;
        assert_eq!(
            snapshot.counter("walle.nats.duplicates", &[("stream", "CDC")]),
            Some(2.0)
        );
    }

    #[test]
    fn factory_declares_capabilities() {
        let factory = NatsSinkFactory::default();
        let caps = factory.capabilities();
        assert_eq!(
            caps.guarantees,
            &[
                DeliveryGuarantee::AtMostOnce,
                DeliveryGuarantee::AtLeastOnce,
                DeliveryGuarantee::ExactlyOnce
            ]
        );
        assert!(caps.per_message_outcome);
        assert_eq!(factory.kind(), "nats");
        let fields: Vec<(&str, RouteKind)> = factory
            .route_fields()
            .iter()
            .map(|f| (f.name, f.kind))
            .collect();
        assert_eq!(
            fields,
            vec![("subject", RouteKind::Text), ("headers", RouteKind::Map)]
        );
    }

    #[test]
    fn build_needs_no_server() {
        let factory = NatsSinkFactory::default();
        let sink = factory
            .build(serde_json::json!({"servers": "nats://127.0.0.1:1", "subject": "cdc.{table}"}))
            .expect("built without a server");
        assert_eq!(sink.kind(), "nats");
        let err = factory
            .build(serde_json::json!({"servers": "nats://127.0.0.1:1", "subject": "cdc.{nope}"}))
            .err()
            .expect("bad template");
        assert_eq!(err.class, ErrorClass::Fatal);
    }

    #[test]
    fn transactions_block_rejected_outside_exactly_once() {
        let config = serde_json::json!({
            "servers": "nats://127.0.0.1:1", "subject": "cdc", "transactions": {}});
        let factory = NatsSinkFactory::default();
        let err = factory
            .build(config.clone())
            .err()
            .expect("transactions block under a plain delivery");
        assert_eq!(err.class, ErrorClass::Fatal);
        assert_eq!(
            err.message,
            "sink.config.transactions is only valid with delivery: exactly_once"
        );
        // Under exactly_once the block is the sink's own.
        let sink = factory
            .build_transactional("p", config)
            .expect("nats has an exactly_once form")
            .expect("built without a server");
        assert_eq!(sink.kind(), "nats");
    }

    #[test]
    fn build_transactional_validates() {
        let factory = NatsSinkFactory::default();
        let build = |pipeline: &str, config: serde_json::Value| {
            factory
                .build_transactional(pipeline, config)
                .expect("nats has an exactly_once form")
                .err()
                .expect("invalid")
        };
        let e = build(
            "p",
            serde_json::json!({"servers": "nats://127.0.0.1:1", "subject": "cdc", "bogus": 1}),
        );
        assert_eq!(e.class, ErrorClass::Fatal);
        let e = build(
            "a.b",
            serde_json::json!({"servers": "nats://127.0.0.1:1", "subject": "cdc"}),
        );
        assert_eq!(e.class, ErrorClass::Fatal);
        assert!(e.message.contains("pipeline id"), "{}", e.message);
    }

    #[test]
    fn bad_nkey_seed_is_fatal_at_build() {
        let err = NatsSinkFactory::default()
            .build(serde_json::json!({
                "servers": "nats://127.0.0.1:1", "subject": "cdc",
                "auth": {"nkey_seed": "SUNOTASEED"}}))
            .err()
            .expect("bad seed");
        assert_eq!(err.class, ErrorClass::Fatal);
        assert!(!err.message.contains("SUNOTASEED"), "{}", err.message);
    }

    #[tokio::test]
    async fn unreachable_server_is_retryable_and_tried_again() {
        let sink = NatsSink::new(
            NatsConfig::from_value(serde_json::json!({
                "servers": "nats://walle:secret@127.0.0.1:1",
                "subject": "cdc",
                "connect_timeout_ms": 200,
            }))
            .unwrap(),
        )
        .unwrap();
        assert!(sink.deliver(&[]).await.is_empty());
        let batch: Vec<Change> = (1..=3).map(|i| change("src", i, i as i64)).collect();
        // A failed connect is not kept: the second deliver tries again and fails the same way.
        for _ in 0..2 {
            let outcome = sink.deliver(&batch).await;
            assert_eq!(outcome.len(), 3);
            for o in &outcome {
                let e = o.as_ref().unwrap_err();
                assert_eq!(e.class, ErrorClass::Retryable);
                assert!(
                    e.message
                        .starts_with("nats connect to nats://***@127.0.0.1:1"),
                    "{}",
                    e.message
                );
                assert!(!e.message.contains("secret"), "{}", e.message);
            }
        }
    }
}
