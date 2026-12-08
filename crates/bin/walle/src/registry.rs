//! Sink kinds compiled into this binary.

use opentelemetry::metrics::Meter;
use walle_core::sink::SinkRegistry;
#[cfg(feature = "sns")]
use walle_sink_aws::SnsSinkFactory;
#[cfg(feature = "sqs")]
use walle_sink_aws::SqsSinkFactory;
#[cfg(feature = "kafka")]
use walle_sink_kafka::KafkaSinkFactory;
#[cfg(feature = "nats")]
use walle_sink_nats::NatsSinkFactory;
#[cfg(feature = "redis")]
use walle_sink_redis::RedisSinkFactory;
use walle_sink_stdout::StdoutSinkFactory;
use walle_sink_webhook::WebhookSinkFactory;

/// The registry for validation, `check` and the catalog: sinks built from it never run, so the
/// instruments of the kinds that have their own (nats, sqs, sns) go to the global meter, which the
/// binary never installs a provider on. A registry whose sinks deliver comes from [`sink_registry`].
pub fn default_sink_registry() -> SinkRegistry {
    #[cfg_attr(
        not(any(feature = "nats", feature = "sqs", feature = "sns", feature = "redis")),
        allow(unused_mut)
    )]
    let mut registry = base_registry();
    #[cfg(feature = "nats")]
    registry.register(Box::new(NatsSinkFactory::default()));
    #[cfg(feature = "sqs")]
    registry.register(Box::new(SqsSinkFactory::default()));
    #[cfg(feature = "sns")]
    registry.register(Box::new(SnsSinkFactory::default()));
    #[cfg(feature = "redis")]
    registry.register(Box::new(RedisSinkFactory));
    registry
}

/// The registry whose sinks deliver: the kinds with instruments of their own (nats, sqs, sns)
/// record them through `meter`, the one the worker's instruments use. The binary never installs a global
/// meter provider (`Telemetry` only hands out a `Meter`), so a meter taken from the global
/// provider here would be a no-op and the sink's metrics would never reach an exporter.
pub fn sink_registry(meter: &Meter) -> SinkRegistry {
    #[cfg_attr(
        not(any(feature = "nats", feature = "sqs", feature = "sns", feature = "redis")),
        allow(unused_mut)
    )]
    let mut registry = base_registry();
    #[cfg(feature = "nats")]
    registry.register(Box::new(NatsSinkFactory::new(meter)));
    #[cfg(feature = "sqs")]
    registry.register(Box::new(SqsSinkFactory::new(meter)));
    #[cfg(feature = "sns")]
    registry.register(Box::new(SnsSinkFactory::new(meter)));
    #[cfg(feature = "redis")]
    registry.register(Box::new(RedisSinkFactory));
    #[cfg(not(any(feature = "nats", feature = "sqs", feature = "sns")))]
    let _ = meter;
    registry
}

fn base_registry() -> SinkRegistry {
    let mut registry = SinkRegistry::default();
    registry.register(Box::new(StdoutSinkFactory));
    registry.register(Box::new(WebhookSinkFactory));
    #[cfg(feature = "kafka")]
    registry.register(Box::new(KafkaSinkFactory));
    registry
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn declared_capabilities() {
        use walle_core::sink::DeliveryGuarantee::{AtLeastOnce, AtMostOnce};
        let registry = default_sink_registry();
        let stdout = registry.capabilities("stdout").unwrap();
        assert_eq!(stdout.guarantees, &[AtMostOnce, AtLeastOnce]);
        assert!(stdout.per_message_outcome);
        let webhook = registry.capabilities("webhook").unwrap();
        assert_eq!(webhook.guarantees, &[AtMostOnce, AtLeastOnce]);
        assert!(!webhook.per_message_outcome);
        #[cfg(feature = "kafka")]
        {
            use walle_core::sink::DeliveryGuarantee::ExactlyOnce;
            let kafka = registry.capabilities("kafka").unwrap();
            assert_eq!(kafka.guarantees, &[AtMostOnce, AtLeastOnce, ExactlyOnce]);
            assert!(kafka.per_message_outcome);
        }
        #[cfg(feature = "nats")]
        {
            use walle_core::sink::DeliveryGuarantee::ExactlyOnce;
            let nats = registry.capabilities("nats").unwrap();
            assert_eq!(nats.guarantees, &[AtMostOnce, AtLeastOnce, ExactlyOnce]);
            assert!(nats.per_message_outcome);
        }
        // None of the three claims exactly_once.
        #[cfg(feature = "sqs")]
        {
            let sqs = registry.capabilities("sqs").unwrap();
            assert_eq!(sqs.guarantees, &[AtMostOnce, AtLeastOnce]);
            assert!(sqs.per_message_outcome);
        }
        #[cfg(feature = "sns")]
        {
            let sns = registry.capabilities("sns").unwrap();
            assert_eq!(sns.guarantees, &[AtMostOnce, AtLeastOnce]);
            assert!(sns.per_message_outcome);
        }
        #[cfg(feature = "redis")]
        {
            let redis = registry.capabilities("redis").unwrap();
            assert_eq!(redis.guarantees, &[AtMostOnce, AtLeastOnce]);
            assert!(redis.per_message_outcome);
        }
    }

    /// A minimal valid config of `kind`, for kinds that list `exactly_once`.
    fn minimal_config(kind: &str) -> serde_json::Value {
        match kind {
            "kafka" => serde_json::json!({ "brokers": "127.0.0.1:1", "topic": "t" }),
            "nats" => serde_json::json!({ "servers": "nats://127.0.0.1:1", "subject": "t" }),
            other => panic!("no minimal config for exactly_once kind {other}; add one here"),
        }
    }

    #[test]
    fn every_exactly_once_factory_builds_transactional() {
        use walle_core::sink::{DeliveryGuarantee::ExactlyOnce, ErrorClass};
        let registry = default_sink_registry();
        for kind in registry.kinds() {
            let caps = registry.capabilities(kind).unwrap();
            if caps.guarantees.contains(&ExactlyOnce) {
                let sink = registry
                    .build_transactional(kind, "p1", minimal_config(kind))
                    .unwrap_or_else(|e| panic!("{kind}: {e}"));
                assert_eq!(sink.kind(), kind);
            } else {
                let err = registry
                    .build_transactional(kind, "p1", serde_json::Value::Null)
                    .err()
                    .unwrap_or_else(|| panic!("{kind} built a transactional sink"));
                assert_eq!(err.class, ErrorClass::Fatal, "{kind}");
                assert_eq!(
                    err.message,
                    format!("sink {kind} does not support exactly_once")
                );
            }
        }
    }

    #[test]
    fn registry_kinds() {
        let mut expected = vec!["stdout", "webhook"];
        #[cfg(feature = "kafka")]
        expected.push("kafka");
        #[cfg(feature = "nats")]
        expected.push("nats");
        #[cfg(feature = "sqs")]
        expected.push("sqs");
        #[cfg(feature = "sns")]
        expected.push("sns");
        #[cfg(feature = "redis")]
        expected.push("redis");
        expected.sort_unstable();
        assert_eq!(default_sink_registry().kinds(), expected);
    }

    #[test]
    fn delivering_registry_has_the_same_kinds() {
        let meter = opentelemetry::global::meter("walle");
        assert_eq!(
            sink_registry(&meter).kinds(),
            default_sink_registry().kinds()
        );
    }
}
