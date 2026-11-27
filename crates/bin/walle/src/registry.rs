//! Sink kinds compiled into this binary.

use walle_core::sink::SinkRegistry;
#[cfg(feature = "kafka")]
use walle_sink_kafka::KafkaSinkFactory;
use walle_sink_stdout::StdoutSinkFactory;
use walle_sink_webhook::WebhookSinkFactory;

pub fn default_sink_registry() -> SinkRegistry {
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
    }

    /// A minimal valid config of `kind`, for kinds that list `exactly_once`.
    fn minimal_config(kind: &str) -> serde_json::Value {
        match kind {
            "kafka" => serde_json::json!({ "brokers": "127.0.0.1:1", "topic": "t" }),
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
    #[cfg(feature = "kafka")]
    fn registry_kinds() {
        assert_eq!(
            default_sink_registry().kinds(),
            vec!["kafka", "stdout", "webhook"]
        );
    }

    #[test]
    #[cfg(not(feature = "kafka"))]
    fn registry_kinds() {
        assert_eq!(default_sink_registry().kinds(), vec!["stdout", "webhook"]);
    }
}
