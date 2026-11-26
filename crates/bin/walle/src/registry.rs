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
            let kafka = registry.capabilities("kafka").unwrap();
            assert_eq!(kafka.guarantees, &[AtMostOnce, AtLeastOnce]);
            assert!(kafka.per_message_outcome);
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
