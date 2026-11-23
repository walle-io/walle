//! Sinks: where processed changes are delivered.

use std::collections::HashMap;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};

use crate::Change;

/// Whether retrying the same message can succeed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ErrorClass {
    Retryable,
    Fatal,
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{message}")]
pub struct SinkError {
    pub class: ErrorClass,
    pub message: String,
}

impl SinkError {
    pub fn retryable(message: impl Into<String>) -> Self {
        Self {
            class: ErrorClass::Retryable,
            message: message.into(),
        }
    }

    pub fn fatal(message: impl Into<String>) -> Self {
        Self {
            class: ErrorClass::Fatal,
            message: message.into(),
        }
    }
}

/// One entry per input message, same order, same length.
///
/// Ordering contract: once a message gets any error (`Retryable` or `Fatal`), later messages of
/// the batch that share its group key must not be delivered by the sink either (report them
/// `Retryable`), so a retry keeps per-key order. Sinks that cannot tell groups apart stop at the
/// first failure. The worker additionally treats every message after the first failure in a group
/// as undelivered.
pub type BatchOutcome = Vec<Result<(), SinkError>>;

#[async_trait]
pub trait Sink: Send + Sync {
    fn kind(&self) -> &'static str;

    /// Deliver `batch`; the outcome has exactly one entry per message, in order.
    async fn deliver(&self, batch: &[Change]) -> BatchOutcome;

    async fn flush(&self) -> Result<(), SinkError> {
        Ok(())
    }
}

/// What a pipeline promises about delivery to its sink.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DeliveryGuarantee {
    AtMostOnce,
    AtLeastOnce,
    ExactlyOnce,
}

impl DeliveryGuarantee {
    /// The config spelling (snake_case).
    pub fn as_str(self) -> &'static str {
        match self {
            Self::AtMostOnce => "at_most_once",
            Self::AtLeastOnce => "at_least_once",
            Self::ExactlyOnce => "exactly_once",
        }
    }
}

impl std::fmt::Display for DeliveryGuarantee {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// What a sink kind can do, declared by its factory.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SinkCapabilities {
    /// Delivery guarantees the sink can honour.
    pub guarantees: &'static [DeliveryGuarantee],
    /// Whether `deliver` reports an independent outcome for each message of a batch. When
    /// `false`, every outcome of a batch has the same `Ok`/`Err` class.
    pub per_message_outcome: bool,
}

/// Builds a sink of one kind from its JSON config. Invalid config → `Fatal`.
pub trait SinkFactory: Send + Sync {
    fn kind(&self) -> &'static str;
    fn capabilities(&self) -> SinkCapabilities;
    fn build(&self, config: serde_json::Value) -> Result<Box<dyn Sink>, SinkError>;
}

/// All sink kinds known to this binary.
#[derive(Default)]
pub struct SinkRegistry {
    factories: HashMap<&'static str, Box<dyn SinkFactory>>,
}

impl SinkRegistry {
    /// # Panics
    /// If a factory of the same kind is already registered.
    pub fn register(&mut self, factory: Box<dyn SinkFactory>) {
        let kind = factory.kind();
        assert!(
            self.factories.insert(kind, factory).is_none(),
            "duplicate sink kind: {kind}"
        );
    }

    pub fn build(&self, kind: &str, config: serde_json::Value) -> Result<Box<dyn Sink>, SinkError> {
        self.factories
            .get(kind)
            .ok_or_else(|| SinkError::fatal(format!("unknown sink kind: {kind}")))?
            .build(config)
    }

    /// Capabilities of a registered kind; `None` if the kind is unknown.
    pub fn capabilities(&self, kind: &str) -> Option<SinkCapabilities> {
        self.factories.get(kind).map(|f| f.capabilities())
    }

    /// Registered kinds, sorted.
    pub fn kinds(&self) -> Vec<&'static str> {
        let mut kinds: Vec<_> = self.factories.keys().copied().collect();
        kinds.sort_unstable();
        kinds
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Change;
    use async_trait::async_trait;

    struct Null;

    #[async_trait]
    impl Sink for Null {
        fn kind(&self) -> &'static str {
            "null"
        }
        async fn deliver(&self, batch: &[Change]) -> BatchOutcome {
            batch.iter().map(|_| Ok(())).collect()
        }
    }

    struct NullFactory(&'static str);

    impl SinkFactory for NullFactory {
        fn kind(&self) -> &'static str {
            self.0
        }
        fn capabilities(&self) -> SinkCapabilities {
            SinkCapabilities {
                guarantees: &[DeliveryGuarantee::AtLeastOnce],
                per_message_outcome: true,
            }
        }
        fn build(&self, _config: serde_json::Value) -> Result<Box<dyn Sink>, SinkError> {
            Ok(Box::new(Null))
        }
    }

    #[test]
    fn registry_builds_registered_kind() {
        let mut r = SinkRegistry::default();
        r.register(Box::new(NullFactory("null")));
        let sink = r.build("null", serde_json::Value::Null).unwrap();
        assert_eq!(sink.kind(), "null");
    }

    #[test]
    fn registry_unknown_kind_is_fatal() {
        let r = SinkRegistry::default();
        let err = r
            .build("nope", serde_json::Value::Null)
            .err()
            .expect("error");
        assert_eq!(err.class, ErrorClass::Fatal);
        assert_eq!(err.to_string(), "unknown sink kind: nope");
    }

    #[test]
    #[should_panic(expected = "duplicate sink kind: null")]
    fn registry_duplicate_kind_panics() {
        let mut r = SinkRegistry::default();
        r.register(Box::new(NullFactory("null")));
        r.register(Box::new(NullFactory("null")));
    }

    #[test]
    fn kinds_sorted() {
        let mut r = SinkRegistry::default();
        r.register(Box::new(NullFactory("webhook")));
        r.register(Box::new(NullFactory("kafka")));
        assert_eq!(r.kinds(), vec!["kafka", "webhook"]);
    }

    #[test]
    fn capabilities_lookup() {
        let mut r = SinkRegistry::default();
        r.register(Box::new(NullFactory("null")));
        let caps = r.capabilities("null").expect("registered");
        assert_eq!(caps.guarantees, &[DeliveryGuarantee::AtLeastOnce]);
        assert!(caps.per_message_outcome);
        assert_eq!(r.capabilities("nope"), None);
    }

    #[test]
    fn delivery_guarantee_snake_case() {
        for (g, s) in [
            (DeliveryGuarantee::AtMostOnce, "at_most_once"),
            (DeliveryGuarantee::AtLeastOnce, "at_least_once"),
            (DeliveryGuarantee::ExactlyOnce, "exactly_once"),
        ] {
            assert_eq!(g.to_string(), s);
            assert_eq!(serde_json::to_value(g).unwrap(), serde_json::json!(s));
        }
    }

    #[tokio::test]
    async fn default_flush_is_ok() {
        assert!(Null.flush().await.is_ok());
    }
}
