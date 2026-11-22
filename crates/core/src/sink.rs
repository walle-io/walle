//! Sinks: where processed changes are delivered.

use std::collections::HashMap;

use async_trait::async_trait;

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
/// Ordering contract: once a message gets a `Retryable` error, later messages of the batch that
/// share its group key must not be delivered by the sink either (report them `Retryable`), so a
/// retry keeps per-key order. Sinks that cannot tell groups apart stop at the first retryable
/// failure. The worker additionally treats every message after the first failure in a group as
/// undelivered.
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

/// Builds a sink of one kind from its JSON config. Invalid config → `Fatal`.
pub trait SinkFactory: Send + Sync {
    fn kind(&self) -> &'static str;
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

    #[tokio::test]
    async fn default_flush_is_ok() {
        assert!(Null.flush().await.is_ok());
    }
}
