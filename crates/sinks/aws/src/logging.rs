//! The ERROR logging both sinks do for what an operator must fix, rate-limited per sink.

use std::time::Duration;

use aws_smithy_runtime_api::client::orchestrator::HttpResponse;
use aws_smithy_runtime_api::client::result::SdkError;
use aws_smithy_types::error::display::DisplayErrorContext;
use aws_smithy_types::error::metadata::ProvideErrorMetadata;

use crate::classify::{ErrorLogLimiter, operator_fixable, walle_bug};

/// Operator-fixable and connection errors are logged at ERROR at most this often per sink.
pub(crate) const ERROR_LOG_INTERVAL: Duration = Duration::from_secs(10);

/// One sink's error log: `kind` prefixes every message.
pub(crate) struct ErrorLog {
    kind: &'static str,
    limiter: ErrorLogLimiter,
    /// ERROR events emitted (tests count them: a per-thread subscriber is unreliable when tests
    /// share this call site concurrently).
    #[cfg(test)]
    emitted: std::sync::atomic::AtomicUsize,
}

impl ErrorLog {
    pub(crate) fn new(kind: &'static str) -> Self {
        Self {
            kind,
            limiter: ErrorLogLimiter::new(ERROR_LOG_INTERVAL),
            #[cfg(test)]
            emitted: std::sync::atomic::AtomicUsize::new(0),
        }
    }

    /// The rate-limited ERROR events emitted so far.
    #[cfg(test)]
    pub(crate) fn emitted(&self) -> usize {
        self.emitted.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Log `message` at ERROR, at most once per [`ERROR_LOG_INTERVAL`].
    pub(crate) fn error(&self, message: &str) {
        if self.limiter.should_log() {
            #[cfg(test)]
            self.emitted
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            tracing::error!("{message}");
        }
    }

    /// Log what an operator must fix (credentials, permissions, KMS), a lost connection, and a
    /// request walle packed wrongly. Called for every failed attempt of a request.
    pub(crate) fn request_error<E>(&self, e: &SdkError<E, HttpResponse>)
    where
        E: ProvideErrorMetadata + std::error::Error + 'static,
    {
        let kind = self.kind;
        match e {
            SdkError::ConstructionFailure(_) => self.error(&format!(
                "{kind}: cannot build the request (no usable credentials?): {}",
                DisplayErrorContext(e)
            )),
            SdkError::DispatchFailure(_) => self.error(&format!(
                "{kind}: cannot reach the service: {}",
                DisplayErrorContext(e)
            )),
            SdkError::ServiceError(_) => {
                let code = e.code().unwrap_or("");
                if walle_bug(code) {
                    tracing::error!("{kind}: {code}: a request walle packed wrongly (a walle bug)");
                } else if operator_fixable(code) {
                    self.error(&format!("{kind}: {}", DisplayErrorContext(e)));
                }
            }
            _ => {}
        }
    }

    /// Log a failed entry of a batch (`message` is what the sink reports for it).
    pub(crate) fn entry_failure(&self, code: &str, message: &str) {
        if walle_bug(code) {
            tracing::error!("{message} (a request walle packed wrongly: a walle bug)");
        } else if operator_fixable(code) {
            self.error(message);
        }
    }
}
