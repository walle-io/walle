//! Error classification: which errors are `Fatal`, which are `Retryable`, and which a request
//! retries in-sink (the Errors table of the SQS/SNS design).

use std::sync::Mutex;
use std::time::{Duration, Instant};

use aws_smithy_runtime_api::client::orchestrator::HttpResponse;
use aws_smithy_runtime_api::client::result::SdkError;
use aws_smithy_types::error::metadata::ProvideErrorMetadata;
use walle_core::sink::ErrorClass;

/// Whether a failed request is sent again inside the same `deliver`, and the metric `reason` if
/// so.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Retry {
    Yes(&'static str),
    No,
}

/// The part of `code` after its last dot (`AWS.SimpleQueueService.NonExistentQueue` gives
/// `NonExistentQueue`).
fn short(code: &str) -> &str {
    code.rsplit('.').next().unwrap_or(code)
}

/// Operator-fixable errors: a KMS problem, or no permission. Retried by the worker, never in-sink,
/// and logged at ERROR (rate limited) because only a person can fix them.
pub(crate) fn operator_fixable(code: &str) -> bool {
    let lower = code.to_ascii_lowercase();
    lower.starts_with("kms")
        || matches!(
            short(&lower),
            "accessdenied" | "accessdeniedexception" | "authorizationerror"
        )
}

fn throttled(code: &str) -> bool {
    matches!(
        short(code),
        "RequestThrottled"
            | "Throttling"
            | "ThrottlingException"
            | "ThrottledException"
            | "Throttled"
    )
}

pub(crate) fn missing_target(code: &str) -> bool {
    matches!(
        short(code),
        "NonExistentQueue" | "QueueDoesNotExist" | "NotFound" | "NotFoundException"
    )
}

/// Codes of a request walle packed wrongly: packing guarantees they never happen.
pub(crate) fn walle_bug(code: &str) -> bool {
    matches!(
        short(code),
        "BatchEntryIdsNotDistinct"
            | "TooManyEntriesInBatchRequest"
            | "BatchRequestTooLong"
            | "EmptyBatchRequest"
    )
}

/// The class of one failed batch entry, from its `Code` and `SenderFault`.
pub(crate) fn classify_entry(code: &str, sender_fault: bool) -> ErrorClass {
    if operator_fixable(code) || throttled(code) || missing_target(code) {
        ErrorClass::Retryable
    } else if walle_bug(code) || sender_fault {
        ErrorClass::Fatal
    } else {
        ErrorClass::Retryable
    }
}

/// The class of a whole-request failure, and whether to send the request again in-sink.
pub(crate) fn classify_sdk<E: ProvideErrorMetadata>(
    e: &SdkError<E, HttpResponse>,
) -> (ErrorClass, Retry) {
    use ErrorClass::{Fatal, Retryable};
    match e {
        SdkError::TimeoutError(_) => (Retryable, Retry::Yes("timeout")),
        SdkError::DispatchFailure(_) => (Retryable, Retry::Yes("dispatch")),
        // A response the SDK could not parse (a proxy's 429 or 5xx page, a cut body).
        SdkError::ResponseError(err) => match err.raw().status().as_u16() {
            429 => (Retryable, Retry::Yes("throttled")),
            500.. => (Retryable, Retry::Yes("server_error")),
            _ => (Retryable, Retry::Yes("response")),
        },
        // Building the request failed (also where an unusable credential provider shows up):
        // the worker's retry decides, never this loop.
        SdkError::ConstructionFailure(_) => (Retryable, Retry::No),
        SdkError::ServiceError(err) => {
            let status = err.raw().status().as_u16();
            let code = e.code().unwrap_or("");
            if operator_fixable(code) {
                (Retryable, Retry::No)
            } else if status == 429 || throttled(code) {
                (Retryable, Retry::Yes("throttled"))
            } else if status >= 500 {
                (Retryable, Retry::Yes("server_error"))
            } else if walle_bug(code) {
                (Fatal, Retry::No)
            } else {
                // Includes a missing queue or topic: it may be created.
                (Retryable, Retry::No)
            }
        }
        _ => (Retryable, Retry::No),
    }
}

/// An entry `Id` is the change's index in the batch, in decimal.
pub(crate) fn index_of_entry_id(id: &str, entries: usize) -> Option<usize> {
    id.parse::<usize>().ok().filter(|&i| i < entries)
}

/// Lets an operator-fixable error be logged at ERROR at most once per `interval`.
#[derive(Debug)]
pub(crate) struct ErrorLogLimiter {
    interval: Duration,
    last: Mutex<Option<Instant>>,
}

impl ErrorLogLimiter {
    pub(crate) fn new(interval: Duration) -> Self {
        Self {
            interval,
            last: Mutex::new(None),
        }
    }

    /// Whether the caller may log now (and, if so, counts this as the log).
    pub(crate) fn should_log(&self) -> bool {
        let mut last = self.last.lock().unwrap_or_else(|p| p.into_inner());
        let now = Instant::now();
        match *last {
            Some(t) if now.duration_since(t) < self.interval => false,
            _ => {
                *last = Some(now);
                true
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use ErrorClass::{Fatal, Retryable};

    use super::*;

    #[test]
    fn classify_entry_table() {
        let rows = [
            // sender fault, not listed: Fatal.
            ("InvalidParameterValue", true, Fatal),
            ("InvalidMessageContents", true, Fatal),
            ("InvalidParameter", true, Fatal),
            // receiver fault: Retryable, parked and retried by the worker.
            ("InternalError", false, Retryable),
            ("ServiceUnavailable", false, Retryable),
            // KMS and permissions: Retryable whatever the fault flag says.
            ("KMS.DisabledException", true, Retryable),
            ("KMS.NotFoundException", true, Retryable),
            ("KMS.AccessDeniedException", true, Retryable),
            ("KMS.ThrottlingException", true, Retryable),
            ("KMSDisabled", true, Retryable),
            ("KmsAccessDenied", true, Retryable),
            ("AccessDenied", true, Retryable),
            ("AuthorizationError", true, Retryable),
            // throttling and a missing target.
            ("RequestThrottled", true, Retryable),
            ("Throttling", true, Retryable),
            ("Throttled", true, Retryable),
            ("ThrottlingException", true, Retryable),
            ("AWS.SimpleQueueService.NonExistentQueue", true, Retryable),
            ("QueueDoesNotExist", true, Retryable),
            ("NotFound", true, Retryable),
            // packing bugs: Fatal even with SenderFault false.
            ("BatchEntryIdsNotDistinct", false, Fatal),
            (
                "AWS.SimpleQueueService.BatchEntryIdsNotDistinct",
                true,
                Fatal,
            ),
            ("TooManyEntriesInBatchRequest", false, Fatal),
            ("BatchRequestTooLong", false, Fatal),
            ("EmptyBatchRequest", false, Fatal),
        ];
        for (code, sender_fault, want) in rows {
            assert_eq!(
                classify_entry(code, sender_fault),
                want,
                "{code} {sender_fault}"
            );
        }
    }

    #[test]
    fn operator_fixable_codes() {
        for code in [
            "KMS.DisabledException",
            "KmsNotFound",
            "AccessDenied",
            "AuthorizationError",
        ] {
            assert!(operator_fixable(code), "{code}");
        }
        for code in ["InvalidParameterValue", "Throttling", "NotFound"] {
            assert!(!operator_fixable(code), "{code}");
        }
    }

    #[test]
    fn entry_ids_map_to_indexes() {
        assert_eq!(index_of_entry_id("0", 3), Some(0));
        assert_eq!(index_of_entry_id("2", 3), Some(2));
        assert_eq!(index_of_entry_id("3", 3), None);
        assert_eq!(index_of_entry_id("x", 3), None);
        assert_eq!(index_of_entry_id("-1", 3), None);
    }

    #[test]
    fn error_log_is_limited() {
        let limiter = ErrorLogLimiter::new(Duration::from_millis(50));
        assert!(limiter.should_log());
        assert!(!limiter.should_log());
        std::thread::sleep(Duration::from_millis(60));
        assert!(limiter.should_log());
    }
}
