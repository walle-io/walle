//! The in-sink retry of one batch request: whole-request retryable errors only, with the delivery
//! fence checked before every attempt after the first and jittered backoff between attempts.

use std::future::Future;
use std::time::Duration;

use aws_smithy_runtime_api::client::orchestrator::HttpResponse;
use aws_smithy_runtime_api::client::result::SdkError;
use aws_smithy_types::error::display::DisplayErrorContext;
use aws_smithy_types::error::metadata::ProvideErrorMetadata;
use opentelemetry::KeyValue;
use walle_core::sink::{DeliveryFence, SinkError};
use walle_telemetry::SinkRequestMetrics;

use crate::classify::{Retry, classify_sdk};

/// Backoff before retry *n*: random between zero and `BASE * 2^(n-1)`, at most `CAP` (full jitter).
const BASE: Duration = Duration::from_millis(100);
const CAP: Duration = Duration::from_secs(2);

/// Why a request produced no result.
#[derive(Debug)]
pub(crate) enum RequestError {
    /// The delivery fence became invalid before an attempt; nothing more was sent.
    Fenced,
    /// The request failed for good (or ran out of attempts).
    Failed(SinkError),
}

fn backoff(retry: u32) -> Duration {
    let ceiling = BASE
        .saturating_mul(1u32 << retry.saturating_sub(1).min(16))
        .min(CAP);
    let mut bytes = [0u8; 8];
    // Without randomness the wait is the ceiling: still a valid backoff.
    if getrandom::fill(&mut bytes).is_err() {
        return ceiling;
    }
    let fraction = (u64::from_le_bytes(bytes) >> 11) as f64 / (1u64 << 53) as f64;
    ceiling.mul_f64(fraction)
}

/// Run `f` up to `attempts` times. An attempt that fails with a retryable whole-request error
/// ([`Retry::Yes`]) is repeated after a jittered backoff, each retry counted in
/// `metrics.retries` with `sink` and the reason. Before every attempt after the first, `fence`
/// is checked: an invalid fence gives [`RequestError::Fenced`] and nothing more is sent. Any
/// other error, or the last attempt's, is [`RequestError::Failed`] with its class.
pub(crate) async fn with_retries<T, E, F, Fut>(
    attempts: u32,
    fence: Option<&dyn DeliveryFence>,
    metrics: &SinkRequestMetrics,
    sink: &'static str,
    mut f: F,
) -> Result<T, RequestError>
where
    E: ProvideErrorMetadata + std::error::Error + 'static,
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T, SdkError<E, HttpResponse>>>,
{
    let attempts = attempts.max(1);
    let mut attempt = 1;
    loop {
        if attempt > 1 && fence.is_some_and(|f| !f.is_valid()) {
            return Err(RequestError::Fenced);
        }
        let error = match f().await {
            Ok(value) => return Ok(value),
            Err(e) => e,
        };
        let (class, retry) = classify_sdk(&error);
        match retry {
            Retry::Yes(reason) if attempt < attempts => {
                metrics.retries.add(
                    1,
                    &[KeyValue::new("sink", sink), KeyValue::new("reason", reason)],
                );
                tokio::time::sleep(backoff(attempt)).await;
                attempt += 1;
            }
            _ => {
                let message = format!("{}: {}", sink, DisplayErrorContext(&error));
                let mut err = SinkError {
                    class,
                    message,
                    status: None,
                };
                if let SdkError::ServiceError(s) = &error {
                    err = err.with_status(s.raw().status().as_u16());
                }
                return Err(RequestError::Failed(err));
            }
        }
    }
}

#[cfg(all(test, feature = "sqs"))]
mod tests {
    use std::sync::atomic::{AtomicBool, Ordering};

    use aws_sdk_sqs::operation::send_message_batch::{
        SendMessageBatchError, SendMessageBatchOutput,
    };
    use walle_core::sink::ErrorClass;
    use walle_telemetry::testing::MetricsCapture;
    use wiremock::matchers::method;
    use wiremock::{Mock, MockServer, ResponseTemplate};

    use super::*;
    use crate::testing::static_sdk_config;

    // The real SDK against scripted HTTP responses (wiremock). aws-smithy-mocks would script the
    // client directly, but it turns on serde_json's `preserve_order` for the whole workspace
    // build (through the SDK's `test-util`), which `serde_json_features` forbids.

    fn json(status: u16, body: &str) -> ResponseTemplate {
        ResponseTemplate::new(status).set_body_raw(body.to_owned(), "application/x-amz-json-1.0")
    }

    fn throttle() -> ResponseTemplate {
        json(
            400,
            r#"{"__type":"com.amazonaws.sqs#RequestThrottled","message":"slow down"}"#,
        )
    }

    fn ok() -> ResponseTemplate {
        json(200, r#"{"Successful":[],"Failed":[]}"#)
    }

    async fn client(server: &MockServer) -> aws_sdk_sqs::Client {
        aws_sdk_sqs::Client::new(
            &static_sdk_config(&server.uri(), "us-east-1", "test", "test").await,
        )
    }

    #[allow(clippy::result_large_err)]
    fn send(
        client: &aws_sdk_sqs::Client,
    ) -> impl Future<
        Output = Result<SendMessageBatchOutput, SdkError<SendMessageBatchError, HttpResponse>>,
    > {
        client
            .send_message_batch()
            .queue_url("http://localhost/000000000000/q")
            .send()
    }

    async fn requests(server: &MockServer) -> usize {
        server.received_requests().await.unwrap().len()
    }

    #[tokio::test]
    async fn with_retries_retries_throttling_then_succeeds() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(throttle())
            .up_to_n_times(2)
            .with_priority(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .respond_with(ok())
            .with_priority(2)
            .mount(&server)
            .await;
        let client = client(&server).await;
        let capture = MetricsCapture::new();
        let metrics = SinkRequestMetrics::new(&capture.meter());
        let out = with_retries(3, None, &metrics, "sqs", || send(&client)).await;
        assert!(out.is_ok(), "{out:?}");
        assert_eq!(requests(&server).await, 3);
        let snapshot = capture.collect().await;
        assert_eq!(
            snapshot.counter(
                "walle.sink.request.retries",
                &[("sink", "sqs"), ("reason", "throttled")]
            ),
            Some(2.0)
        );
    }

    #[tokio::test]
    async fn with_retries_gives_up_after_max_attempts() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(throttle())
            .mount(&server)
            .await;
        let client = client(&server).await;
        let metrics = SinkRequestMetrics::new(&MetricsCapture::new().meter());
        let out = with_retries(2, None, &metrics, "sqs", || send(&client)).await;
        let Err(RequestError::Failed(e)) = out else {
            panic!("{out:?}")
        };
        assert_eq!(e.class, ErrorClass::Retryable);
        assert_eq!(e.status, Some(400));
        assert_eq!(requests(&server).await, 2);
    }

    struct Flag(AtomicBool);
    impl DeliveryFence for Flag {
        fn is_valid(&self) -> bool {
            self.0.load(Ordering::SeqCst)
        }
    }

    #[tokio::test]
    async fn with_retries_checks_fence_before_each_attempt() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(throttle())
            .mount(&server)
            .await;
        let client = client(&server).await;
        let metrics = SinkRequestMetrics::new(&MetricsCapture::new().meter());
        let fence = Flag(AtomicBool::new(true));
        let out = with_retries(3, Some(&fence), &metrics, "sqs", || {
            // The fence turns invalid as attempt 1 is sent.
            fence.0.store(false, Ordering::SeqCst);
            send(&client)
        })
        .await;
        assert!(matches!(out, Err(RequestError::Fenced)), "{out:?}");
        assert_eq!(requests(&server).await, 1, "attempt 2 is never sent");
    }

    #[tokio::test]
    async fn with_retries_stops_on_non_retryable() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(json(
                400,
                r#"{"__type":"com.amazonaws.sqs#KmsAccessDenied","message":"no"}"#,
            ))
            .mount(&server)
            .await;
        let client = client(&server).await;
        let metrics = SinkRequestMetrics::new(&MetricsCapture::new().meter());
        let out = with_retries(5, None, &metrics, "sqs", || send(&client)).await;
        let Err(RequestError::Failed(e)) = out else {
            panic!("{out:?}")
        };
        assert_eq!(e.class, ErrorClass::Retryable);
        assert_eq!(
            requests(&server).await,
            1,
            "an operator-fixable error is not retried in-sink"
        );
    }

    #[test]
    fn backoff_stays_within_the_ceiling() {
        for retry in 1..=8u32 {
            let ceiling = BASE.saturating_mul(1 << (retry - 1)).min(CAP);
            for _ in 0..50 {
                assert!(backoff(retry) <= ceiling);
            }
        }
        assert!(backoff(30) <= CAP);
    }
}
