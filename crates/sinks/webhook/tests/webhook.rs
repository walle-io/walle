use std::time::Duration;

use serde_json::json;
use walle_core::Change;
use walle_core::sink::{ErrorClass, Sink, SinkFactory};
use walle_sink_webhook::{WebhookConfig, WebhookSink, WebhookSinkFactory};
use walle_testkit::sink_conformance::{run_all, sample_changes};
use wiremock::matchers::method;
use wiremock::{Mock, MockServer, ResponseTemplate};

fn config(server: &MockServer) -> WebhookConfig {
    serde_json::from_value(json!({ "url": server.uri() })).unwrap()
}

async fn server_with(status: u16) -> MockServer {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(status))
        .mount(&server)
        .await;
    server
}

#[tokio::test]
async fn conformance() {
    let server = server_with(200).await;
    let sink = WebhookSink::new(config(&server)).unwrap();
    run_all(&sink, WebhookSinkFactory.capabilities(), sample_changes()).await;
}

#[tokio::test]
async fn posts_changes_json() {
    let server = server_with(200).await;
    let sink = WebhookSink::new(config(&server)).unwrap();
    let batch = sample_changes();
    let outcome = sink.deliver(&batch).await;
    assert!(outcome.iter().all(Result::is_ok), "{outcome:?}");

    let requests = server.received_requests().await.unwrap();
    assert_eq!(requests.len(), 1);
    let req = &requests[0];
    assert_eq!(req.headers["content-type"], "application/json");
    let body: serde_json::Value = serde_json::from_slice(&req.body).unwrap();
    // Each element is the change's own fields plus its hex idempotency key.
    let changes: Vec<Change> = serde_json::from_value(body["changes"].clone()).unwrap();
    assert_eq!(changes.len(), batch.len());
    for (element, expected) in body["changes"].as_array().unwrap().iter().zip(&batch) {
        let hex: String = expected
            .idempotency_key()
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect();
        assert_eq!(element["idempotency_key"], hex.as_str());
    }
    for (got, expected) in changes.iter().zip(&batch) {
        // NaN != NaN, so compare the stable identity instead of the whole row.
        assert_eq!(got.idempotency_key(), expected.idempotency_key());
        assert_eq!(got.table, expected.table);
    }
}

#[tokio::test]
async fn idempotency_key_stable_across_retries() {
    let server = server_with(200).await;
    let sink = WebhookSink::new(config(&server)).unwrap();
    let batch = sample_changes();
    sink.deliver(&batch).await;
    sink.deliver(&batch).await;
    sink.deliver(&batch[..1]).await;

    let requests = server.received_requests().await.unwrap();
    let key = |i: usize| {
        requests[i].headers["idempotency-key"]
            .to_str()
            .unwrap()
            .to_owned()
    };
    assert_eq!(key(0), key(1));
    assert_ne!(key(0), key(2));
    assert_eq!(key(0).len(), 64);
    assert!(
        key(0)
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    );

    let mut hasher = blake3::Hasher::new();
    for c in &batch {
        hasher.update(&c.idempotency_key());
    }
    assert_eq!(key(0), hasher.finalize().to_hex().to_string());
}

#[tokio::test]
async fn status_classification() {
    let table: [(u16, Option<ErrorClass>); 6] = [
        (200, None),
        (204, None),
        (400, Some(ErrorClass::Fatal)),
        (408, Some(ErrorClass::Retryable)),
        (429, Some(ErrorClass::Retryable)),
        (503, Some(ErrorClass::Retryable)),
    ];
    let batch = sample_changes();
    for (status, expected) in table {
        let server = server_with(status).await;
        let sink = WebhookSink::new(config(&server)).unwrap();
        let outcome = sink.deliver(&batch).await;
        assert_eq!(outcome.len(), batch.len());
        for r in &outcome {
            match (expected, r) {
                (None, Ok(())) => {}
                (Some(class), Err(e)) => {
                    assert_eq!(e.class, class, "status {status}");
                    assert!(e.message.contains(&status.to_string()), "{}", e.message);
                }
                other => panic!("status {status}: unexpected {other:?}"),
            }
        }
    }
}

#[tokio::test]
async fn fatal_message_carries_truncated_body() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(422).set_body_string("x".repeat(2000)))
        .mount(&server)
        .await;
    let sink = WebhookSink::new(config(&server)).unwrap();
    let outcome = sink.deliver(&sample_changes()[..1]).await;
    let msg = &outcome[0].as_ref().unwrap_err().message;
    assert!(msg.contains("422"));
    assert_eq!(msg.matches('x').count(), 512);
}

#[tokio::test]
async fn timeout_is_retryable() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200).set_delay(Duration::from_millis(500)))
        .mount(&server)
        .await;
    let mut cfg = config(&server);
    cfg.timeout_ms = 100;
    let sink = WebhookSink::new(cfg).unwrap();
    let outcome = sink.deliver(&sample_changes()).await;
    assert!(
        outcome
            .iter()
            .all(|r| r.as_ref().unwrap_err().class == ErrorClass::Retryable)
    );
}

#[tokio::test]
async fn connect_error_is_retryable() {
    // A port that was just free and has no listener: connecting is refused.
    let port = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let cfg: WebhookConfig =
        serde_json::from_value(json!({ "url": format!("http://127.0.0.1:{port}") })).unwrap();
    let sink = WebhookSink::new(cfg).unwrap();
    let outcome = sink.deliver(&sample_changes()[..1]).await;
    let e = outcome[0].as_ref().unwrap_err();
    assert_eq!(e.class, ErrorClass::Retryable, "{}", e.message);
}

#[tokio::test]
async fn custom_headers_sent() {
    let server = server_with(200).await;
    let cfg: WebhookConfig = serde_json::from_value(
        json!({ "url": server.uri(), "headers": { "authorization": "Bearer t", "x-env": "test" } }),
    )
    .unwrap();
    let sink = WebhookSink::new(cfg).unwrap();
    sink.deliver(&sample_changes()[..1]).await;
    let requests = server.received_requests().await.unwrap();
    assert_eq!(requests[0].headers["authorization"], "Bearer t");
    assert_eq!(requests[0].headers["x-env"], "test");
}

#[test]
fn unknown_config_key_rejected() {
    let err = WebhookSinkFactory
        .build(json!({ "url": "http://localhost:1", "bogus": 1 }))
        .err()
        .expect("error");
    assert_eq!(err.class, ErrorClass::Fatal);
}

#[test]
fn zero_timeout_is_rejected() {
    let err = WebhookSinkFactory
        .build(json!({ "url": "http://localhost:9/hook", "timeout_ms": 0 }))
        .err()
        .expect("timeout_ms 0 accepted");
    assert_eq!(err.class, ErrorClass::Fatal);
    assert!(err.message.contains("timeout_ms"), "{}", err.message);
}

#[test]
fn invalid_config_is_fatal() {
    let f = WebhookSinkFactory;
    assert_eq!(f.kind(), "webhook");
    for bad in [
        json!({ "url": "not a url" }),
        json!({ "url": "ftp://example.com" }),
        json!({}),
        json!({ "url": "http://x", "headers": { "bad name": "v" } }),
        json!({ "url": "http://x", "timeout_ms": 0 }),
    ] {
        let err = f
            .build(bad.clone())
            .err()
            .unwrap_or_else(|| panic!("{bad} accepted"));
        assert_eq!(err.class, ErrorClass::Fatal);
    }
    assert!(f.build(json!({ "url": "http://localhost:9/hook" })).is_ok());
}

#[tokio::test]
async fn empty_batch_sends_nothing() {
    let server = server_with(200).await;
    let sink = WebhookSink::new(config(&server)).unwrap();
    assert!(sink.deliver(&[]).await.is_empty());
    assert!(server.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
async fn redirects_are_fatal_and_not_followed() {
    for status in [301u16, 302, 307] {
        let target = server_with(200).await;
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(
                ResponseTemplate::new(status).insert_header("location", target.uri().as_str()),
            )
            .mount(&server)
            .await;
        let sink = WebhookSink::new(config(&server)).unwrap();
        let outcome = sink.deliver(&sample_changes()).await;
        for r in &outcome {
            let e = r.as_ref().unwrap_err();
            assert_eq!(e.class, ErrorClass::Fatal, "status {status}");
            assert!(e.message.contains(&status.to_string()), "{}", e.message);
        }
        assert!(
            target.received_requests().await.unwrap().is_empty(),
            "redirect to {status} target was followed"
        );
    }
}

#[tokio::test]
async fn request_errors_do_not_leak_the_url() {
    // Nothing listens on port 1, so the request fails to connect.
    let sink = WebhookSink::new(
        serde_json::from_value(json!({ "url": "http://127.0.0.1:1/hook/s3cr3tpath?token=secret" }))
            .unwrap(),
    )
    .unwrap();
    let outcome = sink.deliver(&sample_changes()).await;
    let err = outcome[0].as_ref().expect_err("connect fails");
    assert_eq!(err.class, ErrorClass::Retryable);
    for secret in ["secret", "s3cr3tpath"] {
        assert!(!err.message.contains(secret), "{}", err.message);
    }
}
