//! Tokens and the trusted proxy together (D6, D8), through the shipped router, with the TCP peer
//! chosen per request.

use std::net::SocketAddr;

use axum::Router;
use axum::body::Body;
use axum::extract::ConnectInfo;
use axum::http::{Request, StatusCode};
use opentelemetry::metrics::MeterProvider as _;
use tower::ServiceExt as _;
use walle_api::catalog::Catalog;
use walle_api::config::ApiConfig;
use walle_api::state::{ApiState, InstanceInfo};

const TRUSTED: &str = "10.1.2.3:4000";
const UNTRUSTED: &str = "8.8.8.8:4000";

/// The shipped router with `methods: [tokens, proxy]`, and a valid `admin` token.
fn app() -> (Router, String) {
    let (token, hash) = walle_api::auth::tokens::generate("ci-bot").unwrap();
    let yaml = format!(
        "listen: \"0.0.0.0:8464\"
auth:
  methods: [tokens, proxy]
  tokens: [{{ id: ci-bot, hash: \"{hash}\", role: admin }}]
  proxy: {{ trusted_cidrs: [\"10.0.0.0/8\"] }}
  group_roles: {{ walle-admins: admin }}
"
    );
    let config: ApiConfig = serde_saphyr::from_str(&yaml).unwrap();
    config.validate().unwrap();
    let state = ApiState::new(
        &config,
        Catalog::new(Vec::new(), Vec::new(), b"{}"),
        InstanceInfo::new("test", vec!["api".into()]),
        opentelemetry::metrics::noop::NoopMeterProvider::new().meter("walle"),
        walle_api::state::Stores::memory(),
    )
    .unwrap();
    let router = walle_api::trace::layers(
        walle_api::openapi::router(state.clone()),
        &state.meter,
        &state.sensitive_headers,
    );
    (router, token)
}

async fn call(
    app: &Router,
    peer: &str,
    path: &str,
    headers: &[(&str, &str)],
) -> (StatusCode, serde_json::Value) {
    let mut request = Request::builder().uri(path);
    for (name, value) in headers {
        request = request.header(*name, *value);
    }
    let mut request = request.body(Body::empty()).unwrap();
    let peer: SocketAddr = peer.parse().unwrap();
    request.extensions_mut().insert(ConnectInfo(peer));
    let response = app.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let body = axum::body::to_bytes(response.into_body(), 64 * 1024)
        .await
        .unwrap();
    (status, serde_json::from_slice(&body).unwrap())
}

#[tokio::test]
async fn chain_tokens_then_proxy() {
    let (app, token) = app();
    let bearer = format!("Bearer {token}");
    let me = "/api/v1/me";

    let (status, body) = call(&app, UNTRUSTED, me, &[("authorization", &bearer)]).await;
    assert_eq!(status, 200, "a valid token from any peer: {body}");
    assert_eq!(body["subject"], "token:ci-bot");

    let forged = [
        ("authorization", bearer.as_str()),
        ("x-forwarded-user", "alice"),
    ];
    let (status, body) = call(&app, UNTRUSTED, me, &forged).await;
    assert_eq!(
        status, 401,
        "a forged user header beside a valid token: {body}"
    );

    let (status, body) = call(
        &app,
        TRUSTED,
        me,
        &[
            ("x-forwarded-user", "alice"),
            ("x-forwarded-groups", "staff, walle-admins"),
        ],
    )
    .await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["subject"], "proxy:alice");
    assert_eq!(body["kind"], "proxy");
    assert_eq!(body["role"], "admin");
    assert_eq!(body["groups"], serde_json::json!(["staff", "walle-admins"]));

    // Authenticated, but no group maps to a role.
    let unmapped = [("x-forwarded-user", "bob"), ("x-forwarded-groups", "staff")];
    for path in [me, "/api/v1/openapi.json", "/api/v1/pipelines"] {
        let (status, body) = call(&app, TRUSTED, path, &unmapped).await;
        assert_eq!(status, 403, "{path}: {body}");
    }

    // A foreign credential stops the chain at tokens; it is never passed on to the proxy.
    let basic = [
        ("x-forwarded-user", "alice"),
        ("x-forwarded-groups", "walle-admins"),
        ("authorization", "Basic x"),
    ];
    let (status, body) = call(&app, TRUSTED, me, &basic).await;
    assert_eq!(status, 401, "{body}");

    // From a trusted peer with both, tokens comes first in the list and wins.
    let both = [
        ("authorization", bearer.as_str()),
        ("x-forwarded-user", "alice"),
    ];
    let (status, body) = call(&app, TRUSTED, me, &both).await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["subject"], "token:ci-bot");
}
