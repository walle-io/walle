//! Every route has exactly one action in `ROUTES`, and none answers without authentication.

use std::collections::BTreeSet;
use std::net::SocketAddr;
use std::sync::Arc;

use axum::http::request::Parts;
use walle_api::auth::{AuthChain, AuthOutcome, Authenticator, Principal, PrincipalKind};
use walle_api::authz::ROUTES;
use walle_api::state::ApiState;

const METHODS: &[&str] = &[
    "get", "put", "post", "delete", "options", "head", "patch", "trace",
];

#[test]
fn every_route_has_an_action() {
    let document = serde_json::to_value(walle_api::openapi::document()).unwrap();
    let mut documented = BTreeSet::new();
    for (path, item) in document["paths"].as_object().unwrap() {
        for method in METHODS {
            if item.get(*method).is_some() {
                documented.insert((method.to_uppercase(), path.clone()));
            }
        }
    }
    assert!(!documented.is_empty());
    for (method, path) in &documented {
        let entries = ROUTES
            .iter()
            .filter(|(m, p, _)| m == method && p == path)
            .count();
        assert_eq!(entries, 1, "{method} {path} needs exactly one ROUTES entry");
    }
    for (method, path, action) in ROUTES {
        assert!(
            documented.contains(&(method.to_string(), path.to_string())),
            "ROUTES has {method} {path} ({action}), which is not in the document"
        );
    }
}

/// Finds no credentials in any request.
struct Absent;

#[async_trait::async_trait]
impl Authenticator for Absent {
    fn name(&self) -> &'static str {
        "absent"
    }

    async fn authenticate(&self, _parts: &Parts, _peer: SocketAddr) -> AuthOutcome {
        AuthOutcome::NotPresent
    }
}

/// `/api/v1/pipelines/{pipeline}` with each parameter replaced by a value.
fn concrete(template: &str) -> String {
    let mut path = String::new();
    let mut rest = template;
    while let Some(start) = rest.find('{') {
        let end = rest[start..].find('}').unwrap() + start;
        path.push_str(&rest[..start]);
        path.push('x');
        rest = &rest[end + 1..];
    }
    path + rest
}

#[tokio::test]
async fn unauthenticated_request_is_401() {
    let client = reqwest::Client::new();
    for (method, path, _) in ROUTES {
        // A fresh state per route: one peer's failures would hit the auth-failure limit
        // (10 per minute) once there are more than 10 routes.
        let mut state = ApiState::for_tests();
        state.auth = Arc::new(AuthChain::new(vec![Arc::new(Absent)]));
        let bound = walle_api::server::bind("127.0.0.1:0".parse().unwrap())
            .await
            .unwrap();
        let server = walle_api::server::serve(bound, state);
        let url = format!("http://{}{}", server.addr(), concrete(path));
        let response = client
            .request(method.parse().unwrap(), &url)
            // Unsafe methods pass the request guard, which runs first.
            .header("content-type", "application/json")
            .body("{}")
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 401, "{method} {path}");
        assert_eq!(
            response.headers()["www-authenticate"],
            "Bearer realm=\"walle\"",
            "{method} {path}"
        );
        assert_eq!(
            response.headers()["content-type"],
            "application/problem+json",
            "{method} {path}"
        );
        server.stop().await;
    }
}

/// Authenticates every request as a principal with no role.
struct NoRole;

#[async_trait::async_trait]
impl Authenticator for NoRole {
    fn name(&self) -> &'static str {
        "no_role"
    }

    async fn authenticate(&self, _parts: &Parts, _peer: SocketAddr) -> AuthOutcome {
        AuthOutcome::Authenticated(Principal {
            subject: "someone".into(),
            kind: PrincipalKind::Proxy,
            role: None,
            permissions: BTreeSet::new(),
            groups: vec!["unmapped".into()],
            session: None,
        })
    }
}

#[tokio::test]
async fn me_is_the_principal_and_no_role_is_403() {
    let bound = walle_api::server::bind("127.0.0.1:0".parse().unwrap())
        .await
        .unwrap();
    let server = walle_api::server::serve(bound, ApiState::for_tests());
    let me: serde_json::Value = reqwest::get(format!("http://{}/api/v1/me", server.addr()))
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        me,
        serde_json::json!({
            "subject": "anonymous",
            "kind": "anonymous",
            "role": "admin",
            "permissions": ["data:read"],
            "groups": [],
        })
    );
    server.stop().await;

    let mut state = ApiState::for_tests();
    state.auth = Arc::new(AuthChain::new(vec![Arc::new(NoRole)]));
    let bound = walle_api::server::bind("127.0.0.1:0".parse().unwrap())
        .await
        .unwrap();
    let server = walle_api::server::serve(bound, state);
    let response = reqwest::get(format!("http://{}/api/v1/me", server.addr()))
        .await
        .unwrap();
    assert_eq!(response.status(), 403);
    let body: serde_json::Value = response.json().await.unwrap();
    let detail = body["detail"].as_str().unwrap();
    assert!(detail.contains("read_meta"), "{body}");
    assert!(detail.contains("no role"), "{body}");
    server.stop().await;
}

/// Never finishes authenticating.
struct Stuck;

#[async_trait::async_trait]
impl Authenticator for Stuck {
    fn name(&self) -> &'static str {
        "stuck"
    }

    async fn authenticate(&self, _parts: &Parts, _peer: SocketAddr) -> AuthOutcome {
        std::future::pending().await
    }
}

#[tokio::test]
async fn stuck_authentication_is_503() {
    let mut state = ApiState::for_tests();
    state.auth = Arc::new(
        AuthChain::new(vec![Arc::new(Stuck)]).with_timeout(std::time::Duration::from_millis(50)),
    );
    let bound = walle_api::server::bind("127.0.0.1:0".parse().unwrap())
        .await
        .unwrap();
    let server = walle_api::server::serve(bound, state);
    let response = reqwest::get(format!("http://{}/api/v1/me", server.addr()))
        .await
        .unwrap();
    assert_eq!(response.status(), 503);
    assert_eq!(
        response.headers()["content-type"],
        "application/problem+json"
    );
    server.stop().await;
}

#[tokio::test]
async fn configured_tokens_authenticate_the_shipped_router() {
    use opentelemetry::metrics::MeterProvider as _;
    let (token, hash) = walle_api::auth::tokens::generate("ci-bot").unwrap();
    let yaml = format!(
        "auth: {{ methods: [tokens], tokens: [{{ id: ci-bot, hash: \"{hash}\", role: operator }}] }}"
    );
    let config: walle_api::config::ApiConfig = serde_saphyr::from_str(&yaml).unwrap();
    config.validate().unwrap();
    let state = ApiState::new(
        &config,
        walle_api::catalog::Catalog::new(Vec::new(), Vec::new(), b"{}"),
        walle_api::state::InstanceInfo::new("test", vec!["api".into()]),
        opentelemetry::metrics::noop::NoopMeterProvider::new().meter("walle"),
        walle_api::state::Stores::memory(),
    )
    .unwrap();
    assert_eq!(state.auth.names(), ["tokens"]);
    let bound = walle_api::server::bind("127.0.0.1:0".parse().unwrap())
        .await
        .unwrap();
    let server = walle_api::server::serve(bound, state);
    let url = format!("http://{}/api/v1/me", server.addr());
    let client = reqwest::Client::new();

    let me: serde_json::Value = client
        .get(&url)
        .bearer_auth(&token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        me,
        serde_json::json!({
            "subject": "token:ci-bot",
            "kind": "token",
            "role": "operator",
            "permissions": [],
            "groups": [],
        })
    );
    for request in [
        client.get(&url),
        client.get(&url).bearer_auth(format!("{token}x")),
    ] {
        let response = request.send().await.unwrap();
        assert_eq!(response.status(), 401);
        assert_eq!(
            response.headers()["www-authenticate"],
            "Bearer realm=\"walle\""
        );
    }
    server.stop().await;
}
