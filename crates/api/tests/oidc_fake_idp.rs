//! OIDC sign-in (D10, D12–D16) against a fake identity provider: wiremock serves discovery, the
//! signing keys and the token endpoint, and ID tokens are signed with the committed test-only
//! keys in `tests/fixtures`. The app is the shipped one, with the in-memory session store.

mod common;

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::body::Body;
use axum::extract::ConnectInfo;
use axum::http::{HeaderMap, Method, Request, StatusCode};
use chrono::Utc;
use openidconnect::core::{CoreGenderClaim, CoreJwsSigningAlgorithm, CoreRsaPrivateSigningKey};
use openidconnect::{
    Audience, EndUserEmail, IssuerUrl, JsonWebKeyId, Nonce, PkceCodeChallenge, PkceCodeVerifier,
    PrivateSigningKey as _, StandardClaims, SubjectIdentifier,
};
use opentelemetry::metrics::{Meter, MeterProvider as _};
use tower::ServiceExt as _;
use tower_sessions_memory_store::MemoryStore;
use walle_api::config::ApiConfig;
use walle_api::oidc::claims::ExtraClaims;
use walle_api::oidc::{IdToken, IdTokenClaims};
use walle_api::state::{ApiState, InstanceInfo, Stores};
use walle_core::audit::{AuditEvent, AuditFilter, AuditResult, AuditStore};
use walle_testkit::MemoryAudit;
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

const PEER: &str = "127.0.0.1:4100";
const KEY_B64: &str =
    "KioqKioqKioqKioqKioqKioqKioqKioqKioqKioqKioqKioqKioqKioqKioqKioqKioqKioqKioqKioqKioqKioqKg==";
const REDIRECT: &str = "http://127.0.0.1:8464/auth/callback";
const CLIENT_SECRET: &str = "test-client-secret";

/// A committed test-only key, without its header comment.
fn fixture_key(name: &str, kid: &str) -> CoreRsaPrivateSigningKey {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures")
        .join(name);
    let text = std::fs::read_to_string(path).unwrap();
    let pem: String = text
        .lines()
        .skip_while(|line| !line.starts_with("-----BEGIN"))
        .map(|line| format!("{line}\n"))
        .collect();
    CoreRsaPrivateSigningKey::from_pem(&pem, Some(JsonWebKeyId::new(kid.into()))).unwrap()
}

fn key_1() -> CoreRsaPrivateSigningKey {
    fixture_key("oidc-test-rsa.pem", "key-1")
}

fn key_2() -> CoreRsaPrivateSigningKey {
    fixture_key("oidc-test-rsa-rotated.pem", "key-2")
}

/// The JWKS of `keys`.
fn jwks(keys: &[&CoreRsaPrivateSigningKey]) -> serde_json::Value {
    let keys: Vec<_> = keys.iter().map(|key| key.as_verification_key()).collect();
    serde_json::json!({ "keys": keys })
}

/// The fake provider.
struct Idp {
    server: MockServer,
}

impl Idp {
    async fn start() -> Self {
        Self {
            server: MockServer::start().await,
        }
    }

    fn issuer(&self) -> String {
        self.server.uri()
    }

    fn discovery(&self, end_session: bool) -> serde_json::Value {
        let uri = self.issuer();
        let mut doc = serde_json::json!({
            "issuer": uri,
            "authorization_endpoint": format!("{uri}/authorize"),
            "token_endpoint": format!("{uri}/token"),
            "jwks_uri": format!("{uri}/keys"),
            "response_types_supported": ["code"],
            "subject_types_supported": ["public"],
            "id_token_signing_alg_values_supported": ["RS256"],
            "code_challenge_methods_supported": ["S256"],
        });
        if end_session {
            doc["end_session_endpoint"] = format!("{uri}/logout").into();
        }
        doc
    }

    /// Discovery (with an `end_session_endpoint` when `end_session`) and `keys` as the JWKS.
    async fn serve(&self, end_session: bool, keys: &[&CoreRsaPrivateSigningKey]) {
        Mock::given(method("GET"))
            .and(path("/.well-known/openid-configuration"))
            .respond_with(ResponseTemplate::new(200).set_body_json(self.discovery(end_session)))
            .mount(&self.server)
            .await;
        self.serve_keys(keys).await;
    }

    async fn serve_keys(&self, keys: &[&CoreRsaPrivateSigningKey]) {
        Mock::given(method("GET"))
            .and(path("/keys"))
            .respond_with(ResponseTemplate::new(200).set_body_json(jwks(keys)))
            .mount(&self.server)
            .await;
    }

    /// The token endpoint answers the next exchange with `id_token`.
    async fn token(&self, id_token: &str) {
        Mock::given(method("POST"))
            .and(path("/token"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "access_token": "test-access-token",
                "token_type": "Bearer",
                "expires_in": 300,
                "id_token": id_token,
            })))
            .up_to_n_times(1)
            .mount(&self.server)
            .await;
    }

    async fn requests(&self, at: &str) -> Vec<wiremock::Request> {
        self.server
            .received_requests()
            .await
            .unwrap_or_default()
            .into_iter()
            .filter(|r| r.url.path() == at)
            .collect()
    }

    /// An ID token for `email` in `groups`, issued by this provider for `walle`, with `nonce`,
    /// signed with `key`.
    fn id_token(
        &self,
        key: &CoreRsaPrivateSigningKey,
        email: &str,
        groups: &[&str],
        nonce: &str,
    ) -> String {
        self.id_token_issued(key, email, groups, nonce, Utc::now())
    }

    /// [`Idp::id_token`] with `iat` at `issued`.
    fn id_token_issued(
        &self,
        key: &CoreRsaPrivateSigningKey,
        email: &str,
        groups: &[&str],
        nonce: &str,
        issued: chrono::DateTime<Utc>,
    ) -> String {
        let mut extra = serde_json::Map::new();
        extra.insert("groups".into(), serde_json::json!(groups));
        let claims = IdTokenClaims::new(
            IssuerUrl::new(self.issuer()).unwrap(),
            vec![Audience::new("walle".into())],
            issued.max(Utc::now()) + chrono::Duration::minutes(5),
            issued,
            StandardClaims::<CoreGenderClaim>::new(SubjectIdentifier::new(format!("sub-{email}")))
                .set_email(Some(EndUserEmail::new(email.into()))),
            ExtraClaims { claims: extra },
        )
        .set_nonce(Some(Nonce::new(nonce.into())));
        IdToken::new(
            claims,
            key,
            CoreJwsSigningAlgorithm::RsaSsaPkcs1V15Sha256,
            None,
            None,
        )
        .unwrap()
        .to_string()
    }
}

struct Reply {
    status: StatusCode,
    headers: HeaderMap,
    text: String,
}

impl Reply {
    fn json(&self) -> serde_json::Value {
        serde_json::from_str(&self.text).unwrap_or(serde_json::Value::Null)
    }

    fn set_cookies(&self) -> Vec<String> {
        self.headers
            .get_all("set-cookie")
            .iter()
            .map(|v| v.to_str().unwrap().to_owned())
            .collect()
    }

    /// `name=value` of the `Set-Cookie` named `name`.
    /// Asserts that this is the meta-refresh landing page to `to`, never cached, with the
    /// landing CSP.
    fn assert_landing(&self, to: &str) {
        assert_eq!(
            self.headers["content-type"], "text/html; charset=utf-8",
            "{}",
            self.text
        );
        assert!(
            self.text.contains(&format!(
                r#"<meta http-equiv="refresh" content="0;url={to}">"#
            )),
            "{}",
            self.text
        );
        assert_eq!(self.headers["cache-control"], "no-store");
        assert_eq!(
            self.headers["content-security-policy"],
            "default-src 'none'; frame-ancestors 'none'"
        );
    }

    fn cookie(&self, name: &str) -> Option<String> {
        self.set_cookies()
            .into_iter()
            .find(|c| c.starts_with(&format!("{name}=")))
            .map(|c| c.split(';').next().unwrap().to_owned())
    }

    fn location(&self) -> url::Url {
        url::Url::parse(self.headers["location"].to_str().unwrap()).unwrap()
    }
}

struct App {
    router: Router,
    state: ApiState,
    audit: Arc<dyn AuditStore>,
}

/// The api config against `idp`, with `extra` keys under `api.auth.oidc`.
fn yaml(idp: &Idp, oidc_extra: &str, top_extra: &str) -> String {
    format!(
        "listen: \"127.0.0.1:8464\"
auth:
  methods: [oidc]
  oidc: {{ issuer: \"{}\", client_id: walle, client_secret: {CLIENT_SECRET}, redirect_url: \"{REDIRECT}\", scopes: [groups]{oidc_extra} }}
  group_roles: {{ walle-operators: operator }}
session: {{ key: \"{KEY_B64}\" }}
{top_extra}",
        idp.issuer()
    )
}

fn noop_meter() -> Meter {
    opentelemetry::metrics::noop::NoopMeterProvider::new().meter("walle")
}

fn app(yaml: &str, meter: Meter) -> App {
    let config: ApiConfig = serde_saphyr::from_str(yaml).unwrap();
    config.validate().unwrap();
    let audit: Arc<dyn AuditStore> = Arc::new(MemoryAudit::new());
    let state = ApiState::new(
        &config,
        common::catalog(),
        InstanceInfo::new("test", vec!["api".into()]),
        meter,
        Stores {
            audit: audit.clone(),
            sessions: Some(Arc::new(MemoryStore::default())),
            ..Stores::memory()
        },
    )
    .unwrap();
    let router = walle_api::trace::layers(
        walle_api::app::router(state.clone()),
        &state.meter,
        &state.sensitive_headers,
    );
    App {
        router,
        state,
        audit,
    }
}

impl App {
    /// This app with the callback's provider deadline at `deadline`.
    fn with_callback_deadline(self, deadline: Duration) -> App {
        let mut oidc = (**self.state.oidc.as_ref().unwrap()).clone();
        oidc.callback_deadline = deadline;
        let state = ApiState {
            oidc: Some(Arc::new(oidc)),
            ..self.state
        };
        let router = walle_api::trace::layers(
            walle_api::app::router(state.clone()),
            &state.meter,
            &state.sensitive_headers,
        );
        App {
            router,
            state,
            audit: self.audit,
        }
    }
}

impl App {
    /// This app with `audit` as its audit store.
    fn with_audit(self, audit: Arc<dyn AuditStore>) -> App {
        let state = ApiState {
            audit: Arc::clone(&audit),
            ..self.state
        };
        let router = walle_api::trace::layers(
            walle_api::app::router(state.clone()),
            &state.meter,
            &state.sensitive_headers,
        );
        App {
            router,
            state,
            audit,
        }
    }
}

/// An audit store whose `begin` always fails.
struct FailingAudit(MemoryAudit);

#[async_trait::async_trait]
impl AuditStore for FailingAudit {
    async fn begin(
        &self,
        _: walle_core::audit::NewAuditEvent,
    ) -> Result<i64, walle_core::audit::AuditError> {
        Err(walle_core::audit::AuditError::Backend(
            "system DB unavailable".into(),
        ))
    }
    async fn finish(
        &self,
        id: i64,
        result: AuditResult,
        status: u16,
        detail: Option<&str>,
    ) -> Result<(), walle_core::audit::AuditError> {
        self.0.finish(id, result, status, detail).await
    }
    async fn record_denied(
        &self,
        e: walle_core::audit::NewAuditEvent,
        detail: &str,
    ) -> Result<i64, walle_core::audit::AuditError> {
        self.0.record_denied(e, detail).await
    }
    async fn list(&self, f: AuditFilter) -> Result<Vec<AuditEvent>, walle_core::audit::AuditError> {
        self.0.list(f).await
    }
    async fn prune(&self, before: i64) -> Result<u64, walle_core::audit::AuditError> {
        self.0.prune(before).await
    }
}

/// A started flow: the flow cookie and what the authorization URL carried.
struct Flow {
    cookie: String,
    state: String,
    nonce: String,
    challenge: String,
}

impl App {
    async fn send(
        &self,
        method: Method,
        uri: &str,
        headers: &[(&str, &str)],
        body: Option<&str>,
    ) -> Reply {
        let mut request = Request::builder().method(method).uri(uri);
        for (name, value) in headers {
            request = request.header(*name, *value);
        }
        if body.is_some() {
            request = request.header("content-type", "application/json");
        }
        let mut request = request
            .body(body.map_or_else(Body::empty, |b| Body::from(b.to_owned())))
            .unwrap();
        let peer: SocketAddr = PEER.parse().unwrap();
        request.extensions_mut().insert(ConnectInfo(peer));
        let response = self.router.clone().oneshot(request).await.unwrap();
        let status = response.status();
        let headers = response.headers().clone();
        let bytes = axum::body::to_bytes(response.into_body(), 1 << 20)
            .await
            .unwrap();
        Reply {
            status,
            headers,
            text: String::from_utf8_lossy(&bytes).into_owned(),
        }
    }

    async fn get(&self, uri: &str, cookie: Option<&str>) -> Reply {
        let headers: Vec<(&str, &str)> = cookie.map(|c| ("cookie", c)).into_iter().collect();
        self.send(Method::GET, uri, &headers, None).await
    }

    /// Waits until the provider is discovered.
    async fn discovered(&self) {
        let provider = &self.state.oidc.as_ref().expect("oidc on").provider;
        for _ in 0..500 {
            if provider.current().is_some() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("the provider was never discovered");
    }

    async fn login(&self, return_to: &str) -> Flow {
        let reply = self
            .get(&format!("/auth/login?return_to={return_to}"), None)
            .await;
        assert_eq!(reply.status, 302, "{}", reply.text);
        let location = reply.location();
        let query: HashMap<String, String> = location.query_pairs().into_owned().collect();
        Flow {
            cookie: reply.cookie("walle_oidc").expect("a flow cookie"),
            state: query["state"].clone(),
            nonce: query["nonce"].clone(),
            challenge: query["code_challenge"].clone(),
        }
    }

    async fn callback(&self, flow: &Flow, state: &str) -> Reply {
        self.get(
            &format!("/auth/callback?code=the-code&state={state}"),
            Some(&flow.cookie),
        )
        .await
    }

    /// Signs in as `email` in `groups` through `idp`, signing with `key`.
    async fn sign_in(
        &self,
        idp: &Idp,
        key: &CoreRsaPrivateSigningKey,
        email: &str,
        groups: &[&str],
    ) -> (Flow, String, Reply) {
        let flow = self.login("/pipelines/a").await;
        let id_token = idp.id_token(key, email, groups, &flow.nonce);
        idp.token(&id_token).await;
        let reply = self.callback(&flow, &flow.state.clone()).await;
        (flow, id_token, reply)
    }

    async fn audit_rows(&self) -> Vec<AuditEvent> {
        // Newest first from the store; oldest first here.
        let mut rows = self
            .audit
            .list(AuditFilter {
                after: None,
                limit: 100,
                actor: None,
                action: None,
            })
            .await
            .unwrap();
        rows.reverse();
        rows
    }
}

/// Discovery against a served `idp`, with an end-session endpoint and key 1.
async fn started(meter: Meter) -> (Idp, App) {
    let idp = Idp::start().await;
    idp.serve(true, &[&key_1()]).await;
    let app = app(&yaml(&idp, "", ""), meter);
    app.discovered().await;
    (idp, app)
}

/// Named `oidc::…`, so `cargo test -p walle-api oidc` runs them.
mod oidc {
    use super::*;

    #[tokio::test]
    async fn login_redirects_with_pkce_s256_state_nonce_and_sets_flow_cookie() {
        let (idp, app) = started(noop_meter()).await;
        let reply = app.get("/auth/login?return_to=/pipelines/a", None).await;
        assert_eq!(reply.status, 302, "{}", reply.text);
        assert_eq!(reply.headers["cache-control"], "no-store");
        let location = reply.location();
        assert_eq!(
            location.as_str().split('?').next().unwrap(),
            format!("{}/authorize", idp.issuer())
        );
        let query: HashMap<String, String> = location.query_pairs().into_owned().collect();
        assert_eq!(query["response_type"], "code");
        assert_eq!(query["client_id"], "walle");
        assert_eq!(query["redirect_uri"], REDIRECT);
        assert_eq!(query["code_challenge_method"], "S256");
        assert_eq!(query["code_challenge"].len(), 43);
        assert!(query["state"].len() >= 22, "{query:?}");
        assert!(query["nonce"].len() >= 22, "{query:?}");
        let scopes: Vec<&str> = query["scope"].split(' ').collect();
        for scope in ["openid", "profile", "email", "groups"] {
            assert!(scopes.contains(&scope), "{scopes:?}");
        }

        let cookies = reply.set_cookies();
        assert_eq!(cookies.len(), 1, "{cookies:?}");
        let cookie = &cookies[0];
        // A plain-http loopback redirect_url: not `Secure`, so no `__Host-` prefix (D10).
        assert!(cookie.starts_with("walle_oidc="), "{cookie}");
        for attribute in ["HttpOnly", "SameSite=Lax", "Path=/", "Max-Age=600"] {
            assert!(cookie.contains(attribute), "{attribute}: {cookie}");
        }
        assert!(!cookie.contains("Secure"), "{cookie}");
        // Sealed: neither the state nor the nonce is readable in it.
        assert!(!cookie.contains(&query["state"]), "{cookie}");
        assert!(!cookie.contains(&query["nonce"]), "{cookie}");

        // Two logins: two flows.
        let other = app.login("/").await;
        assert_ne!(other.state, query["state"]);
        assert_ne!(other.challenge, query["code_challenge"]);
    }

    #[tokio::test]
    async fn login_is_503_before_discovery() {
        let idp = Idp::start().await;
        Mock::given(method("GET"))
            .and(path("/.well-known/openid-configuration"))
            .respond_with(ResponseTemplate::new(500))
            .mount(&idp.server)
            .await;
        let app = app(&yaml(&idp, "", ""), noop_meter());
        // The first attempt has been made, and failed.
        for _ in 0..500 {
            if !idp
                .requests("/.well-known/openid-configuration")
                .await
                .is_empty()
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(
            app.state
                .oidc
                .as_ref()
                .unwrap()
                .provider
                .current()
                .is_none()
        );
        let reply = app.get("/auth/login", None).await;
        assert_eq!(reply.status, 503, "{}", reply.text);
        // A browser navigation: a page back to sign-in, not a JSON problem.
        reply.assert_landing("/sign-in?error=idp_unavailable");
        assert!(reply.set_cookies().is_empty());
        // The rest of the API does not depend on the provider.
        let options = app.get("/auth/options", None).await;
        assert_eq!(options.status, 200);
        assert_eq!(
            options.json()["oidc"],
            serde_json::json!({ "display_name": "Single sign-on" })
        );
    }

    #[tokio::test]
    async fn callback_answers_meta_refresh_not_redirect() {
        let metrics = walle_telemetry::testing::MetricsCapture::new();
        let (idp, app) = started(metrics.meter()).await;
        let (flow, _, reply) = app
            .sign_in(
                &idp,
                &key_1(),
                "alice@example.com",
                &["walle-operators", "staff"],
            )
            .await;
        // Review Focus 2: a page, not a redirect, so the `Strict` cookie goes with the next request.
        assert_eq!(reply.status, 200, "{}", reply.text);
        assert_eq!(reply.headers["content-type"], "text/html; charset=utf-8");
        assert!(reply.headers.get("location").is_none());
        assert!(
            reply
                .text
                .contains(r#"<meta http-equiv="refresh" content="0;url=/pipelines/a">"#),
            "{}",
            reply.text
        );
        assert!(!reply.text.contains("<script"), "{}", reply.text);
        assert_eq!(reply.headers["cache-control"], "no-store");
        assert_eq!(reply.headers["referrer-policy"], "no-referrer");
        let cookies = reply.set_cookies();
        let session = cookies
            .iter()
            .find(|c| c.starts_with("walle_session="))
            .unwrap_or_else(|| panic!("{cookies:?}"));
        assert!(session.contains("SameSite=Strict"), "{session}");
        let cleared = cookies
            .iter()
            .find(|c| c.starts_with("walle_oidc="))
            .unwrap_or_else(|| panic!("{cookies:?}"));
        assert!(cleared.contains("Max-Age=0"), "{cleared}");

        // The code went back with the PKCE verifier of the challenge, and the client's secret.
        let exchanges = idp.requests("/token").await;
        assert_eq!(exchanges.len(), 1);
        let form: HashMap<String, String> = url::form_urlencoded::parse(&exchanges[0].body)
            .into_owned()
            .collect();
        assert_eq!(form["grant_type"], "authorization_code");
        assert_eq!(form["code"], "the-code");
        assert_eq!(form["redirect_uri"], REDIRECT);
        let verifier = PkceCodeVerifier::new(form["code_verifier"].clone());
        assert_eq!(
            PkceCodeChallenge::from_code_verifier_sha256(&verifier).as_str(),
            flow.challenge
        );
        let authorization = exchanges[0].headers["authorization"].to_str().unwrap();
        assert!(authorization.starts_with("Basic "), "{authorization}");

        // Signed in: the session is an OIDC operator.
        let cookie = reply.cookie("walle_session").unwrap();
        let me = app.get("/api/v1/me", Some(&cookie)).await;
        assert_eq!(me.status, 200, "{}", me.text);
        let me = me.json();
        assert_eq!(me["subject"], "alice@example.com");
        assert_eq!(me["kind"], "oidc");
        assert_eq!(me["role"], "operator");
        assert_eq!(
            me["groups"],
            serde_json::json!(["walle-operators", "staff"])
        );
        assert!(me["session"]["csrf_token"].is_string());

        let rows = app.audit_rows().await;
        assert_eq!(rows.len(), 1, "{rows:?}");
        let row = &rows[0];
        assert_eq!(row.action, "sign_in");
        assert_eq!(row.actor, "alice@example.com");
        assert_eq!(row.actor_kind, "oidc");
        assert_eq!(row.resource, "global");
        assert_eq!(row.result, AuditResult::Ok);
        assert_eq!(row.status, Some(200));
        assert_eq!(
            row.params,
            serde_json::json!({
                "iss": idp.issuer(),
                "sub": "sub-alice@example.com",
                "groups": ["walle-operators", "staff"],
                "role": "operator",
            })
        );
        let snapshot = metrics.collect().await;
        assert_eq!(
            snapshot.counter("walle.api.oidc.sign_ins", &[("result", "ok")]),
            Some(1.0)
        );
        assert_eq!(
            snapshot.counter("walle.api.oidc.discovery", &[("result", "ok")]),
            Some(1.0)
        );

        // A replay of the used flow gets no session: the IdP refuses the used code.
        let again = app.callback(&flow, &flow.state).await;
        assert_eq!(again.status, 502, "{}", again.text);
        assert!(again.cookie("walle_session").is_none());
    }

    #[tokio::test]
    async fn callback_with_bad_state_is_401_counted_not_audited() {
        let metrics = walle_telemetry::testing::MetricsCapture::new();
        let idp = Idp::start().await;
        idp.serve(true, &[&key_1()]).await;
        let app = app(
            &yaml(&idp, "", "rate_limit: { auth_failures_per_minute: 4 }"),
            metrics.meter(),
        );
        app.discovered().await;
        let flow = app.login("/").await;
        let failed = "/sign-in?error=sign_in_failed";
        let reply = app.callback(&flow, "not-the-state").await;
        assert_eq!(reply.status, 401, "{}", reply.text);
        reply.assert_landing(failed);
        assert_eq!(reply.headers["www-authenticate"], "Bearer realm=\"walle\"");
        assert!(reply.set_cookies().is_empty(), "the flow is kept");
        // No flow cookie, or one that does not decrypt.
        let reply = app
            .get(&format!("/auth/callback?code=c&state={}", flow.state), None)
            .await;
        assert_eq!(reply.status, 401);
        reply.assert_landing(failed);
        let forged = format!("walle_oidc={}x", flow.cookie.split_once('=').unwrap().1);
        let reply = app
            .get(
                &format!("/auth/callback?code=c&state={}", flow.state),
                Some(&forged),
            )
            .await;
        assert_eq!(reply.status, 401);
        reply.assert_landing(failed);
        // No state at all.
        let reply = app.get("/auth/callback?code=c", Some(&flow.cookie)).await;
        assert_eq!(reply.status, 401);
        reply.assert_landing(failed);

        assert!(app.audit_rows().await.is_empty());
        assert!(idp.requests("/token").await.is_empty());
        let snapshot = metrics.collect().await;
        assert_eq!(
            snapshot.counter("walle.api.auth.failures", &[("method", "oidc")]),
            Some(4.0)
        );
        assert_eq!(snapshot.counter("walle.api.oidc.sign_ins", &[]), None);
        // Beyond the peer's budget: `429`, even with the right state.
        let reply = app.callback(&flow, "still-not-it").await;
        assert_eq!(reply.status, 429, "{}", reply.text);
        reply.assert_landing(failed);
        assert!(reply.headers.contains_key("retry-after"));
        let reply = app.callback(&flow, &flow.state.clone()).await;
        assert_eq!(reply.status, 429, "{}", reply.text);
        reply.assert_landing(failed);
        assert!(reply.headers.contains_key("retry-after"));
    }

    /// The audit log cannot take the `started` row: no session, the flow is used up, and the
    /// browser lands back on the sign-in page with a `503`.
    #[tokio::test]
    async fn callback_audit_begin_failure_is_a_503_landing() {
        let (idp, app) = started(noop_meter()).await;
        let app = app.with_audit(Arc::new(FailingAudit(MemoryAudit::new())));
        let (_, _, reply) = app
            .sign_in(&idp, &key_1(), "alice@example.com", &["walle-operators"])
            .await;
        assert_eq!(reply.status, 503, "{}", reply.text);
        reply.assert_landing("/sign-in?error=sign_in_failed");
        assert!(reply.cookie("walle_session").is_none());
        assert!(
            reply
                .cookie("walle_oidc")
                .is_some_and(|c| c == "walle_oidc="),
            "{:?}",
            reply.set_cookies()
        );
    }

    #[tokio::test]
    async fn callback_nonce_mismatch_is_audited_error() {
        let metrics = walle_telemetry::testing::MetricsCapture::new();
        let (idp, app) = started(metrics.meter()).await;
        let flow = app.login("/pipelines/a").await;
        let id_token = idp.id_token(
            &key_1(),
            "alice@example.com",
            &["walle-operators"],
            "another-nonce",
        );
        idp.token(&id_token).await;
        let reply = app.callback(&flow, &flow.state.clone()).await;
        assert_eq!(reply.status, 401, "{}", reply.text);
        assert!(
            reply
                .text
                .contains(r#"content="0;url=/sign-in?error=sign_in_failed""#),
            "{}",
            reply.text
        );
        assert!(reply.cookie("walle_session").is_none());
        assert!(
            reply
                .cookie("walle_oidc")
                .is_some_and(|c| c == "walle_oidc="),
            "{:?}",
            reply.set_cookies()
        );
        let rows = app.audit_rows().await;
        assert_eq!(rows.len(), 1, "{rows:?}");
        assert_eq!(rows[0].action, "sign_in");
        assert_eq!(rows[0].actor, "unknown");
        assert_eq!(rows[0].actor_kind, "oidc");
        assert_eq!(rows[0].result, AuditResult::Error);
        assert_eq!(rows[0].status, Some(401));
        let detail = rows[0].detail.clone().unwrap_or_default();
        assert!(detail.contains("nonce"), "{detail}");
        let snapshot = metrics.collect().await;
        assert_eq!(
            snapshot.counter("walle.api.oidc.sign_ins", &[("result", "error")]),
            Some(1.0)
        );
        // A valid flow that fails is not an authentication failure.
        assert_eq!(
            snapshot.counter("walle.api.auth.failures", &[("method", "oidc")]),
            None
        );

        // The IdP's `error=` with the flow's state is audited too.
        let flow = app.login("/").await;
        let reply = app
            .get(
                &format!("/auth/callback?error=access_denied&state={}", flow.state),
                Some(&flow.cookie),
            )
            .await;
        assert_eq!(reply.status, 401, "{}", reply.text);
        let rows = app.audit_rows().await;
        assert_eq!(rows.len(), 2, "{rows:?}");
        assert_eq!(rows[1].result, AuditResult::Error);
        assert!(
            rows[1]
                .detail
                .as_deref()
                .is_some_and(|d| d.contains("access_denied")),
            "{rows:?}"
        );
    }

    #[tokio::test]
    async fn user_without_role_is_denied_and_audited() {
        let metrics = walle_telemetry::testing::MetricsCapture::new();
        let (idp, app) = started(metrics.meter()).await;
        let (_, _, reply) = app
            .sign_in(&idp, &key_1(), "bob@example.com", &["staff"])
            .await;
        assert_eq!(reply.status, 403, "{}", reply.text);
        assert!(
            reply
                .text
                .contains(r#"content="0;url=/sign-in?error=no_role""#),
            "{}",
            reply.text
        );
        assert!(
            reply.cookie("walle_session").is_none(),
            "{:?}",
            reply.set_cookies()
        );
        let rows = app.audit_rows().await;
        assert_eq!(rows.len(), 1, "{rows:?}");
        let row = &rows[0];
        assert_eq!(row.action, "sign_in");
        assert_eq!(row.actor, "bob@example.com");
        assert_eq!(row.result, AuditResult::Denied);
        assert_eq!(row.status, Some(403));
        assert_eq!(
            row.params,
            serde_json::json!({
                "iss": idp.issuer(),
                "sub": "sub-bob@example.com",
                "groups": ["staff"],
                "role": null,
            })
        );
        let snapshot = metrics.collect().await;
        assert_eq!(
            snapshot.counter("walle.api.oidc.sign_ins", &[("result", "denied")]),
            Some(1.0)
        );
    }

    #[tokio::test]
    async fn unknown_kid_refetches_jwks_once() {
        let metrics = walle_telemetry::testing::MetricsCapture::new();
        let (idp, app) = started(metrics.meter()).await;
        assert_eq!(idp.requests("/keys").await.len(), 1);
        // Review Focus 3: the IdP rotates to key 2 while walle runs.
        idp.server.reset().await;
        idp.serve(true, &[&key_2()]).await;
        let (_, _, reply) = app
            .sign_in(&idp, &key_2(), "alice@example.com", &["walle-operators"])
            .await;
        assert_eq!(reply.status, 200, "{}", reply.text);
        assert!(reply.cookie("walle_session").is_some());
        assert_eq!(
            idp.requests("/keys").await.len(),
            1,
            "one re-fetch after the reset"
        );
        // The new key is cached: the next sign-in needs no re-fetch.
        let (_, _, reply) = app
            .sign_in(&idp, &key_2(), "alice@example.com", &["walle-operators"])
            .await;
        assert_eq!(reply.status, 200, "{}", reply.text);
        assert_eq!(idp.requests("/keys").await.len(), 1);
        let snapshot = metrics.collect().await;
        assert_eq!(
            snapshot.counter(
                "walle.api.oidc.jwks_refresh",
                &[("reason", "unknown_kid"), ("result", "ok")]
            ),
            Some(1.0)
        );
    }

    #[tokio::test]
    async fn jwks_refetch_is_rate_limited() {
        let metrics = walle_telemetry::testing::MetricsCapture::new();
        let (idp, app) = started(metrics.meter()).await;
        // Signed with key 2 under key 1's id: the signature fails against the cached (and the
        // re-fetched) key 1.
        let impostor = fixture_key("oidc-test-rsa-rotated.pem", "key-1");
        for _ in 0..10 {
            let (_, _, reply) = app
                .sign_in(&idp, &impostor, "alice@example.com", &["walle-operators"])
                .await;
            assert_eq!(reply.status, 401, "{}", reply.text);
            assert!(reply.cookie("walle_session").is_none());
        }
        // The discovery's own read, then one re-fetch for ten bad tokens.
        assert_eq!(idp.requests("/keys").await.len(), 2);
        let snapshot = metrics.collect().await;
        assert_eq!(
            snapshot.counter(
                "walle.api.oidc.jwks_refresh",
                &[("reason", "signature"), ("result", "ok")]
            ),
            Some(1.0)
        );
        assert_eq!(
            snapshot.counter("walle.api.oidc.sign_ins", &[("result", "error")]),
            Some(10.0)
        );
        // A good token still signs in.
        let (_, _, reply) = app
            .sign_in(&idp, &key_1(), "alice@example.com", &["walle-operators"])
            .await;
        assert_eq!(reply.status, 200, "{}", reply.text);
    }

    #[tokio::test]
    async fn refresh_failure_keeps_last_good_metadata() {
        let metrics = walle_telemetry::testing::MetricsCapture::new();
        let (idp, app) = started(metrics.meter()).await;
        let provider = &app.state.oidc.as_ref().unwrap().provider;
        let before = provider.current().unwrap();
        idp.server.reset().await;
        Mock::given(method("GET"))
            .respond_with(ResponseTemplate::new(503))
            .mount(&idp.server)
            .await;
        assert!(provider.refresh().await.is_err());
        let after = provider.current().unwrap();
        assert!(Arc::ptr_eq(&before, &after));
        // Sign-in still starts.
        let reply = app.get("/auth/login", None).await;
        assert_eq!(reply.status, 302, "{}", reply.text);
        let snapshot = metrics.collect().await;
        assert_eq!(
            snapshot.counter("walle.api.oidc.discovery", &[("result", "error")]),
            Some(1.0)
        );
        // A later refresh that works replaces it.
        idp.server.reset().await;
        idp.serve(false, &[&key_1()]).await;
        provider.refresh().await.unwrap();
        let refreshed = provider.current().unwrap();
        assert!(!Arc::ptr_eq(&before, &refreshed));
        assert!(refreshed.fetched_at > before.fetched_at);
        assert!(
            refreshed
                .metadata
                .additional_metadata()
                .end_session_endpoint
                .is_none()
        );
    }

    /// Signs in, then posts `/auth/logout` with the session's CSRF token.
    async fn sign_in_and_out(idp: &Idp, app: &App) -> (String, Reply) {
        let (_, id_token, reply) = app
            .sign_in(idp, &key_1(), "alice@example.com", &["walle-operators"])
            .await;
        assert_eq!(reply.status, 200, "{}", reply.text);
        let cookie = reply.cookie("walle_session").unwrap();
        let me = app.get("/api/v1/me", Some(&cookie)).await.json();
        let csrf = me["session"]["csrf_token"].as_str().unwrap().to_owned();
        let logout = app
            .send(
                Method::POST,
                "/auth/logout",
                &[("cookie", &cookie), ("x-walle-csrf", &csrf)],
                Some("{}"),
            )
            .await;
        assert_eq!(logout.status, 200, "{}", logout.text);
        assert_eq!(app.get("/api/v1/me", Some(&cookie)).await.status, 401);
        (id_token, logout)
    }

    #[tokio::test]
    async fn logout_returns_end_session_url_with_id_token_hint() {
        let (idp, app) = started(noop_meter()).await;
        let (id_token, logout) = sign_in_and_out(&idp, &app).await;
        let redirect = url::Url::parse(logout.json()["redirect"].as_str().unwrap()).unwrap();
        assert_eq!(
            redirect.as_str().split('?').next().unwrap(),
            format!("{}/logout", idp.issuer())
        );
        let query: HashMap<String, String> = redirect.query_pairs().into_owned().collect();
        assert_eq!(query["id_token_hint"], id_token);
        assert_eq!(query["client_id"], "walle");
        assert_eq!(
            query["post_logout_redirect_uri"],
            "http://127.0.0.1:8464/signed-out"
        );
        let rows = app.audit_rows().await;
        let last = rows.last().unwrap();
        assert_eq!(last.action, "sign_out");
        assert_eq!(last.actor, "alice@example.com");
        assert_eq!(last.actor_kind, "oidc");
        assert_eq!(last.result, AuditResult::Ok);

        // A configured post-logout URL wins.
        let custom = app_with_post_logout(&idp).await;
        let (_, logout) = sign_in_and_out(&idp, &custom).await;
        let redirect = url::Url::parse(logout.json()["redirect"].as_str().unwrap()).unwrap();
        let query: HashMap<String, String> = redirect.query_pairs().into_owned().collect();
        assert_eq!(
            query["post_logout_redirect_uri"],
            "https://walle.example/bye"
        );
    }

    async fn app_with_post_logout(idp: &Idp) -> App {
        let app = app(
            &yaml(
                idp,
                ", post_logout_redirect_url: \"https://walle.example/bye\"",
                "",
            ),
            noop_meter(),
        );
        app.discovered().await;
        app
    }

    #[tokio::test]
    async fn logout_without_end_session_returns_signed_out() {
        let idp = Idp::start().await;
        idp.serve(false, &[&key_1()]).await;
        let app = app(&yaml(&idp, "", ""), noop_meter());
        app.discovered().await;
        let (_, logout) = sign_in_and_out(&idp, &app).await;
        assert_eq!(
            logout.json(),
            serde_json::json!({ "redirect": "/signed-out" })
        );
    }

    /// An OIDC session ends when the configured issuer changes.
    #[tokio::test]
    async fn oidc_session_of_another_issuer_ends() {
        let (idp, app) = started(noop_meter()).await;
        let (_, _, reply) = app
            .sign_in(&idp, &key_1(), "alice@example.com", &["walle-operators"])
            .await;
        let cookie = reply.cookie("walle_session").unwrap();
        let other = Idp::start().await;
        other.serve(true, &[&key_1()]).await;
        // The same key and store, another issuer.
        let config: ApiConfig = serde_saphyr::from_str(&yaml(&other, "", "")).unwrap();
        let moved = ApiState {
            auth: Arc::new(
                walle_api::auth::AuthChain::from_parts(&config.auth, None, config.session.as_ref())
                    .unwrap(),
            ),
            ..app.state.clone()
        };
        let router = walle_api::app::router(moved);
        let moved = App {
            router,
            state: app.state.clone(),
            audit: app.audit.clone(),
        };
        assert_eq!(moved.get("/api/v1/me", Some(&cookie)).await.status, 401);
    }

    /// A slow provider is an audited `error` (`504`) within the callback's deadline, not a
    /// route timeout that drops the attempt unaudited; the flow cookie is cleared.
    #[tokio::test]
    async fn slow_token_endpoint_is_an_audited_timeout() {
        let metrics = walle_telemetry::testing::MetricsCapture::new();
        let (idp, app) = started(metrics.meter()).await;
        let app = app.with_callback_deadline(Duration::from_millis(300));
        let flow = app.login("/pipelines/a").await;
        let id_token = idp.id_token(
            &key_1(),
            "alice@example.com",
            &["walle-operators"],
            &flow.nonce,
        );
        Mock::given(method("POST"))
            .and(path("/token"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(serde_json::json!({
                        "access_token": "test-access-token",
                        "token_type": "Bearer",
                        "id_token": id_token,
                    }))
                    .set_delay(Duration::from_secs(5)),
            )
            .mount(&idp.server)
            .await;
        let started_at = std::time::Instant::now();
        let reply = app.callback(&flow, &flow.state.clone()).await;
        assert!(
            started_at.elapsed() < Duration::from_secs(3),
            "{:?}",
            started_at.elapsed()
        );
        assert_eq!(reply.status, 504, "{}", reply.text);
        assert!(
            reply
                .text
                .contains(r#"content="0;url=/sign-in?error=sign_in_failed""#),
            "{}",
            reply.text
        );
        assert!(reply.cookie("walle_session").is_none());
        assert_eq!(reply.cookie("walle_oidc").as_deref(), Some("walle_oidc="));
        let rows = app.audit_rows().await;
        assert_eq!(rows.len(), 1, "{rows:?}");
        assert_eq!(rows[0].action, "sign_in");
        assert_eq!(rows[0].result, AuditResult::Error);
        assert_eq!(rows[0].status, Some(504));
        assert_eq!(
            rows[0].detail.as_deref(),
            Some("identity provider timed out")
        );
        let snapshot = metrics.collect().await;
        assert_eq!(
            snapshot.counter("walle.api.oidc.sign_ins", &[("result", "error")]),
            Some(1.0)
        );
    }

    /// An ID token issued more than the 60 s skew in the future is refused; one within it is
    /// accepted.
    #[tokio::test]
    async fn iat_in_the_future_is_refused() {
        let (idp, app) = started(noop_meter()).await;
        let flow = app.login("/").await;
        let future = Utc::now() + chrono::Duration::minutes(5);
        let id_token = idp.id_token_issued(
            &key_1(),
            "alice@example.com",
            &["walle-operators"],
            &flow.nonce,
            future,
        );
        idp.token(&id_token).await;
        let reply = app.callback(&flow, &flow.state.clone()).await;
        assert_eq!(reply.status, 401, "{}", reply.text);
        assert!(reply.cookie("walle_session").is_none());
        let rows = app.audit_rows().await;
        assert_eq!(rows[0].result, AuditResult::Error);
        let detail = rows[0].detail.clone().unwrap_or_default();
        assert!(detail.contains("iat"), "{detail}");

        let flow = app.login("/").await;
        let id_token = idp.id_token_issued(
            &key_1(),
            "alice@example.com",
            &["walle-operators"],
            &flow.nonce,
            Utc::now() + chrono::Duration::seconds(30),
        );
        idp.token(&id_token).await;
        let reply = app.callback(&flow, &flow.state.clone()).await;
        assert_eq!(reply.status, 200, "{}", reply.text);
    }

    /// The issuer is kept as written: a trailing `/` must match discovery's `issuer` exactly,
    /// and the slash-less form does not match it.
    #[tokio::test]
    async fn trailing_slash_issuer_must_match_exactly() {
        use walle_api::config::OidcConfig;
        use walle_api::oidc::http::HttpClient;
        use walle_api::oidc::provider::Provider;

        let idp = Idp::start().await;
        let mut doc = idp.discovery(true);
        doc["issuer"] = format!("{}/", idp.issuer()).into();
        Mock::given(method("GET"))
            .and(path("/.well-known/openid-configuration"))
            .respond_with(ResponseTemplate::new(200).set_body_json(doc))
            .mount(&idp.server)
            .await;
        idp.serve_keys(&[&key_1()]).await;
        let provider = |issuer: String| {
            let config: OidcConfig = serde_saphyr::from_str(&format!(
                "{{ issuer: \"{issuer}\", client_id: walle, redirect_url: \"{REDIRECT}\" }}"
            ))
            .unwrap();
            config.validate().unwrap();
            assert_eq!(config.issuer, issuer);
            Provider::new(&config, HttpClient::new().unwrap(), &noop_meter())
        };
        let with_slash = provider(format!("{}/", idp.issuer()));
        with_slash.refresh().await.unwrap();
        assert_eq!(
            with_slash.current().unwrap().metadata.issuer().as_str(),
            format!("{}/", idp.issuer())
        );
        let without = provider(idp.issuer());
        assert!(without.refresh().await.is_err());
        assert!(without.current().is_none());
    }
}
