//! Sessions (D8–D11, D16) through the shipped app: token sign-in, the session cookie, the
//! session authenticator, the CSRF token, logout and the sign-in audit. The store is the
//! in-memory one, except in `pg_session_store_round_trip` (needs Docker).

mod common;

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use axum::Router;
use axum::body::Body;
use axum::extract::ConnectInfo;
use axum::http::{HeaderMap, Method, Request, StatusCode};
use base64::Engine as _;
use cookie::time::OffsetDateTime;
use cookie::{Cookie, CookieJar, Key};
use opentelemetry::metrics::{Meter, MeterProvider as _};
use tower::ServiceExt as _;
use tower_sessions::SessionStore;
use tower_sessions::session::{Id, Record};
use tower_sessions_memory_store::MemoryStore;
use walle_api::config::ApiConfig;
use walle_api::session::{SESSION_KEY, SessionData, SessionKind};
use walle_api::state::{ApiState, InstanceInfo, Stores};
use walle_core::audit::{
    AuditError, AuditEvent, AuditFilter, AuditResult, AuditStore, NewAuditEvent,
};
use walle_testkit::MemoryAudit;

const KEY_BYTES: [u8; 64] = [42; 64];
const PEER: &str = "127.0.0.1:4000";
/// The OIDC issuer of the sessions here.
const ISSUER: &str = "https://idp.invalid";

fn key_b64() -> String {
    base64::engine::general_purpose::STANDARD.encode(KEY_BYTES)
}

fn key() -> Key {
    Key::from(&KEY_BYTES)
}

/// Two tokens (`ci-bot`, an operator, and `viewer`) and their hashes.
struct Tokens {
    operator: String,
    operator_hash: String,
    viewer: String,
    viewer_hash: String,
}

fn make_tokens() -> Tokens {
    let (operator, operator_hash) = common::token("ci-bot");
    let (viewer, viewer_hash) = common::token("viewer");
    Tokens {
        operator,
        operator_hash,
        viewer,
        viewer_hash,
    }
}

/// The api section: `methods`, both tokens (with `operator_hash` for `ci-bot`), the group
/// mappings `groups`, a session section with `session_extra`, and `extra` top-level keys.
/// With `oidc` among the methods, `auth.oidc` names [`ISSUER`] (which never resolves, so its
/// discovery fails in the background).
fn yaml(tokens: &Tokens, methods: &str, groups: &str, session_extra: &str, extra: &str) -> String {
    let oidc = match methods.contains("oidc") {
        true => format!(
            "oidc: {{ issuer: \"{ISSUER}\", client_id: walle, redirect_url: \
             \"http://127.0.0.1:8464/auth/callback\" }}"
        ),
        false => String::new(),
    };
    format!(
        "listen: \"127.0.0.1:8464\"
auth:
  methods: [{methods}]
  {oidc}
  tokens:
    - {{ id: ci-bot, hash: \"{}\", role: operator }}
    - {{ id: viewer, hash: \"{}\", role: viewer }}
  {groups}
session: {{ key: \"{}\"{session_extra} }}
{extra}",
        tokens.operator_hash,
        tokens.viewer_hash,
        key_b64(),
    )
}

fn noop_meter() -> Meter {
    opentelemetry::metrics::noop::NoopMeterProvider::new().meter("walle")
}

struct App {
    router: Router,
    audit: Arc<dyn AuditStore>,
}

fn app_with(
    yaml: &str,
    sessions: Option<Arc<dyn SessionStore>>,
    audit: Arc<dyn AuditStore>,
    meter: Meter,
) -> App {
    let config: ApiConfig = serde_saphyr::from_str(yaml).unwrap();
    config.validate().unwrap();
    let state = ApiState::new(
        &config,
        common::catalog(),
        InstanceInfo::new("test", vec!["api".into()]),
        meter,
        Stores {
            audit: audit.clone(),
            sessions,
            ..Stores::memory()
        },
    )
    .unwrap();
    let router = walle_api::trace::layers(
        walle_api::app::router(state.clone()),
        &state.meter,
        &state.sensitive_headers,
    );
    App { router, audit }
}

fn build(yaml: &str, store: &MemoryStore) -> App {
    app_with(
        yaml,
        Some(Arc::new(store.clone())),
        Arc::new(MemoryAudit::new()),
        noop_meter(),
    )
}

struct Reply {
    status: StatusCode,
    headers: HeaderMap,
    body: serde_json::Value,
}

impl Reply {
    /// The one `Set-Cookie` value, if any.
    fn set_cookie(&self) -> Option<String> {
        let mut values = self.headers.get_all("set-cookie").iter();
        let value = values.next()?.to_str().unwrap().to_owned();
        assert!(values.next().is_none(), "more than one set-cookie");
        Some(value)
    }

    /// `name=value` of the `Set-Cookie`, as a `Cookie` header sends it back.
    fn cookie(&self) -> String {
        let set_cookie = self.set_cookie().expect("a set-cookie");
        set_cookie.split(';').next().unwrap().to_owned()
    }
}

impl App {
    async fn send(
        &self,
        method: Method,
        path: &str,
        headers: &[(&str, &str)],
        body: Option<&str>,
    ) -> Reply {
        let mut request = Request::builder().method(method).uri(path);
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
        let body = serde_json::from_slice(&bytes).unwrap_or(serde_json::Value::Null);
        Reply {
            status,
            headers,
            body,
        }
    }

    async fn sign_in(&self, token: &str) -> Reply {
        let body = serde_json::json!({ "token": token }).to_string();
        self.send(Method::POST, "/auth/token", &[], Some(&body))
            .await
    }

    /// Signs in with `token` and returns the session cookie.
    async fn session(&self, token: &str) -> String {
        let reply = self.sign_in(token).await;
        assert_eq!(reply.status, 204, "{}", reply.body);
        reply.cookie()
    }

    async fn me(&self, cookie: &str) -> Reply {
        self.send(Method::GET, "/api/v1/me", &[("cookie", cookie)], None)
            .await
    }

    async fn audit_rows(&self) -> Vec<AuditEvent> {
        self.audit
            .list(AuditFilter {
                after: None,
                limit: 100,
                actor: None,
                action: None,
            })
            .await
            .unwrap()
    }
}

fn now_micros() -> i64 {
    i64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_micros(),
    )
    .unwrap()
}

/// Stores `data` as a session record directly, expiring in `expires_in` seconds, and returns its
/// cookie (`name=value`, encrypted with the test key as the app does).
async fn insert_session(
    store: &MemoryStore,
    name: &str,
    data: &SessionData,
    expires_in: i64,
) -> String {
    let mut record = Record {
        id: Id::default(),
        data: HashMap::from([(SESSION_KEY.to_owned(), serde_json::to_value(data).unwrap())]),
        expiry_date: OffsetDateTime::now_utc() + cookie::time::Duration::seconds(expires_in),
    };
    store.create(&mut record).await.unwrap();
    let mut jar = CookieJar::new();
    jar.private_mut(&key())
        .add(Cookie::new(name.to_owned(), record.id.to_string()));
    let cookie = jar.get(name).unwrap();
    format!("{}={}", cookie.name(), cookie.value())
}

/// The session id inside the cookie `name=value`.
fn session_id(cookie: &str) -> Id {
    let (name, value) = cookie.split_once('=').unwrap();
    let mut jar = CookieJar::new();
    jar.add_original(Cookie::new(name.to_owned(), value.to_owned()));
    let plain = jar
        .private(&key())
        .get(name)
        .expect("a cookie the key decrypts");
    plain.value().parse().unwrap()
}

fn oidc_data(groups: &[&str], issued_at: i64) -> SessionData {
    SessionData {
        subject: "alice@example.com".into(),
        kind: SessionKind::Oidc,
        groups: groups.iter().map(|g| (*g).to_owned()).collect(),
        issuer: Some(ISSUER.into()),
        sub: Some("alice-sub".into()),
        id_token: Some("header.payload.signature".into()),
        token_fingerprint: None,
        issued_at,
        csrf_token: "a-csrf-token-of-the-session".into(),
    }
}

#[tokio::test]
async fn token_sign_in_sets_strict_httponly_cookie() {
    let tokens = make_tokens();
    let store = MemoryStore::default();
    let app = build(&yaml(&tokens, "tokens", "", "", ""), &store);
    let reply = app.sign_in(&tokens.operator).await;
    assert_eq!(reply.status, 204, "{}", reply.body);
    let set_cookie = reply.set_cookie().unwrap();
    assert!(set_cookie.starts_with("walle_session="), "{set_cookie}");
    for attribute in ["HttpOnly", "SameSite=Strict", "Path=/", "Max-Age="] {
        assert!(set_cookie.contains(attribute), "{attribute}: {set_cookie}");
    }
    // Plain HTTP on loopback: no `Secure`, so no `__Host-` prefix either.
    assert!(!set_cookie.contains("Secure"), "{set_cookie}");
    assert!(!set_cookie.contains("Domain"), "{set_cookie}");
    // The cookie is encrypted: its value is not the session id.
    let cookie = reply.cookie();
    let id = session_id(&cookie);
    assert!(!cookie.contains(&id.to_string()), "{cookie}");
    assert!(store.load(&id).await.unwrap().is_some());
    // The token never travels back.
    assert!(!set_cookie.contains(&tokens.operator));

    // A sign-in that carries a session gets a new id (no fixation), and the old one ends.
    let again = app
        .send(
            Method::POST,
            "/auth/token",
            &[("cookie", &cookie)],
            Some(&serde_json::json!({ "token": tokens.viewer }).to_string()),
        )
        .await;
    assert_eq!(again.status, 204, "{}", again.body);
    let renewed = again.cookie();
    assert_ne!(session_id(&renewed), id);
    assert!(store.load(&id).await.unwrap().is_none());
    assert_eq!(app.me(&cookie).await.status, 401);
    assert_eq!(app.me(&renewed).await.body["subject"], "token:viewer");

    let app = build(
        &yaml(&tokens, "tokens", "", ", cookie_secure: true", ""),
        &store,
    );
    let reply = app.sign_in(&tokens.operator).await;
    assert_eq!(reply.status, 204, "{}", reply.body);
    let set_cookie = reply.set_cookie().unwrap();
    assert!(
        set_cookie.starts_with("__Host-walle_session="),
        "{set_cookie}"
    );
    for attribute in ["Secure", "HttpOnly", "SameSite=Strict", "Path=/"] {
        assert!(set_cookie.contains(attribute), "{attribute}: {set_cookie}");
    }
    assert!(!set_cookie.contains("Domain"), "{set_cookie}");
    assert_eq!(app.me(&reply.cookie()).await.status, 200);
}

#[tokio::test]
async fn session_principal_from_token_sign_in_reads_me_with_csrf_token() {
    let tokens = make_tokens();
    let store = MemoryStore::default();
    let app = build(&yaml(&tokens, "tokens", "", "", ""), &store);
    let cookie = app.session(&tokens.operator).await;
    let reply = app.me(&cookie).await;
    assert_eq!(reply.status, 200, "{}", reply.body);
    let me = &reply.body;
    assert_eq!(me["subject"], "token:ci-bot");
    assert_eq!(me["kind"], "token");
    assert_eq!(me["role"], "operator");
    let csrf = me["session"]["csrf_token"].as_str().unwrap();
    // 32 random bytes, base64url without padding.
    assert_eq!(csrf.len(), 43, "{csrf}");
    for field in ["expires_at", "max_age_at"] {
        let at = me["session"][field].as_str().unwrap();
        assert!(at.ends_with('Z'), "{field}: {at}");
        humantime::parse_rfc3339(at).unwrap();
    }
    assert!(me["session"]["expires_at"].as_str() < me["session"]["max_age_at"].as_str());
    // Each request renews the idle expiry, so the cookie is sent again.
    assert!(reply.set_cookie().is_some());

    // A bearer caller has no session object.
    let reply = app
        .send(
            Method::GET,
            "/api/v1/me",
            &[("authorization", &format!("Bearer {}", tokens.operator))],
            None,
        )
        .await;
    assert_eq!(reply.status, 200);
    assert!(reply.body.get("session").is_none(), "{}", reply.body);
    assert!(reply.set_cookie().is_none());
}

const PAUSE: &str = "/api/v1/pipelines/orders/pause";
const PAUSE_BODY: &str = "{\"reason\":\"maintenance\"}";

#[tokio::test]
async fn unsafe_request_without_csrf_header_is_403() {
    let tokens = make_tokens();
    let store = MemoryStore::default();
    let app = build(&yaml(&tokens, "tokens", "", "", ""), &store);
    let cookie = app.session(&tokens.operator).await;
    let csrf = app.me(&cookie).await.body["session"]["csrf_token"]
        .as_str()
        .unwrap()
        .to_owned();
    let wrong = format!("{}x", &csrf[..csrf.len() - 1]);
    for headers in [
        vec![("cookie", cookie.as_str())],
        vec![("cookie", cookie.as_str()), ("x-walle-csrf", "")],
        vec![
            ("cookie", cookie.as_str()),
            ("x-walle-csrf", wrong.as_str()),
        ],
        vec![
            ("cookie", cookie.as_str()),
            ("x-walle-csrf", csrf.as_str()),
            ("x-walle-csrf", csrf.as_str()),
        ],
    ] {
        let reply = app
            .send(Method::POST, PAUSE, &headers, Some(PAUSE_BODY))
            .await;
        assert_eq!(reply.status, 403, "{headers:?}: {}", reply.body);
        assert_eq!(reply.body["detail"], "missing or invalid CSRF token");
    }
    // Refused before the handler: only the sign-in was audited.
    let rows = app.audit_rows().await;
    assert!(rows.iter().all(|row| row.action == "sign_in"), "{rows:?}");
    // Safe methods need no token.
    assert_eq!(app.me(&cookie).await.status, 200);
}

#[tokio::test]
async fn with_csrf_header_passes() {
    let tokens = make_tokens();
    let store = MemoryStore::default();
    let app = build(&yaml(&tokens, "tokens", "", "", ""), &store);
    let cookie = app.session(&tokens.operator).await;
    let csrf = app.me(&cookie).await.body["session"]["csrf_token"]
        .as_str()
        .unwrap()
        .to_owned();
    let reply = app
        .send(
            Method::POST,
            PAUSE,
            &[("cookie", &cookie), ("x-walle-csrf", &csrf)],
            Some(PAUSE_BODY),
        )
        .await;
    assert_eq!(reply.status, 200, "{}", reply.body);
    // Audited as the token's identity (D16).
    let rows = app.audit_rows().await;
    let pause = rows
        .iter()
        .find(|row| row.action == "pause_pipeline")
        .unwrap();
    assert_eq!(pause.actor, "token:ci-bot");
    assert_eq!(pause.actor_kind, "token");
    assert_eq!(pause.result, AuditResult::Ok);
}

#[tokio::test]
async fn bearer_requests_need_no_csrf() {
    let tokens = make_tokens();
    let store = MemoryStore::default();
    let app = build(&yaml(&tokens, "tokens", "", "", ""), &store);
    let bearer = format!("Bearer {}", tokens.operator);
    let reply = app
        .send(
            Method::POST,
            PAUSE,
            &[("authorization", &bearer)],
            Some(PAUSE_BODY),
        )
        .await;
    assert_eq!(reply.status, 200, "{}", reply.body);
}

#[tokio::test]
async fn removing_the_token_from_config_ends_its_sessions() {
    let tokens = make_tokens();
    let store = MemoryStore::default();
    let before = build(&yaml(&tokens, "tokens", "", "", ""), &store);
    let cookie = before.session(&tokens.operator).await;
    let id = session_id(&cookie);
    assert_eq!(before.me(&cookie).await.status, 200);

    // Rotated: same id, another hash.
    let (_, rotated_hash) = common::token("ci-bot");
    let rotated = Tokens {
        operator_hash: rotated_hash,
        ..make_tokens()
    };
    let rotated = build(&yaml(&rotated, "tokens", "", "", ""), &store);
    let reply = rotated.me(&cookie).await;
    assert_eq!(reply.status, 401, "{}", reply.body);
    // The session ended: it is gone from the store, and its cookie is cleared.
    assert!(store.load(&id).await.unwrap().is_none());
    assert_eq!(before.me(&cookie).await.status, 401);

    // Removed: the id is no longer configured.
    let cookie = before.session(&tokens.operator).await;
    let only_viewer = format!(
        "listen: \"127.0.0.1:8464\"
auth:
  methods: [tokens]
  tokens: [{{ id: viewer, hash: \"{}\", role: viewer }}]
session: {{ key: \"{}\" }}
",
        tokens.viewer_hash,
        key_b64()
    );
    let removed = build(&only_viewer, &store);
    assert_eq!(removed.me(&cookie).await.status, 401);
    assert!(store.load(&session_id(&cookie)).await.unwrap().is_none());
}

#[tokio::test]
async fn group_role_change_applies_on_next_request() {
    let tokens = make_tokens();
    let store = MemoryStore::default();
    let viewers = build(
        &yaml(
            &tokens,
            "tokens, oidc",
            "group_roles: { walle-ops: viewer }",
            "",
            "",
        ),
        &store,
    );
    let data = oidc_data(&["walle-ops", "staff"], now_micros());
    let cookie = insert_session(&store, "walle_session", &data, 3600).await;
    let reply = viewers.me(&cookie).await;
    assert_eq!(reply.status, 200, "{}", reply.body);
    assert_eq!(reply.body["subject"], "alice@example.com");
    assert_eq!(reply.body["kind"], "oidc");
    assert_eq!(reply.body["role"], "viewer");
    assert_eq!(reply.body["permissions"], serde_json::json!([]));
    assert_eq!(
        reply.body["groups"],
        serde_json::json!(["walle-ops", "staff"])
    );
    assert_eq!(
        reply.body["session"]["csrf_token"],
        "a-csrf-token-of-the-session"
    );

    let operators = build(
        &yaml(
            &tokens,
            "tokens, oidc",
            "group_roles: { walle-ops: operator }\n  group_permissions: { staff: [\"data:read\"] }",
            "",
            "",
        ),
        &store,
    );
    let reply = operators.me(&cookie).await;
    assert_eq!(reply.status, 200, "{}", reply.body);
    assert_eq!(reply.body["role"], "operator");
    assert_eq!(reply.body["permissions"], serde_json::json!(["data:read"]));

    // No group maps any more: still signed in, but every route is `403`.
    let nobody = build(&yaml(&tokens, "tokens, oidc", "", "", ""), &store);
    let reply = nobody.me(&cookie).await;
    assert_eq!(reply.status, 403, "{}", reply.body);
}

#[tokio::test]
async fn session_past_max_age_is_401() {
    let tokens = make_tokens();
    let store = MemoryStore::default();
    let app = build(
        &yaml(
            &tokens,
            "tokens, oidc",
            "group_roles: { walle-ops: viewer }",
            "",
            "",
        ),
        &store,
    );
    let thirteen_hours = 13 * 60 * 60 * 1_000_000;
    let data = oidc_data(&["walle-ops"], now_micros() - thirteen_hours);
    let cookie = insert_session(&store, "walle_session", &data, 3600).await;
    let reply = app.me(&cookie).await;
    assert_eq!(reply.status, 401, "{}", reply.body);
    assert!(store.load(&session_id(&cookie)).await.unwrap().is_none());

    // Within max_age it works, and max_age_at is issued_at + 12 h.
    let issued_at = now_micros() - 60 * 1_000_000;
    let data = oidc_data(&["walle-ops"], issued_at);
    let cookie = insert_session(&store, "walle_session", &data, 3600).await;
    let reply = app.me(&cookie).await;
    assert_eq!(reply.status, 200, "{}", reply.body);
    let max_age_at =
        humantime::parse_rfc3339(reply.body["session"]["max_age_at"].as_str().unwrap()).unwrap();
    let issued = UNIX_EPOCH + Duration::from_micros(u64::try_from(issued_at).unwrap());
    assert_eq!(
        max_age_at.duration_since(issued).unwrap().as_secs(),
        12 * 60 * 60
    );

    // Past the idle timeout, the store no longer loads it.
    let data = oidc_data(&["walle-ops"], now_micros());
    let cookie = insert_session(&store, "walle_session", &data, -1).await;
    assert_eq!(app.me(&cookie).await.status, 401);

    // A cookie the key does not decrypt is no session.
    let reply = app.me("walle_session=forged").await;
    assert_eq!(reply.status, 401);
}

#[tokio::test]
async fn logout_deletes_session_and_clears_cookie() {
    let tokens = make_tokens();
    let store = MemoryStore::default();
    let app = build(&yaml(&tokens, "tokens", "", "", ""), &store);
    let cookie = app.session(&tokens.operator).await;
    let csrf = app.me(&cookie).await.body["session"]["csrf_token"]
        .as_str()
        .unwrap()
        .to_owned();

    // Logout needs the CSRF token too.
    let reply = app
        .send(
            Method::POST,
            "/auth/logout",
            &[("cookie", &cookie)],
            Some("{}"),
        )
        .await;
    assert_eq!(reply.status, 403, "{}", reply.body);
    assert_eq!(app.me(&cookie).await.status, 200);

    let reply = app
        .send(
            Method::POST,
            "/auth/logout",
            &[("cookie", &cookie), ("x-walle-csrf", &csrf)],
            Some("{}"),
        )
        .await;
    assert_eq!(reply.status, 200, "{}", reply.body);
    assert_eq!(reply.body, serde_json::json!({ "redirect": "/signed-out" }));
    let cleared = reply.set_cookie().unwrap();
    assert!(cleared.starts_with("walle_session=;"), "{cleared}");
    assert!(cleared.contains("Max-Age=0"), "{cleared}");
    assert!(store.load(&session_id(&cookie)).await.unwrap().is_none());
    assert_eq!(app.me(&cookie).await.status, 401);

    let rows = app.audit_rows().await;
    let sign_out = rows.iter().find(|row| row.action == "sign_out").unwrap();
    assert_eq!(sign_out.actor, "token:ci-bot");
    assert_eq!(sign_out.actor_kind, "token");
    assert_eq!(sign_out.resource, "global");
    assert_eq!(sign_out.result, AuditResult::Ok);

    // Without a session, logout is `401`.
    let reply = app
        .send(Method::POST, "/auth/logout", &[], Some("{}"))
        .await;
    assert_eq!(reply.status, 401);
}

#[tokio::test]
async fn sign_in_is_audited_ok_and_bad_token_is_not_audited_but_counted() {
    let tokens = make_tokens();
    let store = MemoryStore::default();
    let metrics = walle_telemetry::testing::MetricsCapture::new();
    let app = app_with(
        &yaml(
            &tokens,
            "tokens",
            "",
            "",
            "rate_limit: { auth_failures_per_minute: 3 }",
        ),
        Some(Arc::new(store.clone())),
        Arc::new(MemoryAudit::new()),
        metrics.meter(),
    );
    app.session(&tokens.operator).await;
    let rows = app.audit_rows().await;
    assert_eq!(rows.len(), 1, "{rows:?}");
    let row = &rows[0];
    assert_eq!(row.action, "sign_in");
    assert_eq!(row.actor, "token:ci-bot");
    assert_eq!(row.actor_kind, "token");
    assert_eq!(row.resource, "global");
    assert_eq!(row.params, serde_json::json!({ "token_id": "ci-bot" }));
    assert_eq!(row.result, AuditResult::Ok);
    assert_eq!(row.status, Some(204));
    assert_eq!(row.source_addr.to_string(), "127.0.0.1");
    assert!(!row.request_id.is_empty());

    let wrong = format!("{}x", tokens.operator);
    for token in [wrong.as_str(), "walle.nobody.secret", "not a token"] {
        let reply = app.sign_in(token).await;
        assert_eq!(reply.status, 401, "{token}: {}", reply.body);
        assert!(reply.set_cookie().is_none());
    }
    assert_eq!(app.audit_rows().await.len(), 1);
    let snapshot = metrics.collect().await;
    assert_eq!(
        snapshot.counter("walle.api.auth.failures", &[("method", "tokens")]),
        Some(3.0)
    );
    // The fourth failure goes beyond the peer's budget of 3: `429`.
    let reply = app.sign_in(&wrong).await;
    assert_eq!(reply.status, 429, "{}", reply.body);
    // Then sign-in and the API answer `429` without checking anything.
    let reply = app.sign_in(&tokens.operator).await;
    assert_eq!(reply.status, 429, "{}", reply.body);
    assert!(reply.headers.contains_key("retry-after"));
    let reply = app
        .send(
            Method::GET,
            "/api/v1/me",
            &[("authorization", &format!("Bearer {}", tokens.operator))],
            None,
        )
        .await;
    assert_eq!(reply.status, 429);
    assert_eq!(app.audit_rows().await.len(), 1);

    // A body that is not `{token}` is a `400`, not an authentication failure.
    let fresh = app_with(
        &yaml(&tokens, "tokens", "", "", ""),
        Some(Arc::new(store.clone())),
        Arc::new(MemoryAudit::new()),
        noop_meter(),
    );
    let reply = fresh
        .send(Method::POST, "/auth/token", &[], Some("{\"nope\":1}"))
        .await;
    assert_eq!(reply.status, 400, "{}", reply.body);
}

/// [`MemoryAudit`] whose `begin` fails while `fail` is set.
#[derive(Default)]
struct FailingBegin {
    inner: MemoryAudit,
    fail: AtomicBool,
}

#[async_trait]
impl AuditStore for FailingBegin {
    async fn begin(&self, e: NewAuditEvent) -> Result<i64, AuditError> {
        match self.fail.load(Ordering::SeqCst) {
            true => Err(AuditError::Backend("system DB unavailable".into())),
            false => self.inner.begin(e).await,
        }
    }
    async fn finish(
        &self,
        id: i64,
        result: AuditResult,
        status: u16,
        detail: Option<&str>,
    ) -> Result<(), AuditError> {
        self.inner.finish(id, result, status, detail).await
    }
    async fn record_denied(&self, e: NewAuditEvent, detail: &str) -> Result<i64, AuditError> {
        self.inner.record_denied(e, detail).await
    }
    async fn list(&self, f: AuditFilter) -> Result<Vec<AuditEvent>, AuditError> {
        self.inner.list(f).await
    }
    async fn prune(&self, before: i64) -> Result<u64, AuditError> {
        self.inner.prune(before).await
    }
}

#[tokio::test]
async fn sign_in_refused_when_audit_begin_fails() {
    let tokens = make_tokens();
    let store = MemoryStore::default();
    let audit = Arc::new(FailingBegin {
        fail: AtomicBool::new(true),
        ..FailingBegin::default()
    });
    let app = app_with(
        &yaml(&tokens, "tokens", "", "", ""),
        Some(Arc::new(store.clone())),
        audit.clone(),
        noop_meter(),
    );
    let reply = app.sign_in(&tokens.operator).await;
    assert_eq!(reply.status, 503, "{}", reply.body);
    assert_eq!(reply.body["detail"], "audit log unavailable");
    assert!(reply.set_cookie().is_none());
    assert!(app.audit_rows().await.is_empty());

    audit.fail.store(false, Ordering::SeqCst);
    let reply = app.sign_in(&tokens.operator).await;
    assert_eq!(reply.status, 204, "{}", reply.body);
}

#[tokio::test]
async fn token_sign_in_disabled_when_ui_token_sign_in_false_or_no_session_section() {
    let tokens = make_tokens();
    let store = MemoryStore::default();
    let off = build(
        &yaml(&tokens, "tokens", "", "", "ui: { token_sign_in: false }"),
        &store,
    );
    let without_session = app_with(
        &format!(
            "listen: \"127.0.0.1:8464\"
auth:
  methods: [tokens]
  tokens: [{{ id: ci-bot, hash: \"{}\", role: operator }}]
",
            tokens.operator_hash
        ),
        None,
        Arc::new(MemoryAudit::new()),
        noop_meter(),
    );
    let proxy_only = build(
        &yaml(
            &tokens,
            "proxy",
            "proxy: { trusted_cidrs: [\"10.0.0.0/8\"] }",
            "",
            "",
        ),
        &store,
    );
    // Why the page offers no token form, so it can say so instead of looping (D8).
    for (app, unavailable) in [
        (&off, serde_json::json!("disabled")),
        (&without_session, serde_json::json!("no_session")),
        (&proxy_only, serde_json::Value::Null),
    ] {
        let reply = app.sign_in(&tokens.operator).await;
        assert_eq!(reply.status, 404, "{}", reply.body);
        assert!(reply.set_cookie().is_none());
        assert!(app.audit_rows().await.is_empty());
        let options = app.send(Method::GET, "/auth/options", &[], None).await;
        assert_eq!(options.body["token_sign_in"], false, "{}", options.body);
        assert_eq!(
            options.body["token_sign_in_unavailable"], unavailable,
            "{}",
            options.body
        );
    }
    // Without a session section a cookie means nothing, and logout is `401`.
    let reply = without_session
        .send(Method::POST, "/auth/logout", &[], Some("{}"))
        .await;
    assert_eq!(reply.status, 401);
}

#[tokio::test]
async fn options_lists_methods() {
    let tokens = make_tokens();
    let store = MemoryStore::default();
    let app = build(&yaml(&tokens, "tokens, oidc", "", "", ""), &store);
    let reply = app.send(Method::GET, "/auth/options", &[], None).await;
    assert_eq!(reply.status, 200);
    assert_eq!(
        reply.body,
        serde_json::json!({
            "methods": ["tokens", "oidc"],
            "oidc": { "display_name": "Single sign-on" },
            "token_sign_in": true,
            "token_sign_in_unavailable": null,
            "proxy_logout_url": null,
        })
    );

    let app = build(
        &yaml(
            &tokens,
            "proxy",
            "proxy: { trusted_cidrs: [\"10.0.0.0/8\"] }",
            "",
            "ui: { proxy_logout_url: \"https://sso.example/logout\" }",
        ),
        &store,
    );
    let reply = app.send(Method::GET, "/auth/options", &[], None).await;
    assert_eq!(
        reply.body,
        serde_json::json!({
            "methods": ["proxy"],
            "oidc": null,
            "token_sign_in": false,
            "token_sign_in_unavailable": null,
            "proxy_logout_url": "https://sso.example/logout",
        })
    );

    // Anything else under `/auth` is a `404` problem, never the UI.
    for path in ["/auth", "/auth/", "/auth/nope", "/auth/options/deeper"] {
        let reply = app.send(Method::GET, path, &[], None).await;
        assert_eq!(reply.status, 404, "{path}");
        assert_eq!(reply.headers["content-type"], "application/problem+json");
    }
}

/// [`MemoryStore`] that holds its `hold_at`th call of `load` or `save` (counting from 1) until
/// released.
#[derive(Debug, Clone, Default)]
struct Gated {
    inner: MemoryStore,
    calls: Arc<AtomicUsize>,
    hold_at: Arc<AtomicUsize>,
    reached: Arc<tokio::sync::Notify>,
    release: Arc<tokio::sync::Notify>,
}

#[async_trait]
impl SessionStore for Gated {
    async fn create(&self, record: &mut Record) -> tower_sessions::session_store::Result<()> {
        self.inner.create(record).await
    }
    async fn save(&self, record: &Record) -> tower_sessions::session_store::Result<()> {
        self.gate().await;
        self.inner.save(record).await
    }
    async fn load(&self, id: &Id) -> tower_sessions::session_store::Result<Option<Record>> {
        self.gate().await;
        self.inner.load(id).await
    }
    async fn delete(&self, id: &Id) -> tower_sessions::session_store::Result<()> {
        self.inner.delete(id).await
    }
}

impl Gated {
    async fn gate(&self) {
        let n = self.calls.fetch_add(1, Ordering::SeqCst) + 1;
        if n == self.hold_at.load(Ordering::SeqCst) {
            self.reached.notify_one();
            self.release.notified().await;
        }
    }
}

/// A request that loaded its session before a logout finishes after it: it must not store the
/// session again, so the cookie stays dead (a stolen cookie does not survive sign-out).
#[tokio::test]
async fn logout_during_a_request_is_not_undone() {
    let tokens = make_tokens();
    let store = Gated::default();
    let app = Arc::new(app_with(
        &yaml(&tokens, "tokens", "", "", ""),
        Some(Arc::new(store.clone())),
        Arc::new(MemoryAudit::new()),
        noop_meter(),
    ));
    let cookie = app.session(&tokens.operator).await;
    let id = session_id(&cookie);
    let record = store.inner.load(&id).await.unwrap().unwrap();
    let csrf = record.data[SESSION_KEY]["csrf_token"]
        .as_str()
        .unwrap()
        .to_owned();

    // Request A: its first request renews the idle expiry, so it saves after the handler. Its
    // first store call (the load) authenticates; the second, whatever the save does first, is
    // held until the logout is done.
    store
        .hold_at
        .store(store.calls.load(Ordering::SeqCst) + 2, Ordering::SeqCst);
    let request = {
        let (app, cookie) = (Arc::clone(&app), cookie.clone());
        tokio::spawn(async move { app.me(&cookie).await })
    };
    store.reached.notified().await;
    let reply = app
        .send(
            Method::POST,
            "/auth/logout",
            &[("cookie", &cookie), ("x-walle-csrf", &csrf)],
            Some("{}"),
        )
        .await;
    assert_eq!(reply.status, 200, "{}", reply.body);
    assert!(store.inner.load(&id).await.unwrap().is_none());
    store.release.notify_one();
    let first = request.await.unwrap();
    assert_eq!(first.status, 200, "{}", first.body);

    assert!(store.inner.load(&id).await.unwrap().is_none());
    assert_eq!(app.me(&cookie).await.status, 401);
}

/// A [`MemoryStore`] whose `load` fails while `down` is set.
#[derive(Debug, Clone, Default)]
struct Flaky {
    inner: MemoryStore,
    down: Arc<AtomicBool>,
}

#[async_trait]
impl SessionStore for Flaky {
    async fn create(&self, record: &mut Record) -> tower_sessions::session_store::Result<()> {
        self.inner.create(record).await
    }
    async fn save(&self, record: &Record) -> tower_sessions::session_store::Result<()> {
        self.inner.save(record).await
    }
    async fn load(&self, id: &Id) -> tower_sessions::session_store::Result<Option<Record>> {
        match self.down.load(Ordering::SeqCst) {
            true => Err(tower_sessions::session_store::Error::Backend(
                "system DB unavailable".into(),
            )),
            false => self.inner.load(id).await,
        }
    }
    async fn delete(&self, id: &Id) -> tower_sessions::session_store::Result<()> {
        self.inner.delete(id).await
    }
}

/// A session store outage is a `503`: not an authentication failure, so it is not counted and
/// spends nothing of the peer's failure budget (which bearer callers behind a proxy share).
#[tokio::test]
async fn failing_store_is_503_and_spends_no_failure_budget() {
    let tokens = make_tokens();
    let store = Flaky::default();
    let metrics = walle_telemetry::testing::MetricsCapture::new();
    let app = app_with(
        &yaml(
            &tokens,
            "tokens",
            "",
            "",
            "rate_limit: { auth_failures_per_minute: 1 }",
        ),
        Some(Arc::new(store.clone())),
        Arc::new(MemoryAudit::new()),
        metrics.meter(),
    );
    let cookie = app.session(&tokens.operator).await;
    store.down.store(true, Ordering::SeqCst);
    for _ in 0..3 {
        let reply = app.me(&cookie).await;
        assert_eq!(reply.status, 503, "{}", reply.body);
    }
    let reply = app
        .send(
            Method::POST,
            "/auth/logout",
            &[("cookie", &cookie)],
            Some("{}"),
        )
        .await;
    assert_eq!(reply.status, 503, "{}", reply.body);
    assert_eq!(
        metrics
            .collect()
            .await
            .counter("walle.api.auth.failures", &[]),
        None
    );
    // Bearer callers are unaffected, and the whole budget is left: one failure is a `401`.
    let bearer = |token: &str| format!("Bearer {token}");
    let me = |token: String| {
        let app = &app;
        async move {
            app.send(
                Method::GET,
                "/api/v1/me",
                &[("authorization", &token)],
                None,
            )
            .await
            .status
        }
    };
    assert_eq!(me(bearer(&tokens.operator)).await, 200);
    assert_eq!(me(bearer("walle.ci-bot.wrong")).await, 401);
    assert_eq!(me(bearer("walle.ci-bot.wrong")).await, 429);

    // The store is back: the session was kept.
    store.down.store(false, Ordering::SeqCst);
    let fresh = app_with(
        &yaml(&tokens, "tokens", "", "", ""),
        Some(Arc::new(store.clone())),
        Arc::new(MemoryAudit::new()),
        noop_meter(),
    );
    assert_eq!(fresh.me(&cookie).await.status, 200);
}

/// A stored record that does not decode is a bad session: ended, and the caller has none.
#[tokio::test]
async fn undecodable_record_ends_the_session() {
    let tokens = make_tokens();
    let store = MemoryStore::default();
    let app = build(&yaml(&tokens, "tokens", "", "", ""), &store);
    let mut record = Record {
        id: Id::default(),
        data: HashMap::from([(
            SESSION_KEY.to_owned(),
            serde_json::json!("not session data"),
        )]),
        expiry_date: OffsetDateTime::now_utc() + cookie::time::Duration::hours(1),
    };
    store.create(&mut record).await.unwrap();
    let mut jar = CookieJar::new();
    jar.private_mut(&key())
        .add(Cookie::new("walle_session", record.id.to_string()));
    let cookie = format!(
        "walle_session={}",
        jar.get("walle_session").unwrap().value()
    );
    let reply = app.me(&cookie).await;
    assert_eq!(reply.status, 401, "{}", reply.body);
    assert!(store.load(&record.id).await.unwrap().is_none());
}

/// The idle expiry is renewed (a store write and a new cookie) only when it moves by more than
/// a minute, so most requests write nothing.
#[tokio::test]
async fn idle_renewal_is_throttled() {
    let tokens = make_tokens();
    let store = MemoryStore::default();
    let app = build(&yaml(&tokens, "tokens", "", "", ""), &store);
    let cookie = app.session(&tokens.operator).await;
    let first = app.me(&cookie).await;
    assert!(first.set_cookie().is_some(), "the first request renews");
    for _ in 0..3 {
        let next = app.me(&cookie).await;
        assert_eq!(next.status, 200);
        assert!(next.set_cookie().is_none(), "{:?}", next.set_cookie());
        assert_eq!(
            next.body["session"]["expires_at"],
            first.body["session"]["expires_at"]
        );
    }
    // A renewal older than the step is renewed again.
    let id = session_id(&cookie);
    let mut record = store.load(&id).await.unwrap().unwrap();
    let stale = record.data["walle.expires_at"]
        .as_str()
        .unwrap()
        .parse::<i64>()
        .unwrap()
        - 2 * 60 * 1_000_000;
    record.data.insert(
        "walle.expires_at".into(),
        serde_json::json!(stale.to_string()),
    );
    store.save(&record).await.unwrap();
    let renewed = app.me(&cookie).await;
    assert!(renewed.set_cookie().is_some());
    assert_ne!(
        renewed.body["session"]["expires_at"],
        first.body["session"]["expires_at"]
    );
}

/// Sign-in against the system DB's `walle.sessions` (migration 0014), through the store the
/// binary uses.
#[tokio::test]
#[ignore = "needs Docker"]
async fn pg_session_store_round_trip() {
    use walle_log_sql::PgSessions;

    let pg = walle_testkit::pg::PgContainer::start().await;
    pg.create_db("sessions").await;
    let url = pg.url("sessions");
    let before = walle_log_sql::migrations::status(&url).await.unwrap();
    assert!(
        before
            .pending
            .iter()
            .any(|m| m.version == 14 && m.description == "sessions"),
        "{before:?}"
    );
    let status = walle_log_sql::migrations::apply(&url, Duration::from_secs(30))
        .await
        .unwrap();
    assert!(status.is_current(), "{status:?}");
    assert!(status.unknown.is_empty());

    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(2)
        .connect(&url)
        .await
        .unwrap();
    let store = PgSessions::new(pool.clone());
    let tokens = make_tokens();
    let app = app_with(
        &yaml(&tokens, "tokens", "", "", ""),
        Some(Arc::new(store.clone())),
        Arc::new(MemoryAudit::new()),
        noop_meter(),
    );
    let rows = || async {
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM walle.sessions")
            .fetch_one(&pool)
            .await
            .unwrap()
    };
    assert_eq!(rows().await, 0);

    let cookie = app.session(&tokens.operator).await;
    assert_eq!(rows().await, 1);
    let id: String = sqlx::query_scalar("SELECT id FROM walle.sessions")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(id, session_id(&cookie).to_string());
    let future: bool = sqlx::query_scalar("SELECT expiry_date > now() FROM walle.sessions")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert!(future);

    let me = app.me(&cookie).await;
    assert_eq!(me.status, 200, "{}", me.body);
    assert_eq!(me.body["subject"], "token:ci-bot");
    let csrf = me.body["session"]["csrf_token"]
        .as_str()
        .unwrap()
        .to_owned();

    let reply = app
        .send(
            Method::POST,
            "/auth/logout",
            &[("cookie", &cookie), ("x-walle-csrf", &csrf)],
            Some("{}"),
        )
        .await;
    assert_eq!(reply.status, 200, "{}", reply.body);
    assert_eq!(rows().await, 0);
    assert_eq!(app.me(&cookie).await.status, 401);

    // `save` only updates: saving the ended session does not bring its row back.
    let record = Record {
        id: session_id(&cookie),
        data: HashMap::new(),
        expiry_date: OffsetDateTime::now_utc() + cookie::time::Duration::hours(1),
    };
    store.save(&record).await.unwrap();
    assert_eq!(rows().await, 0);
    // An existing row is updated, and loads back.
    let cookie = app.session(&tokens.operator).await;
    let id = session_id(&cookie);
    let mut record = store.load(&id).await.unwrap().unwrap();
    // (Text, not a number: MessagePack cannot carry a JSON number back under `arbitrary_precision`.)
    record.data.insert("extra".into(), serde_json::json!("x"));
    store.save(&record).await.unwrap();
    assert_eq!(store.load(&id).await.unwrap().unwrap().data["extra"], "x");
    assert_eq!(app.me(&cookie).await.status, 200);

    // A row that does not decode is a bad session (`401`, row deleted), not an outage.
    sqlx::query("UPDATE walle.sessions SET data = '\\x00'::bytea")
        .execute(&pool)
        .await
        .unwrap();
    let reply = app.me(&cookie).await;
    assert_eq!(reply.status, 401, "{}", reply.body);
    assert_eq!(rows().await, 0);

    // Expired rows go with the deletion task's query.
    use tower_sessions::ExpiredDeletion as _;
    app.session(&tokens.operator).await;
    sqlx::query("UPDATE walle.sessions SET expiry_date = now() - interval '1 minute'")
        .execute(&pool)
        .await
        .unwrap();
    store.delete_expired().await.unwrap();
    assert_eq!(rows().await, 0);
}

/// A request with no credentials at all, or with a session that only ran past its idle timeout
/// or `max_age`, is a `401` that is counted but never spends the peer's failure budget: a
/// browser that loads the UI signed out sends several. A bad token or a cookie the key does not
/// decrypt still does.
#[tokio::test]
async fn credential_less_requests_spend_no_failure_budget() {
    let tokens = make_tokens();
    let store = MemoryStore::default();
    let metrics = walle_telemetry::testing::MetricsCapture::new();
    let app = app_with(
        &yaml(
            &tokens,
            "tokens, oidc",
            "group_roles: { walle-ops: viewer }",
            "",
            "rate_limit: { auth_failures_per_minute: 3 }",
        ),
        Some(Arc::new(store.clone())),
        Arc::new(MemoryAudit::new()),
        metrics.meter(),
    );
    for i in 0..20 {
        let reply = app.send(Method::GET, "/api/v1/me", &[], None).await;
        assert_eq!(reply.status, 401, "request {i}: {}", reply.body);
    }
    // Sessions past their idle timeout (the store no longer loads them) or their max_age.
    let thirteen_hours = 13 * 60 * 60 * 1_000_000;
    for i in 0..5 {
        let idle = insert_session(&store, "walle_session", &oidc_data(&[], now_micros()), -1).await;
        assert_eq!(app.me(&idle).await.status, 401, "idle {i}");
        let old = oidc_data(&["walle-ops"], now_micros() - thirteen_hours);
        let old = insert_session(&store, "walle_session", &old, 3600).await;
        assert_eq!(app.me(&old).await.status, 401, "max_age {i}");
    }
    let snapshot = metrics.collect().await;
    assert_eq!(
        snapshot.counter("walle.api.auth.failures", &[("reason", "no credentials")]),
        Some(25.0)
    );
    assert_eq!(
        snapshot.counter("walle.api.auth.failures", &[("reason", "session expired")]),
        Some(5.0)
    );
    // The whole budget is left: three forged cookies are `401`, the fourth is over it.
    for i in 0..3 {
        let reply = app.me("walle_session=forged").await;
        assert_eq!(reply.status, 401, "forged {i}");
    }
    assert_eq!(app.me("walle_session=forged").await.status, 429);
    assert_eq!(
        metrics.collect().await.counter(
            "walle.api.auth.failures",
            &[
                ("method", "session"),
                ("reason", "undecryptable session cookie")
            ]
        ),
        // The fourth is counted too, then refused by the limiter.
        Some(4.0)
    );
}

/// Bad bearer tokens spend the failure budget: `429` beyond it.
#[tokio::test]
async fn bad_tokens_still_hit_the_failure_limit() {
    let tokens = make_tokens();
    let store = MemoryStore::default();
    let app = build(
        &yaml(
            &tokens,
            "tokens",
            "",
            "",
            "rate_limit: { auth_failures_per_minute: 3 }",
        ),
        &store,
    );
    let mut statuses = Vec::new();
    for _ in 0..5 {
        let reply = app
            .send(
                Method::GET,
                "/api/v1/me",
                &[("authorization", "Bearer walle.ci-bot.wrong")],
                None,
            )
            .await;
        statuses.push(reply.status.as_u16());
    }
    assert_eq!(statuses, [401, 401, 401, 429, 429]);
}
