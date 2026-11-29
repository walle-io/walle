//! The browser sign-in routes under `/auth` (D2), outside `/api/v1` and the OpenAPI document:
//!
//! | Route | Auth | |
//! |---|---|---|
//! | `GET /auth/options` | none | how a browser can sign in |
//! | `GET /auth/login?return_to=` | none | OIDC sign-in (D12): `302` to the IdP and the flow cookie; before the first discovery a `503` page to `/sign-in?error=idp_unavailable` |
//! | `GET /auth/callback?code=&state=` | flow cookie (failures rate-limited) | creates the session: a `200` meta-refresh page to `return_to` (D10) |
//! | `POST /auth/token` `{token}` | none (failures rate-limited) | token sign-in (D8): `204` and the session cookie |
//! | `POST /auth/logout` | session and CSRF token | ends the session: `{ redirect }` (D15) |
//!
//! Every other path under `/auth` answers a `404` problem, so the UI never answers one. The two
//! routes a browser navigates to (`login` and `callback`) answer every refusal with a tiny page
//! that goes back to `/sign-in?error=…`, keeping the status; the fetch routes answer problems.

use std::net::SocketAddr;

use axum::extract::rejection::QueryRejection;
use axum::extract::{ConnectInfo, Query, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{any, get, post};
use axum::{Extension, Json, Router, middleware};
use openidconnect::core::{CoreAuthenticationFlow, CoreGenderClaim};
use openidconnect::{
    AuthorizationCode, ClientId, CsrfToken, LogoutRequest, Nonce, OAuth2TokenResponse as _,
    PkceCodeChallenge, PkceCodeVerifier, PostLogoutRedirectUrl, RedirectUrl, RequestTokenError,
    Scope, TokenResponse as _,
};
use opentelemetry::KeyValue;
use serde::Deserialize;
use tower_http::timeout::TimeoutLayer;
use tower_sessions::Session;

use crate::audit::{SignInAudit, SignInError};
use crate::auth::{AuthFailure, PrincipalKind, Role};
use crate::config::AuthMethod;
use crate::context::ApiContext;
use crate::dto::{AuthOptions, Logout, TokenSignIn};
use crate::error::{ApiError, JsonBody};
use crate::oidc::claims::Identity;
use crate::oidc::flow::{FlowCookie, sanitize_return_to};
use crate::oidc::{IdToken, Oidc, OidcError, UserInfoClaims};
use crate::session::{SESSION_KEY, SessionData, SessionKind};
use crate::state::ApiState;
use crate::trace::{REQUEST_TIMEOUT, X_REQUEST_ID};

/// Where the browser goes after signing out of a session without an IdP logout.
pub const SIGNED_OUT: &str = "/signed-out";

/// The `/auth` routes, with their `404` catch-alls.
pub fn router(state: ApiState) -> Router {
    let authenticated = middleware::from_fn_with_state(state.clone(), crate::auth::authenticate);
    Router::new()
        .route("/auth/options", get(options))
        .route("/auth/login", get(oidc_login))
        .route("/auth/callback", get(oidc_callback))
        .route("/auth/token", post(token_sign_in))
        .route("/auth/logout", post(logout).route_layer(authenticated))
        .route("/auth", any(not_found))
        .route("/auth/", any(not_found))
        .route("/auth/{*rest}", any(not_found))
        .layer(TimeoutLayer::with_status_code(
            StatusCode::SERVICE_UNAVAILABLE,
            REQUEST_TIMEOUT,
        ))
        .with_state(state)
}

async fn not_found() -> StatusCode {
    StatusCode::NOT_FOUND
}

fn request_id(headers: &HeaderMap) -> String {
    headers
        .get(X_REQUEST_ID)
        .and_then(|v| v.to_str().ok())
        .unwrap_or_default()
        .to_owned()
}

/// `GET /auth/options`.
async fn options(State(state): State<ApiState>) -> Json<AuthOptions> {
    Json(AuthOptions {
        methods: state.auth_methods.iter().map(|m| m.as_str()).collect(),
        oidc: state.oidc.as_ref().map(|oidc| crate::dto::OidcOptions {
            display_name: oidc.config.display_name.clone(),
        }),
        token_sign_in: state.token_sign_in(),
        token_sign_in_unavailable: state.token_sign_in_unavailable(),
        proxy_logout_url: state.ui.proxy_logout_url.as_ref().map(|u| u.to_string()),
    })
}

/// `POST /auth/token` (D8): verifies the token as a bearer token is verified, then creates a new
/// session that acts as the token. `404` unless token sign-in is on.
///
/// A token that does not verify is a `401` that is logged, counted in
/// `walle.api.auth.failures{method="tokens"}` and against the peer's failure limit (then `429`),
/// and not audited (D16). A valid one is audited `sign_in`: the `started` row is stored before
/// the session (`503`, and no cookie, when it cannot be), then `ok`.
async fn token_sign_in(
    State(state): State<ApiState>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    session: Option<Extension<Session>>,
    headers: HeaderMap,
    body: Result<JsonBody<TokenSignIn>, Response>,
) -> Response {
    let (Some(Extension(session)), Some(tokens), true) =
        (session, state.tokens.clone(), state.token_sign_in())
    else {
        return StatusCode::NOT_FOUND.into_response();
    };
    if let Some(retry_after) = state.limits.auth_blocked(peer.ip()) {
        return crate::auth::auth_rate_limited(&state, peer, retry_after);
    }
    let JsonBody(body) = match body {
        Ok(body) => body,
        Err(rejection) => return rejection,
    };
    let verified = tokio::time::timeout(state.auth.timeout(), tokens.verify_token(&body.token));
    let principal = match verified.await {
        Err(_) => {
            tracing::warn!(%peer, "token sign-in timed out");
            return ApiError::Unavailable("authentication timed out".into()).into_response();
        }
        Ok(Err(reason)) => {
            let failure = AuthFailure {
                method: "tokens",
                reason,
            };
            return crate::auth::refuse(&state, peer, failure);
        }
        Ok(Ok(principal)) => principal,
    };
    let token_id = principal
        .subject
        .strip_prefix("token:")
        .unwrap_or_default()
        .to_owned();
    let Some(fingerprint) = tokens.fingerprint(&token_id).map(str::to_owned) else {
        return ApiError::Internal.into_response();
    };
    let request_id = request_id(&headers);
    let audit = match SignInAudit::begin(
        &state,
        peer,
        &request_id,
        "sign_in",
        &principal.subject,
        crate::audit::kind_name(PrincipalKind::Token),
        serde_json::json!({ "token_id": token_id }),
    )
    .await
    {
        Ok(audit) => audit,
        Err(error) => return error.into_response(),
    };
    let created = async {
        let data = SessionData {
            subject: principal.subject.clone(),
            kind: SessionKind::Token,
            groups: Vec::new(),
            issuer: None,
            sub: None,
            id_token: None,
            token_fingerprint: Some(fingerprint),
            issued_at: now_micros(),
            csrf_token: crate::session::new_csrf_token()?,
        };
        crate::session::start(&session, data).await?;
        // Stored now, so the `ok` row never names a session that does not exist.
        session.save().await.map_err(|error| {
            tracing::error!(%error, "cannot store a new session");
            ApiError::Unavailable("session store unavailable".into())
        })
    };
    match created.await {
        Ok(()) => {
            audit.finish(Ok(StatusCode::NO_CONTENT)).await;
            tracing::info!(%peer, subject = %principal.subject, "token sign-in");
            StatusCode::NO_CONTENT.into_response()
        }
        Err(error) => {
            audit
                .finish(Err(SignInError::Error {
                    status: error.status(),
                    detail: error.to_string(),
                }))
                .await;
            // A failed sign-in leaves no session behind.
            crate::session::end(&session).await;
            error.into_response()
        }
    }
}

/// `POST /auth/logout` (D15): needs a session and its CSRF token (the authentication middleware
/// checks it). Deletes the session, clears the cookie, audits `sign_out` and answers where the
/// browser goes next: for an OIDC session whose provider has an `end_session_endpoint`, the
/// RP-initiated logout URL (`id_token_hint`, `client_id`, `post_logout_redirect_uri`), else
/// `/signed-out`. A sign-out is never refused for the audit log: a failure to audit it is
/// logged.
async fn logout(
    context: ApiContext,
    session: Option<Extension<Session>>,
) -> Result<Json<Logout>, ApiError> {
    let (Some(_), Some(Extension(session))) = (&context.principal.session, session) else {
        return Err(ApiError::Unauthenticated);
    };
    let data = match session.get::<SessionData>(SESSION_KEY).await {
        Ok(data) => data,
        // Ended either way, below.
        Err(error) if crate::session::is_undecodable(&error) => None,
        Err(error) => {
            tracing::error!(%error, "cannot load the session to sign out");
            return Err(ApiError::Unavailable("session store unavailable".into()));
        }
    };
    let params = match (context.principal.kind, &data) {
        (PrincipalKind::Oidc, Some(data)) => serde_json::json!({
            "iss": data.issuer,
            "sub": data.sub,
        }),
        _ => serde_json::json!({
            "token_id": context.principal.subject.strip_prefix("token:"),
        }),
    };
    // An OIDC session goes on to the provider's logout when it has one (D15).
    let redirect = match (context.principal.kind, &data, &context.state.oidc) {
        (PrincipalKind::Oidc, Some(data), Some(oidc)) => end_session_url(oidc, data),
        _ => None,
    }
    .unwrap_or_else(|| SIGNED_OUT.into());
    let ended = crate::session::try_end(&session).await;
    let outcome = ended
        .as_ref()
        .map(|_| ())
        .map_err(|error| SignInError::Error {
            status: error.status(),
            detail: error.to_string(),
        });
    if let Err(error) = crate::audit::record_sign_out(
        &context.state,
        context.peer,
        &context.request_id,
        &context.principal.subject,
        crate::audit::kind_name(context.principal.kind),
        params,
        outcome,
    )
    .await
    {
        tracing::error!(%error, subject = %context.principal.subject, "sign-out not audited");
    }
    ended?;
    tracing::info!(peer = %context.peer, subject = %context.principal.subject, "sign-out");
    Ok(Json(Logout { redirect }))
}

fn now_micros() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_micros()).unwrap_or(i64::MAX))
}

/// Where a sign-in the IdP or walle refused sends the browser: the sign-in page, with why.
pub const SIGN_IN_FAILED: &str = "/sign-in?error=sign_in_failed";

/// Where `/auth/login` sends the browser before the provider is first discovered.
pub const SIGN_IN_IDP_UNAVAILABLE: &str = "/sign-in?error=idp_unavailable";

/// Where a user whose groups map to no role is sent (D13).
pub const SIGN_IN_NO_ROLE: &str = "/sign-in?error=no_role";

/// The audit actor of a sign-in that failed before the user was known.
pub const UNKNOWN_ACTOR: &str = "unknown";

/// The scopes always requested besides `openid`, which the client adds itself.
const SCOPES: [&str; 2] = ["profile", "email"];

/// `GET /auth/login`'s query.
#[derive(Deserialize)]
struct LoginQuery {
    return_to: Option<String>,
}

/// `GET /auth/callback`'s query: a code and its state, or the IdP's error and the state.
#[derive(Deserialize)]
struct CallbackQuery {
    code: Option<String>,
    state: Option<String>,
    error: Option<String>,
    /// RFC 9207: when the provider sends it, it must be the issuer.
    iss: Option<String>,
}

/// The headers of every sign-in flow answer: never cached, and no `Referer` carrying the code.
fn no_store(response: &mut Response) {
    let headers = response.headers_mut();
    headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    headers.insert(
        header::REFERRER_POLICY,
        HeaderValue::from_static("no-referrer"),
    );
}

/// `GET /auth/login?return_to=` (D12): starts an OIDC sign-in. `302` to the provider's
/// authorization endpoint (code flow, PKCE `S256`, `state`, `nonce`, scopes `openid profile
/// email` and `api.auth.oidc.scopes`), with the flow cookie. Until the provider is first
/// discovered, a `503` landing page to `/sign-in?error=idp_unavailable`; `404` without OIDC.
async fn oidc_login(
    State(state): State<ApiState>,
    query: Result<Query<LoginQuery>, QueryRejection>,
) -> Response {
    let (Some(oidc), Some(settings)) = (state.oidc.clone(), state.session.as_ref()) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let return_to = query.ok().and_then(|Query(query)| query.return_to);
    let return_to = sanitize_return_to(return_to.as_deref());
    let Some(discovered) = oidc.provider.current() else {
        tracing::warn!("oidc sign-in refused: the identity provider is not discovered yet");
        return landing(StatusCode::SERVICE_UNAVAILABLE, SIGN_IN_IDP_UNAVAILABLE);
    };
    let client = oidc.provider.client(
        &discovered,
        RedirectUrl::from_url(oidc.config.redirect_url.clone()),
    );
    let (challenge, verifier) = PkceCodeChallenge::new_random_sha256();
    let mut request = client
        .authorize_url(
            CoreAuthenticationFlow::AuthorizationCode,
            CsrfToken::new_random,
            Nonce::new_random,
        )
        .set_pkce_challenge(challenge);
    let mut scopes: Vec<&str> = SCOPES.to_vec();
    for scope in &oidc.config.scopes {
        if scope != "openid" && !scopes.contains(&scope.as_str()) {
            scopes.push(scope);
        }
    }
    for scope in scopes {
        request = request.add_scope(Scope::new(scope.to_owned()));
    }
    let (url, csrf, nonce) = request.url();
    let flow = FlowCookie::new(
        csrf.secret().clone(),
        nonce.secret().clone(),
        verifier.secret().clone(),
        return_to,
    );
    let Ok(location) = HeaderValue::from_str(url.as_str()) else {
        return ApiError::Internal.into_response();
    };
    let mut response = StatusCode::FOUND.into_response();
    response.headers_mut().insert(header::LOCATION, location);
    response.headers_mut().insert(
        header::SET_COOKIE,
        flow.seal(&settings.config.key.cookie_key(), settings.secure),
    );
    no_store(&mut response);
    response
}

/// Whether `a` and `b` are equal, in time that does not depend on where they differ.
fn same_secret(a: &str, b: &str) -> bool {
    blake3::hash(a.as_bytes()) == blake3::hash(b.as_bytes())
}

/// The tiny page the callback answers with (D10): the `Strict` session cookie set by this
/// cross-site navigation would not be sent on a `302` that follows it, so the page's
/// `<meta http-equiv="refresh">` makes a same-site navigation to `to`, which sends it. No script,
/// so the CSP holds.
fn landing(status: StatusCode, to: &str) -> Response {
    let to = escape_html(to);
    let body = format!(
        "<!doctype html>\n<html lang=\"en\"><head><meta charset=\"utf-8\">\
         <meta http-equiv=\"refresh\" content=\"0;url={to}\"><title>walle</title></head>\
         <body><p><a href=\"{to}\">Continue</a></p></body></html>\n"
    );
    let mut response = (
        status,
        [
            (header::CONTENT_TYPE, "text/html; charset=utf-8"),
            (
                header::CONTENT_SECURITY_POLICY,
                "default-src 'none'; frame-ancestors 'none'",
            ),
        ],
        body,
    )
        .into_response();
    response.extensions_mut().insert(crate::error::KeepBody);
    no_store(&mut response);
    response
}

/// `response` (a refusal of a browser navigation) as a [`landing`] page to `to`: its status and
/// its `WWW-Authenticate` and `Retry-After` headers are kept, its JSON problem body is not.
fn as_landing(response: Response, to: &str) -> Response {
    let mut page = landing(response.status(), to);
    for name in [header::WWW_AUTHENTICATE, header::RETRY_AFTER] {
        if let Some(value) = response.headers().get(&name) {
            page.headers_mut().insert(name, value.clone());
        }
    }
    page
}

fn escape_html(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for c in text.chars() {
        match c {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&#39;"),
            c => out.push(c),
        }
    }
    out
}

/// `text`, at most 200 characters: an IdP's error code is quoted in the audit detail.
fn short(text: &str) -> String {
    text.chars().filter(|c| !c.is_control()).take(200).collect()
}

/// Why a callback with a valid flow did not sign the user in (D16).
struct Refusal {
    /// The username, once the ID token verified; else [`UNKNOWN_ACTOR`].
    actor: String,
    params: serde_json::Value,
    error: SignInError,
}

impl Refusal {
    fn error(status: StatusCode, detail: impl Into<String>) -> Self {
        Self {
            actor: UNKNOWN_ACTOR.into(),
            params: serde_json::json!({}),
            error: SignInError::Error {
                status,
                detail: detail.into(),
            },
        }
    }
}

/// A verified sign-in, not yet a session.
struct Verified {
    identity: Identity,
    role: Role,
    params: serde_json::Value,
    id_token: String,
}

/// The code exchange, the ID token check, userinfo when needed, and the role (D12, D13).
async fn verify_callback(
    oidc: &Oidc,
    flow: &FlowCookie,
    query: &CallbackQuery,
) -> Result<Verified, Refusal> {
    if let Some(error) = &query.error {
        return Err(Refusal::error(
            StatusCode::UNAUTHORIZED,
            format!("the identity provider answered {}", short(error)),
        ));
    }
    if let Some(iss) = &query.iss
        && iss.as_str() != oidc.provider.issuer().as_str()
    {
        return Err(Refusal::error(
            StatusCode::UNAUTHORIZED,
            "the callback's iss is not the issuer",
        ));
    }
    let Some(code) = &query.code else {
        return Err(Refusal::error(
            StatusCode::UNAUTHORIZED,
            "the callback has no code",
        ));
    };
    let Some(discovered) = oidc.provider.current() else {
        return Err(Refusal::error(
            StatusCode::SERVICE_UNAVAILABLE,
            "identity provider unavailable",
        ));
    };
    let client = oidc.provider.client(
        &discovered,
        RedirectUrl::from_url(oidc.config.redirect_url.clone()),
    );
    let exchange = client
        .exchange_code(AuthorizationCode::new(code.clone()))
        .map_err(|_| {
            Refusal::error(
                StatusCode::BAD_GATEWAY,
                "the identity provider has no token endpoint",
            )
        })?
        .set_pkce_verifier(PkceCodeVerifier::new(flow.pkce_verifier.clone()));
    let tokens = exchange.request_async(&oidc.http).await.map_err(|error| {
        // Never the response body: it can hold tokens.
        let detail = match &error {
            RequestTokenError::ServerResponse(response) => format!(
                "the code exchange was refused: {}",
                short(response.error().as_ref())
            ),
            RequestTokenError::Request(error) => format!("the code exchange failed: {error}"),
            RequestTokenError::Parse(..) => {
                "the code exchange's response does not parse".to_owned()
            }
            RequestTokenError::Other(_) => "the code exchange failed".to_owned(),
        };
        tracing::warn!(detail, "oidc sign-in: code exchange failed");
        Refusal::error(StatusCode::BAD_GATEWAY, detail)
    })?;
    let Some(id_token) = tokens.id_token() else {
        return Err(Refusal::error(
            StatusCode::BAD_GATEWAY,
            "the token response has no id_token",
        ));
    };
    let nonce = Nonce::new(flow.nonce.clone());
    let claims = oidc
        .provider
        .verify_id_token(id_token, &nonce)
        .await
        .map_err(|error| {
            let status = match error {
                OidcError::NotDiscovered => StatusCode::SERVICE_UNAVAILABLE,
                _ => StatusCode::UNAUTHORIZED,
            };
            tracing::warn!(%error, "oidc sign-in: ID token refused");
            Refusal::error(status, error.to_string())
        })?;
    let mut userinfo = None;
    if oidc.config.userinfo || !crate::oidc::claims::has_groups(&claims, &oidc.config) {
        match client.user_info(
            tokens.access_token().clone(),
            Some(claims.subject().clone()),
        ) {
            Ok(request) => {
                let read = request
                    .request_async::<crate::oidc::claims::ExtraClaims, _, CoreGenderClaim>(
                        &oidc.http,
                    )
                    .await;
                let read: Result<UserInfoClaims, _> = read;
                match read {
                    Ok(info) => userinfo = serde_json::to_value(&info).ok(),
                    Err(error) => {
                        let error = OidcError::UserInfo(crate::oidc::error_chain(&error));
                        tracing::warn!(%error, "oidc sign-in: userinfo failed");
                        let mut refusal =
                            Refusal::error(StatusCode::BAD_GATEWAY, error.to_string());
                        refusal.actor =
                            crate::oidc::claims::extract(&claims, None, &oidc.config).username;
                        return Err(refusal);
                    }
                }
            }
            Err(_) if oidc.config.userinfo => {
                tracing::warn!(
                    "api.auth.oidc.userinfo is true but the provider has no userinfo endpoint"
                );
            }
            Err(_) => {}
        }
    }
    let identity = crate::oidc::claims::extract(&claims, userinfo.as_ref(), &oidc.config);
    // The role alone decides (D13); permissions are recomputed per request with the session.
    let role = identity
        .groups
        .iter()
        .filter_map(|group| oidc.group_roles.get(group))
        .max()
        .copied();
    let params = serde_json::json!({
        "iss": identity.iss,
        "sub": identity.sub,
        "groups": identity.groups,
        "role": role.map(Role::as_str),
    });
    let Some(role) = role else {
        return Err(Refusal {
            actor: identity.username,
            params,
            error: SignInError::Denied("no role: the user's groups map to no role".into()),
        });
    };
    Ok(Verified {
        identity,
        role,
        params,
        id_token: id_token.to_string(),
    })
}

/// `GET /auth/callback` (D10, D12, D13, D16): finishes an OIDC sign-in.
///
/// Every refusal is a landing page to `/sign-in?error=…` with the status below. A missing,
/// undecryptable or expired flow cookie, or a `state` that is not the flow's, is a `401` that is
/// logged, counted in `walle.api.auth.failures{method="oidc"}` and against the
/// peer's failure limit (then `429`), and not audited. Past that the flow is used up (its cookie
/// is cleared) and the attempt is audited `sign_in`:
/// - `ok`: the `started` row is stored before the session (`503` when it cannot be), the session
///   is created, and the answer is a `200` page whose meta refresh goes to `return_to`;
/// - `denied` (D13): the groups map to no role, so no session; `403` to
///   `/sign-in?error=no_role`;
/// - `error`: the IdP's `error=`, a failed code exchange, an invalid ID token or userinfo, or
///   the provider taking longer than [`crate::oidc::CALLBACK_DEADLINE`] in all (`504`); to
///   `/sign-in?error=sign_in_failed`.
///
/// Counted in `walle.api.oidc.sign_ins{result}`.
async fn oidc_callback(
    State(state): State<ApiState>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    session: Option<Extension<Session>>,
    headers: HeaderMap,
    query: Result<Query<CallbackQuery>, QueryRejection>,
) -> Response {
    let (Some(oidc), Some(settings), Some(Extension(session))) =
        (state.oidc.clone(), state.session.clone(), session)
    else {
        return StatusCode::NOT_FOUND.into_response();
    };
    // A browser navigation: every refusal is a page back to sign-in, never a JSON problem.
    let refuse = |reason: &'static str| {
        let response = crate::auth::refuse(
            &state,
            peer,
            AuthFailure {
                method: "oidc",
                reason,
            },
        );
        as_landing(response, SIGN_IN_FAILED)
    };
    if let Some(retry_after) = state.limits.auth_blocked(peer.ip()) {
        let response = crate::auth::auth_rate_limited(&state, peer, retry_after);
        return as_landing(response, SIGN_IN_FAILED);
    }
    let Ok(Query(query)) = query else {
        return refuse("malformed callback");
    };
    let key = settings.config.key.cookie_key();
    let Some(flow) = FlowCookie::open(&headers, &key, settings.secure) else {
        return refuse("missing or invalid flow cookie");
    };
    if flow.expired() {
        return refuse("expired flow");
    }
    let Some(returned_state) = query.state.as_deref() else {
        return refuse("missing state");
    };
    if !same_secret(returned_state, &flow.state) {
        return refuse("state mismatch");
    }
    // The flow is used up from here, whatever happens next.
    let clear = FlowCookie::clear(settings.secure);
    let with_clear = |mut response: Response| {
        response
            .headers_mut()
            .append(header::SET_COOKIE, clear.clone());
        no_store(&mut response);
        response
    };
    let request_id = request_id(&headers);
    let count = |result: &'static str| {
        oidc.sign_ins.add(1, &[KeyValue::new("result", result)]);
    };
    // One deadline for every provider call, so a slow IdP is an audited refusal (and the flow
    // cookie is cleared) rather than the route timeout dropping the attempt unaudited.
    let verified = tokio::time::timeout(
        oidc.callback_deadline,
        verify_callback(&oidc, &flow, &query),
    )
    .await
    .unwrap_or_else(|_| {
        tracing::warn!(
            deadline = %humantime::format_duration(oidc.callback_deadline),
            "oidc sign-in: the identity provider timed out"
        );
        Err(Refusal::error(
            StatusCode::GATEWAY_TIMEOUT,
            "identity provider timed out",
        ))
    });
    let verified = match verified {
        Ok(verified) => verified,
        Err(refusal) => {
            let (result, to, status) = match &refusal.error {
                SignInError::Denied(_) => ("denied", SIGN_IN_NO_ROLE, StatusCode::FORBIDDEN),
                SignInError::Error { status, .. } => ("error", SIGN_IN_FAILED, *status),
            };
            count(result);
            if let Err(error) = crate::audit::record_sign_in(
                &state,
                peer,
                &request_id,
                &refusal.actor,
                crate::audit::kind_name(PrincipalKind::Oidc),
                refusal.params,
                Err(refusal.error),
            )
            .await
            {
                tracing::error!(%error, actor = %refusal.actor, "refused oidc sign-in not audited");
            }
            tracing::info!(%peer, actor = %refusal.actor, result, "oidc sign-in refused");
            return with_clear(landing(status, to));
        }
    };
    let audit = match SignInAudit::begin(
        &state,
        peer,
        &request_id,
        "sign_in",
        &verified.identity.username,
        crate::audit::kind_name(PrincipalKind::Oidc),
        verified.params.clone(),
    )
    .await
    {
        Ok(audit) => audit,
        Err(error) => {
            count("error");
            return with_clear(as_landing(error.into_response(), SIGN_IN_FAILED));
        }
    };
    let created = async {
        let data = SessionData {
            subject: verified.identity.username.clone(),
            kind: SessionKind::Oidc,
            groups: verified.identity.groups.clone(),
            issuer: Some(verified.identity.iss.clone()),
            sub: Some(verified.identity.sub.clone()),
            id_token: Some(verified.id_token.clone()),
            token_fingerprint: None,
            issued_at: now_micros(),
            csrf_token: crate::session::new_csrf_token()?,
        };
        crate::session::start(&session, data).await?;
        session.save().await.map_err(|error| {
            tracing::error!(%error, "cannot store a new session");
            ApiError::Unavailable("session store unavailable".into())
        })
    };
    match created.await {
        Ok(()) => {
            audit.finish(Ok(StatusCode::OK)).await;
            count("ok");
            tracing::info!(
                %peer,
                subject = %verified.identity.username,
                role = %verified.role,
                "oidc sign-in"
            );
            with_clear(landing(StatusCode::OK, &flow.return_to))
        }
        Err(error) => {
            audit
                .finish(Err(SignInError::Error {
                    status: error.status(),
                    detail: error.to_string(),
                }))
                .await;
            count("error");
            crate::session::end(&session).await;
            with_clear(as_landing(error.into_response(), SIGN_IN_FAILED))
        }
    }
}

/// The RP-initiated logout URL of `data`'s sign-in (D15), when the provider was discovered and
/// has an `end_session_endpoint`.
fn end_session_url(oidc: &Oidc, data: &SessionData) -> Option<String> {
    let discovered = oidc.provider.current()?;
    let endpoint = discovered
        .metadata
        .additional_metadata()
        .end_session_endpoint
        .clone()?;
    let mut request = LogoutRequest::from(endpoint)
        .set_client_id(ClientId::new(oidc.config.client_id.clone()))
        .set_post_logout_redirect_uri(PostLogoutRedirectUrl::from_url(
            oidc.config.post_logout_redirect(),
        ));
    if let Some(id_token) = data
        .id_token
        .as_deref()
        .and_then(|token| token.parse::<IdToken>().ok())
    {
        request = request.set_id_token_hint(&id_token);
    }
    Some(request.http_get_url().to_string())
}

impl ApiState {
    /// Whether `POST /auth/token` takes tokens: the `tokens` method is on, `api.session` is set
    /// and `api.ui.token_sign_in` is true.
    pub fn token_sign_in(&self) -> bool {
        self.session.is_some()
            && self.tokens.is_some()
            && self.ui.token_sign_in
            && self.auth_methods.contains(&AuthMethod::Tokens)
    }

    /// Why token sign-in is off although the `tokens` method is on (`/auth/options`).
    pub fn token_sign_in_unavailable(&self) -> Option<&'static str> {
        if !self.auth_methods.contains(&AuthMethod::Tokens) || self.token_sign_in() {
            return None;
        }
        match (&self.session, self.ui.token_sign_in) {
            (None, _) => Some("no_session"),
            (Some(_), false) => Some("disabled"),
            (Some(_), true) => None,
        }
    }
}
