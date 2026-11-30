//! Who a caller is: the principal, the authenticator chain and the middleware that runs it (D6).
//!
//! What a principal may do is decided by [`crate::authz`].

use std::collections::BTreeSet;
use std::fmt;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use axum::extract::{ConnectInfo, Request, State};
use axum::http::request::Parts;
use axum::http::{HeaderMap, HeaderName, HeaderValue, header};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use opentelemetry::KeyValue;
use opentelemetry::metrics::{Counter, Meter};
use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

use crate::config::{ApiConfigError, AuthConfig, AuthMethod, SessionConfig};
use crate::error::ApiError;
use crate::state::ApiState;
use crate::trace::REQUEST_TIMEOUT;

pub mod none;
pub mod proxy;
pub mod session;
pub mod tokens;

/// A caller's role. Each includes the ones below it: `viewer` < `operator` < `admin`.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    Deserialize,
    Serialize,
    ToSchema,
    schemars::JsonSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum Role {
    Viewer,
    Operator,
    Admin,
}

impl Role {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Viewer => "viewer",
            Self::Operator => "operator",
            Self::Admin => "admin",
        }
    }
}

impl fmt::Display for Role {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// A permission no role implies; it is granted explicitly.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    Deserialize,
    Serialize,
    ToSchema,
    schemars::JsonSchema,
)]
pub enum Permission {
    /// Row data: DLQ payloads, group keys and the live tail.
    #[serde(rename = "data:read")]
    DataRead,
}

impl Permission {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::DataRead => "data:read",
        }
    }
}

impl fmt::Display for Permission {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// An authenticated caller.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, ToSchema)]
pub struct Principal {
    /// Who the caller is: a token id, a proxy user, or `anonymous`.
    pub subject: String,
    /// How the caller authenticated.
    pub kind: PrincipalKind,
    /// The highest role granted; `null` means every route answers `403`.
    #[schema(required = true)]
    pub role: Option<Role>,
    /// Permissions granted on top of the role.
    pub permissions: BTreeSet<Permission>,
    /// The caller's groups, when the method reports them.
    pub groups: Vec<String>,
    /// The browser session the caller authenticated with; absent for every other method.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub session: Option<SessionView>,
}

/// A caller's browser session (D9, D11).
#[derive(Clone, PartialEq, Eq, Serialize, ToSchema)]
pub struct SessionView {
    /// Send it as `x-walle-csrf` on every unsafe request (POST) made with this session.
    pub csrf_token: String,
    /// When the session ends without another request (RFC 3339, UTC).
    pub expires_at: String,
    /// When the session ends however active it is (RFC 3339, UTC); then sign in again.
    pub max_age_at: String,
}

impl fmt::Debug for SessionView {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SessionView")
            .field("csrf_token", &"<redacted>")
            .field("expires_at", &self.expires_at)
            .field("max_age_at", &self.max_age_at)
            .finish()
    }
}

impl Principal {
    pub fn has(&self, permission: Permission) -> bool {
        self.permissions.contains(&permission)
    }
}

/// How a principal authenticated.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum PrincipalKind {
    /// Auth method `none`.
    Anonymous,
    /// A static bearer token.
    Token,
    /// Identity headers from a trusted reverse proxy.
    Proxy,
    /// An OpenID Connect sign-in, through its session.
    Oidc,
}

/// What one authenticator made of a request.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AuthOutcome {
    /// The request carries this method's credentials, and they are valid.
    Authenticated(Principal),
    /// The request carries no credentials for this method; the next one is tried.
    NotPresent,
    /// The request carries this method's credentials, and they are not valid. The chain stops:
    /// a bad credential is never retried as another identity. The reason is logged and counted,
    /// never returned to the caller.
    Rejected(&'static str),
    /// The request carries something that looks like this method's credentials but cannot be
    /// read (a session cookie the key does not decrypt). The next method is tried, as for
    /// [`AuthOutcome::NotPresent`]; when none authenticates, the request is refused with this
    /// reason, which spends the peer's failure budget.
    Unreadable(&'static str),
    /// The method cannot tell right now (its store is down). The chain stops, and the request
    /// answers `503`: it is not an authentication failure, so it is neither counted nor charged
    /// to the peer's failure limit.
    Unavailable(&'static str),
}

/// One auth method.
#[async_trait::async_trait]
pub trait Authenticator: Send + Sync {
    /// The method's config name, for logs and metrics.
    fn name(&self) -> &'static str;
    /// A reason to refuse the request whatever another method makes of it; the chain asks every
    /// method before any authenticates. The proxy method refuses a user header from an
    /// untrusted peer, so a forged identity cannot ride along with a valid token (D8). Default:
    /// never.
    fn veto(&self, _parts: &Parts, _peer: SocketAddr) -> Option<&'static str> {
        None
    }
    /// `peer` is the direct TCP peer, never a forwarded address.
    async fn authenticate(&self, parts: &Parts, peer: SocketAddr) -> AuthOutcome;
}

/// Why the chain refused a request.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AuthFailure {
    /// The method that rejected the request, or [`AuthFailure::NO_METHOD`] when none found
    /// credentials.
    pub method: &'static str,
    pub reason: &'static str,
}

/// Why the chain did not authenticate a request.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ChainError {
    /// The credentials are missing or not valid: `401`, counted and rate-limited.
    Refused(AuthFailure),
    /// A method could not decide ([`AuthOutcome::Unavailable`]): `503`.
    Unavailable(AuthFailure),
}

impl AuthFailure {
    /// `method` of a request that no authenticator recognized.
    pub const NO_METHOD: &str = "-";
    /// `reason` of a request that carries no credentials at all: no `Authorization` header and
    /// no session cookie the key decrypts (or one whose session already ended).
    pub const NO_CREDENTIALS: &str = "no credentials";
    /// `reason` of a request whose `Authorization` header no method recognized.
    pub const UNRECOGNIZED_CREDENTIALS: &str = "unrecognized credentials";
    /// `reason` of a request whose session cookie the key does not decrypt: forged, or made
    /// with another key.
    pub const UNDECRYPTABLE_COOKIE: &str = "undecryptable session cookie";
    /// `reason` of a session that ran past `api.session.max_age`.
    pub const SESSION_EXPIRED: &str = "session expired";

    /// Whether the failure spends the peer's failure budget (D21). A request without credentials
    /// and a session that merely expired do not: a browser that loads the UI signed out sends
    /// several, and neither guesses at a secret. Bad tokens, forged or undecryptable cookies and
    /// revoked tokens do.
    pub fn charged(&self) -> bool {
        !matches!(self.reason, Self::NO_CREDENTIALS | Self::SESSION_EXPIRED)
    }

    /// Why a request that no method authenticated was refused: what it carried, if anything.
    fn unrecognized(parts: &Parts) -> Self {
        if parts.headers.contains_key(header::AUTHORIZATION) {
            return Self {
                method: Self::NO_METHOD,
                reason: Self::UNRECOGNIZED_CREDENTIALS,
            };
        }
        Self {
            method: Self::NO_METHOD,
            reason: Self::NO_CREDENTIALS,
        }
    }
}

/// The configured methods. Any method's [`Authenticator::veto`] refuses the request first; then
/// they are tried in order: the first `Authenticated` wins, the first `Rejected` stops the chain,
/// and all `NotPresent` is a failure too.
pub struct AuthChain {
    authenticators: Vec<Arc<dyn Authenticator>>,
    timeout: Duration,
}

impl AuthChain {
    /// Longest a request's authentication may take by default (token verification is blocking
    /// work); the same bound as a whole non-streaming request.
    pub const TIMEOUT: Duration = REQUEST_TIMEOUT;

    pub fn new(authenticators: Vec<Arc<dyn Authenticator>>) -> Self {
        Self {
            authenticators,
            timeout: Self::TIMEOUT,
        }
    }

    /// Bounds authentication by `timeout` instead of [`AuthChain::TIMEOUT`].
    pub fn with_timeout(self, timeout: Duration) -> Self {
        Self { timeout, ..self }
    }

    /// The chain `config.methods` describe, without sessions.
    pub fn from_config(config: &AuthConfig) -> Result<Self, ApiConfigError> {
        let tokens = match config.methods.contains(&AuthMethod::Tokens) {
            true => Some(Arc::new(tokens::TokenAuthenticator::new(&config.tokens)?)),
            false => None,
        };
        Self::from_parts(config, tokens, None)
    }

    /// The chain `config.methods` describe, with `tokens` as the `tokens` method (built from
    /// `config` when `None`). With `session` set, the session authenticator goes first, and it
    /// is what `oidc` authenticates with.
    pub fn from_parts(
        config: &AuthConfig,
        tokens: Option<Arc<tokens::TokenAuthenticator>>,
        session: Option<&SessionConfig>,
    ) -> Result<Self, ApiConfigError> {
        let mut chain: Vec<Arc<dyn Authenticator>> = Vec::new();
        if let Some(session) = session {
            chain.push(Arc::new(session::SessionAuthenticator::new(
                session, config,
            )));
        }
        for method in &config.methods {
            match method {
                AuthMethod::None => chain.push(Arc::new(none::NoneAuthenticator)),
                AuthMethod::Tokens => match &tokens {
                    Some(tokens) => chain.push(Arc::clone(tokens) as Arc<dyn Authenticator>),
                    None => chain.push(Arc::new(tokens::TokenAuthenticator::new(&config.tokens)?)),
                },
                AuthMethod::Proxy => {
                    let proxy = config.proxy.as_ref().ok_or_else(|| {
                        ApiConfigError::Invalid(
                            "api.auth.methods lists proxy but api.auth.proxy is missing".into(),
                        )
                    })?;
                    chain.push(Arc::new(proxy::ProxyAuthenticator::new(
                        proxy,
                        &config.group_roles,
                        &config.group_permissions,
                    )?));
                }
                // An OIDC caller authenticates through its session, above.
                AuthMethod::Oidc => {}
            }
        }
        Ok(Self::new(chain))
    }

    /// The longest authentication may take.
    pub fn timeout(&self) -> Duration {
        self.timeout
    }

    /// The method names, in order.
    pub fn names(&self) -> Vec<&'static str> {
        self.authenticators.iter().map(|a| a.name()).collect()
    }

    pub async fn authenticate(
        &self,
        parts: &Parts,
        peer: SocketAddr,
    ) -> Result<Principal, ChainError> {
        let mut unreadable = None;
        for authenticator in &self.authenticators {
            if let Some(reason) = authenticator.veto(parts, peer) {
                return Err(ChainError::Refused(AuthFailure {
                    method: authenticator.name(),
                    reason,
                }));
            }
        }
        for authenticator in &self.authenticators {
            let failure = |reason| AuthFailure {
                method: authenticator.name(),
                reason,
            };
            match authenticator.authenticate(parts, peer).await {
                AuthOutcome::Authenticated(principal) => return Ok(principal),
                AuthOutcome::NotPresent => continue,
                AuthOutcome::Unreadable(reason) => {
                    unreadable.get_or_insert(failure(reason));
                }
                AuthOutcome::Rejected(reason) => return Err(ChainError::Refused(failure(reason))),
                AuthOutcome::Unavailable(reason) => {
                    return Err(ChainError::Unavailable(failure(reason)));
                }
            }
        }
        Err(ChainError::Refused(
            unreadable.unwrap_or_else(|| AuthFailure::unrecognized(parts)),
        ))
    }
}

impl fmt::Debug for AuthChain {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("AuthChain").field(&self.names()).finish()
    }
}

/// The request header that carries a session's CSRF token (D11).
pub const CSRF_HEADER: HeaderName = HeaderName::from_static("x-walle-csrf");

/// The detail of the `403` an unsafe session request without its CSRF token gets.
pub const CSRF_REFUSED: &str = "missing or invalid CSRF token";

/// Whether `headers` carry exactly one `x-walle-csrf`, equal to `expected` (never when
/// `expected` is empty). Both sides are hashed with blake3 and the hashes compared, which takes
/// the same time wherever they differ.
pub fn csrf_matches(headers: &HeaderMap, expected: &str) -> bool {
    let mut values = headers.get_all(&CSRF_HEADER).iter();
    let (Some(value), None) = (values.next(), values.next()) else {
        return false;
    };
    if expected.is_empty() {
        return false;
    }
    // `blake3::Hash` compares in constant time.
    blake3::hash(value.as_bytes()) == blake3::hash(expected.as_bytes())
}

/// The `WWW-Authenticate` value of every `401`.
pub const WWW_AUTHENTICATE: &str = "Bearer realm=\"walle\"";

/// The `walle.api.auth.failures{method,reason}` counter on `meter`.
pub fn failures_counter(meter: &Meter) -> Counter<u64> {
    meter
        .u64_counter("walle.api.auth.failures")
        .with_description("API requests refused by authentication")
        .build()
}

/// Middleware: runs the chain and puts the [`Principal`] into the request's extensions.
///
/// On failure it answers `401` with `WWW-Authenticate: Bearer realm="walle"`, counts
/// `walle.api.auth.failures{method,reason}` and logs a warning with the peer (a debug line for a
/// request without credentials). The body never
/// says why. A chain that takes longer than its timeout, or a method that cannot decide
/// ([`AuthOutcome::Unavailable`]), answers `503`, neither counted nor rate-limited.
///
/// Failures count against the peer IP's limit (D21), except a request without credentials and a
/// session that only expired ([`AuthFailure::charged`]): the failure that goes beyond it, and every
/// request of that peer until the limiter lets another failure through, answer `429` with
/// `Retry-After`; those waiting requests are not authenticated at all.
///
/// A session principal's unsafe request (any method but GET, HEAD, OPTIONS and TRACE) must also
/// carry the session's CSRF token in `x-walle-csrf` (D11), or it is refused with `403`.
pub async fn authenticate(
    State(state): State<ApiState>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    request: Request,
    next: Next,
) -> Response {
    if let Some(retry_after) = state.limits.auth_blocked(peer.ip()) {
        return auth_rate_limited(&state, peer, retry_after);
    }
    let (mut parts, body) = request.into_parts();
    let outcome = tokio::time::timeout(state.auth.timeout, state.auth.authenticate(&parts, peer));
    let Ok(outcome) = outcome.await else {
        tracing::warn!(
            %peer,
            timeout = %humantime::format_duration(state.auth.timeout),
            "api authentication timed out"
        );
        return ApiError::Unavailable("authentication timed out".into()).into_response();
    };
    match outcome {
        Ok(principal) => {
            if let Some(session) = &principal.session
                && !crate::guard::is_safe(&parts.method)
                && !csrf_matches(&parts.headers, &session.csrf_token)
            {
                tracing::warn!(
                    %peer,
                    subject = %principal.subject,
                    "api request refused: missing or invalid CSRF token"
                );
                return ApiError::Forbidden(CSRF_REFUSED.into()).into_response();
            }
            parts.extensions.insert(principal);
            next.run(Request::from_parts(parts, body)).await
        }
        Err(ChainError::Refused(failure)) => refuse(&state, peer, failure),
        Err(ChainError::Unavailable(failure)) => {
            tracing::error!(
                %peer,
                method = failure.method,
                reason = failure.reason,
                "api authentication unavailable"
            );
            ApiError::Unavailable("authentication unavailable".into()).into_response()
        }
    }
}

/// The answer to a request whose authentication failed: the failure is logged with the peer,
/// counted in `walle.api.auth.failures{method,reason}` and, when [`AuthFailure::charged`],
/// against the peer's limit. `401` with `WWW-Authenticate`, or `429` when the limit is used up.
pub(crate) fn refuse(state: &ApiState, peer: SocketAddr, failure: AuthFailure) -> Response {
    if failure.reason == AuthFailure::NO_CREDENTIALS {
        tracing::debug!(%peer, "api request without credentials");
    } else {
        tracing::warn!(
            %peer,
            method = failure.method,
            reason = failure.reason,
            "api authentication failed"
        );
    }
    state.auth_failures.add(
        1,
        &[
            KeyValue::new("method", failure.method),
            KeyValue::new("reason", failure.reason),
        ],
    );
    if failure.charged()
        && let Some(retry_after) = state.limits.auth_failed(peer.ip())
    {
        return auth_rate_limited(state, peer, retry_after);
    }
    let mut response = ApiError::Unauthenticated.into_response();
    response.headers_mut().insert(
        header::WWW_AUTHENTICATE,
        HeaderValue::from_static(WWW_AUTHENTICATE),
    );
    response
}

/// The `429` of a peer whose authentication failures are used up.
pub(crate) fn auth_rate_limited(
    state: &ApiState,
    peer: SocketAddr,
    retry_after: Duration,
) -> Response {
    tracing::warn!(
        %peer,
        retry_after = %humantime::format_duration(retry_after),
        "api authentication failures over the limit"
    );
    state
        .rate_limited
        .add(1, &[KeyValue::new("limit", "auth_failures")]);
    ApiError::TooManyRequests { retry_after }.into_response()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn headers(values: &[&str]) -> HeaderMap {
        let mut headers = HeaderMap::new();
        for value in values {
            headers.append(&CSRF_HEADER, HeaderValue::from_str(value).unwrap());
        }
        headers
    }

    #[test]
    fn csrf_needs_exactly_one_matching_header() {
        assert!(csrf_matches(&headers(&["abc"]), "abc"));
        assert!(!csrf_matches(&headers(&[]), "abc"));
        assert!(!csrf_matches(&headers(&["abd"]), "abc"));
        assert!(!csrf_matches(&headers(&["ab"]), "abc"));
        assert!(!csrf_matches(&headers(&["abc", "abc"]), "abc"));
        // A session without a token never matches, not even an empty header.
        assert!(!csrf_matches(&headers(&[""]), ""));
    }

    #[test]
    fn session_view_debug_redacts_the_csrf_token() {
        let view = SessionView {
            csrf_token: "secret-csrf".into(),
            expires_at: "2026-11-29T10:00:00Z".into(),
            max_age_at: "2026-11-29T21:00:00Z".into(),
        };
        let debug = format!("{view:?}");
        assert!(!debug.contains("secret-csrf"), "{debug}");
        assert!(debug.contains("2026-11-29T10:00:00Z"), "{debug}");
    }
}
