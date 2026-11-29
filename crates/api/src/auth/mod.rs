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
use axum::http::{HeaderValue, header};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use opentelemetry::KeyValue;
use opentelemetry::metrics::{Counter, Meter};
use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

use crate::config::{ApiConfigError, AuthConfig, AuthMethod};
use crate::error::ApiError;
use crate::state::ApiState;
use crate::trace::REQUEST_TIMEOUT;

pub mod none;
pub mod proxy;
pub mod tokens;

/// A caller's role. Each includes the ones below it: `viewer` < `operator` < `admin`.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Deserialize, Serialize, ToSchema,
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
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Deserialize, Serialize, ToSchema,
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

impl AuthFailure {
    /// `method` of a request that no authenticator recognized.
    pub const NO_METHOD: &str = "-";
    /// `reason` of a request that no authenticator recognized.
    pub const NO_CREDENTIALS: &str = "no credentials";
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

    /// The chain `config.methods` describe.
    pub fn from_config(config: &AuthConfig) -> Result<Self, ApiConfigError> {
        config
            .methods
            .iter()
            .map(|method| match method {
                AuthMethod::None => Ok(Arc::new(none::NoneAuthenticator) as Arc<dyn Authenticator>),
                AuthMethod::Tokens => {
                    Ok(Arc::new(tokens::TokenAuthenticator::new(&config.tokens)?)
                        as Arc<dyn Authenticator>)
                }
                AuthMethod::Proxy => {
                    let proxy = config.proxy.as_ref().ok_or_else(|| {
                        ApiConfigError::Invalid(
                            "api.auth.methods lists proxy but api.auth.proxy is missing".into(),
                        )
                    })?;
                    Ok(Arc::new(proxy::ProxyAuthenticator::new(
                        proxy,
                        &config.group_roles,
                        &config.group_permissions,
                    )?) as Arc<dyn Authenticator>)
                }
            })
            .collect::<Result<_, _>>()
            .map(Self::new)
    }

    /// The method names, in order.
    pub fn names(&self) -> Vec<&'static str> {
        self.authenticators.iter().map(|a| a.name()).collect()
    }

    pub async fn authenticate(
        &self,
        parts: &Parts,
        peer: SocketAddr,
    ) -> Result<Principal, AuthFailure> {
        for authenticator in &self.authenticators {
            if let Some(reason) = authenticator.veto(parts, peer) {
                return Err(AuthFailure {
                    method: authenticator.name(),
                    reason,
                });
            }
        }
        for authenticator in &self.authenticators {
            match authenticator.authenticate(parts, peer).await {
                AuthOutcome::Authenticated(principal) => return Ok(principal),
                AuthOutcome::NotPresent => continue,
                AuthOutcome::Rejected(reason) => {
                    return Err(AuthFailure {
                        method: authenticator.name(),
                        reason,
                    });
                }
            }
        }
        Err(AuthFailure {
            method: AuthFailure::NO_METHOD,
            reason: AuthFailure::NO_CREDENTIALS,
        })
    }
}

impl fmt::Debug for AuthChain {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("AuthChain").field(&self.names()).finish()
    }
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
/// `walle.api.auth.failures{method,reason}` and logs a warning with the peer. The body never
/// says why. A chain that takes longer than its timeout answers `503`.
///
/// Failures count against the peer IP's limit (D21): the failure that goes beyond it, and every
/// request of that peer until the limiter lets another failure through, answer `429` with
/// `Retry-After`; those waiting requests are not authenticated at all.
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
            parts.extensions.insert(principal);
            next.run(Request::from_parts(parts, body)).await
        }
        Err(failure) => {
            tracing::warn!(
                %peer,
                method = failure.method,
                reason = failure.reason,
                "api authentication failed"
            );
            state.auth_failures.add(
                1,
                &[
                    KeyValue::new("method", failure.method),
                    KeyValue::new("reason", failure.reason),
                ],
            );
            if let Some(retry_after) = state.limits.auth_failed(peer.ip()) {
                return auth_rate_limited(&state, peer, retry_after);
            }
            let mut response = ApiError::Unauthenticated.into_response();
            response.headers_mut().insert(
                header::WWW_AUTHENTICATE,
                HeaderValue::from_static(WWW_AUTHENTICATE),
            );
            response
        }
    }
}

/// The `429` of a peer whose authentication failures are used up.
fn auth_rate_limited(state: &ApiState, peer: SocketAddr, retry_after: Duration) -> Response {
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
