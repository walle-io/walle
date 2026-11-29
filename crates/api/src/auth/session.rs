//! Auth method `session`: the browser session cookie (D9). First in the chain whenever
//! `api.session` is set.
//!
//! The session record is read on every request, and what it grants is recomputed from the
//! current config: an OIDC session's role and permissions from its groups through `group_roles`
//! and `group_permissions` (as the proxy method maps them), a token session's from its token's
//! entry. A token session ends as soon as its token is removed or rotated, and any session ends
//! `max_age` after sign-in, however active.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::net::SocketAddr;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use axum::http::request::Parts;
use tower_sessions::cookie::time::OffsetDateTime;
use tower_sessions::{Expiry, Session};

use super::{AuthOutcome, Authenticator, Permission, Principal, PrincipalKind, Role, SessionView};
use crate::config::{AuthConfig, AuthMethod, SessionConfig};
use crate::session::{EXPIRES_AT_KEY, SESSION_KEY, SessionData, SessionKind};

/// A session's idle expiry is renewed only when it would move by more than this (or by half the
/// idle timeout, when that is shorter).
pub const RENEW_STEP: Duration = Duration::from_secs(60);

/// What a configured token grants its sessions.
#[derive(Debug)]
struct TokenGrant {
    fingerprint: String,
    role: Role,
    permissions: BTreeSet<Permission>,
}

/// The `session` auth method.
#[derive(Debug)]
pub struct SessionAuthenticator {
    idle_timeout: Duration,
    max_age: Duration,
    /// `None` when the `tokens` method is off: token sessions then end.
    tokens: Option<HashMap<String, TokenGrant>>,
    /// Whether the `oidc` method is on; OIDC sessions end when it is not.
    oidc: bool,
    /// The configured issuer; an OIDC session of another issuer ends.
    oidc_issuer: Option<String>,
    group_roles: BTreeMap<String, Role>,
    group_permissions: BTreeMap<String, Vec<Permission>>,
}

impl SessionAuthenticator {
    pub fn new(session: &SessionConfig, auth: &AuthConfig) -> Self {
        let tokens = auth.methods.contains(&AuthMethod::Tokens).then(|| {
            auth.tokens
                .iter()
                .map(|token| {
                    let grant = TokenGrant {
                        fingerprint: super::tokens::fingerprint(&token.hash),
                        role: token.role,
                        permissions: token.permissions.iter().copied().collect(),
                    };
                    (token.id.clone(), grant)
                })
                .collect()
        });
        Self {
            idle_timeout: session.idle_timeout,
            max_age: session.max_age,
            tokens,
            oidc: auth.methods.contains(&AuthMethod::Oidc),
            oidc_issuer: auth.oidc.as_ref().map(crate::oidc::provider::issuer_of),
            group_roles: auth.group_roles.clone(),
            group_permissions: auth.group_permissions.clone(),
        }
    }

    /// The principal `data` stands for under the current config, without its session view.
    fn principal(&self, data: &SessionData) -> Result<Principal, &'static str> {
        match data.kind {
            SessionKind::Token => {
                let tokens = self.tokens.as_ref().ok_or("tokens method off")?;
                let id = data
                    .subject
                    .strip_prefix("token:")
                    .ok_or("malformed session")?;
                let grant = tokens
                    .get(id)
                    .filter(|grant| data.token_fingerprint.as_deref() == Some(&grant.fingerprint))
                    .ok_or("token revoked")?;
                Ok(Principal {
                    subject: data.subject.clone(),
                    kind: PrincipalKind::Token,
                    role: Some(grant.role),
                    permissions: grant.permissions.clone(),
                    groups: Vec::new(),
                    session: None,
                })
            }
            SessionKind::Oidc => {
                if !self.oidc {
                    return Err("oidc method off");
                }
                if let Some(issuer) = &self.oidc_issuer
                    && data.issuer.as_deref() != Some(issuer.as_str())
                {
                    return Err("issuer changed");
                }
                let (role, permissions) =
                    super::proxy::grants(&data.groups, &self.group_roles, &self.group_permissions);
                Ok(Principal {
                    subject: data.subject.clone(),
                    kind: PrincipalKind::Oidc,
                    role,
                    permissions,
                    groups: data.groups.clone(),
                    session: None,
                })
            }
        }
    }
}

/// Whether `headers` carry a cookie named like walle's session cookie, whatever its value.
fn has_session_cookie(headers: &axum::http::HeaderMap) -> bool {
    headers
        .get_all(axum::http::header::COOKIE)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|value| value.split(';'))
        .filter_map(|pair| pair.split_once('=').map(|(name, _)| name.trim()))
        .any(|name| name == crate::session::COOKIE || name == crate::session::SECURE_COOKIE)
}

fn micros(duration: Duration) -> i64 {
    i64::try_from(duration.as_micros()).unwrap_or(i64::MAX)
}

fn now_micros() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, micros)
}

fn datetime(unix_micros: i64) -> OffsetDateTime {
    OffsetDateTime::from_unix_timestamp_nanos(i128::from(unix_micros) * 1000)
        .unwrap_or(OffsetDateTime::UNIX_EPOCH)
}

#[async_trait::async_trait]
impl Authenticator for SessionAuthenticator {
    fn name(&self) -> &'static str {
        "session"
    }

    async fn authenticate(&self, parts: &Parts, _peer: SocketAddr) -> AuthOutcome {
        let Some(session) = parts.extensions.get::<Session>() else {
            return AuthOutcome::NotPresent;
        };
        // A request without a (decryptable) cookie has no id: nothing is loaded. A cookie that
        // is there but does not decrypt is forged or made with another key.
        if session.id().is_none() {
            return match has_session_cookie(&parts.headers) {
                true => AuthOutcome::Unreadable(super::AuthFailure::UNDECRYPTABLE_COOKIE),
                false => AuthOutcome::NotPresent,
            };
        }
        let data = match session.get::<SessionData>(SESSION_KEY).await {
            Ok(Some(data)) => data,
            // Expired, ended, or never signed in.
            Ok(None) => return AuthOutcome::NotPresent,
            // A record that does not decode is a bad session, not an outage: it is ended and
            // the caller has none.
            Err(error) if crate::session::is_undecodable(&error) => {
                tracing::warn!(%error, "ending a session whose record does not decode");
                crate::session::end(session).await;
                return AuthOutcome::NotPresent;
            }
            Err(error) => {
                tracing::error!(%error, "cannot load a session");
                return AuthOutcome::Unavailable("session store unavailable");
            }
        };
        let now = now_micros();
        let max_age_at = data.issued_at.saturating_add(micros(self.max_age));
        if now >= max_age_at {
            crate::session::end(session).await;
            return AuthOutcome::Rejected(super::AuthFailure::SESSION_EXPIRED);
        }
        let mut principal = match self.principal(&data) {
            Ok(principal) => principal,
            Err(reason) => {
                crate::session::end(session).await;
                return AuthOutcome::Rejected(reason);
            }
        };
        // Renew the idle expiry, never past max_age, only when it moves by more than the renewal
        // step: most requests then write nothing. A renewal is stored by the layer, which also
        // resends the cookie.
        let wanted = now
            .saturating_add(micros(self.idle_timeout))
            .min(max_age_at);
        let stored = session
            .get::<String>(EXPIRES_AT_KEY)
            .await
            .ok()
            .flatten()
            .and_then(|text| text.parse::<i64>().ok());
        let step = micros(RENEW_STEP.min(self.idle_timeout / 2));
        let expires_at = match stored {
            Some(stored) if wanted.saturating_sub(stored) <= step => stored,
            _ => {
                session.set_expiry(Some(Expiry::AtDateTime(datetime(wanted))));
                if let Err(error) = session.insert(EXPIRES_AT_KEY, wanted.to_string()).await {
                    tracing::warn!(%error, "cannot note a session's renewal");
                }
                wanted
            }
        };
        principal.session = Some(SessionView {
            csrf_token: data.csrf_token,
            expires_at: crate::routes::audit::rfc3339(expires_at),
            max_age_at: crate::routes::audit::rfc3339(max_age_at),
        });
        AuthOutcome::Authenticated(principal)
    }
}
