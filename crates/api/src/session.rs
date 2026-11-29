//! Browser sessions (D9, D10): what a session holds, the cookie, and starting and ending one.
//!
//! Sessions are `tower-sessions` records in a [`SessionStore`] (the system DB's `walle.sessions`
//! in production, through `tower-sessions-sqlx-store`). The cookie holds only the session id,
//! encrypted with `api.session.key` (the `private` cookie jar): `HttpOnly`, `SameSite=Strict`,
//! `Path=/`, no `Domain`, and `Secure` with the `__Host-` prefix unless the listener is plain
//! HTTP on loopback. Who the caller is comes from [`crate::auth::session::SessionAuthenticator`],
//! which re-reads the record on every request.

use std::sync::Arc;
use std::time::Duration;

use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use serde::{Deserialize, Serialize};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tower_sessions::cookie::SameSite;
use tower_sessions::service::PrivateCookie;
use tower_sessions::session::{Id, Record};
use tower_sessions::{ExpiredDeletion, Expiry, Session, SessionManagerLayer, SessionStore};

use crate::config::SessionConfig;
use crate::error::ApiError;

/// The key of walle's [`SessionData`] inside a session record.
pub const SESSION_KEY: &str = "walle";

/// The key, beside [`SESSION_KEY`], of the idle expiry last stored (unix microseconds, as decimal
/// text: see [`text_i64`]), so the session authenticator renews it only when it moves by more than
/// a minute.
pub const EXPIRES_AT_KEY: &str = "walle.expires_at";

/// The session cookie's name when it is `Secure`.
pub const SECURE_COOKIE: &str = "__Host-walle_session";

/// The session cookie's name when it is not: the `__Host-` prefix requires `Secure`.
pub const COOKIE: &str = "walle_session";

/// How often each API instance deletes expired sessions.
pub const DELETE_EXPIRED_EVERY: Duration = Duration::from_secs(10 * 60);

/// Random bytes in a session's CSRF token.
const CSRF_LEN: usize = 32;

/// How a session was signed in.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SessionKind {
    Oidc,
    /// A static token exchanged for a session (D8); it acts as that token.
    Token,
}

/// An `i64` that a session record holds as decimal text.
///
/// The system DB's session store writes records as MessagePack, and the `etl` dependency turns on
/// `serde_json/arbitrary_precision`, under which a JSON number is written as a one-element array
/// holding its text. Reading that back as a number fails, which ended every session on its first
/// request. Text survives any such encoding, which the in-memory store of the tests never uses.
pub mod text_i64 {
    use serde::de::Error as _;
    use serde::{Deserialize, Deserializer, Serializer};

    pub fn serialize<S: Serializer>(value: &i64, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(value)
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<i64, D::Error> {
        String::deserialize(deserializer)?
            .parse()
            .map_err(D::Error::custom)
    }
}

/// What walle keeps in a session record (D9). Server-side only: the browser holds the encrypted
/// session id, nothing else. Roles are not stored; they are recomputed on every request.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionData {
    /// The principal's subject: the OIDC username, or `token:<id>`.
    pub subject: String,
    pub kind: SessionKind,
    /// The OIDC groups; empty for a token session.
    pub groups: Vec<String>,
    /// The OIDC issuer.
    pub issuer: Option<String>,
    /// The OIDC `sub`.
    pub sub: Option<String>,
    /// The raw ID token, the `id_token_hint` of an RP-initiated logout.
    pub id_token: Option<String>,
    /// For a token session: [`crate::auth::tokens::fingerprint`] of the token's hash at sign-in.
    pub token_fingerprint: Option<String>,
    /// When the session was signed in, unix microseconds.
    #[serde(with = "text_i64")]
    pub issued_at: i64,
    /// The synchronizer token unsafe requests must send as `x-walle-csrf` (D11).
    pub csrf_token: String,
}

impl std::fmt::Debug for SessionData {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SessionData")
            .field("subject", &self.subject)
            .field("kind", &self.kind)
            .field("groups", &self.groups)
            .field("issuer", &self.issuer)
            .field("sub", &self.sub)
            .field("id_token", &self.id_token.as_ref().map(|_| "<redacted>"))
            .field("token_fingerprint", &self.token_fingerprint)
            .field("issued_at", &self.issued_at)
            .field("csrf_token", &"<redacted>")
            .finish()
    }
}

/// A fresh CSRF token: 32 random bytes, base64url without padding.
pub fn new_csrf_token() -> Result<String, ApiError> {
    let mut bytes = [0u8; CSRF_LEN];
    getrandom::fill(&mut bytes).map_err(|_| {
        tracing::error!("the OS random number generator failed");
        ApiError::Internal
    })?;
    Ok(URL_SAFE_NO_PAD.encode(bytes))
}

/// The sessions of an API with `api.session` set.
#[derive(Clone)]
pub struct SessionSettings {
    pub store: Arc<dyn SessionStore>,
    pub config: SessionConfig,
    /// Whether the cookie is `Secure` ([`crate::config::ApiConfig::session_cookie_secure`]).
    pub secure: bool,
}

impl SessionSettings {
    /// The [`layer`] of these settings.
    pub fn layer(&self) -> SessionManagerLayer<DynStore, PrivateCookie> {
        layer(Arc::clone(&self.store), &self.config, self.secure)
    }
}

/// Whether a session read failed because the stored record does not decode (a bad record, not
/// a store outage).
pub fn is_undecodable(error: &tower_sessions::session::Error) -> bool {
    matches!(
        error,
        tower_sessions::session::Error::SerdeJson(_)
            | tower_sessions::session::Error::Store(tower_sessions::session_store::Error::Decode(
                _
            ))
    )
}

/// A shared [`SessionStore`] trait object as a store: `SessionManagerLayer` needs a sized one.
///
/// Its `save` never brings an ended session back. tower-sessions saves a session after the
/// handler, and the stores' `save` is an upsert, so a request that loaded a session before a
/// concurrent logout would otherwise store it again. New sessions always go through `create`
/// (a session without an id is created, never saved), so `save` here only updates a session
/// that still exists: it re-reads the record first and skips the save when it is gone. That
/// leaves a window between the read and the write; the system DB's store closes it, since its
/// `save` is an `UPDATE` of an existing row (`walle_log_sql::PgSessions`).
#[derive(Clone, Debug)]
pub struct DynStore(pub Arc<dyn SessionStore>);

#[async_trait::async_trait]
impl SessionStore for DynStore {
    async fn create(&self, record: &mut Record) -> tower_sessions::session_store::Result<()> {
        self.0.create(record).await
    }

    async fn save(&self, record: &Record) -> tower_sessions::session_store::Result<()> {
        match self.0.load(&record.id).await? {
            Some(_) => self.0.save(record).await,
            None => {
                tracing::debug!("not saving a session that ended meanwhile");
                Ok(())
            }
        }
    }

    async fn load(&self, id: &Id) -> tower_sessions::session_store::Result<Option<Record>> {
        self.0.load(id).await
    }

    async fn delete(&self, id: &Id) -> tower_sessions::session_store::Result<()> {
        self.0.delete(id).await
    }
}

/// The session layer (D10): it puts a [`Session`] into every request's extensions and sets or
/// clears the cookie on the way back. The cookie is `HttpOnly`, `SameSite=Strict`, `Path=/`,
/// without `Domain`, encrypted with the session key, and `Secure` (named `__Host-walle_session`)
/// when `secure`, else named `walle_session`. A new session expires after the idle timeout; the
/// session authenticator moves the expiry on with every request.
pub fn layer(
    store: Arc<dyn SessionStore>,
    config: &SessionConfig,
    secure: bool,
) -> SessionManagerLayer<DynStore, PrivateCookie> {
    let idle = tower_sessions::cookie::time::Duration::try_from(config.idle_timeout)
        .unwrap_or(tower_sessions::cookie::time::Duration::MAX);
    SessionManagerLayer::new(DynStore(store))
        .with_name(if secure { SECURE_COOKIE } else { COOKIE })
        .with_http_only(true)
        .with_same_site(SameSite::Strict)
        .with_secure(secure)
        .with_path("/")
        .with_expiry(Expiry::OnInactivity(idle))
        .with_private(config.key.cookie_key())
}

fn unavailable(error: tower_sessions::session::Error) -> ApiError {
    tracing::error!(%error, "session store unavailable");
    ApiError::Unavailable("session store unavailable".into())
}

/// Signs `session` in with `data`: a new session id first (any earlier session of the request
/// is deleted, so a planted id is never reused), then `data`. The layer stores it and sets the
/// cookie when the response is not a server error; call [`Session::save`] to store it at once.
pub async fn start(session: &Session, data: SessionData) -> Result<(), ApiError> {
    session.cycle_id().await.map_err(unavailable)?;
    session.clear().await;
    session
        .insert(SESSION_KEY, data)
        .await
        .map_err(unavailable)?;
    Ok(())
}

/// Ends `session`: its record is deleted and the layer clears the cookie. A store failure is
/// logged; the record's data is cleared either way, so it no longer authenticates.
pub async fn end(session: &Session) {
    if let Err(error) = try_end(session).await {
        tracing::warn!(%error, "cannot delete an ended session");
    }
}

/// [`end`], with the store's failure.
pub async fn try_end(session: &Session) -> Result<(), ApiError> {
    session.flush().await.map_err(unavailable)
}

/// Deletes the expired sessions in `store` now and then every `every`, until `shutdown` fires.
/// Every API instance runs one; the `DELETE` is idempotent. A failure is logged and retried at
/// the next run (unlike `continuously_delete_expired`, which stops at the first one).
pub fn spawn_deletion<S: ExpiredDeletion>(
    store: S,
    every: Duration,
    shutdown: CancellationToken,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut next = tokio::time::Instant::now();
        loop {
            tokio::select! {
                () = shutdown.cancelled() => return,
                () = tokio::time::sleep_until(next) => {}
            }
            tokio::select! {
                () = shutdown.cancelled() => return,
                deleted = store.delete_expired() => {
                    if let Err(error) = deleted {
                        tracing::warn!(%error, "cannot delete expired sessions");
                    }
                }
            }
            next += every;
        }
    })
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;

    #[test]
    fn csrf_tokens_are_32_random_bytes() {
        let a = new_csrf_token().unwrap();
        let b = new_csrf_token().unwrap();
        assert_ne!(a, b);
        assert_eq!(URL_SAFE_NO_PAD.decode(&a).unwrap().len(), 32);
    }

    #[test]
    fn session_data_debug_redacts_secrets() {
        let data = SessionData {
            subject: "alice".into(),
            kind: SessionKind::Oidc,
            groups: vec!["g".into()],
            issuer: None,
            sub: None,
            id_token: Some("eyJ.secret.sig".into()),
            token_fingerprint: None,
            issued_at: 1,
            csrf_token: "csrf-secret".into(),
        };
        let debug = format!("{data:?}");
        assert!(debug.contains("alice"), "{debug}");
        assert!(!debug.contains("eyJ.secret.sig"), "{debug}");
        assert!(!debug.contains("csrf-secret"), "{debug}");
        let json = serde_json::to_value(&data).unwrap();
        assert_eq!(json["kind"], "oidc");
        assert_eq!(serde_json::from_value::<SessionData>(json).unwrap(), data);
    }

    /// Counts deletions; the first `fail` of them fail.
    #[derive(Debug, Clone, Default)]
    struct Counting {
        runs: Arc<AtomicUsize>,
        fail: usize,
    }

    #[async_trait::async_trait]
    impl SessionStore for Counting {
        async fn save(&self, _: &Record) -> tower_sessions::session_store::Result<()> {
            Ok(())
        }
        async fn load(&self, _: &Id) -> tower_sessions::session_store::Result<Option<Record>> {
            Ok(None)
        }
        async fn delete(&self, _: &Id) -> tower_sessions::session_store::Result<()> {
            Ok(())
        }
    }

    #[async_trait::async_trait]
    impl ExpiredDeletion for Counting {
        async fn delete_expired(&self) -> tower_sessions::session_store::Result<()> {
            let run = self.runs.fetch_add(1, Ordering::SeqCst);
            match run < self.fail {
                true => Err(tower_sessions::session_store::Error::Backend("down".into())),
                false => Ok(()),
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn deletion_runs_now_then_every_period_and_survives_failures() {
        let store = Counting {
            fail: 1,
            ..Counting::default()
        };
        let shutdown = CancellationToken::new();
        let task = spawn_deletion(store.clone(), DELETE_EXPIRED_EVERY, shutdown.clone());
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert_eq!(store.runs.load(Ordering::SeqCst), 1);
        tokio::time::sleep(DELETE_EXPIRED_EVERY).await;
        assert_eq!(store.runs.load(Ordering::SeqCst), 2);
        tokio::time::sleep(DELETE_EXPIRED_EVERY).await;
        assert_eq!(store.runs.load(Ordering::SeqCst), 3);
        shutdown.cancel();
        task.await.unwrap();
    }
}
