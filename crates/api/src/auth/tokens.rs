//! Auth method `tokens`: static bearer tokens `walle.<id>.<secret>` checked against Argon2id
//! hashes (D7).
//!
//! The id picks the one hash to verify. An unknown id still runs one verification, against a
//! dummy hash, so response timing does not show which ids exist. Verified tokens are cached by a
//! blake3 hash of the token, so steady traffic pays the Argon2 cost once per 5 minutes.

use std::collections::{BTreeSet, HashMap};
use std::fmt;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::Duration;

use argon2::{Argon2, PasswordHash, PasswordHasher as _, PasswordVerifier as _};
use axum::http::header;
use axum::http::request::Parts;
use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use tokio::sync::Semaphore;
use tokio::time::Instant;

use super::{AuthOutcome, Authenticator, Principal, PrincipalKind};
use crate::config::{ApiConfigError, TokenConfig};

/// Every token starts with this, then the id, a `.` and the secret.
pub const PREFIX: &str = "walle.";

/// How long a verified token is trusted without another verification.
pub const CACHE_TTL: Duration = Duration::from_secs(5 * 60);

/// Most cached tokens; the cache is cleared when another would exceed it.
pub const CACHE_MAX: usize = 1024;

/// Random bytes in a token's secret.
const SECRET_LEN: usize = 32;

#[derive(Debug, thiserror::Error)]
pub enum TokenError {
    #[error("token id {0:?} must match [a-z0-9][a-z0-9-]{{0,62}}")]
    InvalidId(String),
    #[error("the OS random number generator failed")]
    Random,
    #[error("hashing the token failed")]
    Hash,
}

/// A new token for `id` and the Argon2id PHC hash of it, with the default cost and a random salt.
pub fn generate(id: &str) -> Result<(String, String), TokenError> {
    generate_with(id, &Argon2::default())
}

pub(crate) fn generate_with(id: &str, argon2: &Argon2<'_>) -> Result<(String, String), TokenError> {
    if !TokenConfig::is_valid_id(id) {
        return Err(TokenError::InvalidId(id.to_owned()));
    }
    let mut secret = [0u8; SECRET_LEN];
    getrandom::fill(&mut secret).map_err(|_| TokenError::Random)?;
    let token = format!("{PREFIX}{id}.{}", URL_SAFE_NO_PAD.encode(secret));
    let hash = argon2
        .hash_password(token.as_bytes())
        .map_err(|_| TokenError::Hash)?;
    Ok((token, hash.to_string()))
}

/// What a token id grants, and the hash its token must match.
struct TokenEntry {
    hash: PasswordHash,
    principal: Principal,
    /// [`fingerprint`] of the hash.
    fingerprint: String,
}

/// The blake3 hex digest of a token's PHC hash. A token session stores it, so a session ends as
/// soon as its token is rotated (a new hash) or removed (D8).
pub fn fingerprint(hash: &str) -> String {
    blake3::hash(hash.as_bytes()).to_hex().to_string()
}

/// Verified for unknown ids, so they cost what a known one does. A fresh random token hashed with
/// the default cost, made once.
static DUMMY_HASH: LazyLock<PasswordHash> = LazyLock::new(|| {
    let (_, hash) = generate("dummy").expect("hashing a random token");
    PasswordHash::new(&hash).expect("a PHC string argon2 made")
});

type Cache = HashMap<[u8; 32], (Principal, Instant)>;

/// The `tokens` auth method.
pub struct TokenAuthenticator {
    entries: Arc<HashMap<String, TokenEntry>>,
    cache: Mutex<Cache>,
    /// Argon2 verifications run, dummy ones included.
    verifications: Arc<AtomicU64>,
    /// Bounds the verifications running at once, so a flood of bad tokens costs at most this
    /// many Argon2 buffers (19 MiB each) and blocking threads.
    permits: Arc<Semaphore>,
    /// Test only: runs inside each verification, on its blocking thread.
    #[cfg(test)]
    hook: Option<Arc<dyn Fn() + Send + Sync>>,
}

impl fmt::Debug for TokenAuthenticator {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut ids: Vec<_> = self.entries.keys().collect();
        ids.sort();
        f.debug_struct("TokenAuthenticator")
            .field("ids", &ids)
            .finish_non_exhaustive()
    }
}

impl TokenAuthenticator {
    /// Validates `tokens` (see [`TokenConfig::validate_all`]) and parses their hashes. It also
    /// makes the dummy hash, so the first unknown id costs no more than later ones.
    pub fn new(tokens: &[TokenConfig]) -> Result<Self, ApiConfigError> {
        let permits = std::thread::available_parallelism().map_or(2, |n| n.get());
        Self::with_permits(tokens, permits)
    }

    /// [`TokenAuthenticator::new`] with at most `permits` verifications at once.
    fn with_permits(tokens: &[TokenConfig], permits: usize) -> Result<Self, ApiConfigError> {
        TokenConfig::validate_all(tokens)?;
        let entries = tokens
            .iter()
            .map(|token| {
                let hash = PasswordHash::new(&token.hash).map_err(|_| {
                    ApiConfigError::Invalid(format!(
                        "api.auth.tokens: the hash of token {:?} is not a PHC string",
                        token.id
                    ))
                })?;
                let principal = Principal {
                    subject: format!("token:{}", token.id),
                    kind: PrincipalKind::Token,
                    role: Some(token.role),
                    permissions: token.permissions.iter().copied().collect::<BTreeSet<_>>(),
                    groups: Vec::new(),
                    session: None,
                };
                let entry = TokenEntry {
                    hash,
                    principal,
                    fingerprint: fingerprint(&token.hash),
                };
                Ok((token.id.clone(), entry))
            })
            .collect::<Result<_, ApiConfigError>>()?;
        LazyLock::force(&DUMMY_HASH);
        Ok(Self {
            entries: Arc::new(entries),
            cache: Mutex::new(HashMap::new()),
            verifications: Arc::new(AtomicU64::new(0)),
            permits: Arc::new(Semaphore::new(permits)),
            #[cfg(test)]
            hook: None,
        })
    }

    /// Test only: runs `hook` inside each verification.
    #[cfg(test)]
    fn with_hook(self, hook: impl Fn() + Send + Sync + 'static) -> Self {
        Self {
            hook: Some(Arc::new(hook)),
            ..self
        }
    }

    #[cfg(test)]
    fn verifications(&self) -> u64 {
        self.verifications.load(Ordering::Relaxed)
    }

    #[cfg(test)]
    fn cached(&self) -> usize {
        self.cache.lock().unwrap().len()
    }

    fn cache(&self) -> std::sync::MutexGuard<'_, Cache> {
        // The map holds no invariant a panicking holder could break.
        self.cache.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn cached_principal(&self, key: &[u8; 32]) -> Option<Principal> {
        let mut cache = self.cache();
        match cache.get(key) {
            Some((principal, at)) if at.elapsed() < CACHE_TTL => Some(principal.clone()),
            Some(_) => {
                cache.remove(key);
                None
            }
            None => None,
        }
    }

    fn remember(&self, key: [u8; 32], principal: Principal) {
        let mut cache = self.cache();
        if cache.len() >= CACHE_MAX && !cache.contains_key(&key) {
            cache.clear();
        }
        cache.insert(key, (principal, Instant::now()));
    }

    /// Verifies `token` against `id`'s hash (the dummy one for an unknown id) on a blocking
    /// thread, once a permit is free. `Some` is the principal of a known id whose hash matched.
    ///
    /// The wait for a permit runs inside the chain's timeout, so a caller queued past it gets
    /// `503`. The blocking work holds its permit until it ends, even when its caller has gone.
    async fn verify(&self, id: &str, token: &str) -> Result<Option<Principal>, &'static str> {
        let permit = self
            .permits
            .clone()
            .acquire_owned()
            .await
            .map_err(|_| "verification failed")?;
        let entries = self.entries.clone();
        let verifications = self.verifications.clone();
        let id = id.to_owned();
        let token = token.to_owned();
        #[cfg(test)]
        let hook = self.hook.clone();
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            verifications.fetch_add(1, Ordering::Relaxed);
            #[cfg(test)]
            if let Some(hook) = hook {
                hook();
            }
            let argon2 = Argon2::default();
            match entries.get(&id) {
                Some(entry) => Ok(argon2
                    .verify_password(token.as_bytes(), &entry.hash)
                    .is_ok()
                    .then(|| entry.principal.clone())),
                None => {
                    let _ = argon2.verify_password(token.as_bytes(), &*DUMMY_HASH);
                    Ok(None)
                }
            }
        })
        .await
        .unwrap_or(Err("verification failed"))
    }
}

/// The id of a well-formed `Bearer walle.<id>.<secret>` value, with the token. The scheme is
/// matched case-insensitively (RFC 7235).
fn parse_bearer(value: &str) -> Option<(&str, &str)> {
    let (scheme, token) = value.split_at_checked("Bearer ".len())?;
    if !scheme.eq_ignore_ascii_case("Bearer ") {
        return None;
    }
    parse_token(token)
}

/// The id of a well-formed `walle.<id>.<secret>` token, with the token.
fn parse_token(token: &str) -> Option<(&str, &str)> {
    let (id, secret) = token.strip_prefix(PREFIX)?.split_once('.')?;
    (TokenConfig::is_valid_id(id) && !secret.is_empty()).then_some((id, token))
}

impl TokenAuthenticator {
    /// The principal of `token` (`walle.<id>.<secret>`, no scheme), checked as a bearer token is:
    /// the cache, then Argon2. `Err` is the reason, for logs and the failure counter.
    pub async fn verify_token(&self, token: &str) -> Result<Principal, &'static str> {
        let Some((id, token)) = parse_token(token) else {
            return Err("malformed token");
        };
        self.check(id, token).await
    }

    /// [`fingerprint`] of the hash configured for `id`.
    pub fn fingerprint(&self, id: &str) -> Option<&str> {
        self.entries.get(id).map(|entry| entry.fingerprint.as_str())
    }

    async fn check(&self, id: &str, token: &str) -> Result<Principal, &'static str> {
        let key = *blake3::hash(token.as_bytes()).as_bytes();
        if let Some(principal) = self.cached_principal(&key) {
            return Ok(principal);
        }
        match self.verify(id, token).await {
            Ok(Some(principal)) => {
                self.remember(key, principal.clone());
                Ok(principal)
            }
            Ok(None) if self.entries.contains_key(id) => Err("wrong secret"),
            Ok(None) => Err("unknown token id"),
            Err(reason) => Err(reason),
        }
    }
}

#[async_trait::async_trait]
impl Authenticator for TokenAuthenticator {
    fn name(&self) -> &'static str {
        "tokens"
    }

    async fn authenticate(&self, parts: &Parts, _peer: SocketAddr) -> AuthOutcome {
        let mut values = parts.headers.get_all(header::AUTHORIZATION).iter();
        let (Some(value), None) = (values.next(), values.next()) else {
            return match parts.headers.contains_key(header::AUTHORIZATION) {
                true => AuthOutcome::Rejected("more than one authorization header"),
                false => AuthOutcome::NotPresent,
            };
        };
        let Some((id, token)) = value.to_str().ok().and_then(parse_bearer) else {
            return AuthOutcome::Rejected("malformed bearer token");
        };
        match self.check(id, token).await {
            Ok(principal) => AuthOutcome::Authenticated(principal),
            Err(reason) => AuthOutcome::Rejected(reason),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::{Permission, Role};
    use argon2::{Algorithm, Params, Version};

    /// Hashing at the lowest cost, for tests only; verification reads the cost from the hash.
    fn cheap() -> Argon2<'static> {
        Argon2::new(
            Algorithm::Argon2id,
            Version::V0x13,
            Params::new(8, 1, 1, None).unwrap(),
        )
    }

    /// A token for `id` and its config entry.
    fn token(id: &str, role: Role, permissions: &[Permission]) -> (String, TokenConfig) {
        let (token, hash) = generate_with(id, &cheap()).unwrap();
        let config = TokenConfig {
            id: id.into(),
            hash,
            role,
            permissions: permissions.to_vec(),
        };
        (token, config)
    }

    fn parts(authorization: &[&str]) -> Parts {
        let mut request = axum::http::Request::builder();
        for value in authorization {
            request = request.header(header::AUTHORIZATION, *value);
        }
        request.body(()).unwrap().into_parts().0
    }

    async fn auth(authenticator: &TokenAuthenticator, authorization: &[&str]) -> AuthOutcome {
        authenticator
            .authenticate(&parts(authorization), "10.0.0.1:1".parse().unwrap())
            .await
    }

    fn bearer(token: &str) -> String {
        format!("Bearer {token}")
    }

    #[tokio::test]
    async fn valid_token_authenticates_with_role_and_permissions() {
        let (token, config) = token("ci-bot", Role::Operator, &[Permission::DataRead]);
        let (_, other) = token_pair("other");
        let authenticator = TokenAuthenticator::new(&[config, other]).unwrap();
        assert!(token.starts_with("walle.ci-bot."), "{token}");
        let secret = token.rsplit('.').next().unwrap();
        assert_eq!(URL_SAFE_NO_PAD.decode(secret).unwrap().len(), 32);

        let outcome = auth(&authenticator, &[&bearer(&token)]).await;
        let AuthOutcome::Authenticated(principal) = outcome else {
            panic!("{outcome:?}");
        };
        assert_eq!(principal.subject, "token:ci-bot");
        assert_eq!(principal.kind, PrincipalKind::Token);
        assert_eq!(principal.role, Some(Role::Operator));
        assert_eq!(
            principal.permissions,
            BTreeSet::from([Permission::DataRead])
        );
        assert!(principal.groups.is_empty());
        assert_eq!(authenticator.name(), "tokens");
    }

    fn token_pair(id: &str) -> (String, TokenConfig) {
        token(id, Role::Viewer, &[])
    }

    #[tokio::test]
    async fn bearer_scheme_is_case_insensitive() {
        let (token, config) = token_pair("ci-bot");
        let authenticator = TokenAuthenticator::new(&[config]).unwrap();
        for scheme in ["bearer", "BEARER", "bEaReR"] {
            let outcome = auth(&authenticator, &[&format!("{scheme} {token}")]).await;
            let AuthOutcome::Authenticated(principal) = outcome else {
                panic!("{scheme}: {outcome:?}");
            };
            assert_eq!(principal.subject, "token:ci-bot");
        }
    }

    #[tokio::test]
    async fn wrong_secret_is_rejected() {
        let (token, config) = token_pair("ci-bot");
        let (other_token, _) = token_pair("ci-bot");
        let authenticator = TokenAuthenticator::new(&[config]).unwrap();
        assert_eq!(
            auth(&authenticator, &[&bearer(&other_token)]).await,
            AuthOutcome::Rejected("wrong secret")
        );
        let truncated = &token[..token.len() - 1];
        assert_eq!(
            auth(&authenticator, &[&bearer(truncated)]).await,
            AuthOutcome::Rejected("wrong secret")
        );
        assert_eq!(authenticator.verifications(), 2);
        assert_eq!(authenticator.cached(), 0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn concurrent_verifications_are_capped() {
        use std::sync::atomic::AtomicUsize;
        let (token, config) = token_pair("ci-bot");
        let (stranger, _) = token_pair("stranger");
        let in_flight = Arc::new(AtomicUsize::new(0));
        let most = Arc::new(AtomicUsize::new(0));
        let hook = {
            let (in_flight, most) = (in_flight.clone(), most.clone());
            move || {
                let now = in_flight.fetch_add(1, Ordering::SeqCst) + 1;
                most.fetch_max(now, Ordering::SeqCst);
                std::thread::sleep(Duration::from_millis(200));
                in_flight.fetch_sub(1, Ordering::SeqCst);
            }
        };
        let authenticator = TokenAuthenticator::with_permits(&[config], 1)
            .unwrap()
            .with_hook(hook);
        let (token, stranger) = (bearer(&token), bearer(&stranger));
        let (token, stranger) = ([token.as_str()], [stranger.as_str()]);
        let (known, unknown) = tokio::join!(
            auth(&authenticator, &token),
            auth(&authenticator, &stranger),
        );
        assert!(matches!(known, AuthOutcome::Authenticated(_)), "{known:?}");
        assert_eq!(unknown, AuthOutcome::Rejected("unknown token id"));
        assert_eq!(authenticator.verifications(), 2);
        assert_eq!(most.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn default_permits_follow_the_cpu_count() {
        let (_, config) = token_pair("ci-bot");
        let authenticator = TokenAuthenticator::new(&[config]).unwrap();
        let expected = std::thread::available_parallelism().map_or(2, |n| n.get());
        assert_eq!(authenticator.permits.available_permits(), expected);
    }

    #[tokio::test]
    async fn unknown_id_is_rejected_after_a_dummy_verify() {
        let (_, config) = token_pair("ci-bot");
        let (stranger, _) = token_pair("stranger");
        let authenticator = TokenAuthenticator::new(&[config]).unwrap();
        assert_eq!(
            auth(&authenticator, &[&bearer(&stranger)]).await,
            AuthOutcome::Rejected("unknown token id")
        );
        assert_eq!(authenticator.verifications(), 1);
    }

    #[tokio::test]
    async fn malformed_bearer_is_rejected() {
        let (token, config) = token_pair("ci-bot");
        let authenticator = TokenAuthenticator::new(&[config]).unwrap();
        for value in [
            "Bearer abc",
            "Bearer walle.x",
            "Bearer walle.x.",
            "Bearer walle..secret",
            "Bearer walle.UPPER.secret",
            "Bearer ",
            "bearer",
            "Bearerwalle.ci-bot.secret",
            "Basic dXNlcjpwYXNz",
        ] {
            assert_eq!(
                auth(&authenticator, &[value]).await,
                AuthOutcome::Rejected("malformed bearer token"),
                "{value}"
            );
        }
        assert_eq!(
            auth(&authenticator, &[&bearer(&token), &bearer(&token)]).await,
            AuthOutcome::Rejected("more than one authorization header")
        );
        assert_eq!(authenticator.verifications(), 0);
    }

    #[tokio::test]
    async fn no_authorization_header_is_not_present() {
        let (_, config) = token_pair("ci-bot");
        let authenticator = TokenAuthenticator::new(&[config]).unwrap();
        assert_eq!(auth(&authenticator, &[]).await, AuthOutcome::NotPresent);
        assert_eq!(authenticator.verifications(), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn cache_hits_skip_verification() {
        let (token, config) = token_pair("ci-bot");
        let authenticator = TokenAuthenticator::new(&[config]).unwrap();
        let value = bearer(&token);
        for _ in 0..2 {
            let outcome = auth(&authenticator, &[&value]).await;
            assert!(
                matches!(outcome, AuthOutcome::Authenticated(_)),
                "{outcome:?}"
            );
        }
        assert_eq!(authenticator.verifications(), 1);

        tokio::time::advance(CACHE_TTL + Duration::from_secs(1)).await;
        let outcome = auth(&authenticator, &[&value]).await;
        assert!(
            matches!(outcome, AuthOutcome::Authenticated(_)),
            "{outcome:?}"
        );
        assert_eq!(authenticator.verifications(), 2);
    }

    #[tokio::test]
    async fn cache_is_bounded() {
        let (tokens, configs): (Vec<_>, Vec<_>) = (0..=CACHE_MAX)
            .map(|i| token_pair(&format!("t{i}")))
            .unzip();
        let authenticator = TokenAuthenticator::new(&configs).unwrap();
        for token in &tokens {
            let outcome = auth(&authenticator, &[&bearer(token)]).await;
            assert!(
                matches!(outcome, AuthOutcome::Authenticated(_)),
                "{outcome:?}"
            );
            assert!(authenticator.cached() <= CACHE_MAX);
        }
        assert_eq!(authenticator.verifications(), 1025);
        // The 1,025th token cleared the full cache and is its only entry.
        assert_eq!(authenticator.cached(), 1);
    }

    #[tokio::test]
    async fn error_never_contains_secret_or_hash() {
        let (token, config) = token_pair("ci-bot");
        let secret = token.rsplit('.').next().unwrap().to_owned();
        let hash = config.hash.clone();
        let leaks = |text: &str| {
            assert!(!text.contains(&secret), "secret in {text}");
            assert!(!text.contains(&hash), "hash in {text}");
            assert!(!text.contains("$argon2"), "hash in {text}");
        };
        leaks(&format!("{config:?}"));
        assert!(format!("{config:?}").contains("ci-bot"));

        let authenticator = TokenAuthenticator::new(std::slice::from_ref(&config)).unwrap();
        leaks(&format!("{authenticator:?}"));

        let mut errors: Vec<String> = Vec::new();
        for broken in [
            TokenConfig {
                hash: format!("{hash}!"),
                ..config.clone()
            },
            TokenConfig {
                hash: hash.replace("$argon2id$", "$argon2i$"),
                ..config.clone()
            },
            TokenConfig {
                hash: secret.clone(),
                ..config.clone()
            },
        ] {
            let error = TokenAuthenticator::new(&[broken]).unwrap_err();
            assert!(error.to_string().contains("ci-bot"), "{error}");
            errors.push(error.to_string());
            errors.push(format!("{error:?}"));
        }
        let error = TokenAuthenticator::new(&[config.clone(), config.clone()]).unwrap_err();
        errors.push(error.to_string());
        errors.push(format!("{error:?}"));
        for error in [
            TokenError::InvalidId("Bad".into()),
            TokenError::Random,
            TokenError::Hash,
        ] {
            errors.push(error.to_string());
            errors.push(format!("{error:?}"));
        }
        for error in &errors {
            leaks(error);
        }
    }

    #[test]
    fn generate_rejects_bad_id_and_uses_the_default_cost() {
        for id in ["", "-a", "A", "a.b", &"a".repeat(64)] {
            assert!(
                matches!(generate(id), Err(TokenError::InvalidId(_))),
                "{id:?}"
            );
        }
        let (token, hash) = generate(&"a".repeat(63)).unwrap();
        let parsed = PasswordHash::new(&hash).unwrap();
        assert_eq!(parsed.algorithm, argon2::ARGON2ID_IDENT);
        let params = Params::try_from(&parsed).unwrap();
        let cost = |p: &Params| (p.m_cost(), p.t_cost(), p.p_cost());
        assert_eq!(cost(&params), cost(&Params::default()), "{hash}");
        Argon2::default()
            .verify_password(token.as_bytes(), &parsed)
            .unwrap();
    }
}
