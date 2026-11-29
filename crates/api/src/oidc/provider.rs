//! The identity provider as walle last read it (D14): discovery and the signing keys, refreshed
//! in the background, and ID token verification with a key-rotation re-fetch.
//!
//! - **Startup:** discovery runs in a background task and never blocks startup. Until it first
//!   succeeds, [`Provider::current`] is `None` (and `/auth/login` answers `503`); it is retried
//!   with a backoff from 1 s to 60 s.
//! - **Refresh:** discovery and the keys are read again every `refresh_interval`. A failed
//!   refresh keeps the last good copy and logs a warning.
//! - **Key rotation:** a token signed with an unknown `kid`, or one whose signature fails
//!   against the cached keys, makes [`Provider::verify_id_token`] re-fetch the keys once (at
//!   most once per [`JWKS_REFETCH_EVERY`]) and verify again, so a rotation at the IdP needs no
//!   restart.
//! - **Metrics:** `walle.api.oidc.discovery{result}` and
//!   `walle.api.oidc.jwks_refresh{reason,result}`.

use std::sync::{Arc, RwLock, Weak};
use std::time::Duration;

use openidconnect::core::{
    CoreJsonWebKey, CoreJsonWebKeySet, CoreJwsSigningAlgorithm, CoreRevocableToken,
    CoreRevocationErrorResponse, CoreTokenIntrospectionResponse,
};
use openidconnect::{
    ClaimsVerificationError, ClientId, ClientSecret, EndpointMaybeSet, EndpointNotSet, EndpointSet,
    IdTokenVerifier, IssuerUrl, JsonWebKeySet, Nonce, ProviderMetadataWithLogout,
    SignatureVerificationError,
};
use opentelemetry::KeyValue;
use opentelemetry::metrics::{Counter, Meter};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use super::http::HttpClient;
use super::{IdToken, IdTokenClaims, OidcError, TokenResponse};
use crate::config::OidcConfig;

/// The least time between two key re-fetches made for a token that does not verify.
pub const JWKS_REFETCH_EVERY: Duration = Duration::from_secs(60);

/// The clock skew accepted on an ID token's `exp`.
pub const CLOCK_SKEW: Duration = Duration::from_secs(60);

/// The first retry delay of the startup discovery, doubled up to [`BACKOFF_MAX`].
pub const BACKOFF_MIN: Duration = Duration::from_secs(1);

/// The longest retry delay of the startup discovery.
pub const BACKOFF_MAX: Duration = Duration::from_secs(60);

/// The OIDC client of one discovery: the authorization endpoint is always set, the token and
/// userinfo endpoints when the provider names them.
pub type Client = openidconnect::Client<
    super::claims::ExtraClaims,
    openidconnect::core::CoreAuthDisplay,
    openidconnect::core::CoreGenderClaim,
    openidconnect::core::CoreJweContentEncryptionAlgorithm,
    CoreJsonWebKey,
    openidconnect::core::CoreAuthPrompt,
    openidconnect::StandardErrorResponse<openidconnect::core::CoreErrorResponseType>,
    TokenResponse,
    CoreTokenIntrospectionResponse,
    CoreRevocableToken,
    CoreRevocationErrorResponse,
    EndpointSet,
    EndpointNotSet,
    EndpointNotSet,
    EndpointNotSet,
    EndpointMaybeSet,
    EndpointMaybeSet,
>;

/// One successful read of the provider.
#[derive(Debug, Clone)]
pub struct Discovered {
    pub metadata: ProviderMetadataWithLogout,
    /// The signing keys; newer than `metadata`'s own copy after a re-fetch.
    pub jwks: CoreJsonWebKeySet,
    pub fetched_at: Instant,
}

/// The instruments of the provider.
#[derive(Clone)]
struct Metrics {
    discovery: Counter<u64>,
    jwks_refresh: Counter<u64>,
}

impl Metrics {
    fn new(meter: &Meter) -> Self {
        Self {
            discovery: meter
                .u64_counter("walle.api.oidc.discovery")
                .with_description("OIDC discovery reads, by result")
                .build(),
            jwks_refresh: meter
                .u64_counter("walle.api.oidc.jwks_refresh")
                .with_description("OIDC signing key re-fetches for tokens that did not verify")
                .build(),
        }
    }
}

/// Why a key re-fetch was made.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RefetchReason {
    /// The token's `kid` is not among the cached keys.
    UnknownKid,
    /// The token's signature fails against the cached keys.
    Signature,
}

impl RefetchReason {
    fn as_str(self) -> &'static str {
        match self {
            Self::UnknownKid => "unknown_kid",
            Self::Signature => "signature",
        }
    }
}

/// The provider: see the module docs.
pub struct Provider {
    issuer: IssuerUrl,
    client_id: ClientId,
    client_secret: Option<ClientSecret>,
    algs: Vec<CoreJwsSigningAlgorithm>,
    refresh_interval: Duration,
    http: HttpClient,
    current: RwLock<Option<Arc<Discovered>>>,
    /// When the keys were last re-fetched for a token that did not verify. Held across the
    /// re-fetch, so concurrent failures wait for one re-fetch instead of making their own.
    refetched: tokio::sync::Mutex<Option<Instant>>,
    metrics: Metrics,
}

impl std::fmt::Debug for Provider {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Provider")
            .field("issuer", &self.issuer.as_str())
            .field("discovered", &self.current().is_some())
            .finish_non_exhaustive()
    }
}

/// The issuer exactly as configured (a trailing `/` included): discovery and the ID token's `iss`
/// are compared with it byte for byte.
pub fn issuer_of(config: &OidcConfig) -> String {
    config.issuer.clone()
}

/// `alg` (an [`OidcConfig::KNOWN_ALGS`] name) as the library's algorithm.
fn signing_alg(alg: &str) -> Option<CoreJwsSigningAlgorithm> {
    serde_json::from_value(serde_json::Value::String(alg.to_owned())).ok()
}

impl Provider {
    /// The provider of `config`, not yet discovered and without a refresh task.
    pub fn new(config: &OidcConfig, http: HttpClient, meter: &Meter) -> Arc<Self> {
        Arc::new(Self {
            // Validated as a URL by `OidcConfig::validate`; `IssuerUrl` keeps the string as written.
            issuer: IssuerUrl::new(issuer_of(config)).unwrap_or_else(|_| {
                IssuerUrl::from_url(url::Url::parse("http://invalid.invalid").expect("a URL"))
            }),
            client_id: ClientId::new(config.client_id.clone()),
            client_secret: config
                .client_secret
                .as_ref()
                .map(|secret| ClientSecret::new(secret.expose().to_owned())),
            algs: config
                .id_token_algs
                .iter()
                .filter_map(|alg| signing_alg(alg))
                .collect(),
            refresh_interval: config.refresh_interval,
            http,
            current: RwLock::new(None),
            refetched: tokio::sync::Mutex::new(None),
            metrics: Metrics::new(meter),
        })
    }

    /// The provider of `config`, with its discovery and refresh task (see the module docs),
    /// which ends with `shutdown` or when the provider is dropped. Needs a Tokio runtime.
    pub fn spawn(
        config: &OidcConfig,
        http: HttpClient,
        meter: &Meter,
        shutdown: CancellationToken,
    ) -> Arc<Self> {
        let provider = Self::new(config, http, meter);
        tokio::spawn(refresh_loop(Arc::downgrade(&provider), shutdown));
        provider
    }

    /// The last good discovery; `None` until the first one succeeds.
    pub fn current(&self) -> Option<Arc<Discovered>> {
        self.current
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    fn store(&self, discovered: Discovered) -> Arc<Discovered> {
        let discovered = Arc::new(discovered);
        *self.current.write().unwrap_or_else(|e| e.into_inner()) = Some(Arc::clone(&discovered));
        discovered
    }

    /// The configured issuer.
    pub fn issuer(&self) -> &IssuerUrl {
        &self.issuer
    }

    /// Reads discovery and the keys now. On failure the last good copy stays.
    pub async fn refresh(&self) -> Result<(), OidcError> {
        let read = ProviderMetadataWithLogout::discover_async(self.issuer.clone(), &self.http);
        match read.await {
            Ok(metadata) => {
                self.metrics
                    .discovery
                    .add(1, &[KeyValue::new("result", "ok")]);
                let jwks = metadata.jwks().clone();
                self.store(Discovered {
                    metadata,
                    jwks,
                    fetched_at: Instant::now(),
                });
                Ok(())
            }
            Err(error) => {
                self.metrics
                    .discovery
                    .add(1, &[KeyValue::new("result", "error")]);
                Err(OidcError::Discovery(super::error_chain(&error)))
            }
        }
    }

    /// The OIDC client of `discovered`, sending the browser back to `redirect_url`.
    pub fn client(
        &self,
        discovered: &Discovered,
        redirect_url: openidconnect::RedirectUrl,
    ) -> Client {
        let mut metadata = discovered.metadata.clone();
        metadata = metadata.set_jwks(discovered.jwks.clone());
        Client::from_provider_metadata(metadata, self.client_id.clone(), self.client_secret.clone())
            .set_redirect_uri(redirect_url)
    }

    fn verifier(&self, jwks: CoreJsonWebKeySet) -> IdTokenVerifier<'static, CoreJsonWebKey> {
        let verifier = match &self.client_secret {
            Some(secret) => IdTokenVerifier::new_confidential_client(
                self.client_id.clone(),
                secret.clone(),
                self.issuer.clone(),
                jwks,
            ),
            None => IdTokenVerifier::new_public_client(
                self.client_id.clone(),
                self.issuer.clone(),
                jwks,
            ),
        };
        let skew = chrono::Duration::from_std(CLOCK_SKEW).unwrap_or_default();
        verifier
            .set_allowed_algs(self.algs.clone())
            // `exp` is checked against this clock: 60 s of skew.
            .set_time_fn(move || chrono::Utc::now() - skew)
            // And a token is not issued in the future, beyond the same skew.
            .set_issue_time_verifier_fn(move |iat| match iat > chrono::Utc::now() + skew {
                true => Err("iat is in the future".into()),
                false => Ok(()),
            })
    }

    fn verify_with(
        &self,
        jwks: &CoreJsonWebKeySet,
        token: &IdToken,
        nonce: &Nonce,
    ) -> Result<IdTokenClaims, ClaimsVerificationError> {
        let claims = token.claims(&self.verifier(jwks.clone()), nonce)?.clone();
        // openidconnect leaves `azp` to the client: when present it must be walle (D12), and a
        // token for several audiences must name it.
        match claims.authorized_party() {
            Some(azp) if **azp != *self.client_id => Err(ClaimsVerificationError::InvalidAudience(
                "azp is not this client".into(),
            )),
            None if claims.audiences().len() > 1 => Err(ClaimsVerificationError::InvalidAudience(
                "several audiences and no azp".into(),
            )),
            _ => Ok(claims),
        }
    }

    /// Verifies `token` (signature, `iss`, `aud`, `azp`, `exp` with [`CLOCK_SKEW`], `nonce`,
    /// algorithm) against the cached keys. On an unknown `kid` or a signature failure it
    /// re-fetches the keys once, if the last such re-fetch was [`JWKS_REFETCH_EVERY`] ago or
    /// more, and verifies again.
    pub async fn verify_id_token(
        &self,
        token: &IdToken,
        nonce: &Nonce,
    ) -> Result<IdTokenClaims, OidcError> {
        let discovered = self.current().ok_or(OidcError::NotDiscovered)?;
        let error = match self.verify_with(&discovered.jwks, token, nonce) {
            Ok(claims) => return Ok(claims),
            Err(error) => error,
        };
        let Some(reason) = refetch_reason(&error) else {
            return Err(OidcError::IdToken(error.to_string()));
        };
        let mut refetched = self.refetched.lock().await;
        // Another request may have re-fetched while this one waited.
        let latest = self.current().unwrap_or_else(|| Arc::clone(&discovered));
        if !Arc::ptr_eq(&latest, &discovered)
            && let Ok(claims) = self.verify_with(&latest.jwks, token, nonce)
        {
            return Ok(claims);
        }
        if refetched.is_some_and(|at| at.elapsed() < JWKS_REFETCH_EVERY) {
            tracing::debug!(
                reason = reason.as_str(),
                "signing key re-fetch skipped: too soon"
            );
            return Err(OidcError::IdToken(error.to_string()));
        }
        *refetched = Some(Instant::now());
        let fetched = JsonWebKeySet::fetch_async(latest.metadata.jwks_uri(), &self.http).await;
        let result = if fetched.is_ok() { "ok" } else { "error" };
        self.metrics.jwks_refresh.add(
            1,
            &[
                KeyValue::new("reason", reason.as_str()),
                KeyValue::new("result", result),
            ],
        );
        let jwks = match fetched {
            Ok(jwks) => jwks,
            Err(fetch_error) => {
                tracing::warn!(
                    error = %super::error_chain(&fetch_error),
                    reason = reason.as_str(),
                    "cannot re-fetch the identity provider's signing keys"
                );
                return Err(OidcError::IdToken(error.to_string()));
            }
        };
        tracing::info!(
            reason = reason.as_str(),
            "re-fetched the identity provider's signing keys"
        );
        let updated = self.store(Discovered {
            metadata: latest.metadata.clone(),
            jwks,
            fetched_at: Instant::now(),
        });
        drop(refetched);
        self.verify_with(&updated.jwks, token, nonce)
            .map_err(|error| OidcError::IdToken(error.to_string()))
    }
}

/// Why `error` calls for a key re-fetch, if it does: an unknown `kid` or a failed signature,
/// not a refused algorithm or a claim.
fn refetch_reason(error: &ClaimsVerificationError) -> Option<RefetchReason> {
    let ClaimsVerificationError::SignatureVerification(error) = error else {
        return None;
    };
    match error {
        SignatureVerificationError::NoMatchingKey => Some(RefetchReason::UnknownKid),
        SignatureVerificationError::DisallowedAlg(_)
        | SignatureVerificationError::UnsupportedAlg(_)
        | SignatureVerificationError::NoSignature => None,
        _ => Some(RefetchReason::Signature),
    }
}

/// Discovery with backoff until it first succeeds, then a refresh every `refresh_interval`.
async fn refresh_loop(provider: Weak<Provider>, shutdown: CancellationToken) {
    let mut delay = BACKOFF_MIN;
    loop {
        let Some(strong) = provider.upgrade() else {
            return;
        };
        let refreshed = tokio::select! {
            () = shutdown.cancelled() => return,
            refreshed = strong.refresh() => refreshed,
        };
        match refreshed {
            Ok(()) => {
                tracing::info!(
                    issuer = strong.issuer.as_str(),
                    "identity provider discovered"
                );
                break;
            }
            Err(error) => tracing::warn!(
                %error,
                issuer = strong.issuer.as_str(),
                retry_in = %humantime::format_duration(delay),
                "identity provider discovery failed; sign-in is unavailable until it succeeds"
            ),
        }
        drop(strong);
        tokio::select! {
            () = shutdown.cancelled() => return,
            () = tokio::time::sleep(delay) => {}
        }
        delay = (delay * 2).min(BACKOFF_MAX);
    }
    let Some(interval) = provider.upgrade().map(|p| p.refresh_interval) else {
        return;
    };
    let mut ticks = tokio::time::interval_at(Instant::now() + interval, interval);
    ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            () = shutdown.cancelled() => return,
            _ = ticks.tick() => {}
        }
        let Some(strong) = provider.upgrade() else {
            return;
        };
        let refreshed = tokio::select! {
            () = shutdown.cancelled() => return,
            refreshed = strong.refresh() => refreshed,
        };
        if let Err(error) = refreshed {
            tracing::warn!(
                %error,
                issuer = strong.issuer.as_str(),
                "identity provider refresh failed; keeping the last good discovery"
            );
        }
    }
}
