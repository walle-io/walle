//! OpenID Connect sign-in (D12–D16): authorization code with PKCE `S256`, `state` and `nonce`,
//! through `openidconnect`, into a browser session.
//!
//! - [`http`]: the HTTP client (walle's reqwest, no redirects, 10 s).
//! - [`provider`]: discovery and the signing keys, refreshed in the background, and ID token
//!   verification with a key-rotation re-fetch.
//! - [`flow`]: the flow cookie between `/auth/login` and `/auth/callback`, and `return_to`.
//! - [`claims`]: who signed in, from the ID token (and userinfo).
//!
//! The routes are in [`crate::routes::auth`].

use std::collections::BTreeMap;
use std::sync::Arc;

use openidconnect::core::{
    CoreGenderClaim, CoreJweContentEncryptionAlgorithm, CoreJwsSigningAlgorithm, CoreTokenType,
};
use openidconnect::{EmptyExtraTokenFields, IdTokenFields, StandardTokenResponse};
use opentelemetry::metrics::{Counter, Meter};
use tokio_util::sync::CancellationToken;

use crate::auth::Role;
use crate::config::{AuthConfig, OidcConfig};

pub mod claims;
pub mod flow;
pub mod http;
pub mod provider;

/// An ID token whose claims beyond the standard ones (groups) are kept.
pub type IdToken = openidconnect::IdToken<
    claims::ExtraClaims,
    CoreGenderClaim,
    CoreJweContentEncryptionAlgorithm,
    CoreJwsSigningAlgorithm,
>;

/// The claims of an [`IdToken`].
pub type IdTokenClaims = openidconnect::IdTokenClaims<claims::ExtraClaims, CoreGenderClaim>;

/// The token endpoint's answer, with an [`IdToken`].
pub type TokenResponse = StandardTokenResponse<
    IdTokenFields<
        claims::ExtraClaims,
        EmptyExtraTokenFields,
        CoreGenderClaim,
        CoreJweContentEncryptionAlgorithm,
        CoreJwsSigningAlgorithm,
    >,
    CoreTokenType,
>;

/// The userinfo endpoint's answer.
pub type UserInfoClaims = openidconnect::UserInfoClaims<claims::ExtraClaims, CoreGenderClaim>;

/// What went wrong talking to the provider or checking what it sent. The text never holds a
/// token, code or secret.
#[derive(Debug, thiserror::Error)]
pub enum OidcError {
    /// Discovery has not succeeded yet.
    #[error("identity provider unavailable")]
    NotDiscovered,
    #[error("identity provider discovery failed: {0}")]
    Discovery(String),
    #[error("the code exchange failed: {0}")]
    Exchange(String),
    #[error("the ID token is not valid: {0}")]
    IdToken(String),
    #[error("the userinfo request failed: {0}")]
    UserInfo(String),
}

/// `error` and its sources, one after the other.
pub(crate) fn error_chain(error: &dyn std::error::Error) -> String {
    let mut text = error.to_string();
    let mut source = error.source();
    while let Some(next) = source {
        text.push_str(": ");
        text.push_str(&next.to_string());
        source = next.source();
    }
    text
}

/// The most time a callback spends with the provider (code exchange, key re-fetch, userinfo),
/// well inside the 30 s route timeout, so the attempt is still audited and the session stored.
pub const CALLBACK_DEADLINE: std::time::Duration = std::time::Duration::from_secs(20);

/// OIDC sign-in of one API: the config, the provider and the HTTP client.
#[derive(Debug, Clone)]
pub struct Oidc {
    pub config: OidcConfig,
    pub provider: Arc<provider::Provider>,
    pub http: http::HttpClient,
    /// `api.auth.group_roles`, which give a signed-in user a role (D12).
    pub group_roles: BTreeMap<String, Role>,
    /// `walle.api.oidc.sign_ins{result}`.
    pub sign_ins: Counter<u64>,
    /// [`CALLBACK_DEADLINE`]; shorter in tests.
    pub callback_deadline: std::time::Duration,
}

impl Oidc {
    /// Sign-in with `config` and the role mapping of `auth`; discovery starts in the background
    /// and stops with `shutdown`. Needs a Tokio runtime.
    pub fn spawn(
        config: &OidcConfig,
        auth: &AuthConfig,
        meter: &Meter,
        shutdown: CancellationToken,
    ) -> Result<Self, http::HttpError> {
        let http = http::HttpClient::new()?;
        let provider = provider::Provider::spawn(config, http.clone(), meter, shutdown);
        Ok(Self {
            config: config.clone(),
            provider,
            http,
            group_roles: auth.group_roles.clone(),
            sign_ins: meter
                .u64_counter("walle.api.oidc.sign_ins")
                .with_description("OIDC sign-ins that reached walle with a valid flow, by result")
                .build(),
            callback_deadline: CALLBACK_DEADLINE,
        })
    }
}
