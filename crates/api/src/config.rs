//! The `api` config section.
//!
//! Every struct rejects unknown keys and has defaults, so `api: {}` is a complete section: a
//! loopback listener with `auth: none`.

use std::collections::BTreeMap;
use std::fmt;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;

use axum::http::{HeaderName, HeaderValue, header};
use ipnet::{IpNet, Ipv4Net};
use serde::{Deserialize, Deserializer};

use crate::auth::{Permission, Role};

/// The management API listener.
#[derive(Debug, Clone, PartialEq, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ApiConfig {
    /// Default `127.0.0.1:8464`. Auth method `none` needs a loopback address.
    #[serde(default = "default_listen")]
    pub listen: SocketAddr,
    #[serde(default)]
    pub auth: AuthConfig,
    #[serde(default)]
    pub cors: CorsConfig,
    #[serde(default)]
    pub rate_limit: RateLimitConfig,
    #[serde(default)]
    pub tail: TailConfig,
    #[serde(default)]
    pub audit: AuditConfig,
    #[serde(default)]
    pub tls: Option<TlsConfig>,
    #[serde(default)]
    pub ui: UiConfig,
    /// Browser sessions (D9): needed by `oidc` and by the UI's token sign-in. Without it the API
    /// has no sessions at all.
    #[serde(default)]
    pub session: Option<SessionConfig>,
}

impl Default for ApiConfig {
    fn default() -> Self {
        Self {
            listen: default_listen(),
            auth: AuthConfig::default(),
            cors: CorsConfig::default(),
            rate_limit: RateLimitConfig::default(),
            tail: TailConfig::default(),
            audit: AuditConfig::default(),
            tls: None,
            ui: UiConfig::default(),
            session: None,
        }
    }
}

fn default_listen() -> SocketAddr {
    SocketAddr::from(([127, 0, 0, 1], 8464))
}

/// How callers authenticate, and what their groups grant.
#[derive(Debug, Clone, PartialEq, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct AuthConfig {
    /// Tried in order. Default `[none]`; `none` must be alone. The environment variable
    /// `WALLE_API_AUTH` (comma-separated, non-empty) overrides it.
    #[serde(default = "default_methods")]
    pub methods: Vec<AuthMethod>,
    /// Static bearer tokens, for the `tokens` method.
    #[serde(default)]
    pub tokens: Vec<TokenConfig>,
    #[serde(default)]
    pub proxy: Option<ProxyConfig>,
    /// Group name to the role it grants.
    #[serde(default)]
    pub group_roles: BTreeMap<String, Role>,
    /// Group name to the permissions it grants.
    #[serde(default)]
    pub group_permissions: BTreeMap<String, Vec<Permission>>,
    /// OpenID Connect sign-in (D12); required by the `oidc` method.
    #[serde(default)]
    pub oidc: Option<OidcConfig>,
}

impl Default for AuthConfig {
    fn default() -> Self {
        Self {
            methods: default_methods(),
            tokens: Vec::new(),
            proxy: None,
            group_roles: BTreeMap::new(),
            group_permissions: BTreeMap::new(),
            oidc: None,
        }
    }
}

fn default_methods() -> Vec<AuthMethod> {
    vec![AuthMethod::None]
}

#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Hash, Deserialize, serde::Serialize, schemars::JsonSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum AuthMethod {
    /// Every caller is an admin with `data:read`; loopback only.
    None,
    /// Static bearer tokens (`auth.tokens`).
    Tokens,
    /// Identity headers from a trusted reverse proxy (`auth.proxy`).
    Proxy,
    /// OpenID Connect sign-in in the browser, into a session; needs `api.session`.
    Oidc,
}

impl AuthMethod {
    fn parse(name: &str) -> Option<Self> {
        match name {
            "none" => Some(Self::None),
            "tokens" => Some(Self::Tokens),
            "proxy" => Some(Self::Proxy),
            "oidc" => Some(Self::Oidc),
            _ => None,
        }
    }

    /// The config name.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::Tokens => "tokens",
            Self::Proxy => "proxy",
            Self::Oidc => "oidc",
        }
    }
}

/// A secret config value, such as `api.auth.oidc.client_secret` (normally `${VAR}`). Never
/// printed: its `Debug` is `Secret(..)`.
#[derive(Clone, PartialEq, Eq)]
pub struct Secret(String);

impl Secret {
    pub fn new(value: impl Into<String>) -> Self {
        Self(value.into())
    }

    /// The value itself; never log it.
    pub fn expose(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for Secret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Secret(..)")
    }
}

impl<'de> Deserialize<'de> for Secret {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        String::deserialize(deserializer).map(Self)
    }
}

/// OpenID Connect sign-in (D12): authorization code with PKCE against `issuer`, into a browser
/// session.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct OidcConfig {
    /// The provider's issuer; discovery reads `<issuer>/.well-known/openid-configuration`.
    /// `https`, or `http` on a loopback host (or with `allow_http`). Kept exactly as written
    /// (a trailing `/` included): discovery and the ID token's `iss` must match it byte for
    /// byte.
    pub issuer: String,
    /// The client id registered at the provider.
    pub client_id: String,
    /// Makes walle a confidential client (`client_secret_basic`); normally
    /// `${WALLE_OIDC_CLIENT_SECRET}`. Without it walle is a public client.
    #[serde(default)]
    #[schemars(with = "Option<String>")]
    pub client_secret: Option<Secret>,
    /// This walle's callback, as registered at the provider: its path is `/auth/callback`.
    pub redirect_url: url::Url,
    /// Requested on top of `openid profile email`, which are always sent (e.g. `groups`).
    #[serde(default)]
    pub scopes: Vec<String>,
    /// The claim holding the user's groups: an array of strings or one string. Default `groups`.
    #[serde(default = "default_groups_claim")]
    pub groups_claim: String,
    /// The claim shown as the user's name and used as the audit actor, falling back to
    /// `preferred_username` and then `sub`. Default `email`.
    #[serde(default = "default_username_claim")]
    pub username_claim: String,
    /// Always read the userinfo endpoint too (it is read anyway when the ID token lacks the
    /// groups claim). Default false.
    #[serde(default)]
    pub userinfo: bool,
    /// The ID token signature algorithms accepted. Default `[RS256, ES256]`.
    #[serde(default = "default_id_token_algs")]
    pub id_token_algs: Vec<String>,
    /// Where the provider sends the browser after an RP-initiated logout. Default
    /// `<redirect_url origin>/signed-out`.
    #[serde(default)]
    pub post_logout_redirect_url: Option<url::Url>,
    /// How often discovery and the signing keys are re-read. Default 1 h; at least 1 min. A
    /// humantime duration, e.g. `30s`.
    #[serde(
        default = "default_refresh_interval",
        deserialize_with = "duration",
        serialize_with = "walle_core::config_schema::ser_duration"
    )]
    #[schemars(with = "String")]
    pub refresh_interval: Duration,
    /// Accept plain `http` URLs on hosts that are not loopback (such as compose's Dex).
    #[serde(default)]
    pub allow_http: bool,
    /// The sign-in button's text. Default `Single sign-on`.
    #[serde(default = "default_display_name")]
    pub display_name: String,
}

fn default_groups_claim() -> String {
    "groups".into()
}

fn default_username_claim() -> String {
    "email".into()
}

fn default_id_token_algs() -> Vec<String> {
    vec!["RS256".into(), "ES256".into()]
}

fn default_refresh_interval() -> Duration {
    Duration::from_secs(60 * 60)
}

fn default_display_name() -> String {
    "Single sign-on".into()
}

/// Whether `url`'s host is `localhost`, `127.0.0.0/8` or `::1`.
pub fn is_loopback_url(url: &url::Url) -> bool {
    match url.host() {
        Some(url::Host::Domain(domain)) => domain.eq_ignore_ascii_case("localhost"),
        Some(url::Host::Ipv4(ip)) => ip.is_loopback(),
        Some(url::Host::Ipv6(ip)) => ip.to_canonical().is_loopback(),
        None => false,
    }
}

impl OidcConfig {
    /// The callback path `redirect_url` must have.
    pub const CALLBACK_PATH: &str = "/auth/callback";

    /// The ID token algorithms walle can verify with a provider's public keys.
    pub const KNOWN_ALGS: &[&str] = &[
        "RS256", "RS384", "RS512", "PS256", "PS384", "PS512", "ES256", "ES384", "ES512", "EdDSA",
    ];

    /// The shortest `refresh_interval`.
    pub const MIN_REFRESH_INTERVAL: Duration = Duration::from_secs(60);

    pub fn validate(&self) -> Result<(), ApiConfigError> {
        let invalid = |msg: String| Err(ApiConfigError::Invalid(msg));
        let Ok(issuer) = url::Url::parse(&self.issuer) else {
            return invalid(format!(
                "api.auth.oidc.issuer {:?} is not an absolute URL",
                self.issuer
            ));
        };
        for (field, url) in [("issuer", &issuer), ("redirect_url", &self.redirect_url)] {
            match url.scheme() {
                "https" => {}
                "http" if self.allow_http || is_loopback_url(url) => {}
                "http" => {
                    return invalid(format!(
                        "api.auth.oidc.{field} {url} is plain http on a host that is not \
                         loopback; use https, or set api.auth.oidc.allow_http: true"
                    ));
                }
                _ => return invalid(format!("api.auth.oidc.{field} must be an http(s) URL")),
            }
            if !url.has_host() || url.fragment().is_some() {
                return invalid(format!(
                    "api.auth.oidc.{field} must be an absolute URL without a fragment"
                ));
            }
        }
        if issuer.query().is_some() {
            return invalid("api.auth.oidc.issuer must not have a query".into());
        }
        if self.redirect_url.path() != Self::CALLBACK_PATH || self.redirect_url.query().is_some() {
            return invalid(format!(
                "api.auth.oidc.redirect_url {} must end in {} (walle's callback, at the root of \
                 its URL), without a query",
                self.redirect_url,
                Self::CALLBACK_PATH
            ));
        }
        if self.client_id.is_empty() {
            return invalid("api.auth.oidc.client_id must not be empty".into());
        }
        if self
            .client_secret
            .as_ref()
            .is_some_and(|s| s.expose().is_empty())
        {
            return invalid(
                "api.auth.oidc.client_secret is empty; remove it for a public client".into(),
            );
        }
        if self.groups_claim.is_empty() || self.username_claim.is_empty() {
            return invalid(
                "api.auth.oidc.groups_claim and username_claim must not be empty".into(),
            );
        }
        if self.id_token_algs.is_empty() {
            return invalid("api.auth.oidc.id_token_algs must not be empty".into());
        }
        if let Some(alg) = self
            .id_token_algs
            .iter()
            .find(|alg| !Self::KNOWN_ALGS.contains(&alg.as_str()))
        {
            return invalid(format!(
                "api.auth.oidc.id_token_algs: {alg:?} is not accepted (known: {})",
                Self::KNOWN_ALGS.join(", ")
            ));
        }
        if let Some(url) = &self.post_logout_redirect_url
            && !(matches!(url.scheme(), "http" | "https") && url.has_host())
        {
            return invalid(
                "api.auth.oidc.post_logout_redirect_url must be an absolute http or https URL"
                    .into(),
            );
        }
        if self.refresh_interval < Self::MIN_REFRESH_INTERVAL {
            return invalid(format!(
                "api.auth.oidc.refresh_interval {} is below the minimum of 1 minute",
                humantime::format_duration(self.refresh_interval)
            ));
        }
        if self.display_name.trim().is_empty() {
            return invalid("api.auth.oidc.display_name must not be empty".into());
        }
        Ok(())
    }

    /// Where the provider sends the browser after logout: `post_logout_redirect_url`, or
    /// `<redirect_url origin>/signed-out`.
    pub fn post_logout_redirect(&self) -> url::Url {
        self.post_logout_redirect_url.clone().unwrap_or_else(|| {
            let mut url = self.redirect_url.clone();
            url.set_path("/signed-out");
            url.set_query(None);
            url
        })
    }
}

/// A static bearer token, `walle.<id>.<secret>`. `walle token create` makes one.
#[derive(Clone, PartialEq, Eq, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct TokenConfig {
    /// Matches `[a-z0-9][a-z0-9-]{0,62}`; unique.
    pub id: String,
    /// The Argon2id PHC string of the whole token. Never logged or printed.
    pub hash: String,
    /// The role the token grants.
    pub role: Role,
    /// Permissions granted on top of the role.
    #[serde(default)]
    pub permissions: Vec<Permission>,
}

impl fmt::Debug for TokenConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TokenConfig")
            .field("id", &self.id)
            .field("hash", &"<redacted>")
            .field("role", &self.role)
            .field("permissions", &self.permissions)
            .finish()
    }
}

impl TokenConfig {
    /// Whether `id` matches `[a-z0-9][a-z0-9-]{0,62}`.
    pub fn is_valid_id(id: &str) -> bool {
        let bytes = id.as_bytes();
        matches!(bytes.first(), Some(b'a'..=b'z' | b'0'..=b'9'))
            && bytes.len() <= 63
            && bytes
                .iter()
                .all(|b| matches!(b, b'a'..=b'z' | b'0'..=b'9' | b'-'))
    }

    /// Checks every entry: a valid and unique id, and an Argon2id PHC `hash`. Errors name the
    /// token id, never the hash.
    pub fn validate_all(tokens: &[TokenConfig]) -> Result<(), ApiConfigError> {
        let invalid = |msg: String| Err(ApiConfigError::Invalid(msg));
        for (index, token) in tokens.iter().enumerate() {
            if !Self::is_valid_id(&token.id) {
                return invalid(format!(
                    "api.auth.tokens[{index}]: id {:?} must match [a-z0-9][a-z0-9-]{{0,62}}",
                    token.id
                ));
            }
            if tokens[..index].iter().any(|t| t.id == token.id) {
                return invalid(format!(
                    "api.auth.tokens: id {:?} is listed twice",
                    token.id
                ));
            }
            match argon2::PasswordHash::new(&token.hash) {
                Ok(hash) if hash.algorithm == argon2::ARGON2ID_IDENT => {}
                Ok(_) => {
                    return invalid(format!(
                        "api.auth.tokens: the hash of token {:?} is not an argon2id hash",
                        token.id
                    ));
                }
                Err(_) => {
                    return invalid(format!(
                        "api.auth.tokens: the hash of token {:?} is not a PHC string; make one \
                         with `walle token create`",
                        token.id
                    ));
                }
            }
        }
        Ok(())
    }
}

/// The trusted reverse proxy (D8): its identity headers are believed only when the direct TCP
/// peer is inside `trusted_cidrs`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ProxyConfig {
    /// The proxy's addresses (CIDRs); required and non-empty. IPv4-mapped IPv6 peers are
    /// matched as IPv4.
    #[schemars(with = "Vec<String>")]
    pub trusted_cidrs: Vec<IpNet>,
    /// The header naming the user. Default `x-forwarded-user`.
    #[serde(
        default = "default_user_header",
        deserialize_with = "user_header",
        serialize_with = "ser_header_name"
    )]
    #[schemars(with = "String")]
    pub user_header: HeaderName,
    /// The header listing the user's groups; `null` turns groups off. Default
    /// `x-forwarded-groups`.
    #[serde(
        default = "default_groups_header",
        deserialize_with = "groups_header",
        serialize_with = "ser_optional_header_name"
    )]
    #[schemars(with = "Option<String>")]
    pub groups_header: Option<HeaderName>,
    /// Splits the groups header. Default `,`.
    #[serde(default = "default_groups_separator")]
    pub groups_separator: String,
    /// Foot-gun: lets `trusted_cidrs` hold `0.0.0.0/0` or `::/0`, so any peer that reaches the
    /// listener can claim any identity. Only for a listener nothing but the proxy can reach.
    #[serde(default)]
    pub allow_any_peer: bool,
}

fn default_user_header() -> HeaderName {
    HeaderName::from_static("x-forwarded-user")
}

fn default_groups_header() -> Option<HeaderName> {
    Some(HeaderName::from_static("x-forwarded-groups"))
}

fn default_groups_separator() -> String {
    ",".into()
}

/// The schema `default` of a header name field.
fn ser_header_name<S: serde::Serializer>(
    name: &HeaderName,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    serializer.serialize_str(name.as_str())
}

/// The schema `default` of an optional header name field.
fn ser_optional_header_name<S: serde::Serializer>(
    name: &Option<HeaderName>,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    match name {
        Some(name) => ser_header_name(name, serializer),
        None => serializer.serialize_none(),
    }
}

/// `text`, lowercased, as a header name; the error names `field`.
fn header_name<E: serde::de::Error>(field: &str, text: &str) -> Result<HeaderName, E> {
    HeaderName::from_bytes(text.to_ascii_lowercase().as_bytes())
        .map_err(|_| E::custom(format!("{field}: {text:?} is not a valid header name")))
}

fn user_header<'de, D: Deserializer<'de>>(deserializer: D) -> Result<HeaderName, D::Error> {
    header_name(
        "api.auth.proxy.user_header",
        &String::deserialize(deserializer)?,
    )
}

fn groups_header<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<HeaderName>, D::Error> {
    Option::<String>::deserialize(deserializer)?
        .map(|text| header_name("api.auth.proxy.groups_header", &text))
        .transpose()
}

impl ProxyConfig {
    /// Checks `trusted_cidrs` (non-empty; a catch-all only with `allow_any_peer`; no
    /// IPv4-mapped IPv6 range, which is refused with its IPv4 form), `groups_separator`
    /// (non-empty) and the headers (neither is `authorization` or `cookie`, and they differ).
    pub fn validate(&self) -> Result<(), ApiConfigError> {
        let invalid = |msg: String| Err(ApiConfigError::Invalid(msg));
        if self.trusted_cidrs.is_empty() {
            return invalid("api.auth.proxy.trusted_cidrs must list the proxy's addresses".into());
        }
        if let Some(any) = self.trusted_cidrs.iter().find(|net| net.prefix_len() == 0)
            && !self.allow_any_peer
        {
            return invalid(format!(
                "api.auth.proxy.trusted_cidrs: {any} trusts every peer, so anyone who reaches the \
                 listener can claim any identity; list the proxy's addresses, or set \
                 api.auth.proxy.allow_any_peer: true if nothing but the proxy can reach it"
            ));
        }
        if let Some(mapped) = self
            .trusted_cidrs
            .iter()
            .find_map(|net| ipv4_mapped(net).map(|v4| (net, v4)))
        {
            let (net, v4) = mapped;
            return invalid(format!(
                "api.auth.proxy.trusted_cidrs: {net} is an IPv4-mapped IPv6 range, which never \
                 matches because IPv4-mapped peers are checked as IPv4; write it as {v4}"
            ));
        }
        if self.groups_separator.is_empty() {
            return invalid("api.auth.proxy.groups_separator must not be empty".into());
        }
        for name in [&header::AUTHORIZATION, &header::COOKIE] {
            if self.user_header == *name {
                return invalid(format!(
                    "api.auth.proxy.user_header must not be {name}, which carries credentials"
                ));
            }
            if self.groups_header.as_ref() == Some(name) {
                return invalid(format!(
                    "api.auth.proxy.groups_header must not be {name}, which carries credentials"
                ));
            }
        }
        if self.groups_header.as_ref() == Some(&self.user_header) {
            return invalid(format!(
                "api.auth.proxy.groups_header must differ from api.auth.proxy.user_header ({})",
                self.user_header
            ));
        }
        Ok(())
    }
}

/// The IPv4 form of `net` when it lies inside `::ffff:0:0/96`.
fn ipv4_mapped(net: &IpNet) -> Option<Ipv4Net> {
    let IpNet::V6(net) = net else { return None };
    let v4 = net.addr().to_ipv4_mapped()?;
    let prefix = net.prefix_len().checked_sub(96)?;
    Ipv4Net::new(v4, prefix).ok().map(|n| n.trunc())
}

/// Cross-origin access (D22); off by default.
#[derive(Debug, Clone, PartialEq, Eq, Default, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct CorsConfig {
    /// Browser origins (`scheme://host[:port]`, as a browser sends them) that may call the API:
    /// methods GET and POST, request headers `authorization` and `content-type`, no
    /// credentials. Empty, the default, means no CORS. `*` is refused. These origins also pass
    /// the request guard's `Origin` check.
    // The guard: [`crate::guard`].
    #[serde(default, deserialize_with = "origins")]
    #[schemars(with = "Vec<String>")]
    pub allowed_origins: Vec<HeaderValue>,
}

fn origins<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Vec<HeaderValue>, D::Error> {
    Vec::<String>::deserialize(deserializer)?
        .into_iter()
        .map(|text| {
            HeaderValue::from_str(&text).map_err(|_| {
                serde::de::Error::custom(format!(
                    "api.cors.allowed_origins: {text:?} is not a valid header value"
                ))
            })
        })
        .collect()
}

impl CorsConfig {
    /// Every origin must be a serialized origin, `scheme://host[:port]` with scheme `http` or
    /// `https`, exactly as a browser sends it (lowercase, no default port, no path): the CORS
    /// layer compares origins byte for byte. `*` is refused, and so is a repeat.
    pub fn validate(&self) -> Result<(), ApiConfigError> {
        let invalid = |msg: String| Err(ApiConfigError::Invalid(msg));
        for (index, value) in self.allowed_origins.iter().enumerate() {
            let text = value.to_str().unwrap_or_default();
            if text == "*" {
                return invalid(
                    "api.cors.allowed_origins: \"*\" is not allowed; list each origin".into(),
                );
            }
            let parsed = url::Url::parse(text)
                .ok()
                .filter(|url| matches!(url.scheme(), "http" | "https") && url.has_host());
            let Some(url) = parsed else {
                return invalid(format!(
                    "api.cors.allowed_origins: {text:?} is not an http or https origin \
                     (scheme://host[:port])"
                ));
            };
            let origin = url.origin().ascii_serialization();
            if origin != text {
                return invalid(format!(
                    "api.cors.allowed_origins: {text:?} is not an origin as a browser sends it; \
                     write it as {origin:?}"
                ));
            }
            if self.allowed_origins[..index].contains(value) {
                return invalid(format!("api.cors.allowed_origins lists {text:?} twice"));
            }
        }
        Ok(())
    }
}

/// The web UI served beside the API.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields, default)]
pub struct UiConfig {
    /// Serve the UI. Default true; off (or a build without the `ui` feature) answers every
    /// path outside `/api/v1` and `/auth` with a plain `404`.
    pub enabled: bool,
    /// Where the UI sends the browser after sign-out when a trusted proxy authenticates it:
    /// the proxy's own logout page. Absolute `http` or `https`.
    pub proxy_logout_url: Option<url::Url>,
    /// Offer the paste-a-token sign-in when the `tokens` method is on. Default true.
    pub token_sign_in: bool,
}

impl Default for UiConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            proxy_logout_url: None,
            token_sign_in: true,
        }
    }
}

impl UiConfig {
    pub fn validate(&self) -> Result<(), ApiConfigError> {
        if let Some(url) = &self.proxy_logout_url
            && !(matches!(url.scheme(), "http" | "https") && url.has_host())
        {
            return Err(ApiConfigError::Invalid(
                "api.ui.proxy_logout_url must be an absolute http or https URL".into(),
            ));
        }
        Ok(())
    }
}

/// Browser sessions (D9), stored in the system DB (`walle.sessions`).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SessionConfig {
    /// Encrypts the session cookie (and the OIDC sign-in cookie). Required; normally
    /// `${WALLE_API_SESSION_KEY}`. Every instance behind one URL must share it, and changing it
    /// signs everyone out. `walle session-key` prints a new one. Base64 of at least 64 bytes.
    #[schemars(with = "String")]
    pub key: SessionKey,
    /// A session ends after this long without a request. Default 1 h. A humantime duration,
    /// e.g. `30s`.
    #[serde(
        default = "default_idle_timeout",
        deserialize_with = "duration",
        serialize_with = "walle_core::config_schema::ser_duration"
    )]
    #[schemars(with = "String")]
    pub idle_timeout: Duration,
    /// A session ends this long after sign-in, however active. Default 12 h; at least
    /// `idle_timeout`. A humantime duration, e.g. `30s`.
    #[serde(
        default = "default_max_age",
        deserialize_with = "duration",
        serialize_with = "walle_core::config_schema::ser_duration"
    )]
    #[schemars(with = "String")]
    pub max_age: Duration,
    /// Whether the cookie is `Secure` (and named `__Host-walle_session`). Default: automatic,
    /// off only when the listener is plain HTTP on a loopback address (D10).
    #[serde(default)]
    pub cookie_secure: Option<bool>,
}

fn default_idle_timeout() -> Duration {
    Duration::from_secs(60 * 60)
}

fn default_max_age() -> Duration {
    Duration::from_secs(12 * 60 * 60)
}

impl SessionConfig {
    pub fn validate(&self) -> Result<(), ApiConfigError> {
        let invalid = |msg: String| Err(ApiConfigError::Invalid(msg));
        if self.idle_timeout.is_zero() {
            return invalid("api.session.idle_timeout must be above zero".into());
        }
        if self.idle_timeout > self.max_age {
            return invalid(format!(
                "api.session.idle_timeout {} is longer than api.session.max_age {}",
                humantime::format_duration(self.idle_timeout),
                humantime::format_duration(self.max_age)
            ));
        }
        Ok(())
    }
}

/// `api.session.key`: at least 64 random bytes, written as base64. Never printed: its `Debug` is
/// `SessionKey(..)`.
#[derive(Clone, PartialEq, Eq)]
pub struct SessionKey(Vec<u8>);

impl SessionKey {
    /// The fewest bytes a key may have.
    pub const MIN_LEN: usize = 64;

    /// A new key of 64 random bytes, as base64 for `api.session.key`.
    pub fn generate() -> Result<String, getrandom::Error> {
        use base64::Engine as _;
        let mut bytes = [0u8; Self::MIN_LEN];
        getrandom::fill(&mut bytes)?;
        Ok(base64::engine::general_purpose::STANDARD.encode(bytes))
    }

    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }

    /// The `cookie` crate key the session cookie is encrypted with.
    pub fn cookie_key(&self) -> cookie::Key {
        // At least 64 bytes, so this cannot panic.
        cookie::Key::from(&self.0)
    }
}

impl fmt::Debug for SessionKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("SessionKey(..)")
    }
}

impl<'de> Deserialize<'de> for SessionKey {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        use base64::Engine as _;
        use base64::engine::{DecodePaddingMode, GeneralPurpose, GeneralPurposeConfig};
        const LENIENT: GeneralPurpose = GeneralPurpose::new(
            &base64::alphabet::STANDARD,
            GeneralPurposeConfig::new().with_decode_padding_mode(DecodePaddingMode::Indifferent),
        );
        let text = String::deserialize(deserializer)?;
        // The value is a secret: errors never quote it.
        let bytes = LENIENT.decode(text.trim()).map_err(|_| {
            serde::de::Error::custom(
                "api.session.key is not base64; make one with `walle session-key`",
            )
        })?;
        if bytes.len() < Self::MIN_LEN {
            return Err(serde::de::Error::custom(format!(
                "api.session.key holds {} bytes; it needs at least {}: make one with `walle \
                 session-key`",
                bytes.len(),
                Self::MIN_LEN
            )));
        }
        Ok(Self(bytes))
    }
}

/// In-process TLS (D23). The certificate is read once, at startup: restart to rotate it.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct TlsConfig {
    /// The PEM certificate chain, leaf first.
    pub cert_file: PathBuf,
    /// The PEM private key (PKCS#8, PKCS#1 or SEC1).
    pub key_file: PathBuf,
}

/// Request rate limits (D21). Beyond either, the API answers `429` with `Retry-After`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields, default)]
pub struct RateLimitConfig {
    /// Mutations per principal subject; at least 1.
    pub mutations_per_minute: u32,
    /// Mutations a principal may make at once before the per-minute rate applies; at least 1.
    pub mutation_burst: u32,
    /// Authentication failures per peer IP; at least 1. Once they are used up, the peer's
    /// requests answer `429` without being authenticated.
    pub auth_failures_per_minute: u32,
}

impl Default for RateLimitConfig {
    fn default() -> Self {
        Self {
            mutations_per_minute: 60,
            mutation_burst: 10,
            auth_failures_per_minute: 10,
        }
    }
}

/// Live tail streams.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields, default)]
pub struct TailConfig {
    /// Concurrent streams per process.
    pub max_streams: usize,
    /// A stream closes after this long. A humantime duration, e.g. `30s`.
    #[serde(
        deserialize_with = "duration",
        serialize_with = "walle_core::config_schema::ser_duration"
    )]
    #[schemars(with = "String")]
    pub max_duration: Duration,
    /// Changes buffered per stream before a slow client starts losing them; at least 1. The hub
    /// reads the log at most this many entries at a time (500 at most), so a buffer smaller
    /// than one read does not make clients that keep up lose changes.
    pub buffer: usize,
}

impl Default for TailConfig {
    fn default() -> Self {
        Self {
            max_streams: 8,
            max_duration: Duration::from_secs(60 * 60),
            buffer: 1024,
        }
    }
}

/// The audit log.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields, default)]
pub struct AuditConfig {
    /// Rows older than this are pruned, hourly. Default 90 days; at least 1 day. A humantime
    /// duration, e.g. `30s`.
    #[serde(
        deserialize_with = "duration",
        serialize_with = "walle_core::config_schema::ser_duration"
    )]
    #[schemars(with = "String")]
    pub retention: Duration,
}

impl AuditConfig {
    /// The shortest `retention`.
    pub const MIN_RETENTION: Duration = Duration::from_secs(24 * 60 * 60);
}

impl Default for AuditConfig {
    fn default() -> Self {
        Self {
            retention: Duration::from_secs(90 * 24 * 60 * 60),
        }
    }
}

fn duration<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Duration, D::Error> {
    let text = String::deserialize(deserializer)?;
    humantime::parse_duration(&text).map_err(serde::de::Error::custom)
}

#[derive(Debug, thiserror::Error)]
pub enum ApiConfigError {
    #[error("{0}")]
    Invalid(String),
}

impl ApiConfig {
    /// Overrides `auth.methods`; an empty value is ignored.
    pub const AUTH_ENV: &str = "WALLE_API_AUTH";

    /// Applies the environment overrides, with `get` supplying variable values.
    pub fn apply_env(
        &mut self,
        get: impl Fn(&str) -> Option<String>,
    ) -> Result<(), ApiConfigError> {
        let Some(value) = get(Self::AUTH_ENV).filter(|v| !v.is_empty()) else {
            return Ok(());
        };
        self.auth.methods = value
            .split(',')
            .enumerate()
            .map(|(index, name)| {
                // Named by position, not echoed: the environment's value is not shown.
                AuthMethod::parse(name.trim()).ok_or_else(|| {
                    ApiConfigError::Invalid(format!(
                        "{}: entry {} is not an auth method (known: none, tokens, proxy, oidc)",
                        Self::AUTH_ENV,
                        index + 1
                    ))
                })
            })
            .collect::<Result<_, _>>()?;
        Ok(())
    }

    /// Whether the session cookie (and the OIDC flow cookie) is `Secure` (D10):
    /// `api.session.cookie_secure` when set. Otherwise, with OIDC on, it is on unless
    /// `redirect_url` is plain `http://` on a loopback host; without OIDC, on unless the listener
    /// is plain HTTP on a loopback address.
    pub fn session_cookie_secure(&self) -> bool {
        let configured = self.session.as_ref().and_then(|s| s.cookie_secure);
        configured.unwrap_or_else(|| match self.oidc() {
            Some(oidc) => {
                !(oidc.redirect_url.scheme() == "http" && is_loopback_url(&oidc.redirect_url))
            }
            None => self.tls.is_some() || !self.listen.ip().to_canonical().is_loopback(),
        })
    }

    /// `api.auth.oidc` when the `oidc` method is on.
    pub fn oidc(&self) -> Option<&OidcConfig> {
        self.auth
            .oidc
            .as_ref()
            .filter(|_| self.auth.methods.contains(&AuthMethod::Oidc))
    }

    /// The checks that need no other section.
    pub fn validate(&self) -> Result<(), ApiConfigError> {
        let invalid = |msg: String| Err(ApiConfigError::Invalid(msg));
        self.cors.validate()?;
        self.ui.validate()?;
        let methods = &self.auth.methods;
        if methods.is_empty() {
            return invalid("api.auth.methods must not be empty".into());
        }
        for (index, method) in methods.iter().enumerate() {
            if methods[..index].contains(method) {
                return invalid(format!("api.auth.methods lists {method:?} twice"));
            }
        }
        if methods.contains(&AuthMethod::None) {
            if methods.len() > 1 {
                return invalid("api.auth.methods: none must be the only method".into());
            }
            if !self.listen.ip().to_canonical().is_loopback() {
                return invalid(format!(
                    "api.listen {} is not a loopback address: auth method none is accepted only \
                     on 127.0.0.0/8 or ::1; set api.auth.methods (or WALLE_API_AUTH) to tokens or \
                     proxy to listen elsewhere",
                    self.listen
                ));
            }
        }
        if methods.contains(&AuthMethod::Tokens) && self.auth.tokens.is_empty() {
            return invalid(
                "api.auth.methods lists tokens but api.auth.tokens is empty; add one with \
                 `walle token create`"
                    .into(),
            );
        }
        TokenConfig::validate_all(&self.auth.tokens)?;
        for (name, value) in [
            ("mutations_per_minute", self.rate_limit.mutations_per_minute),
            ("mutation_burst", self.rate_limit.mutation_burst),
            (
                "auth_failures_per_minute",
                self.rate_limit.auth_failures_per_minute,
            ),
        ] {
            if value == 0 {
                return invalid(format!("api.rate_limit.{name} must be at least 1"));
            }
        }
        if self.tail.buffer == 0 {
            return invalid("api.tail.buffer must be at least 1".into());
        }
        if self.audit.retention < AuditConfig::MIN_RETENTION {
            return invalid(format!(
                "api.audit.retention {} is below the minimum of 1 day",
                humantime::format_duration(self.audit.retention)
            ));
        }
        match &self.session {
            Some(session) => session.validate()?,
            None if methods.contains(&AuthMethod::Oidc) => {
                return invalid(
                    "api.auth.methods lists oidc but api.session is missing; add api.session.key \
                     (make one with `walle session-key`)"
                        .into(),
                );
            }
            None => {}
        }
        if let Some(oidc) = self.oidc()
            && oidc.redirect_url.scheme() == "http"
            && !is_loopback_url(&oidc.redirect_url)
            && self.session.as_ref().and_then(|s| s.cookie_secure) != Some(false)
        {
            return invalid(format!(
                "api.auth.oidc.redirect_url {} is plain http on a host that is not loopback, so \
                 the session cookie would be Secure and the browser would drop it: serve walle \
                 over https (and use an https redirect_url), or set api.session.cookie_secure: \
                 false",
                oidc.redirect_url
            ));
        }
        match &self.auth.oidc {
            Some(oidc) => oidc.validate()?,
            None if methods.contains(&AuthMethod::Oidc) => {
                return invalid(
                    "api.auth.methods lists oidc but api.auth.oidc is missing; set its issuer, \
                     client_id and redirect_url"
                        .into(),
                );
            }
            None => {}
        }
        match &self.auth.proxy {
            Some(proxy) => proxy.validate()?,
            None if methods.contains(&AuthMethod::Proxy) => {
                return invalid(
                    "api.auth.methods lists proxy but api.auth.proxy is missing; set \
                     api.auth.proxy.trusted_cidrs to the proxy's addresses"
                        .into(),
                );
            }
            None => {}
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(yaml: &str) -> Result<ApiConfig, String> {
        serde_saphyr::from_str::<ApiConfig>(yaml).map_err(|e| e.to_string())
    }

    #[test]
    fn defaults_are_loopback_none() {
        let config = parse("{}").unwrap();
        assert_eq!(config, ApiConfig::default());
        assert_eq!(config.listen, "127.0.0.1:8464".parse().unwrap());
        assert_eq!(config.auth.methods, [AuthMethod::None]);
        assert!(config.tls.is_none());
        config.validate().unwrap();
    }

    #[test]
    fn none_on_non_loopback_is_refused() {
        for listen in ["0.0.0.0:8464", "[::]:8464"] {
            let config = parse(&format!("listen: \"{listen}\"")).unwrap();
            let error = config.validate().unwrap_err().to_string();
            assert!(error.contains("api.listen"), "{error}");
            assert!(error.contains("loopback"), "{error}");
        }
        for listen in ["127.0.0.1:8464", "127.1.2.3:1", "[::1]:8464"] {
            parse(&format!("listen: \"{listen}\""))
                .unwrap()
                .validate()
                .unwrap();
        }
    }

    #[test]
    fn none_must_be_alone() {
        let config = parse("auth: { methods: [none, tokens] }").unwrap();
        let error = config.validate().unwrap_err().to_string();
        assert!(error.contains("none"), "{error}");
        let config = parse("auth: { methods: [] }").unwrap();
        assert!(config.validate().is_err());
    }

    #[test]
    fn env_overrides_methods() {
        let mut config = ApiConfig::default();
        config
            .apply_env(|name| (name == "WALLE_API_AUTH").then(|| "tokens,proxy".into()))
            .unwrap();
        assert_eq!(config.auth.methods, [AuthMethod::Tokens, AuthMethod::Proxy]);
        let error = ApiConfig::default()
            .apply_env(|_| Some("tokens,nope".into()))
            .unwrap_err()
            .to_string();
        assert!(error.contains("WALLE_API_AUTH"), "{error}");
        // The variable is named, its value never echoed.
        assert!(!error.contains("nope"), "{error}");
    }

    #[test]
    fn empty_env_is_ignored() {
        let mut config = parse("auth: { methods: [tokens] }").unwrap();
        config.apply_env(|_| Some(String::new())).unwrap();
        assert_eq!(config.auth.methods, [AuthMethod::Tokens]);
        config.apply_env(|_| None).unwrap();
        assert_eq!(config.auth.methods, [AuthMethod::Tokens]);
    }

    #[test]
    fn tls_section_parses() {
        let config =
            parse("tls: { cert_file: /etc/walle/cert.pem, key_file: /etc/walle/key.pem }").unwrap();
        config.validate().unwrap();
        assert_eq!(
            config.tls,
            Some(TlsConfig {
                cert_file: "/etc/walle/cert.pem".into(),
                key_file: "/etc/walle/key.pem".into(),
            })
        );
        for yaml in [
            "tls: {}",
            "tls: { cert_file: a.pem }",
            "tls: { key_file: a.pem }",
        ] {
            assert!(parse(yaml).is_err(), "{yaml}");
        }
    }

    fn cors(origins: &str) -> Result<ApiConfig, String> {
        let config = parse(&format!("cors: {{ allowed_origins: [{origins}] }}"))?;
        config.validate().map_err(|e| e.to_string())?;
        Ok(config)
    }

    #[test]
    fn cors_parses_origins() {
        assert!(parse("{}").unwrap().cors.allowed_origins.is_empty());
        let config = cors("\"https://console.example\", \"http://localhost:3000\"").unwrap();
        assert_eq!(
            config.cors.allowed_origins,
            [
                HeaderValue::from_static("https://console.example"),
                HeaderValue::from_static("http://localhost:3000"),
            ]
        );
    }

    #[test]
    fn cors_star_is_refused() {
        let error = cors("\"*\"").unwrap_err();
        assert!(error.contains("api.cors.allowed_origins"), "{error}");
        assert!(error.contains("\"*\""), "{error}");
        for (origin, hint) in [
            ("https://console.example/", "https://console.example"),
            ("https://console.example/app", "https://console.example"),
            ("https://console.example?x=1", "https://console.example"),
            ("HTTPS://Console.Example", "https://console.example"),
            ("https://console.example:443", "https://console.example"),
            ("https://user@console.example", "https://console.example"),
        ] {
            let error = cors(&format!("\"{origin}\"")).unwrap_err();
            assert!(
                error.contains("api.cors.allowed_origins"),
                "{origin}: {error}"
            );
            assert!(error.contains(&format!("{hint:?}")), "{origin}: {error}");
        }
        for origin in ["null", "console.example", "ftp://console.example", ""] {
            let error = cors(&format!("\"{origin}\"")).unwrap_err();
            assert!(
                error.contains("api.cors.allowed_origins"),
                "{origin}: {error}"
            );
        }
        let error = cors("\"https://a.example\", \"https://a.example\"").unwrap_err();
        assert!(error.contains("twice"), "{error}");
    }

    #[test]
    fn ui_defaults_and_validation() {
        let config = parse("{}").unwrap();
        assert_eq!(config.ui, UiConfig::default());
        assert!(config.ui.enabled && config.ui.token_sign_in);
        assert!(config.ui.proxy_logout_url.is_none());

        let config = parse("ui: { enabled: false, token_sign_in: false }").unwrap();
        assert!(!config.ui.enabled && !config.ui.token_sign_in);
        config.validate().unwrap();

        let config = parse("ui: { proxy_logout_url: \"https://sso.example/logout\" }").unwrap();
        config.validate().unwrap();

        assert!(parse("ui: { proxy_logout_url: \"not a url\" }").is_err());
        assert!(parse("ui: { nope: 1 }").is_err());
        for url in [
            "ftp://sso.example/logout",
            "mailto:a@b.example",
            "data:text/plain,x",
        ] {
            let config = parse(&format!("ui: {{ proxy_logout_url: \"{url}\" }}")).unwrap();
            let error = config.validate().unwrap_err().to_string();
            assert!(error.contains("api.ui.proxy_logout_url"), "{url}: {error}");
        }
    }

    /// A real PHC hash at the lowest cost.
    fn cheap_hash(id: &str) -> String {
        let argon2 = argon2::Argon2::new(
            argon2::Algorithm::Argon2id,
            argon2::Version::V0x13,
            argon2::Params::new(8, 1, 1, None).unwrap(),
        );
        crate::auth::tokens::generate_with(id, &argon2).unwrap().1
    }

    fn with_tokens(tokens: &[(&str, &str)]) -> Result<(), String> {
        let entries: Vec<String> = tokens
            .iter()
            .map(|(id, hash)| format!("{{ id: \"{id}\", hash: \"{hash}\", role: viewer }}"))
            .collect();
        let yaml = format!(
            "listen: \"0.0.0.0:8464\"\nauth: {{ methods: [tokens], tokens: [{}] }}",
            entries.join(", ")
        );
        parse(&yaml)?.validate().map_err(|e| e.to_string())
    }

    #[test]
    fn tokens_parse_and_validate() {
        let hash = cheap_hash("ci-bot");
        let yaml = format!(
            "auth: {{ methods: [tokens], tokens: [{{ id: ci-bot, hash: \"{hash}\", role: admin, \
             permissions: [\"data:read\"] }}] }}"
        );
        let config = parse(&yaml).unwrap();
        assert_eq!(
            config.auth.tokens,
            [TokenConfig {
                id: "ci-bot".into(),
                hash: hash.clone(),
                role: Role::Admin,
                permissions: vec![Permission::DataRead],
            }]
        );
        config.validate().unwrap();
        with_tokens(&[("a", &hash), (&"b".repeat(63), &hash), ("0-x", &hash)]).unwrap();

        let error = with_tokens(&[]).unwrap_err();
        assert!(error.contains("api.auth.tokens is empty"), "{error}");
        for id in ["", "-a", "Ab", "a_b", "a.b", &"a".repeat(64)] {
            let error = with_tokens(&[(id, &hash)]).unwrap_err();
            assert!(error.contains("must match"), "{id:?}: {error}");
        }
        let error = with_tokens(&[("a", &hash), ("a", &hash)]).unwrap_err();
        assert!(error.contains("twice"), "{error}");
        let not_argon2id = hash.replace("$argon2id$", "$argon2i$");
        for bad in ["plain", "$argon2id$nope", not_argon2id.as_str()] {
            let error = with_tokens(&[("ci-bot", bad)]).unwrap_err();
            assert!(error.contains("\"ci-bot\""), "{bad}: {error}");
            assert!(!error.contains(bad), "{bad}: {error}");
        }
        // A config that lists tokens without using the method is still checked.
        let error = parse("auth: { tokens: [{ id: A, hash: x, role: viewer }] }")
            .unwrap()
            .validate()
            .unwrap_err()
            .to_string();
        assert!(error.contains("must match"), "{error}");
    }

    #[test]
    fn token_debug_redacts_hash() {
        let hash = cheap_hash("ci-bot");
        let config = parse(&format!(
            "auth: {{ tokens: [{{ id: ci-bot, hash: \"{hash}\", role: viewer }}] }}"
        ))
        .unwrap();
        let debug = format!("{config:?}");
        assert!(debug.contains("ci-bot"), "{debug}");
        assert!(debug.contains("<redacted>"), "{debug}");
        assert!(!debug.contains("argon2"), "{debug}");
    }

    #[test]
    fn proxy_parses_with_defaults() {
        let config = parse(
            "listen: \"0.0.0.0:8464\"\nauth: { methods: [proxy], proxy: { trusted_cidrs: \
             [\"10.0.0.0/8\", \"fd00::/8\"] } }",
        )
        .unwrap();
        config.validate().unwrap();
        assert_eq!(
            config.auth.proxy,
            Some(ProxyConfig {
                trusted_cidrs: vec!["10.0.0.0/8".parse().unwrap(), "fd00::/8".parse().unwrap()],
                user_header: HeaderName::from_static("x-forwarded-user"),
                groups_header: Some(HeaderName::from_static("x-forwarded-groups")),
                groups_separator: ",".into(),
                allow_any_peer: false,
            })
        );

        let config = parse(
            "auth: { proxy: { trusted_cidrs: [\"10.0.0.0/8\"], user_header: X-Remote-User, \
             groups_header: null, groups_separator: \" \" } }",
        )
        .unwrap();
        let proxy = config.auth.proxy.unwrap();
        assert_eq!(proxy.user_header, "x-remote-user");
        assert_eq!(proxy.groups_header, None);
        assert_eq!(proxy.groups_separator, " ");
    }

    #[test]
    fn proxy_is_checked() {
        let error = parse("listen: \"0.0.0.0:8464\"\nauth: { methods: [proxy] }")
            .unwrap()
            .validate()
            .unwrap_err()
            .to_string();
        assert!(error.contains("api.auth.proxy is missing"), "{error}");

        for field in ["user_header", "groups_header"] {
            let error = parse(&format!(
                "auth: {{ proxy: {{ trusted_cidrs: [\"10.0.0.0/8\"], {field}: \"bad header\" }} }}"
            ))
            .unwrap_err();
            assert!(
                error.contains(&format!("api.auth.proxy.{field}")),
                "{error}"
            );
        }
        assert!(
            parse("auth: { proxy: {} }")
                .unwrap_err()
                .contains("trusted_cidrs")
        );
        assert!(parse("auth: { proxy: { trusted_cidrs: [\"10.0.0.1\"] } }").is_err());
        // Checked even when the method is not used.
        for (proxy, expected) in [
            ("trusted_cidrs: []", "trusted_cidrs"),
            (
                "trusted_cidrs: [\"10.0.0.0/8\"], groups_separator: \"\"",
                "groups_separator",
            ),
        ] {
            let error = parse(&format!("auth: {{ proxy: {{ {proxy} }} }}"))
                .unwrap()
                .validate()
                .unwrap_err()
                .to_string();
            assert!(error.contains(expected), "{proxy}: {error}");
        }
    }

    fn proxy(fields: &str) -> Result<(), String> {
        parse(&format!(
            "auth: {{ proxy: {{ trusted_cidrs: [\"10.0.0.0/8\"], {fields} }} }}"
        ))?
        .validate()
        .map_err(|e| e.to_string())
    }

    #[test]
    fn proxy_headers_must_not_collide() {
        for (fields, expected) in [
            ("user_header: Authorization", "api.auth.proxy.user_header"),
            ("user_header: cookie", "api.auth.proxy.user_header"),
            (
                "groups_header: authorization",
                "api.auth.proxy.groups_header",
            ),
            ("groups_header: Cookie", "api.auth.proxy.groups_header"),
            (
                "user_header: x-user, groups_header: X-User",
                "api.auth.proxy.groups_header",
            ),
            (
                "groups_header: x-forwarded-user",
                "api.auth.proxy.groups_header",
            ),
        ] {
            let error = proxy(fields).unwrap_err();
            assert!(error.contains(expected), "{fields}: {error}");
        }
        proxy("user_header: x-user, groups_header: x-groups").unwrap();
        proxy("user_header: x-user, groups_header: null").unwrap();
    }

    /// Peers are matched as IPv4 when IPv4-mapped, so a `::ffff:0:0/96` entry could never match.
    #[test]
    fn ipv4_mapped_cidr_is_refused() {
        for (cidr, hint) in [
            ("::ffff:10.0.0.0/104", "10.0.0.0/8"),
            ("::ffff:10.1.2.3/128", "10.1.2.3/32"),
            ("::ffff:0:0/96", "0.0.0.0/0"),
        ] {
            let error = parse(&format!(
                "auth: {{ proxy: {{ trusted_cidrs: [\"{cidr}\"] }} }}"
            ))
            .unwrap()
            .validate()
            .unwrap_err()
            .to_string();
            assert!(
                error.contains("api.auth.proxy.trusted_cidrs"),
                "{cidr}: {error}"
            );
            assert!(error.contains(hint), "{cidr}: {error}");
        }
        // Wider entries that only contain the mapped range, and plain IPv6, are kept.
        for cidr in ["fd00::/8", "::/1", "::1/128"] {
            parse(&format!(
                "auth: {{ proxy: {{ trusted_cidrs: [\"{cidr}\"] }} }}"
            ))
            .unwrap()
            .validate()
            .unwrap();
        }
    }

    #[test]
    fn rate_limits_and_retention_are_checked() {
        let config = parse("{}").unwrap();
        assert_eq!(
            config.rate_limit,
            RateLimitConfig {
                mutations_per_minute: 60,
                mutation_burst: 10,
                auth_failures_per_minute: 10,
            }
        );
        assert_eq!(
            config.audit.retention,
            Duration::from_secs(90 * 24 * 60 * 60)
        );
        for field in [
            "mutations_per_minute",
            "mutation_burst",
            "auth_failures_per_minute",
        ] {
            let error = parse(&format!("rate_limit: {{ {field}: 0 }}"))
                .unwrap()
                .validate()
                .unwrap_err()
                .to_string();
            assert!(
                error.contains(&format!("api.rate_limit.{field}")),
                "{error}"
            );
        }
        let error = parse("tail: { buffer: 0 }")
            .unwrap()
            .validate()
            .unwrap_err()
            .to_string();
        assert!(error.contains("api.tail.buffer"), "{error}");
        let error = parse("audit: { retention: 23h }")
            .unwrap()
            .validate()
            .unwrap_err()
            .to_string();
        assert!(error.contains("api.audit.retention"), "{error}");
        assert!(error.contains("1 day"), "{error}");
        let config = parse("audit: { retention: 1day }").unwrap();
        config.validate().unwrap();
        assert_eq!(config.audit.retention, AuditConfig::MIN_RETENTION);
    }

    /// The docs site's reference `api` section ([`DOCS_PAGE`]) parses into [`ApiConfig`], so
    /// every key it shows exists (each struct rejects unknown keys). The block is the first
    /// fenced `yaml` block after the heading [`DOCS_HEADING`], and it holds one top-level key,
    /// `api`. Its `${ENV}` references are left as they are: parsing checks the keys, not the
    /// values.
    #[test]
    fn docs_api_keys_exist() {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Section {
            api: ApiConfig,
        }
        let page = std::fs::read_to_string(
            std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join(DOCS_PAGE),
        )
        .unwrap();
        let block: String = page
            .lines()
            .skip_while(|l| *l != DOCS_HEADING)
            .skip_while(|l| *l != "```yaml")
            .skip(1)
            .take_while(|l| *l != "```")
            .map(|l| format!("{l}\n"))
            .collect();
        assert!(
            block.starts_with("api:"),
            "no api block after {DOCS_HEADING:?}"
        );
        let api = serde_saphyr::from_str::<Section>(&block)
            .map_err(|e| e.to_string())
            .unwrap()
            .api;
        // The reference shows every section.
        assert!(!api.auth.tokens.is_empty());
        assert!(api.auth.proxy.is_some());
        assert!(api.auth.oidc.is_some());
        assert!(!api.auth.group_roles.is_empty());
        assert!(!api.auth.group_permissions.is_empty());
        assert!(!api.cors.allowed_origins.is_empty());
        assert!(api.tls.is_some());
    }

    /// A valid `api.session.key`: base64 of `len` bytes.
    fn key_of(len: usize) -> String {
        use base64::Engine as _;
        base64::engine::general_purpose::STANDARD.encode(vec![7u8; len])
    }

    #[test]
    fn session_key_too_short_is_refused() {
        let error = parse(&format!("session: {{ key: \"{}\" }}", key_of(63))).unwrap_err();
        assert!(error.contains("api.session.key"), "{error}");
        assert!(error.contains("64"), "{error}");
        let error = parse("session: { key: \"hunter2 secret!\" }").unwrap_err();
        assert!(error.contains("api.session.key"), "{error}");
        // Our message never echoes the value (the YAML parser's source snippet below it shows
        // the line, which is why the key belongs in `${WALLE_API_SESSION_KEY}`, masked there).
        let message = error.lines().next().unwrap();
        assert!(message.contains("api.session.key"), "{error}");
        assert!(!message.contains("hunter2"), "{error}");
        assert!(parse("session: {}").unwrap_err().contains("key"));
        let config = parse(&format!("session: {{ key: \"{}\" }}", key_of(64))).unwrap();
        config.validate().unwrap();
        // A fresh key from `SessionKey::generate` loads.
        let generated = SessionKey::generate().unwrap();
        let config = parse(&format!("session: {{ key: \"{generated}\" }}")).unwrap();
        assert_eq!(config.session.unwrap().key.as_bytes().len(), 64);
    }

    #[test]
    fn session_key_debug_is_redacted() {
        let key = key_of(64);
        let config = parse(&format!("session: {{ key: \"{key}\" }}")).unwrap();
        let session = config.session.clone().unwrap();
        assert_eq!(format!("{:?}", session.key), "SessionKey(..)");
        for debug in [format!("{config:?}"), format!("{session:?}")] {
            assert!(debug.contains("SessionKey(..)"), "{debug}");
            assert!(!debug.contains(&key), "{debug}");
            assert!(!debug.contains("7, 7"), "{debug}");
        }
    }

    #[test]
    fn oidc_without_session_is_refused() {
        let error = parse("listen: \"127.0.0.1:8464\"\nauth: { methods: [oidc] }")
            .unwrap()
            .validate()
            .unwrap_err()
            .to_string();
        assert!(error.contains("oidc"), "{error}");
        assert!(error.contains("api.session"), "{error}");
        parse(&format!(
            "auth: {{ methods: [oidc], oidc: {OIDC} }}\nsession: {{ key: \"{}\" }}",
            key_of(64)
        ))
        .unwrap()
        .validate()
        .unwrap();
        let mut config = ApiConfig::default();
        config.apply_env(|_| Some("oidc".into())).unwrap();
        assert_eq!(config.auth.methods, [AuthMethod::Oidc]);
    }

    #[test]
    fn session_defaults_are_1h_idle_12h_max() {
        let config = parse(&format!("session: {{ key: \"{}\" }}", key_of(64))).unwrap();
        let session = config.session.unwrap();
        assert_eq!(session.idle_timeout, Duration::from_secs(60 * 60));
        assert_eq!(session.max_age, Duration::from_secs(12 * 60 * 60));
        assert_eq!(session.cookie_secure, None);
        assert!(ApiConfig::default().session.is_none());

        let config = parse(&format!(
            "session: {{ key: \"{}\", idle_timeout: 30m, max_age: 8h, cookie_secure: true }}",
            key_of(64)
        ))
        .unwrap();
        config.validate().unwrap();
        let session = config.session.unwrap();
        assert_eq!(session.idle_timeout, Duration::from_secs(30 * 60));
        assert_eq!(session.max_age, Duration::from_secs(8 * 60 * 60));
        assert_eq!(session.cookie_secure, Some(true));

        for (fields, expected) in [
            ("idle_timeout: 2h, max_age: 1h", "api.session.idle_timeout"),
            ("idle_timeout: 0s", "api.session.idle_timeout"),
            ("max_age: 0s", "api.session"),
        ] {
            let error = parse(&format!("session: {{ key: \"{}\", {fields} }}", key_of(64)))
                .unwrap()
                .validate()
                .unwrap_err()
                .to_string();
            assert!(error.contains(expected), "{fields}: {error}");
        }
        assert!(
            parse(&format!("session: {{ key: \"{}\", nope: 1 }}", key_of(64)))
                .unwrap_err()
                .contains("nope")
        );
    }

    /// A valid `api.auth.oidc` (flow mapping).
    const OIDC: &str = "{ issuer: \"https://idp.example/realms/w\", client_id: walle, \
                        redirect_url: \"https://walle.example/auth/callback\" }";

    fn oidc_error(fields: &str) -> String {
        let yaml = format!(
            "auth: {{ methods: [oidc], oidc: {{ client_id: walle, {fields} }} }}\nsession: {{ key: \
             \"{}\" }}",
            key_of(64)
        );
        match parse(&yaml) {
            Ok(config) => config
                .validate()
                .err()
                .map(|e| e.to_string())
                .unwrap_or_default(),
            Err(error) => error,
        }
    }

    #[test]
    fn oidc_config_validation() {
        let ok = "issuer: \"https://idp.example/realms/w\", redirect_url: \
                  \"https://walle.example/auth/callback\"";
        assert_eq!(oidc_error(ok), "");
        let config = parse(&format!(
            "auth: {{ methods: [oidc], oidc: {OIDC} }}\nsession: {{ key: \"{}\" }}",
            key_of(64)
        ))
        .unwrap();
        let oidc = config.auth.oidc.as_ref().unwrap();
        assert_eq!(oidc.scopes, Vec::<String>::new());
        assert_eq!(oidc.groups_claim, "groups");
        assert_eq!(oidc.username_claim, "email");
        assert!(!oidc.userinfo);
        assert_eq!(oidc.id_token_algs, ["RS256", "ES256"]);
        assert_eq!(oidc.refresh_interval, Duration::from_secs(3600));
        assert!(!oidc.allow_http);
        assert_eq!(oidc.display_name, "Single sign-on");
        assert_eq!(oidc.issuer, "https://idp.example/realms/w");
        assert_eq!(oidc.client_secret, None);
        assert_eq!(
            oidc.post_logout_redirect().as_str(),
            "https://walle.example/signed-out"
        );

        // Plain http: refused on a non-loopback host, unless allow_http.
        let http_issuer = "issuer: \"http://idp.example/realms/w\", redirect_url: \
                           \"https://walle.example/auth/callback\"";
        let error = oidc_error(http_issuer);
        assert!(
            error.contains("issuer") && error.contains("allow_http"),
            "{error}"
        );
        assert_eq!(oidc_error(&format!("{http_issuer}, allow_http: true")), "");
        let http_redirect = "issuer: \"https://idp.example\", redirect_url: \
                             \"http://walle.example/auth/callback\"";
        assert!(oidc_error(http_redirect).contains("redirect_url"));
        for loopback in ["127.0.0.1:5556", "localhost:5556", "[::1]:5556"] {
            let fields = format!(
                "issuer: \"http://{loopback}/dex\", redirect_url: \"http://{loopback}/auth/callback\""
            );
            assert_eq!(oidc_error(&fields), "", "{loopback}");
        }

        // The callback path is walle's.
        for redirect in [
            "https://walle.example/callback",
            "https://walle.example/walle/auth/callback",
            "https://walle.example/auth/callback/",
            "https://walle.example/auth/callback?x=1",
        ] {
            let error = oidc_error(&format!(
                "issuer: \"https://idp.example\", redirect_url: \"{redirect}\""
            ));
            assert!(error.contains("/auth/callback"), "{redirect}: {error}");
        }
        for (extra, needle) in [
            ("id_token_algs: [HS256]", "id_token_algs"),
            ("id_token_algs: [none]", "id_token_algs"),
            ("id_token_algs: []", "id_token_algs"),
            ("client_secret: \"\"", "client_secret"),
            ("refresh_interval: 10s", "refresh_interval"),
            ("groups_claim: \"\"", "groups_claim"),
            (
                "post_logout_redirect_url: \"ftp://x.example/\"",
                "post_logout_redirect_url",
            ),
            ("nope: 1", "nope"),
        ] {
            let error = oidc_error(&format!("{ok}, {extra}"));
            assert!(error.contains(needle), "{extra}: {error}");
        }
        // The issuer is kept as written, a trailing slash included, and must be a URL.
        let slash = parse(&format!(
            "auth: {{ methods: [oidc], oidc: {{ issuer: \"https://tenant.example/\", client_id: \
             w, redirect_url: \"https://w.example/auth/callback\" }} }}\nsession: {{ key: \
             \"{}\" }}",
            key_of(64)
        ))
        .unwrap();
        slash.validate().unwrap();
        assert_eq!(slash.auth.oidc.unwrap().issuer, "https://tenant.example/");
        for (fields, needle) in [
            (
                "issuer: \"not a url\", redirect_url: \"https://w.example/auth/callback\"",
                "issuer",
            ),
            (
                "issuer: \"https://i.example/?a=1\", redirect_url: \"https://w.example/auth/callback\"",
                "query",
            ),
        ] {
            let error = oidc_error(fields);
            assert!(error.contains(needle), "{fields}: {error}");
        }
        // The oidc method needs the section.
        let error = parse(&format!(
            "auth: {{ methods: [oidc] }}\nsession: {{ key: \"{}\" }}",
            key_of(64)
        ))
        .unwrap()
        .validate()
        .unwrap_err()
        .to_string();
        assert!(error.contains("api.auth.oidc"), "{error}");
    }

    #[test]
    fn client_secret_is_never_printed() {
        let secret = Secret::new("hunter2-secret");
        assert_eq!(format!("{secret:?}"), "Secret(..)");
        let config = parse(&format!(
            "auth: {{ methods: [oidc], oidc: {{ issuer: \"https://i.example\", client_id: w, \
             client_secret: hunter2-secret, redirect_url: \"https://w.example/auth/callback\" \
             }} }}\nsession: {{ key: \"{}\" }}",
            key_of(64)
        ))
        .unwrap();
        assert!(!format!("{config:?}").contains("hunter2"));
    }

    /// `Secure` is automatic (D10): with OIDC, off only when `redirect_url` is plain http on a
    /// loopback host, whatever the listener.
    #[test]
    fn session_cookie_secure_follows_the_oidc_redirect_url() {
        let key = key_of(64);
        for (listen, redirect, secure) in [
            (
                "127.0.0.1:8464",
                "http://127.0.0.1:8464/auth/callback",
                false,
            ),
            (
                "127.0.0.1:8464",
                "http://localhost:8464/auth/callback",
                false,
            ),
            (
                "127.0.0.1:8464",
                "https://walle.example/auth/callback",
                true,
            ),
            ("0.0.0.0:8464", "http://127.0.0.1:8464/auth/callback", false),
        ] {
            let config = parse(&format!(
                "listen: \"{listen}\"\nauth: {{ methods: [oidc], oidc: {{ issuer: \
                 \"https://i.example\", client_id: w, redirect_url: \"{redirect}\" }} }}\n\
                 session: {{ key: \"{key}\" }}"
            ))
            .unwrap();
            assert_eq!(
                config.session_cookie_secure(),
                secure,
                "{listen} {redirect}"
            );
        }
    }

    /// `allow_http` with a plain-http `redirect_url` off loopback would keep `Secure` cookies,
    /// which the browser drops over plain HTTP: refused unless `cookie_secure` is set to false.
    #[test]
    fn plain_http_redirect_off_loopback_needs_cookie_secure_false() {
        let key = key_of(64);
        let config = |session_extra: &str| {
            parse(&format!(
                "listen: \"0.0.0.0:8464\"\nauth: {{ methods: [oidc], oidc: {{ issuer: \
                 \"http://idp.example\", client_id: w, redirect_url: \
                 \"http://walle.example:8464/auth/callback\", allow_http: true }} }}\n\
                 session: {{ key: \"{key}\"{session_extra} }}"
            ))
            .unwrap()
            .validate()
        };
        for extra in ["", ", cookie_secure: true"] {
            let error = config(extra).unwrap_err().to_string();
            assert!(
                error.contains("api.session.cookie_secure: false")
                    && error.contains("redirect_url"),
                "{extra}: {error}"
            );
        }
        config(", cookie_secure: false").unwrap();
    }

    /// `Secure` is automatic (D10): off only for plain HTTP on a loopback listener.
    #[test]
    fn session_cookie_secure_is_automatic() {
        let key = key_of(64);
        for (yaml, secure) in [
            ("listen: \"127.0.0.1:8464\"", false),
            ("listen: \"[::1]:8464\"", false),
            ("listen: \"0.0.0.0:8464\"", true),
            (
                "listen: \"127.0.0.1:8464\"\ntls: { cert_file: a, key_file: b }",
                true,
            ),
        ] {
            let config = parse(&format!("{yaml}\nsession: {{ key: \"{key}\" }}")).unwrap();
            assert_eq!(config.session_cookie_secure(), secure, "{yaml}");
        }
        let config = parse(&format!(
            "listen: \"0.0.0.0:8464\"\nsession: {{ key: \"{key}\", cookie_secure: false }}"
        ))
        .unwrap();
        assert!(!config.session_cookie_secure());
    }

    /// The docs page [`docs_api_keys_exist`] reads, relative to this crate.
    const DOCS_PAGE: &str = "../../site/src/content/docs/operations/api-and-tokens.md";
    /// The heading [`docs_api_keys_exist`] looks under.
    const DOCS_HEADING: &str = "## The `api` section";

    #[test]
    fn unknown_key_is_rejected() {
        for yaml in [
            "nope: 1",
            "auth: { nope: 1 }",
            "auth: { tokens: [{ nope: 1 }] }",
            "auth: { proxy: { trusted_cidrs: [\"10.0.0.0/8\"], nope: 1 } }",
            "auth: { oidc: { issuer: \"https://i.example\", client_id: w, redirect_url: \"https://w.example/auth/callback\", nope: 1 } }",
            "cors: { nope: 1 }",
            "tls: { cert_file: a, key_file: b, nope: 1 }",
            "rate_limit: { nope: 1 }",
            "tail: { nope: 1 }",
            "audit: { nope: 1 }",
        ] {
            let error = parse(yaml).unwrap_err();
            assert!(error.contains("nope"), "{yaml}: {error}");
        }
    }
}
