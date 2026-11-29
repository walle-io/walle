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
#[derive(Debug, Clone, PartialEq, Deserialize)]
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
        }
    }
}

fn default_listen() -> SocketAddr {
    SocketAddr::from(([127, 0, 0, 1], 8464))
}

/// How callers authenticate, and what their groups grant.
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AuthConfig {
    /// Tried in order. Default `[none]`; `none` must be alone. The environment variable
    /// `WALLE_API_AUTH` (comma-separated, non-empty) overrides it.
    #[serde(default = "default_methods")]
    pub methods: Vec<AuthMethod>,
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
}

impl Default for AuthConfig {
    fn default() -> Self {
        Self {
            methods: default_methods(),
            tokens: Vec::new(),
            proxy: None,
            group_roles: BTreeMap::new(),
            group_permissions: BTreeMap::new(),
        }
    }
}

fn default_methods() -> Vec<AuthMethod> {
    vec![AuthMethod::None]
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AuthMethod {
    /// Every caller is an admin with `data:read`; loopback only.
    None,
    /// Static bearer tokens (`auth.tokens`).
    Tokens,
    /// Identity headers from a trusted reverse proxy (`auth.proxy`).
    Proxy,
}

impl AuthMethod {
    fn parse(name: &str) -> Option<Self> {
        match name {
            "none" => Some(Self::None),
            "tokens" => Some(Self::Tokens),
            "proxy" => Some(Self::Proxy),
            _ => None,
        }
    }
}

/// A static bearer token, `walle.<id>.<secret>`. `walle token create` makes one.
#[derive(Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TokenConfig {
    /// Matches `[a-z0-9][a-z0-9-]{0,62}`; unique.
    pub id: String,
    /// The Argon2id PHC string of the whole token. Never logged or printed.
    pub hash: String,
    pub role: Role,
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
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProxyConfig {
    /// The proxy's addresses; required and non-empty. IPv4-mapped IPv6 peers are matched as IPv4.
    pub trusted_cidrs: Vec<IpNet>,
    /// The header naming the user. Default `x-forwarded-user`.
    #[serde(default = "default_user_header", deserialize_with = "user_header")]
    pub user_header: HeaderName,
    /// The header listing the user's groups; `null` turns groups off. Default
    /// `x-forwarded-groups`.
    #[serde(default = "default_groups_header", deserialize_with = "groups_header")]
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
#[derive(Debug, Clone, PartialEq, Eq, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CorsConfig {
    /// Browser origins (`scheme://host[:port]`, as a browser sends them) that may call the API:
    /// methods GET and POST, request headers `authorization` and `content-type`, no
    /// credentials. Empty, the default, means no CORS. `*` is refused. These origins also pass
    /// the request guard's `Origin` check (see [`crate::guard`]).
    #[serde(default, deserialize_with = "origins")]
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

/// In-process TLS (D23). The certificate is read once, at startup: restart to rotate it.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TlsConfig {
    /// The PEM certificate chain, leaf first.
    pub cert_file: PathBuf,
    /// The PEM private key (PKCS#8, PKCS#1 or SEC1).
    pub key_file: PathBuf,
}

/// Request rate limits (D21). Beyond either, the API answers `429` with `Retry-After`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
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
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct TailConfig {
    /// Concurrent streams per process.
    pub max_streams: usize,
    /// A stream closes after this long.
    #[serde(deserialize_with = "duration")]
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
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct AuditConfig {
    /// Rows older than this are pruned, hourly. Default 90 days; at least 1 day.
    #[serde(deserialize_with = "duration")]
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
                        "{}: entry {} is not an auth method (known: none, tokens, proxy)",
                        Self::AUTH_ENV,
                        index + 1
                    ))
                })
            })
            .collect::<Result<_, _>>()?;
        Ok(())
    }

    /// The checks that need no other section.
    pub fn validate(&self) -> Result<(), ApiConfigError> {
        let invalid = |msg: String| Err(ApiConfigError::Invalid(msg));
        self.cors.validate()?;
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

    /// The README's reference `api` section parses into [`ApiConfig`], so every key it shows
    /// exists (each struct rejects unknown keys). The block is the first fenced `yaml` block
    /// after the heading [`README_HEADING`], and it holds one top-level key, `api`. Its `${ENV}`
    /// references are left as they are: parsing checks the keys, not the values.
    #[test]
    fn readme_api_keys_exist() {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Section {
            api: ApiConfig,
        }
        let readme = std::fs::read_to_string(
            std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../README.md"),
        )
        .unwrap();
        let block: String = readme
            .lines()
            .skip_while(|l| *l != README_HEADING)
            .skip_while(|l| *l != "```yaml")
            .skip(1)
            .take_while(|l| *l != "```")
            .map(|l| format!("{l}\n"))
            .collect();
        assert!(
            block.starts_with("api:"),
            "no api block after {README_HEADING:?}"
        );
        let api = serde_saphyr::from_str::<Section>(&block)
            .map_err(|e| e.to_string())
            .unwrap()
            .api;
        // The reference shows every section.
        assert!(!api.auth.tokens.is_empty());
        assert!(api.auth.proxy.is_some());
        assert!(!api.auth.group_roles.is_empty());
        assert!(!api.auth.group_permissions.is_empty());
        assert!(!api.cors.allowed_origins.is_empty());
        assert!(api.tls.is_some());
    }

    /// The README heading [`readme_api_keys_exist`] looks under.
    const README_HEADING: &str = "### The `api` section";

    #[test]
    fn unknown_key_is_rejected() {
        for yaml in [
            "nope: 1",
            "auth: { nope: 1 }",
            "auth: { tokens: [{ nope: 1 }] }",
            "auth: { proxy: { trusted_cidrs: [\"10.0.0.0/8\"], nope: 1 } }",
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
