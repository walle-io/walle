//! Sink config and its translation to async-nats connect options.

use std::fmt;
use std::path::PathBuf;
use std::time::Duration;

use serde::Deserialize;
use walle_core::sink::SinkError;

/// `sink.config` of a `kind: nats` sink: one JetStream message per change. walle never creates
/// a stream: one must bind the subjects.
#[derive(Debug, Clone, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct NatsConfig {
    /// Server URLs (`host:port`, `nats://` or `tls://`): `"h1:4222,h2:4222"` or a list.
    pub servers: Servers,
    /// Subject template, parsed by the sink at build: `{source}`, `{namespace}`, `{table}`,
    /// `{key}`; `{{` and `}}` are literal braces.
    pub subject: String,
    /// Expected stream: `Nats-Expected-Stream` on every non-atomic publish.
    pub stream: Option<String>,
    /// Connection name, shown by `nats server report connections`.
    #[serde(default = "default_name")]
    pub name: String,
    /// The longest a publish ack is awaited, 1 to 600000; a publish waiting longer is parked.
    #[serde(default = "default_ack_timeout_ms")]
    pub ack_timeout_ms: u64,
    /// The longest a connection attempt takes, 1 to 600000.
    #[serde(default = "default_connect_timeout_ms")]
    pub connect_timeout_ms: u64,
    /// Outstanding acks within one `deliver`, 1 to 65536.
    #[serde(default = "default_max_in_flight")]
    pub max_in_flight: usize,
    /// Omitted: no authentication.
    pub auth: Option<Auth>,
    /// Omitted: plaintext unless a server URL says `tls://`.
    pub tls: Option<Tls>,
    /// Settings of the transactional (exactly_once) sink; valid only with that delivery.
    pub transactions: Option<Transactions>,
}

fn default_name() -> String {
    "walle".into()
}
fn default_ack_timeout_ms() -> u64 {
    10_000
}
fn default_connect_timeout_ms() -> u64 {
    5_000
}
fn default_max_in_flight() -> usize {
    1024
}
fn default_offsets_prefix() -> String {
    "walle.offsets".into()
}
fn default_transaction_timeout_ms() -> u64 {
    5_000
}

/// `"nats://h1:4222,nats://h2:4222"` or `["nats://h1:4222", "nats://h2:4222"]`.
#[derive(Clone, Deserialize, schemars::JsonSchema)]
#[serde(untagged)]
pub enum Servers {
    One(String),
    Many(Vec<String>),
}

impl fmt::Debug for Servers {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::One(s) => f.debug_tuple("One").field(&redact_url(s)).finish(),
            Self::Many(v) => f
                .debug_tuple("Many")
                .field(&v.iter().map(|s| redact_url(s)).collect::<Vec<_>>())
                .finish(),
        }
    }
}

/// `url` with the userinfo (`user:pw@`) of its authority replaced by `***`, for logs and errors.
pub(crate) fn redact_url(url: &str) -> String {
    let (scheme, rest) = match url.split_once("://") {
        Some((s, r)) => (Some(s), r),
        None => (None, url),
    };
    let end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
    let (authority, tail) = rest.split_at(end);
    let authority = match authority.rfind('@') {
        Some(i) => format!("***@{}", &authority[i + 1..]),
        None => authority.to_owned(),
    };
    match scheme {
        Some(s) => format!("{s}://{authority}{tail}"),
        None => format!("{authority}{tail}"),
    }
}

/// `sink.config.auth`: exactly one of the four shapes.
#[derive(Clone, Deserialize, schemars::JsonSchema)]
#[serde(untagged, deny_unknown_fields)]
pub enum Auth {
    UserPassword {
        /// The user name.
        user: String,
        /// The user's password; normally `${VAR}`.
        password: String,
    },
    Token {
        /// A token; normally `${VAR}`.
        token: String,
    },
    NkeySeed {
        /// An NKey seed; normally `${VAR}`.
        nkey_seed: String,
    },
    CredentialsFile {
        /// A `.creds` file (JWT and NKey seed).
        credentials_file: PathBuf,
    },
}

impl fmt::Debug for Auth {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UserPassword { user, .. } => f
                .debug_struct("UserPassword")
                .field("user", user)
                .field("password", &"<redacted>")
                .finish(),
            Self::Token { .. } => f
                .debug_struct("Token")
                .field("token", &"<redacted>")
                .finish(),
            Self::NkeySeed { .. } => f
                .debug_struct("NkeySeed")
                .field("nkey_seed", &"<redacted>")
                .finish(),
            Self::CredentialsFile { credentials_file } => f
                .debug_struct("CredentialsFile")
                .field("credentials_file", credentials_file)
                .finish(),
        }
    }
}

/// `sink.config.tls`: its presence implies `require_tls`.
#[derive(Debug, Clone, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
#[schemars(rename = "NatsTls")]
pub struct Tls {
    /// The CA bundle (PEM).
    pub ca_file: Option<PathBuf>,
    /// Client certificate (mTLS); goes together with `key_file`.
    pub cert_file: Option<PathBuf>,
    /// Client private key; goes together with `cert_file`.
    pub key_file: Option<PathBuf>,
    /// TLS before the NATS INFO exchange (`tls_first`).
    #[serde(default)]
    pub handshake_first: bool,
}

/// `sink.config.transactions`: the exactly_once settings.
#[derive(Debug, Clone, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
#[schemars(rename = "NatsTransactions")]
pub struct Transactions {
    /// The marker subject is `{offsets_prefix}.{pipeline}.{partition}`.
    #[serde(default = "default_offsets_prefix")]
    pub offsets_prefix: String,
    /// Bounds the whole atomic batch, 1 to 9000.
    #[serde(default = "default_transaction_timeout_ms")]
    pub timeout_ms: u64,
}

impl Default for Transactions {
    fn default() -> Self {
        Self {
            offsets_prefix: default_offsets_prefix(),
            timeout_ms: default_transaction_timeout_ms(),
        }
    }
}

fn fatal(msg: impl Into<String>) -> SinkError {
    SinkError::fatal(msg)
}

fn check_range(field: &str, v: u64, min: u64, max: u64) -> Result<(), SinkError> {
    if (min..=max).contains(&v) {
        Ok(())
    } else {
        Err(fatal(format!(
            "invalid nats config: {field} must be between {min} and {max}, got {v}"
        )))
    }
}

/// A plain subject without wildcards: non-empty dot-separated tokens, no whitespace, `*` or `>`.
fn valid_plain_subject(s: &str) -> bool {
    !s.is_empty()
        && s.split('.').all(|t| {
            !t.is_empty()
                && !t
                    .chars()
                    .any(|c| c.is_whitespace() || c.is_control() || "*>".contains(c))
        })
}

impl NatsConfig {
    /// Deserialize and validate a sink config; any failure is `Fatal`, naming the field.
    pub fn from_value(v: serde_json::Value) -> Result<NatsConfig, SinkError> {
        let c: NatsConfig = serde_json::from_value(v).map_err(|e| {
            let msg = e.to_string();
            if msg.contains("untagged enum Auth") {
                fatal(
                    "invalid nats config: auth must be exactly one of {user, password}, {token}, \
                     {nkey_seed} or {credentials_file}",
                )
            } else {
                fatal(format!("invalid nats config: {msg}"))
            }
        })?;
        c.validate()?;
        Ok(c)
    }

    /// Range and consistency checks that serde cannot express.
    pub fn validate(&self) -> Result<(), SinkError> {
        if self.server_list().is_empty() {
            return Err(fatal("invalid nats config: servers must not be empty"));
        }
        if self.subject.is_empty() {
            return Err(fatal("invalid nats config: subject must not be empty"));
        }
        if self.name.is_empty() {
            return Err(fatal("invalid nats config: name must not be empty"));
        }
        if self.stream.as_deref() == Some("") {
            return Err(fatal("invalid nats config: stream must not be empty"));
        }
        for server in self.server_list() {
            if let Some((scheme, _)) = server.split_once("://")
                && !matches!(scheme.to_ascii_lowercase().as_str(), "nats" | "tls")
            {
                return Err(fatal(format!(
                    "invalid nats config: servers entry {:?} has an unsupported scheme; \
                     use host:port or the nats:// or tls:// scheme",
                    redact_url(&server)
                )));
            }
        }
        check_range("ack_timeout_ms", self.ack_timeout_ms, 1, 600_000)?;
        check_range("connect_timeout_ms", self.connect_timeout_ms, 1, 600_000)?;
        check_range("max_in_flight", self.max_in_flight as u64, 1, 65_536)?;
        if let Some(tls) = &self.tls
            && tls.cert_file.is_some() != tls.key_file.is_some()
        {
            return Err(fatal(
                "invalid nats config: tls.cert_file and tls.key_file must be set together",
            ));
        }
        if let Some(t) = &self.transactions {
            check_range("transactions.timeout_ms", t.timeout_ms, 1, 9_000)?;
            if !valid_plain_subject(&t.offsets_prefix) {
                return Err(fatal(
                    "invalid nats config: transactions.offsets_prefix must be a subject of \
                     non-empty dot-separated tokens without whitespace, `*` or `>`",
                ));
            }
        }
        Ok(())
    }

    /// The server URLs, split on commas, trimmed, empties dropped.
    pub fn server_list(&self) -> Vec<String> {
        let parts: Vec<&str> = match &self.servers {
            Servers::One(s) => s.split(',').collect(),
            Servers::Many(v) => v.iter().flat_map(|s| s.split(',')).collect(),
        };
        parts
            .into_iter()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .collect()
    }

    /// The resolved `transactions` block, or its defaults when absent.
    pub fn transactions(&self) -> Transactions {
        self.transactions.clone().unwrap_or_default()
    }

    /// async-nats connect options for this config. Async because `credentials_file` is read here.
    pub async fn connect_options(&self) -> Result<async_nats::ConnectOptions, SinkError> {
        let mut o = async_nats::ConnectOptions::new()
            .name(self.name.clone())
            .connection_timeout(Duration::from_millis(self.connect_timeout_ms));
        o = match &self.auth {
            None => o,
            Some(Auth::UserPassword { user, password }) => {
                o.user_and_password(user.clone(), password.clone())
            }
            Some(Auth::Token { token }) => o.token(token.clone()),
            Some(Auth::NkeySeed { nkey_seed }) => {
                // async-nats panics on a bad seed, so check it first.
                nkeys::KeyPair::from_seed(nkey_seed).map_err(|_| {
                    fatal("invalid nats config: auth.nkey_seed is not a valid seed")
                })?;
                o.nkey(nkey_seed.clone())
            }
            Some(Auth::CredentialsFile { credentials_file }) => {
                o.credentials_file(credentials_file).await.map_err(|e| {
                    fatal(format!(
                        "invalid nats config: cannot read auth.credentials_file {}: {e}",
                        credentials_file.display()
                    ))
                })?
            }
        };
        if let Some(tls) = &self.tls {
            o = o.require_tls(true);
            if tls.handshake_first {
                o = o.tls_first();
            }
            if let Some(ca) = &tls.ca_file {
                o = o.add_root_certificates(ca.clone());
            }
            if let (Some(cert), Some(key)) = (&tls.cert_file, &tls.key_file) {
                o = o.add_client_certificate(cert.clone(), key.clone());
            }
        }
        Ok(o)
    }
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};
    use walle_core::sink::ErrorClass;

    use super::*;

    fn base() -> Value {
        json!({"servers": "nats://h:4222", "subject": "cdc"})
    }

    fn with(extra: Value) -> Value {
        let mut v = base();
        v.as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        v
    }

    fn fatal_msg(v: Value) -> String {
        let err = NatsConfig::from_value(v).unwrap_err();
        assert_eq!(err.class, ErrorClass::Fatal);
        err.message
    }

    #[test]
    fn minimal_config_defaults() {
        let c = NatsConfig::from_value(base()).unwrap();
        assert_eq!(c.name, "walle");
        assert_eq!(c.ack_timeout_ms, 10_000);
        assert_eq!(c.connect_timeout_ms, 5_000);
        assert_eq!(c.max_in_flight, 1024);
        assert!(c.auth.is_none() && c.tls.is_none() && c.transactions.is_none());
        assert_eq!(c.transactions().offsets_prefix, "walle.offsets");
        assert_eq!(c.transactions().timeout_ms, 5_000);
    }

    #[test]
    fn servers_string_or_list() {
        let a = NatsConfig::from_value(with(json!({"servers": "a:1,b:2"}))).unwrap();
        let b = NatsConfig::from_value(with(json!({"servers": ["a:1", "b:2"]}))).unwrap();
        assert_eq!(a.server_list(), vec!["a:1", "b:2"]);
        assert_eq!(a.server_list(), b.server_list());
    }

    #[test]
    fn empty_servers_rejected() {
        assert!(fatal_msg(with(json!({"servers": ""}))).contains("servers"));
        assert!(fatal_msg(with(json!({"servers": []}))).contains("servers"));
        assert!(fatal_msg(with(json!({"servers": " , "}))).contains("servers"));
    }

    #[test]
    fn unsupported_server_scheme_rejected() {
        for bad in ["ws://h:80", "wss://h:443", "http://h:8222"] {
            let m = fatal_msg(with(json!({"servers": ["nats://a:1", bad]})));
            assert!(m.contains(bad), "{m}");
        }
        NatsConfig::from_value(with(
            json!({"servers": "a:1,nats://b:2,tls://c:3,NATS://d:4"}),
        ))
        .unwrap();
        let m = fatal_msg(with(json!({"servers": "ws://user:pw4321@h:80"})));
        assert!(m.contains("ws://***@h:80") && !m.contains("pw4321"), "{m}");
    }

    #[test]
    fn redact_url_strips_userinfo() {
        assert_eq!(redact_url("nats://u:p@h:1"), "nats://***@h:1");
        assert_eq!(redact_url("u:p@h:1"), "***@h:1");
        assert_eq!(redact_url("tls://h:1/x@y"), "tls://h:1/x@y");
        assert_eq!(redact_url("h:1"), "h:1");
    }

    #[test]
    fn unknown_field_rejected() {
        assert!(fatal_msg(with(json!({"bogus": 1}))).contains("bogus"));
        assert!(fatal_msg(with(json!({"tls": {"bogus": 1}}))).contains("bogus"));
        assert!(fatal_msg(with(json!({"transactions": {"bogus": 1}}))).contains("bogus"));
    }

    #[test]
    fn auth_shapes() {
        let auth = |a: Value| NatsConfig::from_value(with(json!({"auth": a}))).map(|c| c.auth);
        assert!(matches!(
            auth(json!({"user": "u", "password": "p"})).unwrap(),
            Some(Auth::UserPassword { .. })
        ));
        assert!(matches!(
            auth(json!({"token": "t"})).unwrap(),
            Some(Auth::Token { .. })
        ));
        assert!(matches!(
            auth(json!({"nkey_seed": "S"})).unwrap(),
            Some(Auth::NkeySeed { .. })
        ));
        assert!(matches!(
            auth(json!({"credentials_file": "/x.creds"})).unwrap(),
            Some(Auth::CredentialsFile { .. })
        ));
        for bad in [
            json!({"user": "u", "password": "p", "token": "t"}),
            json!({}),
            json!({"user": "u"}),
        ] {
            let err = auth(bad).unwrap_err();
            assert_eq!(err.class, ErrorClass::Fatal);
            assert!(err.message.contains("auth"), "{}", err.message);
        }
    }

    #[test]
    fn cert_without_key_rejected() {
        let m = fatal_msg(with(json!({"tls": {"cert_file": "/c.pem"}})));
        assert!(m.contains("cert_file") && m.contains("key_file"), "{m}");
        let m = fatal_msg(with(json!({"tls": {"key_file": "/k.pem"}})));
        assert!(m.contains("key_file"), "{m}");
    }

    #[test]
    fn ranges_enforced() {
        for (extra, field) in [
            (json!({"ack_timeout_ms": 0}), "ack_timeout_ms"),
            (json!({"ack_timeout_ms": 600_001}), "ack_timeout_ms"),
            (json!({"connect_timeout_ms": 0}), "connect_timeout_ms"),
            (json!({"max_in_flight": 0}), "max_in_flight"),
            (json!({"max_in_flight": 65_537}), "max_in_flight"),
            (
                json!({"transactions": {"timeout_ms": 9_001}}),
                "transactions.timeout_ms",
            ),
            (
                json!({"transactions": {"timeout_ms": 0}}),
                "transactions.timeout_ms",
            ),
        ] {
            let m = fatal_msg(with(extra));
            assert!(m.contains(field), "{m}");
        }
        let c = NatsConfig::from_value(with(
            json!({"max_in_flight": 65_536, "transactions": {"timeout_ms": 9_000}}),
        ))
        .unwrap();
        assert_eq!(c.max_in_flight, 65_536);
    }

    #[test]
    fn offsets_prefix_must_be_a_plain_subject() {
        for bad in ["", "a..b", "a.*", "a.>", "a b", ".a", "a."] {
            let m = fatal_msg(with(json!({"transactions": {"offsets_prefix": bad}})));
            assert!(m.contains("offsets_prefix"), "{bad}: {m}");
        }
        NatsConfig::from_value(with(json!({"transactions": {"offsets_prefix": "x.y"}}))).unwrap();
    }

    #[test]
    fn debug_hides_secrets() {
        for servers in [
            json!("nats://u:urlpw4321@h:1"),
            json!(["a:1", "tls://u:urlpw4321@h:1"]),
        ] {
            let c = NatsConfig::from_value(with(json!({"servers": servers}))).unwrap();
            assert!(!format!("{c:?}").contains("urlpw4321"));
        }
        for auth in [
            json!({"user": "u", "password": "pw4321"}),
            json!({"token": "tk4321"}),
            json!({"nkey_seed": "SUAxx"}),
        ] {
            let c = NatsConfig::from_value(with(json!({"auth": auth}))).unwrap();
            let d = format!("{c:?}");
            for secret in ["pw4321", "tk4321", "SUAxx"] {
                assert!(!d.contains(secret), "{d}");
            }
        }
    }

    // A valid user nkey seed, generated for this test only.
    fn fixture_seed() -> String {
        nkeys::KeyPair::new_user().seed().unwrap()
    }

    const CREDS: &str = "-----BEGIN NATS USER JWT-----\neyJ0eXAiOiJKV1QifQ.e30.sig\n------END NATS USER JWT------\n\n\
************************* IMPORTANT *************************\n\
NKEY Seed printed below can be used to sign and prove identity.\n\n\
-----BEGIN USER NKEY SEED-----\nSEED\n------END USER NKEY SEED------\n\n\
*************************************************************\n";

    fn creds_body() -> String {
        CREDS.replace("SEED", &fixture_seed())
    }

    #[tokio::test]
    async fn connect_options_builds_for_each_auth() {
        let dir = tempdir("creds-ok");
        let creds = dir.join("u.creds");
        std::fs::write(&creds, creds_body()).unwrap();
        for auth in [
            None,
            Some(json!({"user": "u", "password": "p"})),
            Some(json!({"token": "t"})),
            Some(json!({"nkey_seed": fixture_seed()})),
            Some(json!({"credentials_file": creds})),
        ] {
            let mut v = base();
            if let Some(a) = auth {
                v["auth"] = a;
            }
            let c = NatsConfig::from_value(v).unwrap();
            c.connect_options().await.unwrap();
        }
    }

    #[tokio::test]
    async fn missing_credentials_file_is_fatal() {
        let c = NatsConfig::from_value(with(
            json!({"auth": {"credentials_file": "/nonexistent/walle.creds"}}),
        ))
        .unwrap();
        let err = c.connect_options().await.err().unwrap();
        assert_eq!(err.class, ErrorClass::Fatal);
        assert!(err.message.contains("credentials_file"), "{}", err.message);
    }

    #[tokio::test]
    async fn invalid_nkey_seed_is_fatal() {
        let c = NatsConfig::from_value(with(json!({"auth": {"nkey_seed": "SUAxx"}}))).unwrap();
        let err = c.connect_options().await.err().unwrap();
        assert_eq!(err.class, ErrorClass::Fatal);
        assert!(err.message.contains("nkey_seed"), "{}", err.message);
        assert!(!err.message.contains("SUAxx"));
    }

    fn tempdir(tag: &str) -> PathBuf {
        let d = std::env::temp_dir().join(format!("walle-nats-{tag}-{}", std::process::id()));
        std::fs::create_dir_all(&d).unwrap();
        d
    }
}
