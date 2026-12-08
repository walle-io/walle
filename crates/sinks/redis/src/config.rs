//! Sink config.

use std::fmt;
use std::path::PathBuf;

use serde::Deserialize;
use walle_core::sink::SinkError;
use walle_core::template::NameTemplate;

use crate::redact::redact_userinfo;

/// `sink.config` of a `kind: redis` sink: one stream entry per change (`XADD`). walle never
/// creates, alters or deletes a key beyond the entries it appends (and the trimming `max_len`
/// asks for).
#[derive(Debug, Clone, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct RedisConfig {
    /// A `redis://` or `rediss://` URL, or a list of them (Cluster seeds). User, password and
    /// `/db` in the URL work.
    pub url: Urls,
    /// Redis Cluster: `url` items are seeds, and `/db` is refused.
    #[serde(default)]
    pub cluster: bool,
    /// Stream key template: `{source}`, `{namespace}`, `{schema}`, `{table}`, `{key}`; `{{` and
    /// `}}` are literal braces. A rendered key is 1 to 1024 bytes.
    pub stream: String,
    /// Credentials; not together with credentials in the URL.
    #[serde(default, deserialize_with = "deserialize_auth")]
    pub auth: Option<RedisAuth>,
    /// Certificates; requires `rediss://`.
    pub tls: Option<RedisTls>,
    /// `MAXLEN ~ n` on every `XADD`, 1 to 2^63. Omitted: the stream grows without bound.
    pub max_len: Option<u64>,
    /// `XADD`s per pipeline round trip within a wave, 1 to 10000.
    #[serde(default = "default_max_pipeline")]
    pub max_pipeline: usize,
    /// The longest a pipeline waits for its replies, 1 to 600000.
    #[serde(default = "default_response_timeout_ms")]
    pub response_timeout_ms: u64,
    /// The longest a connection attempt takes, 1 to 600000.
    #[serde(default = "default_connect_timeout_ms")]
    pub connect_timeout_ms: u64,
    /// Omitted: no `WAITAOF`.
    pub wait_aof: Option<WaitAof>,
}

fn default_max_pipeline() -> usize {
    1000
}
fn default_response_timeout_ms() -> u64 {
    10_000
}
fn default_connect_timeout_ms() -> u64 {
    5_000
}
fn default_wait_timeout_ms() -> u64 {
    1000
}

/// `"redis://h:6379"` or `["redis://a:6379", "redis://b:6379"]`.
#[derive(Clone, Deserialize, schemars::JsonSchema)]
#[serde(untagged)]
pub enum Urls {
    One(String),
    Many(Vec<String>),
}

impl fmt::Debug for Urls {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let shown: Vec<String> = self.as_slice().iter().map(|u| redact_userinfo(u)).collect();
        match self {
            Self::One(_) => f.debug_tuple("One").field(&shown[0]).finish(),
            Self::Many(_) => f.debug_tuple("Many").field(&shown).finish(),
        }
    }
}

impl Urls {
    fn as_slice(&self) -> &[String] {
        match self {
            Self::One(s) => std::slice::from_ref(s),
            Self::Many(v) => v,
        }
    }
}

/// `sink.config.auth`.
#[derive(Clone, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct RedisAuth {
    /// The ACL user; omitted: the `default` user.
    pub username: Option<String>,
    /// The password; normally `${VAR}`.
    #[serde(deserialize_with = "deserialize_password")]
    pub password: String,
}

/// `auth.password` as a string. serde's own error for another type quotes the value
/// ("invalid type: integer `12345`"), which here is the password: replaced by one that does not.
fn deserialize_password<'de, D: serde::Deserializer<'de>>(d: D) -> Result<String, D::Error> {
    String::deserialize(d).map_err(|_| serde::de::Error::custom("auth.password must be a string"))
}

/// `auth` as a mapping. A scalar there (for example the password itself, misplaced) is refused
/// without quoting it; inside the mapping, errors name fields, never values of `password`.
fn deserialize_auth<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Option<RedisAuth>, D::Error> {
    use serde::de::Error as _;
    match serde_json::Value::deserialize(d)
        .map_err(|_| D::Error::custom("auth must be a mapping of username and password"))?
    {
        serde_json::Value::Null => Ok(None),
        v @ serde_json::Value::Object(_) => serde_json::from_value(v)
            .map(Some)
            .map_err(|e| D::Error::custom(format!("auth: {e}"))),
        _ => Err(D::Error::custom(
            "auth must be a mapping of username and password",
        )),
    }
}

impl fmt::Debug for RedisAuth {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RedisAuth")
            .field("username", &self.username)
            .field("password", &"<redacted>")
            .finish()
    }
}

/// `sink.config.tls`: files in PEM format.
#[derive(Debug, Clone, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct RedisTls {
    /// CA certificates that sign the server's certificate. Omitted: the native root store. Given:
    /// these replace the native roots (redis-rs does not merge them).
    pub ca_file: Option<PathBuf>,
    /// The client certificate chain (mutual TLS); needs `key_file`.
    pub cert_file: Option<PathBuf>,
    /// The client's private key; needs `cert_file`.
    pub key_file: Option<PathBuf>,
}

/// `sink.config.wait_aof`: after each pipeline, `WAITAOF local replicas timeout_ms`.
#[derive(Debug, Clone, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct WaitAof {
    /// Wait for the primary's own `fsync`.
    #[serde(default)]
    pub local: bool,
    /// Replicas that must acknowledge an `fsync`, 0 to 16.
    #[serde(default)]
    pub replicas: u32,
    /// The longest `WAITAOF` blocks, 1 to 60000; must be less than `response_timeout_ms`.
    #[serde(default = "default_wait_timeout_ms")]
    pub timeout_ms: u64,
}

impl RedisConfig {
    /// Parse `config` and check it. Messages never quote URL credentials.
    pub fn from_value(config: serde_json::Value) -> Result<Self, SinkError> {
        let c: Self = serde_json::from_value(config).map_err(|e| {
            SinkError::fatal(format!(
                "redis sink config: {}",
                redact_userinfo(&e.to_string())
            ))
        })?;
        c.validate()?;
        Ok(c)
    }

    /// The configured URLs.
    pub fn urls(&self) -> &[String] {
        self.url.as_slice()
    }

    /// Check the settings against each other and their ranges (`Fatal` on a violation).
    pub fn validate(&self) -> Result<(), SinkError> {
        let bad = |m: String| Err(SinkError::fatal(format!("redis sink config: {m}")));
        let urls = self.urls();
        if urls.is_empty() {
            return bad("url must not be empty".into());
        }
        if urls.len() > 1 && !self.cluster {
            return bad("several urls need cluster: true".into());
        }
        let mut credentials = false;
        let mut plain = false;
        for raw in urls {
            let shown = redact_userinfo(raw);
            let url = url::Url::parse(raw)
                .map_err(|e| SinkError::fatal(format!("redis sink config: url {shown:?}: {e}")))?;
            match url.scheme() {
                "redis" => plain = true,
                "rediss" => {}
                other => {
                    return bad(format!(
                        "url {shown:?}: scheme {other:?}, expected redis:// or rediss://"
                    ));
                }
            }
            if url.host_str().is_none_or(str::is_empty) {
                return bad(format!("url {shown:?} has no host"));
            }
            if self.cluster && !url.path().trim_matches('/').is_empty() {
                return bad(format!(
                    "url {shown:?}: a Cluster has one db, so a /db path is refused"
                ));
            }
            credentials |= !url.username().is_empty() || url.password().is_some();
            check_redis_rs_url(raw, &url, &shown)?;
        }
        if credentials && self.auth.is_some() {
            return bad("auth and credentials in the url are both set; use one".into());
        }
        if let Some(tls) = &self.tls {
            if plain {
                return bad("tls needs rediss:// urls".into());
            }
            if tls.cert_file.is_some() != tls.key_file.is_some() {
                return bad("tls.cert_file and tls.key_file go together".into());
            }
        }
        NameTemplate::parse(&self.stream)?;
        range("max_len", self.max_len.unwrap_or(1), 1, 1 << 63)?;
        range("max_pipeline", self.max_pipeline as u64, 1, 10_000)?;
        range("response_timeout_ms", self.response_timeout_ms, 1, 600_000)?;
        range("connect_timeout_ms", self.connect_timeout_ms, 1, 600_000)?;
        if let Some(w) = &self.wait_aof {
            range("wait_aof.replicas", u64::from(w.replicas), 0, 16)?;
            range("wait_aof.timeout_ms", w.timeout_ms, 1, 60_000)?;
            // A WAITAOF that may block as long as the reply is awaited would surface as an I/O
            // timeout, not as the short WAITAOF it is.
            if w.timeout_ms >= self.response_timeout_ms {
                return bad(format!(
                    "wait_aof.timeout_ms ({}) must be less than response_timeout_ms ({})",
                    w.timeout_ms, self.response_timeout_ms
                ));
            }
        }
        Ok(())
    }
}

/// What redis-rs refuses when it connects is refused here, at build: a `/db` that is not a
/// number, a bad `protocol`, a wildcard host. It ignores other query parameters, which are
/// refused as typos, and honours a `#insecure` fragment (no certificate check), which is refused
/// as unsafe; no other fragment is valid either.
fn check_redis_rs_url(raw: &str, url: &url::Url, shown: &str) -> Result<(), SinkError> {
    use redis::IntoConnectionInfo as _;
    let bad = |m: String| {
        Err(SinkError::fatal(format!(
            "redis sink config: url {shown:?}: {m}"
        )))
    };
    if let Some((name, _)) = url.query_pairs().find(|(name, _)| name != "protocol") {
        return bad(format!(
            "query parameter {name:?} is not supported (only protocol)"
        ));
    }
    if url.fragment().is_some() {
        return bad(
            "a #fragment is not supported (#insecure would skip the certificate check)".into(),
        );
    }
    if let Err(e) = raw.into_connection_info() {
        return bad(redact_userinfo(&e.to_string()));
    }
    Ok(())
}

fn range(name: &str, v: u64, min: u64, max: u64) -> Result<(), SinkError> {
    if (min..=max).contains(&v) {
        Ok(())
    } else {
        Err(SinkError::fatal(format!(
            "redis sink config: {name} must be {min} to {max}, got {v}"
        )))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use walle_core::sink::ErrorClass;

    fn parse(v: serde_json::Value) -> Result<RedisConfig, SinkError> {
        RedisConfig::from_value(v)
    }

    fn fatal(v: serde_json::Value) -> String {
        let e = parse(v).unwrap_err();
        assert_eq!(e.class, ErrorClass::Fatal);
        e.message
    }

    fn base() -> serde_json::Value {
        json!({"url": "redis://h:6379", "stream": "walle:{table}"})
    }

    fn with(extra: serde_json::Value) -> serde_json::Value {
        let mut v = base();
        for (k, x) in extra.as_object().unwrap() {
            v[k] = x.clone();
        }
        v
    }

    #[test]
    fn minimal_config_defaults() {
        let c = parse(base()).unwrap();
        assert_eq!(c.urls(), ["redis://h:6379"]);
        assert!(!c.cluster);
        assert_eq!(c.stream, "walle:{table}");
        assert!(c.auth.is_none() && c.tls.is_none() && c.wait_aof.is_none());
        assert_eq!(c.max_len, None);
        assert_eq!(c.max_pipeline, 1000);
        assert_eq!(c.response_timeout_ms, 10_000);
        assert_eq!(c.connect_timeout_ms, 5_000);
    }

    #[test]
    fn url_string_or_list() {
        let c = parse(with(
            json!({"cluster": true, "url": ["redis://a:1", "redis://b:2"]}),
        ))
        .unwrap();
        assert_eq!(c.urls(), ["redis://a:1", "redis://b:2"]);
        let c = parse(with(json!({"cluster": true, "url": "rediss://a:1"}))).unwrap();
        assert_eq!(c.urls(), ["rediss://a:1"]);
        assert!(fatal(with(json!({"url": []}))).contains("url"));
        assert!(fatal(with(json!({"url": ["redis://a", "redis://b"]}))).contains("cluster"));
        assert!(fatal(with(json!({"url": "http://a"}))).contains("redis://"));
        assert!(fatal(with(json!({"url": "not a url"}))).contains("url"));
    }

    #[test]
    fn cluster_rejects_db() {
        let m = fatal(with(json!({"cluster": true, "url": "redis://h:6379/2"})));
        assert!(m.contains("db"), "{m}");
        // Standalone takes a db, and a bare slash is no db.
        parse(with(json!({"url": "redis://h:6379/2"}))).unwrap();
        parse(with(json!({"cluster": true, "url": "redis://h:6379/"}))).unwrap();
    }

    #[test]
    fn auth_with_url_credentials_fatal() {
        let auth = json!({"password": "p"});
        for url in ["redis://u:pw@h", "redis://:pw@h", "redis://u@h"] {
            let m = fatal(with(json!({"url": url, "auth": auth})));
            assert!(m.contains("auth"), "{m}");
            assert!(!m.contains("pw"), "{m}");
        }
        // Either one alone is fine.
        parse(with(json!({"url": "redis://u:pw@h"}))).unwrap();
        parse(with(json!({"auth": {"username": "u", "password": "p"}}))).unwrap();
    }

    #[test]
    fn tls_needs_rediss() {
        let tls = json!({"ca_file": "/ca.pem"});
        assert!(fatal(with(json!({"tls": tls}))).contains("rediss://"));
        parse(with(json!({"url": "rediss://h", "tls": tls}))).unwrap();
        // `rediss://` alone (native roots) needs no `tls`.
        parse(with(json!({"url": "rediss://h"}))).unwrap();
    }

    #[test]
    fn cert_without_key_rejected() {
        let url = json!("rediss://h");
        for tls in [json!({"cert_file": "/c"}), json!({"key_file": "/k"})] {
            let m = fatal(with(json!({"url": url, "tls": tls})));
            assert!(m.contains("cert_file") && m.contains("key_file"), "{m}");
        }
        parse(with(
            json!({"url": url, "tls": {"cert_file": "/c", "key_file": "/k"}}),
        ))
        .unwrap();
    }

    #[test]
    fn ranges_enforced() {
        for (field, bad, good) in [
            ("max_len", json!(0), json!(1)),
            ("max_pipeline", json!(0), json!(10_000)),
            ("max_pipeline", json!(10_001), json!(1)),
            ("response_timeout_ms", json!(0), json!(600_000)),
            ("response_timeout_ms", json!(600_001), json!(1)),
            ("connect_timeout_ms", json!(0), json!(600_000)),
            ("connect_timeout_ms", json!(600_001), json!(1)),
        ] {
            let m = fatal(with(json!({ field: bad })));
            assert!(m.contains(field), "{field}: {m}");
            parse(with(json!({ field: good }))).unwrap();
        }
        // 2^63 is the largest max_len.
        parse(with(json!({"max_len": 1u64 << 63}))).unwrap();
        assert!(fatal(with(json!({"max_len": (1u64 << 63) + 1}))).contains("max_len"));
        for (wa, ok) in [
            (json!({"replicas": 16}), true),
            (json!({"replicas": 17}), false),
            (json!({"timeout_ms": 0}), false),
            (json!({"timeout_ms": 60_000}), true),
            (json!({"timeout_ms": 60_001}), false),
            (json!({"local": true}), true),
        ] {
            let r = parse(with(
                json!({"wait_aof": wa, "response_timeout_ms": 120_000}),
            ));
            assert_eq!(r.is_ok(), ok, "{wa}");
        }
        let c = parse(with(json!({"wait_aof": {}}))).unwrap();
        let w = c.wait_aof.unwrap();
        assert_eq!((w.local, w.replicas, w.timeout_ms), (false, 0, 1000));
    }

    #[test]
    fn wait_aof_timeout_must_be_below_response_timeout() {
        let m = fatal(with(json!({"wait_aof": {"timeout_ms": 10_000}})));
        assert!(m.contains("wait_aof.timeout_ms (10000)"), "{m}");
        assert!(m.contains("response_timeout_ms (10000)"), "{m}");
        fatal(with(
            json!({"wait_aof": {"timeout_ms": 5_001}, "response_timeout_ms": 5_000}),
        ));
        parse(with(
            json!({"wait_aof": {"timeout_ms": 4_999}, "response_timeout_ms": 5_000}),
        ))
        .unwrap();
    }

    #[test]
    fn unknown_fields_and_bad_template_rejected() {
        assert!(fatal(with(json!({"bogus": 1}))).contains("bogus"));
        assert!(fatal(with(json!({"auth": {"password": "p", "extra": 1}}))).contains("extra"));
        assert!(fatal(with(json!({"stream": "a:{nope}"}))).contains("nope"));
        assert!(fatal(json!({"url": "redis://h"})).contains("stream"));
    }

    #[test]
    fn debug_hides_password() {
        let c = parse(with(json!({
            "url": ["redis://u:pw4321@h"],
            "cluster": true,
        })))
        .unwrap();
        assert!(!format!("{c:?}").contains("pw4321"), "{c:?}");
        let c = parse(with(
            json!({"auth": {"username": "bob", "password": "s3cret-pw"}}),
        ))
        .unwrap();
        let d = format!("{c:?}");
        assert!(!d.contains("s3cret-pw") && d.contains("bob"), "{d}");
        let d = format!("{:?}", c.auth.as_ref().unwrap());
        assert!(!d.contains("s3cret-pw"), "{d}");
    }

    #[test]
    fn errors_hide_url_credentials() {
        for url in [
            "redis://u:pw4321@h:99999999",
            "http://u:pw4321@h",
            "rediss://u:pa/ss@h:x",
            "redis://u:pa#ss@h:x",
        ] {
            let m = fatal(with(json!({"url": url})));
            assert!(
                !m.contains("pw4321") && !m.contains("pa/ss") && !m.contains("pa#ss"),
                "{m}"
            );
        }
        // A list with a bad item.
        let m = fatal(with(
            json!({"cluster": true, "url": ["redis://a", "ftp://u:pw4321@b"]}),
        ));
        assert!(!m.contains("pw4321"), "{m}");
        // A wrong type is a serde error that may quote the value.
        let m = fatal(with(json!({"max_len": "redis://u:pw4321@h"})));
        assert!(!m.contains("pw4321"), "{m}");
    }

    /// serde quotes a value of the wrong type ("invalid type: integer `12345`"); for the
    /// password, or an `auth` that is the password itself, it must not.
    #[test]
    fn auth_errors_never_quote_the_password() {
        for auth in [
            json!({"password": 12345}),
            json!({"password": 12345.5}),
            json!({"password": true}),
            json!({"password": ["hunter2x"]}),
            json!({"password": {"hunter2x": 1}}),
            json!({"username": "u", "password": 12345}),
            json!("hunter2x"),
            json!(12345),
        ] {
            let m = fatal(with(json!({ "auth": auth })));
            assert!(
                !m.contains("12345") && !m.contains("hunter2x"),
                "{auth}: {m}"
            );
            assert!(m.contains("auth"), "{auth}: {m}");
        }
        // A misspelled field is still named.
        assert!(fatal(with(json!({"auth": {"password": "p", "pasword": 1}}))).contains("pasword"));
    }

    /// What redis-rs itself refuses in a URL is `Fatal` at build, never a `Retryable` connect
    /// error forever, and the message names the URL without its credentials.
    #[test]
    fn urls_redis_rs_refuses_are_fatal() {
        for (url, needle) in [
            ("redis://u:pw4321@h/notadb", "database"),
            ("redis://u:pw4321@h/?protocol=9", "protocol"),
            ("redis://u:pw4321@h/?bogus=1", "bogus"),
            ("rediss://u:pw4321@h/#insecure", "#"),
            ("redis://0.0.0.0:6379", "wildcard"),
        ] {
            let m = fatal(with(json!({ "url": url })));
            assert!(m.contains(needle), "{url}: {m}");
            assert!(!m.contains("pw4321"), "{url}: {m}");
            assert!(m.contains("***") || !url.contains('@'), "{url}: {m}");
        }
        // Cluster seeds too.
        let m = fatal(with(
            json!({"cluster": true, "url": ["redis://a", "redis://b/?bogus=1"]}),
        ));
        assert!(m.contains("bogus"), "{m}");
        // What redis-rs takes passes.
        parse(with(json!({"url": "redis://h:6379/3?protocol=resp3"}))).unwrap();
        parse(with(json!({"url": "rediss://u:p@h:6380/0"}))).unwrap();
    }
}
