//! The connection: standalone (`ConnectionManager`) or Cluster (`ClusterConnection`), built on
//! first use.

use std::time::Duration;

use redis::aio::{ConnectionManager, ConnectionManagerConfig};
use redis::cluster::ClusterClientBuilder;
use redis::cluster_async::ClusterConnection;
use redis::{
    Client, ClientTlsConfig, IntoConnectionInfo, RedisConnectionInfo, RedisError, TlsCertificates,
};
use tokio::sync::Mutex;
use walle_core::sink::SinkError;

use crate::config::{RedisConfig, RedisTls};
use crate::redact::redact_userinfo;

/// A live connection. Both handles are cheap clones that share their underlying connection(s);
/// each reconnects by itself.
#[derive(Clone)]
pub(crate) enum Conn {
    Standalone(ConnectionManager),
    Cluster(ClusterConnection),
}

impl Conn {
    /// Send one command and convert its reply. For a Cluster connection a keyed command goes to
    /// the key's node.
    pub(crate) async fn query<T: redis::FromRedisValue>(
        &self,
        cmd: &redis::Cmd,
    ) -> redis::RedisResult<T> {
        match self.clone() {
            Self::Standalone(mut c) => cmd.query_async(&mut c).await,
            Self::Cluster(mut c) => cmd.query_async(&mut c).await,
        }
    }

    /// Send `pipe` and return its replies.
    pub(crate) async fn query_pipeline(
        &self,
        pipe: &redis::Pipeline,
    ) -> redis::RedisResult<Vec<redis::Value>> {
        match self.clone() {
            Self::Standalone(mut c) => pipe.query_async(&mut c).await,
            Self::Cluster(mut c) => pipe.query_async(&mut c).await,
        }
    }
}

/// The connection of one sink, established by the first [`Self::get`]. A failed attempt is not
/// remembered: the next `get` tries again.
pub(crate) struct LazyConn {
    config: RedisConfig,
    conn: Mutex<Option<Conn>>,
}

impl LazyConn {
    pub(crate) fn new(config: RedisConfig) -> Self {
        Self {
            config,
            conn: Mutex::new(None),
        }
    }

    /// The connection, connecting first if needed (at most `connect_timeout_ms`). A failure is
    /// `Retryable`.
    pub(crate) async fn get(&self) -> Result<Conn, SinkError> {
        let mut guard = self.conn.lock().await;
        if let Some(conn) = guard.as_ref() {
            return Ok(conn.clone());
        }
        let limit = Duration::from_millis(self.config.connect_timeout_ms);
        let conn = tokio::time::timeout(limit, connect(&self.config))
            .await
            .map_err(|_| {
                SinkError::retryable(format!(
                    "redis connect timed out after {} ms",
                    self.config.connect_timeout_ms
                ))
            })??;
        *guard = Some(conn.clone());
        Ok(conn)
    }

    /// Forget the connection: the next [`Self::get`] connects anew. For a connection that
    /// failed in a way its own reconnecting may not mend (a `ConnectionManager` whose reconnect
    /// failed other than by I/O, a refused password say, keeps returning that error).
    pub(crate) async fn reset(&self) {
        *self.conn.lock().await = None;
    }
}

/// rustls cannot pick a crypto provider on its own when the build enables both `aws-lc-rs` and
/// `ring` (tests do, through testcontainers), and redis-rs builds its TLS config from the
/// process default. Install aws-lc-rs when none is installed, as the NATS sink does.
fn install_crypto_provider() {
    if rustls::crypto::CryptoProvider::get_default().is_none() {
        // Fails only when another thread installed one first, which is as good.
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    }
}

/// `e` as a `Retryable` error with URL credentials removed from its text.
pub(crate) fn connect_error(what: &str, e: &RedisError) -> SinkError {
    SinkError::retryable(format!("{what}: {}", redact_userinfo(&e.to_string())))
}

/// The contents of the TLS file `what`, checked as at build. Every failure is `Retryable` here:
/// the file was fine at build (or missing), so it is being replaced.
async fn read_pem(what: &str, want: Pem, path: &std::path::Path) -> Result<Vec<u8>, SinkError> {
    let p = path.to_owned();
    let contents = tokio::task::spawn_blocking(move || std::fs::read(p))
        .await
        .map_err(|e| SinkError::retryable(format!("redis tls {what}: {e}")))?
        .map_err(|e| SinkError::retryable(format!("redis tls {what} {}: {e}", path.display())))?;
    check_pem(what, want, &contents)
        .map_err(|m| SinkError::retryable(format!("redis {m} ({})", path.display())))?;
    Ok(contents)
}

/// What a PEM file of `field` must hold.
#[derive(Clone, Copy)]
enum Pem {
    Certificates,
    PrivateKey,
}

/// `Err` with the reason when `contents` (of `field`) does not hold what `want` asks for.
fn check_pem(field: &str, want: Pem, contents: &[u8]) -> Result<(), String> {
    use rustls::pki_types::pem::PemObject as _;
    use rustls::pki_types::{CertificateDer, PrivateKeyDer};
    match want {
        Pem::Certificates => {
            let certs: Result<Vec<_>, _> = CertificateDer::pem_slice_iter(contents).collect();
            match certs {
                Ok(certs) if !certs.is_empty() => Ok(()),
                Ok(_) => Err(format!("tls.{field} holds no PEM certificate")),
                Err(e) => Err(format!("tls.{field} is not valid PEM: {e}")),
            }
        }
        // The parser's error is left out: for a key file it could echo part of the key.
        Pem::PrivateKey => PrivateKeyDer::from_pem_slice(contents)
            .map(drop)
            .map_err(|_| format!("tls.{field} holds no usable PEM private key")),
    }
}

/// The TLS files of `tls` that exist: each must hold what it is for (certificates in `ca_file`
/// and `cert_file`, a private key in `key_file`), else `Fatal`, since rereading the same file
/// cannot help. A missing or unreadable file passes: a mount may appear later, and connecting
/// reports it as `Retryable`.
pub(crate) fn check_tls_files(tls: Option<&RedisTls>) -> Result<(), SinkError> {
    let Some(tls) = tls else { return Ok(()) };
    for (field, path, want) in [
        ("ca_file", &tls.ca_file, Pem::Certificates),
        ("cert_file", &tls.cert_file, Pem::Certificates),
        ("key_file", &tls.key_file, Pem::PrivateKey),
    ] {
        let Some(path) = path else { continue };
        let Ok(contents) = std::fs::read(path) else {
            continue;
        };
        check_pem(field, want, &contents).map_err(|m| {
            SinkError::fatal(format!("redis sink config: {m} ({})", path.display()))
        })?;
    }
    Ok(())
}

/// Certificates for redis-rs, or `None` when the config has no `tls` section.
async fn certificates(tls: Option<&RedisTls>) -> Result<Option<TlsCertificates>, SinkError> {
    let Some(tls) = tls else { return Ok(None) };
    let root_cert = match &tls.ca_file {
        Some(p) => Some(read_pem("ca_file", Pem::Certificates, p).await?),
        None => None,
    };
    let client_tls = match (&tls.cert_file, &tls.key_file) {
        (Some(cert), Some(key)) => Some(ClientTlsConfig {
            client_cert: read_pem("cert_file", Pem::Certificates, cert).await?,
            client_key: read_pem("key_file", Pem::PrivateKey, key).await?,
        }),
        _ => None,
    };
    Ok(Some(TlsCertificates {
        client_tls,
        root_cert,
    }))
}

/// The Cluster client's settings. `retries(0)`: redis-rs would otherwise retry a request inside
/// `query_async` (16 times with backoff, on `MOVED`, `ASK`, `TRYAGAIN`, I/O errors and lost
/// nodes), after walle checked the delivery fence, so a retry could append entries once the fence
/// is lost. With none, such an error is the pipeline's `Retryable` result; redis-rs still
/// refreshes its slot map, and the next delivery uses it.
fn cluster_builder(config: &RedisConfig, certs: Option<TlsCertificates>) -> ClusterClientBuilder {
    let mut builder = ClusterClientBuilder::new(config.urls().iter().map(String::as_str))
        .connection_timeout(Duration::from_millis(config.connect_timeout_ms))
        .response_timeout(Duration::from_millis(config.response_timeout_ms))
        .retries(0);
    if let Some(auth) = &config.auth {
        if let Some(user) = &auth.username {
            builder = builder.username(user);
        }
        builder = builder.password(&auth.password);
    }
    if let Some(certs) = certs {
        builder = builder.certs(certs);
    }
    builder
}

pub(crate) async fn connect(config: &RedisConfig) -> Result<Conn, SinkError> {
    // Unconditionally: it is idempotent, and a scheme check on the raw text would miss
    // `REDISS://`.
    install_crypto_provider();
    let certs = certificates(config.tls.as_ref()).await?;
    let connect_timeout = Duration::from_millis(config.connect_timeout_ms);
    let response_timeout = Duration::from_millis(config.response_timeout_ms);
    let redact = |e: RedisError| connect_error("redis connect", &e);

    if config.cluster {
        let client = cluster_builder(config, certs).build().map_err(redact)?;
        return client
            .get_async_connection()
            .await
            .map(Conn::Cluster)
            .map_err(redact);
    }

    let mut info = config.urls()[0]
        .as_str()
        .into_connection_info()
        .map_err(redact)?;
    if let Some(auth) = &config.auth {
        let mut settings: RedisConnectionInfo = info.redis_settings().clone();
        if let Some(user) = &auth.username {
            settings = settings.set_username(user);
        }
        info = info.set_redis_settings(settings.set_password(&auth.password));
    }
    let client = match certs {
        Some(certs) => Client::build_with_tls(info, certs),
        None => Client::open(info),
    }
    .map_err(redact)?;
    // One attempt per (re)connect, no retries inside redis-rs: its retries would hide the cause
    // (a refused password, say) behind `connect_timeout_ms`, and walle retries the changes
    // anyway. The manager never resends a pipeline (redis-rs 1.8.4 `send_packed_commands`
    // sends once and only starts a reconnect on failure), but a pipeline handed to it while a
    // reconnect is in progress waits for that reconnect (at most `connect_timeout_ms`) before it
    // goes out: the sink re-checks the fence immediately before handing it over, and that wait
    // is the window left.
    let manager_config = ConnectionManagerConfig::new()
        .set_connection_timeout(Some(connect_timeout))
        .set_response_timeout(Some(response_timeout))
        .set_number_of_retries(0);
    ConnectionManager::new_with_config(client, manager_config)
        .await
        .map(Conn::Standalone)
        .map_err(redact)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use walle_core::sink::ErrorClass;

    fn lazy(extra: serde_json::Value) -> LazyConn {
        let mut v = json!({"url": "redis://u:pw4321@127.0.0.1:1", "stream": "s", "connect_timeout_ms": 500});
        for (k, x) in extra.as_object().unwrap() {
            v[k] = x.clone();
        }
        LazyConn::new(RedisConfig::from_value(v).unwrap())
    }

    /// Building needs no network; an unreachable server is `Retryable`, never quoting the URL
    /// credentials, and the next `get` tries again.
    #[tokio::test]
    async fn unreachable_server_is_retryable_and_hides_credentials() {
        let l = lazy(json!({}));
        for _ in 0..2 {
            let Err(e) = l.get().await else {
                panic!("connected to port 1")
            };
            assert_eq!(e.class, ErrorClass::Retryable);
            assert!(!e.message.contains("pw4321"), "{}", e.message);
        }
    }

    #[tokio::test]
    async fn cluster_unreachable_is_retryable() {
        let l = lazy(json!({"cluster": true}));
        let Err(e) = l.get().await else {
            panic!("connected to port 1")
        };
        assert_eq!(e.class, ErrorClass::Retryable);
        assert!(!e.message.contains("pw4321"), "{}", e.message);
    }

    fn fixture(name: &str) -> std::path::PathBuf {
        std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../testkit/fixtures/nats/tls")
            .join(name)
    }

    /// A file of `contents` in the temp dir, unique to this process and `name`.
    fn temp_file(name: &str, contents: &[u8]) -> std::path::PathBuf {
        let p =
            std::env::temp_dir().join(format!("walle-sink-redis-{}-{name}", std::process::id()));
        std::fs::write(&p, contents).unwrap();
        p
    }

    fn tls(
        ca: Option<&std::path::Path>,
        pair: Option<(&std::path::Path, &std::path::Path)>,
    ) -> RedisTls {
        RedisTls {
            ca_file: ca.map(Into::into),
            cert_file: pair.map(|(c, _)| c.into()),
            key_file: pair.map(|(_, k)| k.into()),
        }
    }

    /// A TLS file that exists but holds no usable PEM is a permanent mistake: `Fatal` at build,
    /// naming the field. A missing file may still appear (a late mount), so it passes the build
    /// check and stays `Retryable` at connect.
    #[test]
    fn tls_file_contents_checked_at_build() {
        let empty = temp_file("empty.pem", b"");
        let garbage = temp_file("garbage.pem", b"-----BEGIN CERTIFICATE-----\nnot base64!\n");
        let ca = fixture("ca.pem");
        let cert = fixture("client.pem");
        let key = fixture("client.key");
        let missing = std::path::Path::new("/nonexistent/walle.pem");

        check_tls_files(None).unwrap();
        check_tls_files(Some(&tls(Some(&ca), Some((&cert, &key))))).unwrap();
        check_tls_files(Some(&tls(Some(missing), Some((missing, missing))))).unwrap();
        for (t, field) in [
            (tls(Some(&empty), None), "ca_file"),
            (tls(Some(&garbage), None), "ca_file"),
            (tls(Some(&key), None), "ca_file"),
            (tls(None, Some((&empty, &key))), "cert_file"),
            (tls(None, Some((&key, &key))), "cert_file"),
            (tls(None, Some((&cert, &empty))), "key_file"),
            (tls(None, Some((&cert, &cert))), "key_file"),
        ] {
            let e = check_tls_files(Some(&t)).unwrap_err();
            assert_eq!(e.class, ErrorClass::Fatal, "{t:?}");
            assert!(e.message.contains(field), "{t:?}: {}", e.message);
        }
        std::fs::remove_file(empty).unwrap();
        std::fs::remove_file(garbage).unwrap();
    }

    /// The Cluster client retries nothing inside a request (see [`cluster_builder`]).
    #[test]
    fn cluster_client_never_retries_a_request() {
        let config = RedisConfig::from_value(json!({
            "url": "redis://127.0.0.1:1", "cluster": true, "stream": "s"
        }))
        .unwrap();
        let client = cluster_builder(&config, None).build().unwrap();
        let shown = format!("{client:?}");
        assert!(shown.contains("number_of_retries: 0,"), "{shown}");
    }

    #[tokio::test]
    async fn unreadable_ca_file_is_retryable() {
        let l = lazy(json!({
            "url": "rediss://127.0.0.1:1",
            "tls": {"ca_file": "/nonexistent/ca.pem"},
        }));
        let Err(e) = l.get().await else {
            panic!("connected")
        };
        assert_eq!(e.class, ErrorClass::Retryable);
        assert!(e.message.contains("ca_file"), "{}", e.message);
    }
}
