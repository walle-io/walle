//! A throwaway single-node Redis-compatible server (Valkey by default) in Docker for
//! integration tests (feature `redis`).
//!
//! The image is `valkey/valkey:${WALLE_TEST_REDIS:-9.2.1-alpine}`. `WALLE_TEST_REDIS` holding a
//! `:` or a `/` is a full image reference instead (`redis:8.6-alpine`); a bare tag stays a
//! `valkey/valkey` tag. The supervisor runs `valkey-server` or `redis-server`, whichever the
//! image has. The server's
//! configuration is written into the container (`/etc/walle-redis.conf`), its data directory is
//! `/data`. The host port is picked before the container starts and stays the same across
//! [`restart`](RedisContainer::restart).
//!
//! [`stop`](RedisContainer::stop), [`start_again`](RedisContainer::start_again) and
//! [`restart`](RedisContainer::restart) stop and start the server *process* inside a container
//! that keeps running, for the reason given in [`crate::nats`] and [`crate::kafka`]; the shared
//! harness is [`crate::supervised`]. The data directory lives in the container, so it survives a
//! process restart (with [`RedisServerConfig::Aof`], the data does too).
//!
//! The server is ready when it answers a `PING` with a RESP reply (a TLS server: when it answers
//! a TLS ClientHello with a TLS record), so the probe needs no Redis or TLS client. Tests talk
//! to the server with [`command`], raw RESP over TCP, so the testkit has no Redis client
//! dependency.
//!
//! Every container carries the label [`LABEL`] with a value unique to the process and call;
//! start attempts, retries and diagnostics are as for NATS.
//!
//! The certificates under `fixtures/nats/tls` are for tests only (see its README); the TLS
//! server uses them as they are.

use crate::supervised::{Spec, Supervised, Waiting};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use testcontainers::core::{IntoContainerPort, WaitFor};
use testcontainers::runners::AsyncRunner;
use testcontainers::{ContainerAsync, GenericImage, ImageExt};

/// How long the server has to answer once its container runs.
const READY_TIMEOUT: Duration = Duration::from_secs(60);
/// How long testcontainers has to create and start the container (no readiness wait).
const START_TIMEOUT: Duration = Duration::from_secs(60);
/// Start attempts (each on a fresh host port) before giving up.
const ATTEMPTS: u32 = 3;

/// Label key on every server container; the value is `<pid>-<n>`, unique per start.
pub const LABEL: &str = "walle.test.redis";

/// While this file exists the supervisor does not (re)start the server.
const DOWN_FILE: &str = "/tmp/walle-redis-down";
/// The supervisor writes the server's pid here.
const PID_FILE: &str = "/tmp/walle-redis.pid";
/// The supervisor appends `<epoch-seconds> exit <code>` here each time the server exits.
const EXITS_FILE: &str = "/tmp/walle-redis.exits";
/// How the shared supervision code reads and probes this server.
static SPEC: Spec = Spec {
    noun: "redis server",
    container_name: "redis",
    process: "server",
    shell: "sh",
    exits_file: EXITS_FILE,
    files_cmd: "ls -l /tmp/walle-redis* /data",
    ready_timeout: READY_TIMEOUT,
    again: "it was started again",
    probe: ready_probe,
};

const CONF_PATH: &str = "/etc/walle-redis.conf";
const TLS_DIR: &str = "/etc/walle-redis-tls";
/// The port the server listens on in the container.
const CONTAINER_PORT: u16 = 6379;

const CA_PEM: &str = include_str!("../fixtures/nats/tls/ca.pem");
const SERVER_PEM: &str = include_str!("../fixtures/nats/tls/server.pem");
const SERVER_KEY: &str = include_str!("../fixtures/nats/tls/server.key");

/// How the server is configured.
#[derive(Clone)]
pub enum RedisServerConfig {
    /// No authentication, no TLS, no persistence.
    Plain,
    /// The `default` user is off; `user` with `password` may do what the ACL rule `allow` says
    /// (for example `~allowed:* +@all`). Neither may contain whitespace.
    Acl {
        user: String,
        password: String,
        allow: String,
    },
    /// TLS only (no plain port), with the committed fixtures; with `mtls` the server also
    /// demands a client certificate signed by the CA. The client side is
    /// [`RedisContainer::tls_files`].
    Tls { mtls: bool },
    /// `maxmemory` of `bytes` with `maxmemory-policy` `policy` (for example `noeviction`).
    MaxMemory { bytes: u64, policy: String },
    /// Append-only persistence, flushed every second and on a clean shutdown.
    Aof,
    /// One cluster node that owns all 16384 slots and announces `127.0.0.1:<host port>`, so a
    /// cluster client's redirects and topology point back at the host port.
    Cluster,
}

/// Like the derived `Debug`, but the ACL password is masked.
impl std::fmt::Debug for RedisServerConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Plain => f.write_str("Plain"),
            Self::Acl { user, allow, .. } => f
                .debug_struct("Acl")
                .field("user", user)
                .field("password", &"<redacted>")
                .field("allow", allow)
                .finish(),
            Self::Tls { mtls } => f.debug_struct("Tls").field("mtls", mtls).finish(),
            Self::MaxMemory { bytes, policy } => f
                .debug_struct("MaxMemory")
                .field("bytes", bytes)
                .field("policy", policy)
                .finish(),
            Self::Aof => f.write_str("Aof"),
            Self::Cluster => f.write_str("Cluster"),
        }
    }
}

/// Host paths of the TLS server's client-side files (the committed fixtures).
#[derive(Clone, Debug)]
pub struct TlsFiles {
    pub ca: PathBuf,
    pub cert: PathBuf,
    pub key: PathBuf,
}

/// The server configuration file for `config`, for a server reachable on host port `port`.
fn server_config(config: &RedisServerConfig, port: u16) -> String {
    let mut conf =
        format!("bind 0.0.0.0\nprotected-mode no\ndir /data\nsave \"\"\nport {CONTAINER_PORT}\n");
    match config {
        RedisServerConfig::Plain => {}
        RedisServerConfig::Acl {
            user,
            password,
            allow,
        } => conf.push_str(&format!(
            "user default off\nuser {user} on >{password} {allow}\n"
        )),
        RedisServerConfig::Tls { mtls } => conf.push_str(&format!(
            "port 0\ntls-port {CONTAINER_PORT}\ntls-cert-file {TLS_DIR}/server.pem\n\
             tls-key-file {TLS_DIR}/server.key\ntls-ca-cert-file {TLS_DIR}/ca.pem\n\
             tls-auth-clients {}\n",
            if *mtls { "yes" } else { "no" }
        )),
        RedisServerConfig::MaxMemory { bytes, policy } => {
            conf.push_str(&format!("maxmemory {bytes}\nmaxmemory-policy {policy}\n"));
        }
        RedisServerConfig::Aof => conf.push_str("appendonly yes\nappendfsync everysec\n"),
        RedisServerConfig::Cluster => conf.push_str(&format!(
            "cluster-enabled yes\ncluster-config-file /data/walle-nodes.conf\n\
             cluster-announce-ip 127.0.0.1\ncluster-announce-port {port}\n"
        )),
    }
    conf
}

/// The container's command: run the server and start it again whenever it exits, unless
/// [`DOWN_FILE`] exists. Each exit is appended to [`EXITS_FILE`]; a run that lived under 5 s is
/// followed by a 1 s pause, so a server that cannot start does not relaunch in a tight loop
/// (unless [`DOWN_FILE`] exists: a requested stop does not delay the next start). POSIX shell
/// plus `date +%s`, which the alpine image has. A cluster node gets all slots (once; the node
/// keeps them in its cluster file across restarts) by a helper that retries until the server
/// answers, then exits as soon as the slots are assigned (or already are), so it never undoes a
/// later `CLUSTER DELSLOTS`.
fn supervisor(config: &RedisServerConfig) -> String {
    let slots = if matches!(config, RedisServerConfig::Cluster) {
        String::from(
            "  (for _ in $(seq 200); do
    $cli cluster info 2>/dev/null | grep -q cluster_state:ok && exit 0
    $cli cluster addslotsrange 0 16383 >/dev/null 2>&1 && exit 0
    sleep 0.1
  done) &
",
        )
    } else {
        String::new()
    };
    format!(
        "trap 'kill -TERM \"$(cat {PID_FILE})\" 2>/dev/null; exit 0' TERM
bin=$(command -v valkey-server || command -v redis-server)
cli=$(command -v valkey-cli || command -v redis-cli)
: > {EXITS_FILE}
while true; do
  if [ -e {DOWN_FILE} ]; then sleep 0.05; continue; fi
  started=$(date +%s)
  $bin {CONF_PATH} &
  srv=$!
  echo $srv > {PID_FILE}
{slots}  wait $srv
  code=$?
  now=$(date +%s)
  echo \"$now exit $code\" >> {EXITS_FILE}
  if [ ! -e {DOWN_FILE} ] && [ $((now - started)) -lt 5 ]; then sleep 1; fi
done"
    )
}

/// Stop the server process (`SIGTERM`, a clean shutdown; `SIGKILL` after 30 s) and keep it down.
/// When it stopped a live server, it also waits (up to 2 s) for the supervisor to record that
/// exit, so a start's exit count starts after it.
fn stop_server() -> String {
    format!(
        "touch {DOWN_FILE}
pid=$(cat {PID_FILE})
kill -0 \"$pid\" 2>/dev/null || exit 0
before=$(wc -l < {EXITS_FILE})
logged() {{
  for _ in $(seq 40); do [ \"$(wc -l < {EXITS_FILE})\" -gt \"$before\" ] && return; sleep 0.05; done
}}
kill -TERM \"$pid\" 2>/dev/null
for _ in $(seq 600); do kill -0 \"$pid\" 2>/dev/null || {{ logged; exit 0; }}; sleep 0.05; done
kill -KILL \"$pid\"
for _ in $(seq 100); do kill -0 \"$pid\" 2>/dev/null || {{ logged; exit 0; }}; sleep 0.05; done
exit 1"
    )
}

/// The image name and tag for `WALLE_TEST_REDIS` (`value`): unset is the default Valkey tag, a
/// value without `:` and `/` is a `valkey/valkey` tag, anything else a full image reference
/// (`redis:8.6-alpine`, `registry.example/redis:8`; no tag means `latest`).
fn image_ref(value: Option<&str>) -> (String, String) {
    let value = value.map_or("9.2.1-alpine", str::trim);
    if !value.contains([':', '/']) {
        return ("valkey/valkey".into(), value.into());
    }
    // The tag follows the last `:` after the last `/` (a registry host may carry a port).
    let name_start = value.rfind('/').map_or(0, |i| i + 1);
    match value[name_start..].rfind(':') {
        Some(i) => (
            value[..name_start + i].into(),
            value[name_start + i + 1..].into(),
        ),
        None => (value.into(), "latest".into()),
    }
}

/// A running server; the container is removed when dropped.
pub struct RedisContainer {
    container: ContainerAsync<GenericImage>,
    port: u16,
    config: RedisServerConfig,
    /// Keeps the cross-process lock on `port` until the container is gone.
    _lease: crate::ports::PortLease,
}

impl RedisContainer {
    /// Start a plain server and wait until it answers.
    ///
    /// # Panics
    /// If Docker is unavailable or the server does not come up.
    pub async fn start() -> RedisContainer {
        Self::start_with(RedisServerConfig::Plain).await
    }

    /// Start a server configured by `config` and wait until it answers.
    ///
    /// # Panics
    /// If Docker is unavailable or the server does not come up.
    pub async fn start_with(config: RedisServerConfig) -> RedisContainer {
        let mut failures = Vec::new();
        for attempt in 1..=ATTEMPTS {
            let lease = crate::ports::free_port();
            let port = lease.port();
            match Self::try_start(&config, lease).await {
                Ok(redis) => return redis,
                Err(reason) => {
                    eprintln!(
                        "walle-testkit: redis on host port {port} \
                         (attempt {attempt}/{ATTEMPTS}): {reason}"
                    );
                    failures.push(format!("port {port}: {reason}"));
                }
            }
        }
        panic!(
            "start redis: {ATTEMPTS} attempts failed:\n{}",
            failures.join("\n")
        );
    }

    /// One attempt on the leased host port. `Err` means this attempt failed in a way another
    /// may not (Docker could not bind the port, the start or the server's first answer timed
    /// out); the container is removed and the reason carries its diagnostics. A server that
    /// keeps exiting, or any other Docker error, panics.
    async fn try_start(
        config: &RedisServerConfig,
        lease: crate::ports::PortLease,
    ) -> Result<RedisContainer, String> {
        let (image, version) = image_ref(std::env::var("WALLE_TEST_REDIS").ok().as_deref());
        let port = lease.port();
        let label = crate::labelled::start_label();
        let mut request = GenericImage::new(image.as_str(), version.as_str())
            .with_entrypoint("sh")
            .with_wait_for(WaitFor::Nothing)
            .with_mapped_port(port, CONTAINER_PORT.tcp())
            .with_startup_timeout(START_TIMEOUT)
            .with_cmd(["-c", supervisor(config).as_str()])
            .with_label(LABEL, label.as_str())
            .with_copy_to(CONF_PATH, server_config(config, port).into_bytes());
        if matches!(config, RedisServerConfig::Tls { .. }) {
            for (name, pem) in [
                ("ca.pem", CA_PEM),
                ("server.pem", SERVER_PEM),
                ("server.key", SERVER_KEY),
            ] {
                request =
                    request.with_copy_to(format!("{TLS_DIR}/{name}"), pem.as_bytes().to_vec());
            }
        }
        let starting = Instant::now();
        let container = match request.start().await {
            Ok(container) => container,
            Err(e) => {
                let reason = e.to_string();
                let state =
                    crate::labelled::describe_labelled(LABEL, &label, crate::supervised::LOG_TAIL);
                crate::labelled::remove_labelled(LABEL, &label);
                let report = format!(
                    "start {image}:{version} failed after {:?}: {reason}\n{state}",
                    starting.elapsed()
                );
                if reason.contains("address already in use")
                    || reason.contains("port is already allocated")
                    || matches!(
                        e,
                        testcontainers::TestcontainersError::WaitContainer(
                            testcontainers::core::error::WaitContainerError::StartupTimeout
                        )
                    )
                {
                    return Err(report);
                }
                panic!("{report}");
            }
        };
        let redis = RedisContainer {
            container,
            port,
            config: config.clone(),
            _lease: lease,
        };
        match redis
            .supervised()
            .try_wait_until_answering(Waiting::Start)
            .await
        {
            Ok(()) => {}
            Err(failure) if failure.crash_loop => panic!("{}", failure.message),
            Err(failure) => {
                drop(redis);
                crate::labelled::remove_labelled(LABEL, &label);
                return Err(failure.message);
            }
        }
        if let Err(e) = redis.wait_for_cluster().await {
            drop(redis);
            crate::labelled::remove_labelled(LABEL, &label);
            return Err(e);
        }
        Ok(redis)
    }

    /// For a [`Cluster`](RedisServerConfig::Cluster) node: wait until it owns the slots
    /// (`cluster_state:ok`), which the supervisor's helper assigns after the server answers.
    async fn wait_for_cluster(&self) -> Result<(), String> {
        if !matches!(self.config, RedisServerConfig::Cluster) {
            return Ok(());
        }
        let port = self.port;
        let deadline = Instant::now() + READY_TIMEOUT;
        loop {
            let info = tokio::task::spawn_blocking(move || command(port, &["CLUSTER", "INFO"]))
                .await
                .expect("cluster probe task");
            match info {
                Ok(info) if info.contains("cluster_state:ok") => return Ok(()),
                last if Instant::now() >= deadline => {
                    return Err(format!(
                        "redis cluster node on port {port} not cluster_state:ok within \
                         {READY_TIMEOUT:?}: {last:?}"
                    ));
                }
                _ => tokio::time::sleep(Duration::from_millis(100)).await,
            }
        }
    }

    /// `redis://127.0.0.1:<port>`, with the user and password for an
    /// [`Acl`](RedisServerConfig::Acl) server, or `rediss://127.0.0.1:<port>` for a TLS server.
    pub fn url(&self) -> String {
        match &self.config {
            RedisServerConfig::Acl { user, password, .. } => {
                format!("redis://{user}:{password}@127.0.0.1:{}", self.port)
            }
            RedisServerConfig::Tls { .. } => format!("rediss://127.0.0.1:{}", self.port),
            _ => format!("redis://127.0.0.1:{}", self.port),
        }
    }

    /// The host port of the server, the same across restarts.
    pub fn port(&self) -> u16 {
        self.port
    }

    /// The client-side TLS files for a [`Tls`](RedisServerConfig::Tls) server: the committed
    /// fixtures, in place.
    pub fn tls_files() -> TlsFiles {
        let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("fixtures/nats/tls");
        TlsFiles {
            ca: dir.join("ca.pem"),
            cert: dir.join("client.pem"),
            key: dir.join("client.key"),
        }
    }

    /// Stop the server process and return once it has exited; it stays down until
    /// [`start_again`](Self::start_again). The container, its IP and the port mapping are kept.
    ///
    /// # Panics
    /// If Docker fails to run the stop command in the container.
    pub async fn stop(&self) {
        self.supervised().sh(&stop_server()).await;
    }

    /// Start the server process again on the same port and wait until it answers.
    ///
    /// # Panics
    /// If Docker fails or the server does not come back.
    pub async fn start_again(&self) {
        let supervised = self.supervised();
        let exits_before = supervised.exits().await.map(|exits| exits.lines().count());
        supervised.sh(&format!("rm -f {DOWN_FILE}")).await;
        supervised
            .wait_until_answering(Waiting::Again {
                exits_before,
                stop_took: None,
                event: "a start again",
            })
            .await;
        if let Err(e) = self.wait_for_cluster().await {
            panic!("{e}");
        }
    }

    /// Stop the server if it runs, start it again on the same port, and wait until it answers.
    ///
    /// # Panics
    /// If Docker fails or the server does not come back.
    pub async fn restart(&self) {
        self.stop().await;
        self.start_again().await;
    }

    fn supervised(&self) -> Supervised<'_> {
        Supervised {
            spec: &SPEC,
            container: &self.container,
            port: self.port,
        }
    }
}

/// Whether the server answers on `port`: a RESP `+PONG` to `PING`, or `-NOAUTH` when the default
/// user is off (`-LOADING`, `-MASTERDOWN` and other errors are not ready), or, for a TLS server,
/// a TLS record in reply to a ClientHello. Blocking, with short timeouts. A proxy that accepts
/// the connection without a server behind it closes it without a reply, which is not an answer.
fn ready_probe(port: u16) -> Result<(), String> {
    if let Ok(reply) = ping_reply(port)
        && (reply.starts_with(b"+PONG") || reply.starts_with(b"-NOAUTH"))
    {
        return Ok(());
    }
    // Not a ready RESP server: maybe a TLS one, which closes a plain connection unanswered.
    match tls_hello_reply(port) {
        Ok(0x15 | 0x16) => Ok(()),
        Ok(other) => Err(format!("unexpected first byte {other:#04x}")),
        Err(e) => Err(e.to_string()),
    }
}

const PROBE_TIMEOUT: Duration = Duration::from_secs(2);

/// The first bytes of the reply to a plain `PING`.
fn ping_reply(port: u16) -> std::io::Result<Vec<u8>> {
    let addr = SocketAddr::from(([127, 0, 0, 1], port));
    let mut stream = TcpStream::connect_timeout(&addr, PROBE_TIMEOUT)?;
    stream.set_read_timeout(Some(PROBE_TIMEOUT))?;
    stream.set_write_timeout(Some(PROBE_TIMEOUT))?;
    stream.write_all(b"*1\r\n$4\r\nPING\r\n")?;
    let mut buf = [0u8; 64];
    let n = stream.read(&mut buf)?;
    if n == 0 {
        return Err(std::io::ErrorKind::UnexpectedEof.into());
    }
    Ok(buf[..n].to_vec())
}

/// The first byte of the reply to a TLS 1.2 ClientHello (ECDSA P-256, as the fixture certificate is): any server that
/// speaks TLS answers it with a ServerHello (0x16) or an alert (0x15).
fn tls_hello_reply(port: u16) -> std::io::Result<u8> {
    const CLIENT_HELLO: [u8; 70] = [
        0x16, 0x03, 0x01, 0x00, 0x41, // record: handshake, length 65
        0x01, 0x00, 0x00, 0x3d, // ClientHello, length 61
        0x03, 0x03, // TLS 1.2
        0x00, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a, 0x0b, 0x0c, 0x0d, 0x0e,
        0x0f, 0x10, 0x11, 0x12, 0x13, 0x14, 0x15, 0x16, 0x17, 0x18, 0x19, 0x1a, 0x1b, 0x1c, 0x1d,
        0x1e, 0x1f, // random
        0x00, // no session id
        0x00, 0x04, 0xc0, 0x2b, 0xc0, 0x2f, // cipher suites (ECDSA and RSA)
        0x01, 0x00, // compression: null
        0x00, 0x10, // extensions, 16 bytes
        0x00, 0x0a, 0x00, 0x04, 0x00, 0x02, 0x00, 0x17, // supported groups: secp256r1
        0x00, 0x0d, 0x00, 0x04, 0x00, 0x02, 0x04, 0x03, // signature algorithms: ecdsa_sha256
    ];
    let addr = SocketAddr::from(([127, 0, 0, 1], port));
    let mut stream = TcpStream::connect_timeout(&addr, PROBE_TIMEOUT)?;
    stream.set_read_timeout(Some(PROBE_TIMEOUT))?;
    stream.set_write_timeout(Some(PROBE_TIMEOUT))?;
    stream.write_all(&CLIENT_HELLO)?;
    let mut first = [0u8; 1];
    stream.read_exact(&mut first)?;
    Ok(first[0])
}

/// Send one command over a plain TCP connection to `127.0.0.1:port` (RESP) and return the reply
/// as text: a simple string, error or integer with its type byte (`+PONG`, `-ERR ...`, `:1`),
/// a bulk string without it, an array as its elements joined by newlines (nested the same way).
/// Blocking, with short timeouts; an `Err` is an I/O failure, not a Redis error reply.
pub fn command(port: u16, args: &[&str]) -> Result<String, String> {
    commands(port, &[args]).map(|mut replies| replies.remove(0))
}

/// Like [`command`], for several commands in order on one connection (for example `AUTH`, then a
/// command that needs it); one reply each.
pub fn commands(port: u16, commands: &[&[&str]]) -> Result<Vec<String>, String> {
    const TIMEOUT: Duration = Duration::from_secs(5);
    let addr = SocketAddr::from(([127, 0, 0, 1], port));
    let io = || -> std::io::Result<Vec<String>> {
        let stream = TcpStream::connect_timeout(&addr, TIMEOUT)?;
        stream.set_read_timeout(Some(TIMEOUT))?;
        stream.set_write_timeout(Some(TIMEOUT))?;
        let mut request = String::new();
        for args in commands {
            request.push_str(&format!("*{}\r\n", args.len()));
            for arg in *args {
                request.push_str(&format!("${}\r\n{arg}\r\n", arg.len()));
            }
        }
        (&stream).write_all(request.as_bytes())?;
        let mut reader = BufReader::new(&stream);
        commands.iter().map(|_| read_reply(&mut reader)).collect()
    };
    io().map_err(|e| e.to_string())
}

fn read_reply(reader: &mut impl BufRead) -> std::io::Result<String> {
    let bad = |what: &str| std::io::Error::new(std::io::ErrorKind::InvalidData, what.to_owned());
    let mut line = String::new();
    if reader.read_line(&mut line)? == 0 {
        return Err(std::io::ErrorKind::UnexpectedEof.into());
    }
    let line = line.trim_end_matches("\r\n");
    let (kind, rest) = line.split_at_checked(1).ok_or_else(|| bad("empty reply"))?;
    match kind {
        "+" | "-" | ":" => Ok(line.to_owned()),
        "$" | "=" => {
            let len: i64 = rest.parse().map_err(|_| bad("bulk length"))?;
            let Ok(len) = usize::try_from(len) else {
                return Ok("(nil)".to_owned());
            };
            let mut body = vec![0u8; len + 2];
            reader.read_exact(&mut body)?;
            body.truncate(len);
            Ok(String::from_utf8_lossy(&body).into_owned())
        }
        "*" => {
            let len: i64 = rest.parse().map_err(|_| bad("array length"))?;
            let mut items = Vec::new();
            for _ in 0..len.max(0) {
                items.push(read_reply(reader)?);
            }
            Ok(items.join("\n"))
        }
        _ => Err(bad("unknown reply type")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn image_ref_takes_a_valkey_tag_or_a_full_reference() {
        let r = |v: Option<&str>| image_ref(v);
        let pair = |a: &str, b: &str| (a.to_owned(), b.to_owned());
        assert_eq!(r(None), pair("valkey/valkey", "9.2.1-alpine"));
        assert_eq!(r(Some("8.1-alpine")), pair("valkey/valkey", "8.1-alpine"));
        assert_eq!(r(Some("redis:8.6-alpine")), pair("redis", "8.6-alpine"));
        assert_eq!(r(Some("redis")), pair("valkey/valkey", "redis"));
        assert_eq!(r(Some("valkey/valkey:9.1")), pair("valkey/valkey", "9.1"));
        assert_eq!(r(Some("library/redis")), pair("library/redis", "latest"));
        assert_eq!(
            r(Some("localhost:5000/redis:8")),
            pair("localhost:5000/redis", "8")
        );
        assert_eq!(
            r(Some("localhost:5000/redis")),
            pair("localhost:5000/redis", "latest")
        );
    }

    #[tokio::test]
    #[ignore = "needs docker"]
    async fn redis_plain_ping() {
        let redis = RedisContainer::start().await;
        assert_eq!(command(redis.port(), &["PING"]).unwrap(), "+PONG");
    }

    #[tokio::test]
    #[ignore = "needs docker"]
    async fn redis_restart_keeps_port_and_data() {
        let redis = RedisContainer::start_with(RedisServerConfig::Aof).await;
        let port = redis.port();
        command(port, &["XADD", "s", "*", "k", "v"]).unwrap();
        redis.restart().await;
        assert_eq!(redis.port(), port);
        assert_eq!(command(port, &["XLEN", "s"]).unwrap(), ":1");
    }

    #[tokio::test]
    #[ignore = "needs docker"]
    async fn redis_cluster_single_node_accepts_writes() {
        let redis = RedisContainer::start_with(RedisServerConfig::Cluster).await;
        let info = command(redis.port(), &["CLUSTER", "INFO"]).unwrap();
        assert!(info.contains("cluster_state:ok"), "{info}");
        assert_eq!(command(redis.port(), &["SET", "k", "v"]).unwrap(), "+OK");
    }

    /// The slot helper runs once: slots a test deletes stay deleted, and a restart (which waits
    /// on the server process, not on the helper) brings the node back with its slots.
    #[tokio::test]
    #[ignore = "needs docker"]
    async fn redis_cluster_slots_stay_deleted_and_restart_works() {
        let redis = RedisContainer::start_with(RedisServerConfig::Cluster).await;
        let port = redis.port();
        command(port, &["CLUSTER", "DELSLOTSRANGE", "0", "16383"]).unwrap();
        std::thread::sleep(Duration::from_millis(1500));
        let info = command(port, &["CLUSTER", "INFO"]).unwrap();
        assert!(info.contains("cluster_state:fail"), "{info}");
        command(port, &["CLUSTER", "ADDSLOTSRANGE", "0", "16383"]).unwrap();
        redis.restart().await;
        let info = command(port, &["CLUSTER", "INFO"]).unwrap();
        assert!(info.contains("cluster_state:ok"), "{info}");
    }

    #[tokio::test]
    #[ignore = "needs docker"]
    async fn redis_tls_only_server_answers_tls_and_not_plain() {
        // The full handshake with the fixtures is left to the sink tests.
        let redis = RedisContainer::start_with(RedisServerConfig::Tls { mtls: true }).await;
        assert!(redis.url().starts_with("rediss://127.0.0.1:"));
        // A plain command is not answered by a TLS-only server.
        assert!(command(redis.port(), &["PING"]).is_err());
        // A ClientHello gets a TLS handshake record back.
        assert_eq!(tls_hello_reply(redis.port()).unwrap(), 0x16);
        let files = RedisContainer::tls_files();
        assert!(files.ca.is_file() && files.cert.is_file() && files.key.is_file());
    }

    #[tokio::test]
    #[ignore = "needs docker"]
    async fn redis_acl_limits_the_user() {
        let config = RedisServerConfig::Acl {
            user: "walle".into(),
            password: "pw".into(),
            allow: "~allowed:* +@all".into(),
        };
        assert!(!format!("{config:?}").contains("pw\""));
        let redis = RedisContainer::start_with(config).await;
        let port = redis.port();
        assert!(command(port, &["PING"]).unwrap().starts_with("-NOAUTH"));
        assert!(redis.url().starts_with("redis://walle:pw@127.0.0.1:"));
        let replies = commands(
            port,
            &[
                &["AUTH", "walle", "pw"],
                &["SET", "allowed:k", "v"],
                &["SET", "other:k", "v"],
            ],
        )
        .unwrap();
        assert_eq!(replies[0], "+OK");
        assert_eq!(replies[1], "+OK");
        assert!(replies[2].starts_with("-NOPERM"), "{}", replies[2]);
    }

    #[tokio::test]
    #[ignore = "needs docker"]
    async fn redis_maxmemory_applies() {
        let redis = RedisContainer::start_with(RedisServerConfig::MaxMemory {
            bytes: 10_000_000,
            policy: "noeviction".into(),
        })
        .await;
        let policy = command(redis.port(), &["CONFIG", "GET", "maxmemory-policy"]).unwrap();
        assert_eq!(policy, "maxmemory-policy\nnoeviction");
        let memory = command(redis.port(), &["CONFIG", "GET", "maxmemory"]).unwrap();
        assert_eq!(memory, "maxmemory\n10000000");
    }
}
