//! A throwaway single-node NATS server with JetStream in Docker for integration tests (feature
//! `nats`).
//!
//! The image is `nats:${WALLE_TEST_NATS:-2.15.3-alpine}`. The server's configuration is written
//! into the container (`/etc/walle-nats.conf`); JetStream's store directory is `/data`. The host
//! port is picked before the container starts and stays the same across
//! [`restart`](NatsContainer::restart).
//!
//! [`stop`](NatsContainer::stop), [`start_again`](NatsContainer::start_again) and
//! [`restart`](NatsContainer::restart) stop and start the server *process* inside a container
//! that keeps running (a small shell supervisor is the container's command), for the reason given
//! in [`crate::kafka`]: stopping the container releases its bridge IP, which another container
//! can take, and Docker Desktop's port forwarding can then route a reconnecting client to the
//! wrong server. The store directory lives in the container, so it survives a process restart.
//! The supervisor records every server exit, so a restart whose server keeps exiting fails within
//! seconds, and a wait that fails panics with the exits, disk space and the container's last log
//! lines.
//!
//! Every container carries the label [`LABEL`] with a value unique to the process and call; a
//! container whose start fails is removed with `docker rm -f` by that label.
//!
//! The server is ready when it sends its `INFO` line on its host port; testcontainers only
//! creates and starts the container (no log-line wait, whose timeout says nothing about why). As
//! for Kafka ([`crate::kafka`]), a start that does not finish within [`START_TIMEOUT`], or a
//! server that runs but never answers within [`READY_TIMEOUT`], is described (state, exit code,
//! time waited, last log lines), removed and retried on a fresh port, up to [`ATTEMPTS`] in all,
//! each retry logged with its reason. A server that keeps exiting fails the start at once: that
//! is its configuration, not chance.
//!
//! The certificates and credentials under `fixtures/nats` are for tests only (see its README).

use crate::supervised::{Spec, Supervised, Waiting};
use std::io::{BufRead, BufReader};
use std::net::{SocketAddr, TcpStream};
use std::path::PathBuf;
use std::time::Duration;

use std::time::Instant;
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
pub const LABEL: &str = "walle.test.nats";

/// While this file exists the supervisor does not (re)start the server.
const DOWN_FILE: &str = "/tmp/walle-nats-down";
/// The supervisor writes the server's pid here.
const PID_FILE: &str = "/tmp/walle-nats.pid";
/// The supervisor appends `<epoch-seconds> exit <code>` here each time the server exits.
const EXITS_FILE: &str = "/tmp/walle-nats.exits";
/// How the shared supervision code reads and probes this server.
static SPEC: Spec = Spec {
    noun: "nats server",
    container_name: "nats",
    process: "server",
    shell: "sh",
    exits_file: EXITS_FILE,
    files_cmd: "ls -l /tmp/walle-nats* /data",
    ready_timeout: READY_TIMEOUT,
    again: "it was started again",
    probe: info_probe,
};

const CONF_PATH: &str = "/etc/walle-nats.conf";
const TLS_DIR: &str = "/etc/walle-nats-tls";

const OPERATOR_JWT: &str = include_str!("../fixtures/nats/operator/operator.jwt");
const SYS_JWT: &str = include_str!("../fixtures/nats/operator/sys.jwt");
const SYS_PUB: &str = include_str!("../fixtures/nats/operator/sys.pub");
const ACCOUNT_JWT: &str = include_str!("../fixtures/nats/operator/a.jwt");
const ACCOUNT_PUB: &str = include_str!("../fixtures/nats/operator/a.pub");
const USER_CREDS: &str = include_str!("../fixtures/nats/operator/u.creds");

/// How the server authenticates and encrypts. JetStream is on in every variant.
#[derive(Clone, Debug)]
pub enum NatsServerConfig {
    /// No authentication, no TLS.
    Plain,
    /// One `authorization.users` list holding a user with a password and a user with an NKey.
    Users {
        user: String,
        password: String,
        /// The NKey user's public key (`U...`); the caller holds the seed.
        nkey_public: String,
    },
    /// A shared token.
    Token(String),
    /// Operator mode with the committed fixtures: operator `walle-test`, the system account, and
    /// account `A` (JetStream enabled) with user `u`, whose credentials
    /// [`creds_file`](NatsContainer::creds_file) returns. The resolver is `MEMORY`, preloaded.
    Operator,
    /// TLS; with `mtls` the server also demands a client certificate signed by the CA.
    Tls { mtls: bool, material: TlsMaterial },
    /// No TLS; these raw server configuration lines are appended after `listen` and `jetstream`
    /// (for example `max_payload: 4KB`, or an `authorization` block with permissions).
    Custom(String),
}

/// PEM material for [`NatsServerConfig::Tls`].
#[derive(Clone, Debug)]
pub struct TlsMaterial {
    pub ca_pem: String,
    pub server_cert_pem: String,
    pub server_key_pem: String,
    pub client_cert_pem: String,
    pub client_key_pem: String,
}

/// Host paths of a TLS server's client-side files.
#[derive(Clone, Debug)]
pub struct TlsFiles {
    pub ca: PathBuf,
    pub cert: PathBuf,
    pub key: PathBuf,
}

/// Quote `s` as a server-config string.
fn q(s: &str) -> String {
    format!("\"{}\"", s.replace('\\', "\\\\").replace('"', "\\\""))
}

/// The server configuration file for `config`.
fn server_config(config: &NatsServerConfig) -> String {
    let mut conf = String::from("listen: 0.0.0.0:4222\njetstream {\n  store_dir: \"/data\"\n}\n");
    match config {
        NatsServerConfig::Plain => {}
        NatsServerConfig::Users {
            user,
            password,
            nkey_public,
        } => conf.push_str(&format!(
            "authorization {{\n  users: [\n    {{user: {}, password: {}}}\n    {{nkey: {}}}\n  ]\n}}\n",
            q(user),
            q(password),
            q(nkey_public)
        )),
        NatsServerConfig::Token(token) => {
            conf.push_str(&format!("authorization {{\n  token: {}\n}}\n", q(token)));
        }
        NatsServerConfig::Operator => {
            let (sys, account) = (SYS_PUB.trim(), ACCOUNT_PUB.trim());
            conf.push_str(&format!(
                "operator: {}\nsystem_account: {sys}\nresolver: MEMORY\nresolver_preload: {{\n  {sys}: {}\n  {account}: {}\n}}\n",
                q(OPERATOR_JWT.trim()),
                q(SYS_JWT.trim()),
                q(ACCOUNT_JWT.trim())
            ));
        }
        NatsServerConfig::Tls { mtls, .. } => conf.push_str(&format!(
            "tls {{\n  cert_file: \"{TLS_DIR}/server.pem\"\n  key_file: \"{TLS_DIR}/server.key\"\n  ca_file: \"{TLS_DIR}/ca.pem\"\n  verify: {mtls}\n  timeout: 5\n}}\n"
        )),
        NatsServerConfig::Custom(extra) => {
            conf.push_str(extra);
            conf.push('\n');
        }
    }
    conf
}

/// The container's command: run the server and start it again whenever it exits, unless
/// [`DOWN_FILE`] exists. Each exit is appended to [`EXITS_FILE`]; a run that lived under 5 s is
/// followed by a 1 s pause, so a server that cannot start does not relaunch in a tight loop
/// (unless [`DOWN_FILE`] exists: a requested stop does not delay the next start). POSIX shell
/// plus `date +%s`, which the alpine image has.
fn supervisor() -> String {
    format!(
        "trap 'kill -TERM \"$(cat {PID_FILE})\" 2>/dev/null; exit 0' TERM
mkdir -p /data
: > {EXITS_FILE}
while true; do
  if [ -e {DOWN_FILE} ]; then sleep 0.05; continue; fi
  started=$(date +%s)
  nats-server -c {CONF_PATH} &
  echo $! > {PID_FILE}
  wait $!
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

/// A running NATS server; the container (and the temp files) are removed when dropped.
pub struct NatsContainer {
    container: ContainerAsync<GenericImage>,
    port: u16,
    tls: bool,
    /// Host files of the client side; removed on drop.
    dir: Option<PathBuf>,
    tls_files: Option<TlsFiles>,
    creds_file: Option<PathBuf>,
    /// Keeps the cross-process lock on `port` until the container is gone.
    _lease: crate::ports::PortLease,
}

impl Drop for NatsContainer {
    fn drop(&mut self) {
        if let Some(dir) = &self.dir {
            let _ = std::fs::remove_dir_all(dir);
        }
    }
}

impl NatsContainer {
    /// Start a plain server with JetStream and wait until it answers.
    ///
    /// # Panics
    /// If Docker is unavailable or the server does not come up.
    pub async fn start() -> NatsContainer {
        Self::start_with(NatsServerConfig::Plain).await
    }

    /// Start a server configured by `config` and wait until it answers.
    ///
    /// # Panics
    /// If Docker is unavailable or the server does not come up.
    pub async fn start_with(config: NatsServerConfig) -> NatsContainer {
        let mut failures = Vec::new();
        for attempt in 1..=ATTEMPTS {
            let lease = crate::ports::free_port();
            let port = lease.port();
            match Self::try_start(&config, lease).await {
                Ok(nats) => return nats,
                Err(reason) => {
                    eprintln!(
                        "walle-testkit: nats on host port {port} \
                         (attempt {attempt}/{ATTEMPTS}): {reason}"
                    );
                    failures.push(format!("port {port}: {reason}"));
                }
            }
        }
        panic!(
            "start nats: {ATTEMPTS} attempts failed:\n{}",
            failures.join("\n")
        );
    }

    /// One attempt on the leased host port. `Err` means this attempt failed in a way another
    /// may not (Docker could not bind the port, the start or the server's first answer timed
    /// out); the container and its host files are removed and the reason carries its
    /// diagnostics. A server that keeps exiting, or any other Docker error, panics.
    async fn try_start(
        config: &NatsServerConfig,
        lease: crate::ports::PortLease,
    ) -> Result<NatsContainer, String> {
        let version = std::env::var("WALLE_TEST_NATS").unwrap_or_else(|_| "2.15.3-alpine".into());
        let port = lease.port();
        let label = crate::labelled::start_label();
        let mut request = GenericImage::new("nats", version.as_str())
            .with_entrypoint("sh")
            .with_wait_for(WaitFor::Nothing)
            .with_mapped_port(port, 4222.tcp())
            .with_startup_timeout(START_TIMEOUT)
            .with_cmd(["-c", supervisor().as_str()])
            .with_label(LABEL, label.as_str())
            .with_copy_to(CONF_PATH, server_config(config).into_bytes());

        let mut dir = None;
        let mut tls_files = None;
        let mut creds_file = None;
        let mut tls = false;
        let host_dir = || {
            let dir = std::env::temp_dir().join(format!("walle-nats-{label}"));
            std::fs::create_dir_all(&dir).expect("create nats fixture dir");
            dir
        };
        match config {
            NatsServerConfig::Tls { material, .. } => {
                tls = true;
                for (name, pem) in [
                    ("ca.pem", &material.ca_pem),
                    ("server.pem", &material.server_cert_pem),
                    ("server.key", &material.server_key_pem),
                ] {
                    request =
                        request.with_copy_to(format!("{TLS_DIR}/{name}"), pem.clone().into_bytes());
                }
                let d = host_dir();
                let write = |name: &str, pem: &str| {
                    let path = d.join(name);
                    std::fs::write(&path, pem).expect("write nats client file");
                    path
                };
                tls_files = Some(TlsFiles {
                    ca: write("ca.pem", &material.ca_pem),
                    cert: write("client.pem", &material.client_cert_pem),
                    key: write("client.key", &material.client_key_pem),
                });
                dir = Some(d);
            }
            NatsServerConfig::Operator => {
                let d = host_dir();
                let path = d.join("u.creds");
                std::fs::write(&path, USER_CREDS).expect("write nats creds");
                creds_file = Some(path);
                dir = Some(d);
            }
            _ => {}
        }
        let starting = Instant::now();
        let container = match request.start().await {
            Ok(container) => container,
            Err(e) => {
                let reason = e.to_string();
                let state =
                    crate::labelled::describe_labelled(LABEL, &label, crate::supervised::LOG_TAIL);
                crate::labelled::remove_labelled(LABEL, &label);
                if let Some(dir) = &dir {
                    let _ = std::fs::remove_dir_all(dir);
                }
                let report = format!(
                    "start nats:{version} failed after {:?}: {reason}\n{state}",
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
        let nats = NatsContainer {
            container,
            port,
            tls,
            dir,
            tls_files,
            creds_file,
            _lease: lease,
        };
        match nats
            .supervised()
            .try_wait_until_answering(Waiting::Start)
            .await
        {
            Ok(()) => Ok(nats),
            Err(failure) if failure.crash_loop => panic!("{}", failure.message),
            // Dropping `nats` removes the container and the host files.
            Err(failure) => Err(failure.message),
        }
    }

    /// `nats://127.0.0.1:<port>`, or `tls://127.0.0.1:<port>` for a TLS server.
    pub fn url(&self) -> String {
        let scheme = if self.tls { "tls" } else { "nats" };
        format!("{scheme}://127.0.0.1:{}", self.port)
    }

    /// The host port of the server, the same across restarts.
    pub fn port(&self) -> u16 {
        self.port
    }

    /// The client-side TLS files, for a TLS server.
    pub fn tls_files(&self) -> Option<TlsFiles> {
        self.tls_files.clone()
    }

    /// The credentials file of user `u`, for an [`Operator`](NatsServerConfig::Operator) server.
    pub fn creds_file(&self) -> Option<PathBuf> {
        self.creds_file.clone()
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

/// [`info_line`] as a readiness probe.
fn info_probe(port: u16) -> Result<(), String> {
    info_line(port).map(|_| ())
}

/// Connect to `127.0.0.1:port` and read the server's `INFO` line (sent before any handshake or
/// authentication). Blocking, with short timeouts.
fn info_line(port: u16) -> Result<String, String> {
    const TIMEOUT: Duration = Duration::from_secs(2);
    let addr = SocketAddr::from(([127, 0, 0, 1], port));
    let io = || -> std::io::Result<String> {
        let stream = TcpStream::connect_timeout(&addr, TIMEOUT)?;
        stream.set_read_timeout(Some(TIMEOUT))?;
        let mut line = String::new();
        BufReader::new(&stream).read_line(&mut line)?;
        Ok(line)
    };
    let line = io().map_err(|e| e.to_string())?;
    if line.starts_with("INFO ") {
        Ok(line)
    } else {
        Err(format!("not an INFO line: {line:?}"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    #[ignore = "needs docker"]
    async fn plain_server_reports_jetstream() {
        let nats = NatsContainer::start().await;
        let info = info_line(nats.port()).expect("INFO");
        assert!(info.contains("\"jetstream\":true"), "{info}");
    }

    #[tokio::test]
    #[ignore = "needs docker"]
    async fn start_reports_a_server_that_cannot_start() {
        use futures::FutureExt;
        use std::time::Instant;
        let started = Instant::now();
        // An unknown top-level key fails the configuration check: the server exits at launch and
        // the supervisor relaunches it.
        let outcome = std::panic::AssertUnwindSafe(NatsContainer::start_with(
            NatsServerConfig::Custom("walle_not_an_option: 1".into()),
        ))
        .catch_unwind()
        .await;
        let elapsed = started.elapsed();
        let payload = match outcome {
            Ok(_) => panic!("start of a server that cannot start returned"),
            Err(payload) => payload,
        };
        let message = payload
            .downcast_ref::<String>()
            .cloned()
            .or_else(|| payload.downcast_ref::<&str>().map(|s| (*s).to_owned()))
            .unwrap_or_default();
        assert!(
            elapsed < Duration::from_secs(30),
            "start panicked after {elapsed:?}: {message}"
        );
        assert!(message.contains("server exited"), "{message}");
        assert!(message.contains("exit 1"), "no exit status in: {message}");
        assert!(
            message.contains("--- waited"),
            "no time waited in: {message}"
        );
        assert!(
            message.contains("walle_not_an_option"),
            "no server output in: {message}"
        );
    }

    #[tokio::test]
    #[ignore = "needs docker"]
    async fn restart_keeps_port_and_store() {
        let nats = NatsContainer::start().await;
        let port = nats.port();
        nats.supervised()
            .sh("echo kept > /data/walle-restart-marker")
            .await;
        nats.restart().await;
        let kept = nats
            .supervised()
            .sh_output("cat /data/walle-restart-marker")
            .await
            .expect("store file after restart");
        assert_eq!(kept.trim(), "kept");
        assert_eq!(nats.port(), port);
        let info = info_line(port).expect("INFO after restart");
        assert!(info.contains("\"jetstream\":true"), "{info}");
    }

    #[tokio::test]
    #[ignore = "needs docker"]
    async fn tls_server_requires_tls() {
        let fixture = |name: &str| {
            std::fs::read_to_string(
                std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                    .join("fixtures/nats/tls")
                    .join(name),
            )
            .expect("tls fixture")
        };
        let nats = NatsContainer::start_with(NatsServerConfig::Tls {
            mtls: true,
            material: TlsMaterial {
                ca_pem: fixture("ca.pem"),
                server_cert_pem: fixture("server.pem"),
                server_key_pem: fixture("server.key"),
                client_cert_pem: fixture("client.pem"),
                client_key_pem: fixture("client.key"),
            },
        })
        .await;
        assert!(nats.url().starts_with("tls://127.0.0.1:"));
        let info = info_line(nats.port()).expect("INFO");
        assert!(info.contains("\"tls_required\":true"), "{info}");
        let files = nats.tls_files().expect("tls files");
        assert!(files.ca.is_file() && files.cert.is_file() && files.key.is_file());
    }
}
