//! A throwaway single-node Kafka broker (KRaft) in Docker for integration tests (feature `kafka`).
//!
//! The image is `apache/kafka-native:${WALLE_TEST_KAFKA:-4.3.2}`; the SASL broker uses the JVM
//! image `apache/kafka` of the same version, because the native image cannot run the SASL server
//! (its GraalVM build lacks `Subject#doAs`/`callAs`, so every `SaslAuthenticate` closes the
//! connection). The host port is picked before the container starts so the broker can advertise
//! it; it stays the same across [`restart`](KafkaContainer::restart).
//!
//! [`stop`](KafkaContainer::stop) and [`restart`](KafkaContainer::restart) stop and start the
//! broker *process* inside a container that keeps running (a small shell supervisor is the
//! container's command). Stopping the container instead releases its bridge IP, which another
//! container starting meanwhile takes (Docker hands out the lowest free address); Docker Desktop's
//! port forwarding can then route a reconnecting client of this broker's port to that other
//! container for a while. Two of these brokers are indistinguishable to a client (same node id
//! and cluster id, auto-created topics), so a producer would silently write to the wrong broker.
//! Restarting the process relies on the image's `/etc/kafka/docker/run` `exec`ing the broker, so
//! the pid the supervisor records is the broker's (true for the 4.3.2 native and JVM images;
//! re-check when `WALLE_TEST_KAFKA` names another version).
//!
//! Every container carries the label [`LABEL`] with a value unique to the process and call; a
//! container whose start fails (Docker created it but could not start it, or it never became
//! ready) is removed with `docker rm -f` by that label before the panic.

use std::time::{Duration, Instant};

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use testcontainers::core::wait::LogWaitStrategy;
use testcontainers::core::{CmdWaitFor, ExecCommand, IntoContainerPort, WaitFor};
use testcontainers::runners::AsyncRunner;
use testcontainers::{ContainerAsync, GenericImage, ImageExt};

const READY: &str = "Kafka Server started";
const READY_TIMEOUT: Duration = Duration::from_secs(60);

/// Label key on every broker container; the value is `<pid>-<n>`, unique per start.
pub const LABEL: &str = "walle.test.kafka";

/// While this file exists the supervisor does not (re)start the broker.
const DOWN_FILE: &str = "/tmp/walle-broker-down";
/// The supervisor writes the broker's pid here.
const PID_FILE: &str = "/tmp/walle-broker.pid";

/// The container's command: run the image's entrypoint script (`exec`s the broker, so its pid is
/// the broker's) and start it again whenever it exits, unless [`DOWN_FILE`] exists.
fn supervisor() -> String {
    format!(
        "trap 'kill -TERM \"$(cat {PID_FILE})\" 2>/dev/null; exit 0' TERM
while true; do
  if [ -e {DOWN_FILE} ]; then sleep 0.05; continue; fi
  /etc/kafka/docker/run &
  echo $! > {PID_FILE}
  wait $!
done"
    )
}

/// Stop the broker process (`SIGTERM`, a clean shutdown; `SIGKILL` after 30 s) and keep it down.
fn stop_broker() -> String {
    format!(
        "touch {DOWN_FILE}
pid=$(cat {PID_FILE})
kill -TERM \"$pid\" 2>/dev/null
for _ in $(seq 600); do kill -0 \"$pid\" 2>/dev/null || exit 0; sleep 0.05; done
kill -KILL \"$pid\"
for _ in $(seq 100); do kill -0 \"$pid\" 2>/dev/null || exit 0; sleep 0.05; done
exit 1"
    )
}

/// A running Kafka broker; the container is removed when dropped.
pub struct KafkaContainer {
    container: ContainerAsync<GenericImage>,
    port: u16,
}

impl KafkaContainer {
    /// Start a broker with a `PLAINTEXT` listener and wait until it answers requests.
    ///
    /// # Panics
    /// If Docker is unavailable or the broker does not come up.
    pub async fn start() -> KafkaContainer {
        Self::start_with(None, &[]).await
    }

    /// Like [`start`](Self::start), with container environment overrides applied after the
    /// defaults (for example `("KAFKA_AUTO_CREATE_TOPICS_ENABLE", "false")`).
    ///
    /// # Panics
    /// If Docker is unavailable or the broker does not come up.
    pub async fn start_with_env(env: &[(&str, &str)]) -> KafkaContainer {
        Self::start_with(None, env).await
    }

    /// Start a broker whose client listener is `SASL_PLAINTEXT` with mechanism `PLAIN`, accepting
    /// `user` / `password`.
    ///
    /// # Panics
    /// If Docker is unavailable or the broker does not come up.
    pub async fn start_sasl_plain(user: &str, password: &str) -> KafkaContainer {
        Self::start_with(Some((user, password)), &[]).await
    }

    async fn start_with(sasl: Option<(&str, &str)>, env: &[(&str, &str)]) -> KafkaContainer {
        let version = std::env::var("WALLE_TEST_KAFKA").unwrap_or_else(|_| "4.3.2".into());
        let port = free_port();
        let label = start_label();
        // The SASL listener is named `CLIENT`: the image's entrypoint insists on a JAAS file in
        // `KAFKA_OPTS` when an advertised listener *name* starts with `SASL_`, while the
        // per-listener `sasl.jaas.config` property below needs no file.
        let (listener, protocol) = if sasl.is_some() {
            ("CLIENT", "SASL_PLAINTEXT")
        } else {
            ("PLAINTEXT", "PLAINTEXT")
        };
        let image = if sasl.is_some() {
            "apache/kafka"
        } else {
            "apache/kafka-native"
        };
        let mut request = GenericImage::new(image, version.as_str())
            .with_wait_for(WaitFor::log(LogWaitStrategy::stdout(READY)))
            .with_mapped_port(port, 9092.tcp())
            .with_env_var("KAFKA_NODE_ID", "1")
            .with_env_var("KAFKA_PROCESS_ROLES", "broker,controller")
            .with_env_var("KAFKA_CONTROLLER_QUORUM_VOTERS", "1@localhost:9093")
            // The client listener advertises the host port, which does not exist inside the
            // container, so the broker talks to itself (transaction coordinator to partition
            // leader: produce verification, commit markers) on its own `BROKER` listener.
            .with_env_var(
                "KAFKA_LISTENERS",
                format!(
                    "{listener}://0.0.0.0:9092,CONTROLLER://0.0.0.0:9093,BROKER://0.0.0.0:9094"
                ),
            )
            .with_env_var(
                "KAFKA_ADVERTISED_LISTENERS",
                format!("{listener}://127.0.0.1:{port},BROKER://localhost:9094"),
            )
            .with_env_var("KAFKA_CONTROLLER_LISTENER_NAMES", "CONTROLLER")
            .with_env_var("KAFKA_INTER_BROKER_LISTENER_NAME", "BROKER")
            .with_env_var(
                "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP",
                format!("CONTROLLER:PLAINTEXT,BROKER:PLAINTEXT,{listener}:{protocol}"),
            )
            .with_env_var("KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR", "1")
            .with_env_var("KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR", "1")
            .with_env_var("KAFKA_TRANSACTION_STATE_LOG_MIN_ISR", "1")
            .with_env_var("KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS", "0")
            .with_env_var("KAFKA_NUM_PARTITIONS", "4")
            .with_env_var("KAFKA_AUTO_CREATE_TOPICS_ENABLE", "true")
            .with_startup_timeout(READY_TIMEOUT)
            .with_cmd(["bash", "-c", supervisor().as_str()])
            .with_label(LABEL, label.as_str());
        if let Some((user, password)) = sasl {
            request = request
                .with_env_var("KAFKA_SASL_ENABLED_MECHANISMS", "PLAIN")
                .with_env_var(
                    "KAFKA_LISTENER_NAME_CLIENT_PLAIN_SASL_JAAS_CONFIG",
                    format!(
                        "org.apache.kafka.common.security.plain.PlainLoginModule required \
                         username=\"{user}\" password=\"{password}\" user_{user}=\"{password}\";"
                    ),
                );
        }
        for (name, value) in env {
            request = request.with_env_var(*name, *value);
        }
        let container = match request.start().await {
            Ok(container) => container,
            Err(e) => {
                remove_labelled(&label);
                panic!("start {image}:{version}: {e}");
            }
        };
        let kafka = KafkaContainer { container, port };
        kafka.wait_until_answering().await;
        kafka
    }

    /// `127.0.0.1:<port>`, the broker's advertised client address.
    pub fn bootstrap(&self) -> String {
        format!("127.0.0.1:{}", self.port)
    }

    /// Stop the broker process and return once it has exited; it stays down until
    /// [`restart`](Self::restart). The container, its IP and the port mapping are kept.
    ///
    /// # Panics
    /// If Docker fails to run the stop command in the container.
    pub async fn stop(&self) {
        self.sh(&stop_broker()).await;
    }

    /// Stop the broker if it runs, start it again on the same port, and wait until it answers.
    ///
    /// # Panics
    /// If Docker fails or the broker does not come back.
    pub async fn restart(&self) {
        self.stop().await;
        self.sh(&format!("rm -f {DOWN_FILE}")).await;
        self.wait_until_answering().await;
    }

    /// The container's IP on the Docker bridge network.
    ///
    /// # Panics
    /// If Docker cannot inspect the container.
    pub async fn container_ip(&self) -> std::net::IpAddr {
        self.container
            .get_bridge_ip_address()
            .await
            .expect("kafka container ip")
    }

    /// Run `script` with `bash -c` in the container and wait for it to exit with code 0.
    async fn sh(&self, script: &str) {
        let mut exec = self
            .container
            .exec(
                ExecCommand::new(["bash", "-c", script])
                    .with_cmd_ready_condition(CmdWaitFor::exit()),
            )
            .await
            .unwrap_or_else(|e| panic!("exec in kafka container: {e}"));
        let code = exec.exit_code().await.expect("exec exit code");
        if code != Some(0) {
            let stderr = exec.stderr_to_vec().await.unwrap_or_default();
            panic!(
                "{script:?} in kafka container exited with {code:?}: {}",
                String::from_utf8_lossy(&stderr)
            );
        }
    }

    /// The log line comes before the listener is always reachable through the port mapping, so
    /// only an answered `ApiVersions` request proves clients can talk to the broker.
    async fn wait_until_answering(&self) {
        let deadline = Instant::now() + READY_TIMEOUT;
        loop {
            let port = self.port;
            let answered = tokio::task::spawn_blocking(move || api_versions(port))
                .await
                .expect("ApiVersions probe task");
            match answered {
                Ok(()) => return,
                Err(e) if Instant::now() >= deadline => {
                    panic!("kafka broker on port {} never answered: {e}", self.port)
                }
                Err(_) => tokio::time::sleep(Duration::from_millis(100)).await,
            }
        }
    }
}

/// A label value no other start in this process (or, by pid, another live process) uses.
fn start_label() -> String {
    use std::sync::atomic::{AtomicU32, Ordering};
    static NEXT: AtomicU32 = AtomicU32::new(0);
    format!(
        "{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    )
}

/// `docker rm -f` every container labelled [`LABEL`]`=label`: testcontainers leaves a container
/// behind when its start fails. Best effort; failures are reported, not raised, so the caller's
/// panic carries the original error.
fn remove_labelled(label: &str) {
    let filter = format!("label={LABEL}={label}");
    let ids = match std::process::Command::new("docker")
        .args(["ps", "-aq", "--filter", filter.as_str()])
        .output()
    {
        Ok(out) => String::from_utf8_lossy(&out.stdout).into_owned(),
        Err(e) => {
            eprintln!("walle-testkit: docker ps --filter {filter}: {e}");
            return;
        }
    };
    let ids: Vec<&str> = ids.split_whitespace().collect();
    if ids.is_empty() {
        return;
    }
    match std::process::Command::new("docker")
        .args(["rm", "-f"])
        .args(&ids)
        .output()
    {
        Ok(out) if out.status.success() => {}
        Ok(out) => eprintln!(
            "walle-testkit: docker rm -f {ids:?}: {}",
            String::from_utf8_lossy(&out.stderr)
        ),
        Err(e) => eprintln!("walle-testkit: docker rm -f {ids:?}: {e}"),
    }
}

/// A host port for a broker: never handed out twice by this process, below the ephemeral ranges
/// (Linux 32768+, macOS 49152+) so no client socket holds it as its local port, and bindable on
/// `0.0.0.0` (as Docker binds it) right now. An ephemeral port from `bind(:0)` was free when picked
/// but could be taken by an outgoing connection before Docker bound it ("address already in use").
///
/// A race remains: the check binds and releases the port, so another process (a concurrent cargo
/// invocation, which starts at a different offset but can wrap onto the same ports, or anything
/// else) can bind it before Docker does, and on macOS a listener with `SO_REUSEADDR` or
/// `SO_REUSEPORT` may let the check pass for a port that Docker then cannot bind. Such a start
/// fails loudly, and its container is removed (see [`remove_labelled`]).
fn free_port() -> u16 {
    use std::sync::atomic::{AtomicU32, Ordering};
    const FIRST: u32 = 20_000;
    const COUNT: u32 = 12_000;
    static NEXT: AtomicU32 = AtomicU32::new(0);
    // Different processes start at different offsets.
    let offset = std::process::id() % COUNT;
    for _ in 0..COUNT {
        let n = NEXT.fetch_add(1, Ordering::Relaxed);
        let port = u16::try_from(FIRST + (offset + n) % COUNT).expect("port fits u16");
        if std::net::TcpListener::bind(("0.0.0.0", port)).is_ok() {
            return port;
        }
    }
    panic!("no free port in {FIRST}..{}", FIRST + COUNT);
}

/// Send `ApiVersions` v0 and expect error code 0 (allowed before SASL authentication). Blocking,
/// with short timeouts.
fn api_versions(port: u16) -> Result<(), String> {
    const CLIENT_ID: &[u8] = b"walle-testkit";
    const CORRELATION_ID: i32 = 1;
    const TIMEOUT: Duration = Duration::from_secs(2);
    let addr = SocketAddr::from(([127, 0, 0, 1], port));
    let io = || -> std::io::Result<[u8; 10]> {
        let mut stream = TcpStream::connect_timeout(&addr, TIMEOUT)?;
        stream.set_read_timeout(Some(TIMEOUT))?;
        stream.set_write_timeout(Some(TIMEOUT))?;
        // Header v1: api_key 18, api_version 0, correlation id, client id (int16 length).
        let mut body = Vec::new();
        body.extend_from_slice(&18i16.to_be_bytes());
        body.extend_from_slice(&0i16.to_be_bytes());
        body.extend_from_slice(&CORRELATION_ID.to_be_bytes());
        body.extend_from_slice(&(CLIENT_ID.len() as i16).to_be_bytes());
        body.extend_from_slice(CLIENT_ID);
        let mut request = (body.len() as i32).to_be_bytes().to_vec();
        request.extend_from_slice(&body);
        stream.write_all(&request)?;
        // Response: size, correlation id, error code, ...
        let mut head = [0u8; 10];
        stream.read_exact(&mut head)?;
        Ok(head)
    };
    let head = io().map_err(|e| e.to_string())?;
    let correlation = i32::from_be_bytes([head[4], head[5], head[6], head[7]]);
    let error_code = i16::from_be_bytes([head[8], head[9]]);
    if correlation != CORRELATION_ID {
        return Err(format!("unexpected correlation id {correlation}"));
    }
    if error_code != 0 {
        return Err(format!("ApiVersions error code {error_code}"));
    }
    Ok(())
}
