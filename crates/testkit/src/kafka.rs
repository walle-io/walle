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
//! re-check when `WALLE_TEST_KAFKA` names another version). The supervisor records every broker
//! exit, so a restart whose broker keeps exiting fails within seconds, and a wait that fails
//! panics with the exits, disk space and the container's last log lines.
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

/// The supervisor appends `<epoch-seconds> exit <code>` here each time the broker exits.
const EXITS_FILE: &str = "/tmp/walle-broker.exits";
/// After [`restart`](KafkaContainer::restart), this many broker exits while it is not answering
/// mean a crash loop: the wait fails at once instead of at [`READY_TIMEOUT`].
const CRASH_LOOP_EXITS: usize = 2;
/// How often the restart wait reads [`EXITS_FILE`] (each read is a `docker exec`).
const EXITS_POLL: Duration = Duration::from_millis(500);
/// Container log lines carried by a wait's panic message.
const LOG_TAIL: &str = "150";

/// The container's command: run the image's entrypoint script (`exec`s the broker, so its pid is
/// the broker's) and start it again whenever it exits, unless [`DOWN_FILE`] exists. Each exit is
/// appended to [`EXITS_FILE`]; a run that lived under 5 s is followed by a 1 s pause, so a broker
/// that cannot start does not relaunch in a tight loop (unless [`DOWN_FILE`] exists: a requested
/// stop does not delay the next start). POSIX shell plus `date +%s`, which both images have.
fn supervisor() -> String {
    format!(
        "trap 'kill -TERM \"$(cat {PID_FILE})\" 2>/dev/null; exit 0' TERM
: > {EXITS_FILE}
while true; do
  if [ -e {DOWN_FILE} ]; then sleep 0.05; continue; fi
  started=$(date +%s)
  /etc/kafka/docker/run &
  echo $! > {PID_FILE}
  wait $!
  code=$?
  now=$(date +%s)
  echo \"$now exit $code\" >> {EXITS_FILE}
  if [ ! -e {DOWN_FILE} ] && [ $((now - started)) -lt 5 ]; then sleep 1; fi
done"
    )
}

/// Stop the broker process (`SIGTERM`, a clean shutdown; `SIGKILL` after 30 s) and keep it down.
/// When it stopped a live broker, it also waits (up to 2 s) for the supervisor to record that
/// exit, so a restart's exit count starts after it.
fn stop_broker() -> String {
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

/// What a wait for the broker to answer follows; it shapes the checks and the panic message.
enum Waiting {
    /// The container's first start.
    Start,
    /// A [`restart`](KafkaContainer::restart).
    Restart {
        /// [`EXITS_FILE`]'s line count once the broker was stopped, or why it could not be read
        /// (then the wait does not look for a crash loop).
        exits_before: Result<usize, String>,
        /// How long stopping the broker took.
        stop_took: Duration,
    },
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
        let port = crate::ports::free_port();
        let label = crate::labelled::start_label();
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
                crate::labelled::remove_labelled(LABEL, &label);
                panic!("start {image}:{version}: {e}");
            }
        };
        let kafka = KafkaContainer { container, port };
        kafka.wait_until_answering(Waiting::Start).await;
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
        let stopping = Instant::now();
        self.stop().await;
        let stop_took = stopping.elapsed();
        let exits_before = self.exits().await.map(|exits| exits.lines().count());
        self.sh(&format!("rm -f {DOWN_FILE}")).await;
        self.wait_until_answering(Waiting::Restart {
            exits_before,
            stop_took,
        })
        .await;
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

    /// Run `script` with `bash -c` in the container and return its stdout; best effort, for
    /// diagnostics (an error describes what failed instead).
    async fn sh_output(&self, script: &str) -> Result<String, String> {
        let mut exec = self
            .container
            .exec(
                ExecCommand::new(["bash", "-c", script])
                    .with_cmd_ready_condition(CmdWaitFor::exit()),
            )
            .await
            .map_err(|e| format!("exec {script:?}: {e}"))?;
        let stdout = exec.stdout_to_vec().await.unwrap_or_default();
        let stderr = exec.stderr_to_vec().await.unwrap_or_default();
        let mut out = String::from_utf8_lossy(&stdout).into_owned();
        out.push_str(&String::from_utf8_lossy(&stderr));
        match exec.exit_code().await {
            Ok(Some(0)) => Ok(out),
            code => Err(format!("{script:?} exited with {code:?}: {out}")),
        }
    }

    /// [`EXITS_FILE`]'s contents.
    async fn exits(&self) -> Result<String, String> {
        self.sh_output(&format!("cat {EXITS_FILE}")).await
    }

    /// The log line comes before the listener is always reachable through the port mapping, so
    /// only an answered `ApiVersions` request proves clients can talk to the broker. After a
    /// restart, [`CRASH_LOOP_EXITS`] broker exits end the wait at once; that check needs a readable
    /// exit count before the restart and now, so it is skipped without the first and for a poll
    /// that cannot read the second. Every panic carries [`diagnostics`](Self::diagnostics).
    async fn wait_until_answering(&self, waiting: Waiting) {
        let started = Instant::now();
        let deadline = started + READY_TIMEOUT;
        let mut exits_read = started;
        loop {
            let port = self.port;
            let answered = tokio::task::spawn_blocking(move || api_versions(port))
                .await
                .expect("ApiVersions probe task");
            let Err(e) = answered else { return };
            if Instant::now() >= deadline {
                let diagnostics = self.diagnostics(started, &waiting).await;
                panic!(
                    "kafka broker on port {port} never answered within {READY_TIMEOUT:?}: {e}\n{diagnostics}"
                );
            }
            if let Waiting::Restart {
                exits_before: Ok(before),
                ..
            } = &waiting
                && exits_read.elapsed() >= EXITS_POLL
            {
                exits_read = Instant::now();
                // An unreadable count is unknown, not zero: this poll cannot tell.
                let since = self
                    .exits()
                    .await
                    .ok()
                    .map(|exits| exits.lines().count().saturating_sub(*before));
                if let Some(since) = since
                    && since >= CRASH_LOOP_EXITS
                {
                    let diagnostics = self.diagnostics(started, &waiting).await;
                    panic!(
                        "kafka broker on port {port} not answering ({e}): broker exited {since} \
                         times since restart\n{diagnostics}"
                    );
                }
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    /// Why a wait is failing, as far as can be found out (each part best effort): how long it
    /// waited (and, after a restart, how long the stop took), the supervisor's exit records, its
    /// files, free disk space, and the container's last log lines.
    async fn diagnostics(&self, started: Instant, waiting: &Waiting) -> String {
        let mut out = format!("--- waited {:?}", started.elapsed());
        if let Waiting::Restart {
            exits_before,
            stop_took,
        } = waiting
        {
            let before = match exits_before {
                Ok(before) => format!("{before} exits before it"),
                Err(e) => format!("exits baseline unreadable: {e}; no crash-loop check"),
            };
            out.push_str(&format!(
                " after a restart (stop took {stop_took:?}; {before})"
            ));
        }
        let checks = [
            (
                "exits (<epoch-seconds> exit <code>)",
                format!("cat {EXITS_FILE}"),
            ),
            ("files", "ls -l /tmp/walle-broker*".to_owned()),
            ("disk", "df -h / /tmp".to_owned()),
        ];
        for (title, script) in checks {
            let found = self.sh_output(&script).await.unwrap_or_else(|e| e);
            out.push_str(&format!("\n--- {title}:\n{}", found.trim_end()));
        }
        let id = self.container.id().to_owned();
        let logs = tokio::task::spawn_blocking(move || {
            match std::process::Command::new("docker")
                .args(["logs", "--timestamps", "--tail", LOG_TAIL, id.as_str()])
                .output()
            {
                // Docker returns the two streams apart; the timestamps order lines across them.
                Ok(o) => format!(
                    "--- stdout:\n{}\n--- stderr:\n{}",
                    String::from_utf8_lossy(&o.stdout).trim_end(),
                    String::from_utf8_lossy(&o.stderr).trim_end()
                ),
                Err(e) => format!("docker logs {id}: {e}"),
            }
        })
        .await
        .unwrap_or_else(|e| format!("docker logs task: {e}"));
        out.push_str(&format!(
            "\n--- last {LOG_TAIL} container log lines per stream (timestamped):\n{}",
            logs.trim_end()
        ));
        out
    }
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
