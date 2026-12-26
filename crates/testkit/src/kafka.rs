//! A throwaway single-node Kafka broker (KRaft) in Docker for integration tests (feature `kafka`).
//!
//! The image is the JVM broker `apache/kafka:${WALLE_TEST_KAFKA:-4.3.2}`, not the GraalVM
//! `apache/kafka-native` image (which Apache labels experimental). On GitHub's amd64 runners
//! the native broker sometimes segfaults while starting, and its segfault handler then hangs
//! instead of exiting: no exit for the supervisor to see, no port, a 60 s wait that fails (CI run
//! 48264046988; reproduced in a restart soak on the runners, which logged "Segfault detected,
//! aborting process." with no exit after it). When that happens inside the image's setup step,
//! whose output the launch script captures, the log just stops at `===> Launching ...`. The native
//! image also cannot run the SASL server (its build lacks `Subject#doAs`/`callAs`). The host port
//! is picked before the container starts so the broker can advertise it; it stays the same across
//! [`restart`](KafkaContainer::restart).
//!
//! [`stop`](KafkaContainer::stop) and [`restart`](KafkaContainer::restart) stop and start the
//! broker *process* inside a container that keeps running (a small shell supervisor is the
//! container's command). Stopping the container instead releases its bridge IP, which another
//! container starting meanwhile takes (Docker hands out the lowest free address); Docker Desktop's
//! port forwarding can then route a reconnecting client of this broker's port to that other
//! container for a while. Two of these brokers are indistinguishable to a client (same node id
//! and cluster id, auto-created topics), so a producer would silently write to the wrong broker.
//! Restarting the process relies on the image's `/etc/kafka/docker/run` `exec`ing the broker, so
//! the pid the supervisor records is the broker's (true for the 4.3.2 JVM image; re-check
//! when `WALLE_TEST_KAFKA` names another version). The supervisor records every broker
//! exit, so a restart whose broker keeps exiting fails within seconds, and a wait that fails
//! panics with the exits, disk space and the container's last log lines.
//!
//! Every container carries the label [`LABEL`] with a value unique to the process and call; a
//! container whose start fails (Docker created it but could not start it, or it never became
//! ready) is removed with `docker rm -f` by that label.
//!
//! The broker is ready when it answers an `ApiVersions` request on its host port; testcontainers
//! only creates and starts the container (no log-line wait, whose timeout says nothing about
//! why). A start that does not finish within [`START_TIMEOUT`], or a broker that runs but never
//! answers within [`READY_TIMEOUT`], is described (state, exit code, time waited, last log lines),
//! removed and retried on a fresh port, up to [`ATTEMPTS`] in all, each retry logged with its
//! reason. A broker that keeps exiting fails the start at once: that is its configuration, not
//! chance.

use crate::supervised::{Spec, Supervised, Waiting};
use std::time::{Duration, Instant};

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use testcontainers::core::{IntoContainerPort, WaitFor};
use testcontainers::runners::AsyncRunner;
use testcontainers::{ContainerAsync, GenericImage, ImageExt};

/// How long the broker has to answer once its container runs.
const READY_TIMEOUT: Duration = Duration::from_secs(60);
/// How long testcontainers has to create and start the container (no readiness wait).
const START_TIMEOUT: Duration = Duration::from_secs(60);
/// Start attempts (each on a fresh host port) before giving up.
const ATTEMPTS: u32 = 3;

/// Label key on every broker container; the value is `<pid>-<n>`, unique per start.
pub const LABEL: &str = "walle.test.kafka";

/// While this file exists the supervisor does not (re)start the broker.
const DOWN_FILE: &str = "/tmp/walle-broker-down";
/// The supervisor writes the broker's pid here.
const PID_FILE: &str = "/tmp/walle-broker.pid";

/// The supervisor appends `<epoch-seconds> exit <code>` here each time the broker exits.
const EXITS_FILE: &str = "/tmp/walle-broker.exits";
/// How the shared supervision code reads and probes this broker.
static SPEC: Spec = Spec {
    noun: "kafka broker",
    container_name: "kafka",
    process: "broker",
    shell: "bash",
    exits_file: EXITS_FILE,
    files_cmd: "ls -l /tmp/walle-broker*",
    ready_timeout: READY_TIMEOUT,
    again: "restart",
    probe: api_versions,
};

/// The container's command: run the image's entrypoint script (`exec`s the broker, so its pid is
/// the broker's) and start it again whenever it exits, unless [`DOWN_FILE`] exists. Each exit is
/// appended to [`EXITS_FILE`]; a run that lived under 5 s is followed by a 1 s pause, so a broker
/// that cannot start does not relaunch in a tight loop (unless [`DOWN_FILE`] exists: a requested
/// stop does not delay the next start). POSIX shell plus `date +%s`, which the image has.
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

/// A running Kafka broker; the container is removed when dropped.
pub struct KafkaContainer {
    container: ContainerAsync<GenericImage>,
    port: u16,
    /// Keeps the cross-process lock on `port` until the container is gone.
    _lease: crate::ports::PortLease,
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
        let mut failures = Vec::new();
        for attempt in 1..=ATTEMPTS {
            let lease = crate::ports::free_port();
            let port = lease.port();
            match Self::try_start(sasl, env, lease).await {
                Ok(kafka) => return kafka,
                Err(reason) => {
                    eprintln!(
                        "walle-testkit: kafka on host port {port} \
                         (attempt {attempt}/{ATTEMPTS}): {reason}"
                    );
                    failures.push(format!("port {port}: {reason}"));
                }
            }
        }
        panic!(
            "start kafka: {ATTEMPTS} attempts failed:\n{}",
            failures.join("\n")
        );
    }

    /// One attempt on the leased host port. `Err` means this attempt failed in a way another
    /// may not (Docker could not bind the port, the start or the broker's first answer timed
    /// out); the container is removed and the reason carries its diagnostics. A broker that
    /// keeps exiting, or any other Docker error, panics.
    async fn try_start(
        sasl: Option<(&str, &str)>,
        env: &[(&str, &str)],
        lease: crate::ports::PortLease,
    ) -> Result<KafkaContainer, String> {
        let version = std::env::var("WALLE_TEST_KAFKA").unwrap_or_else(|_| "4.3.2".into());
        let port = lease.port();
        let label = crate::labelled::start_label();
        // The SASL listener is named `CLIENT`: the image's entrypoint insists on a JAAS file in
        // `KAFKA_OPTS` when an advertised listener *name* starts with `SASL_`, while the
        // per-listener `sasl.jaas.config` property below needs no file.
        let (listener, protocol) = if sasl.is_some() {
            ("CLIENT", "SASL_PLAINTEXT")
        } else {
            ("PLAINTEXT", "PLAINTEXT")
        };
        let image = "apache/kafka";
        let mut request = GenericImage::new(image, version.as_str())
            .with_wait_for(WaitFor::Nothing)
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
            .with_startup_timeout(START_TIMEOUT)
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
        let kafka = KafkaContainer {
            container,
            port,
            _lease: lease,
        };
        match kafka
            .supervised()
            .try_wait_until_answering(Waiting::Start)
            .await
        {
            Ok(()) => Ok(kafka),
            Err(failure) if failure.crash_loop => panic!("{}", failure.message),
            // Dropping `kafka` removes the container.
            Err(failure) => Err(failure.message),
        }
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
        self.supervised().sh(&stop_broker()).await;
    }

    /// Stop the broker if it runs, start it again on the same port, and wait until it answers.
    ///
    /// # Panics
    /// If Docker fails or the broker does not come back.
    pub async fn restart(&self) {
        let stopping = Instant::now();
        self.stop().await;
        let stop_took = stopping.elapsed();
        let supervised = self.supervised();
        let exits_before = supervised.exits().await.map(|exits| exits.lines().count());
        supervised.sh(&format!("rm -f {DOWN_FILE}")).await;
        supervised
            .wait_until_answering(Waiting::Again {
                exits_before,
                stop_took: Some(stop_took),
                event: "a restart",
            })
            .await;
    }

    /// Limits what the clients with `client_id` produce to `bytes_per_second`, or (`None`) lifts the
    /// limit. The broker takes a batch and then lets the client wait up to 11 s for the next, so
    /// a transaction of several batches stays open for seconds with records in it.
    ///
    /// # Panics
    /// If the broker does not take the setting.
    pub async fn limit_producer(&self, client_id: &str, bytes_per_second: Option<u32>) {
        let change = match bytes_per_second {
            Some(rate) => format!("--add-config producer_byte_rate={rate}"),
            None => "--delete-config producer_byte_rate".to_owned(),
        };
        // On the broker's own listener: the client one is advertised at the host's port.
        let script = format!(
            "/opt/kafka/bin/kafka-configs.sh --bootstrap-server localhost:9094 --alter \
             --entity-type clients --entity-name '{client_id}' {change}"
        );
        self.supervised().sh(&script).await;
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

    fn supervised(&self) -> Supervised<'_> {
        Supervised {
            spec: &SPEC,
            container: &self.container,
            port: self.port,
        }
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
