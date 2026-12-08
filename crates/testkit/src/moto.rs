//! A throwaway moto server (an AWS SQS/SNS emulator) in Docker for integration tests (feature
//! `moto`).
//!
//! The image is `motoserver/moto:${WALLE_TEST_MOTO:-5.2.7}`; its server listens on 5000 and
//! keeps everything in memory. The host port is picked before the container starts. Moto does
//! not check credentials, but SDK clients need some: use [`ACCESS_KEY`](MotoContainer::ACCESS_KEY)
//! and [`SECRET_KEY`](MotoContainer::SECRET_KEY) with [`REGION`] against
//! [`endpoint`](MotoContainer::endpoint).
//!
//! The container carries the label [`LABEL`] with a value unique to the process and call; a
//! container whose start fails is removed with `docker rm -f` by that label. As for NATS
//! ([`crate::nats`]), the start is retried on a fresh port when Docker cannot bind the port or
//! the server does not answer in time, up to [`ATTEMPTS`] in all, and a failure carries what
//! Docker knows about the container. The server is ready when `GET /moto-api/` returns 200.

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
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
/// Container log lines carried by a failed start's report.
const LOG_TAIL: &str = "150";

/// Label key on every moto container; the value is `<pid>-<n>`, unique per start.
pub const LABEL: &str = "walle.test.moto";

/// The region every client uses against the container.
pub const REGION: &str = "us-east-1";

/// A running moto server; the container is removed when dropped.
pub struct MotoContainer {
    _container: ContainerAsync<GenericImage>,
    port: u16,
    /// Keeps the cross-process lock on `port` until the container is gone.
    _lease: crate::ports::PortLease,
}

impl MotoContainer {
    /// The access key to give a client (moto accepts any).
    pub const ACCESS_KEY: &'static str = "test";
    /// The secret key to give a client (moto accepts any).
    pub const SECRET_KEY: &'static str = "test";

    /// Start a server and wait until it answers.
    ///
    /// # Panics
    /// If Docker is unavailable or the server does not come up.
    pub async fn start() -> MotoContainer {
        let mut failures = Vec::new();
        for attempt in 1..=ATTEMPTS {
            let lease = crate::ports::free_port();
            let port = lease.port();
            match Self::try_start(lease).await {
                Ok(moto) => return moto,
                Err(reason) => {
                    eprintln!(
                        "walle-testkit: moto on host port {port} \
                         (attempt {attempt}/{ATTEMPTS}): {reason}"
                    );
                    failures.push(format!("port {port}: {reason}"));
                }
            }
        }
        panic!(
            "start moto: {ATTEMPTS} attempts failed:\n{}",
            failures.join("\n")
        );
    }

    /// One attempt on the leased host port. `Err` means this attempt failed in a way another
    /// may not (Docker could not bind the port, the start or the first answer timed out); the
    /// container is removed and the reason carries its state and logs. Any other Docker error
    /// panics.
    async fn try_start(lease: crate::ports::PortLease) -> Result<MotoContainer, String> {
        let version = std::env::var("WALLE_TEST_MOTO").unwrap_or_else(|_| "5.2.7".into());
        let port = lease.port();
        let label = crate::labelled::start_label();
        let starting = Instant::now();
        let container = match GenericImage::new("motoserver/moto", version.as_str())
            .with_wait_for(WaitFor::Nothing)
            .with_mapped_port(port, 5000.tcp())
            .with_startup_timeout(START_TIMEOUT)
            .with_label(LABEL, label.as_str())
            .start()
            .await
        {
            Ok(container) => container,
            Err(e) => {
                let reason = e.to_string();
                let state = crate::labelled::describe_labelled(LABEL, &label, LOG_TAIL);
                crate::labelled::remove_labelled(LABEL, &label);
                let report = format!(
                    "start moto:{version} failed after {:?}: {reason}\n{state}",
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
        let deadline = Instant::now() + READY_TIMEOUT;
        loop {
            let probed = tokio::task::spawn_blocking(move || ready(port))
                .await
                .expect("probe task");
            let Err(e) = probed else {
                return Ok(MotoContainer {
                    _container: container,
                    port,
                    _lease: lease,
                });
            };
            if Instant::now() >= deadline {
                let state = crate::labelled::describe_labelled(LABEL, &label, LOG_TAIL);
                drop(container);
                crate::labelled::remove_labelled(LABEL, &label);
                return Err(format!(
                    "moto on port {port} never answered within {READY_TIMEOUT:?}: {e}\n{state}"
                ));
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    /// `http://127.0.0.1:<port>`, the endpoint URL for an SQS or SNS client.
    pub fn endpoint(&self) -> String {
        format!("http://127.0.0.1:{}", self.port)
    }

    /// The host port of the server.
    pub fn port(&self) -> u16 {
        self.port
    }
}

/// `GET /moto-api/` answers 200.
fn ready(port: u16) -> Result<(), String> {
    let (status, body) = http(port, "GET", "/moto-api/", &[], "")?;
    if status == 200 {
        Ok(())
    } else {
        Err(format!("status {status}: {body}"))
    }
}

/// One HTTP/1.1 request to `127.0.0.1:port` (`Connection: close`), returning the status and body.
/// Blocking, with short timeouts. Headers are `(name, value)` pairs; a non-empty `body` is sent
/// as a form.
fn http(
    port: u16,
    method: &str,
    path: &str,
    headers: &[(&str, &str)],
    body: &str,
) -> Result<(u16, String), String> {
    const TIMEOUT: Duration = Duration::from_secs(5);
    let addr = SocketAddr::from(([127, 0, 0, 1], port));
    let io = || -> std::io::Result<String> {
        let mut stream = TcpStream::connect_timeout(&addr, TIMEOUT)?;
        stream.set_read_timeout(Some(TIMEOUT))?;
        stream.set_write_timeout(Some(TIMEOUT))?;
        let mut request =
            format!("{method} {path} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nConnection: close\r\n");
        for (name, value) in headers {
            request.push_str(&format!("{name}: {value}\r\n"));
        }
        if !body.is_empty() {
            request.push_str(&format!(
                "Content-Type: application/x-www-form-urlencoded\r\nContent-Length: {}\r\n",
                body.len()
            ));
        }
        request.push_str("\r\n");
        request.push_str(body);
        stream.write_all(request.as_bytes())?;
        let mut response = Vec::new();
        stream.read_to_end(&mut response)?;
        Ok(String::from_utf8_lossy(&response).into_owned())
    };
    let response = io().map_err(|e| e.to_string())?;
    let (head, body) = response.split_once("\r\n\r\n").unwrap_or((&response, ""));
    let status = head
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| format!("not an HTTP response: {head:?}"))?;
    Ok((status, body.to_owned()))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A query-protocol call to `service`; moto picks the service from the credential scope.
    fn post_query(
        moto: &MotoContainer,
        service: &str,
        action: &str,
        version: &str,
    ) -> (u16, String) {
        let auth = format!(
            "AWS4-HMAC-SHA256 Credential={}/20200101/{REGION}/{service}/aws4_request, \
             SignedHeaders=host, Signature=00",
            MotoContainer::ACCESS_KEY
        );
        http(
            moto.port(),
            "POST",
            "/",
            &[("Authorization", auth.as_str())],
            &format!("Action={action}&Version={version}"),
        )
        .expect("moto answers")
    }

    #[tokio::test]
    #[ignore = "needs docker"]
    async fn moto_answers_sqs_and_sns() {
        let moto = MotoContainer::start().await;
        assert!(moto.endpoint().starts_with("http://127.0.0.1:"));
        for (service, action, version) in [
            ("sqs", "ListQueues", "2012-11-05"),
            ("sns", "ListTopics", "2010-03-31"),
        ] {
            let (status, body) = post_query(&moto, service, action, version);
            assert_eq!(status, 200, "{action}: {body}");
        }
    }
}
