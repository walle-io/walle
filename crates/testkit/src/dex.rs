//! A throwaway Dex identity provider in Docker for the OIDC tests (feature `dex`, D24).
//!
//! The image is [`IMAGE`], pinned by digest (other tasks copy this one constant). Dex runs with
//! in-memory storage, its password database holding the [`DexUser`]s given to [`start`] (their
//! bcrypt hashes are precomputed here), sessions on (`DEX_SESSIONS_ENABLED=true`, which turns on
//! `end_session_endpoint`), the approval screen skipped, and one static confidential client,
//! [`CLIENT_ID`] with [`CLIENT_SECRET`].
//!
//! The issuer must name the host port before Dex starts, so the port is picked here
//! ([`crate::ports::free_port`]) and mapped, not left to Docker; a start that cannot use it is
//! retried on another, at most [`ATTEMPTS`] times.

use std::time::Duration;

use testcontainers::core::{IntoContainerPort, WaitFor};
use testcontainers::runners::AsyncRunner;
use testcontainers::{ContainerAsync, GenericImage, ImageExt};

/// Dex v2.46.1, by the digest of its multi-platform index.
pub const IMAGE: &str = "ghcr.io/dexidp/dex:v2.46.1@sha256:65b72ca0f4b0bf6d4ada84ec21da8851782563404ac7b8f926923d27ceced9ab";

/// The static client walle signs in as.
pub const CLIENT_ID: &str = "walle";

/// The static client's secret. Test only.
pub const CLIENT_SECRET: &str = "walle-dex-test-secret";

/// The port Dex listens on inside the container.
const DEX_PORT: u16 = 5556;
/// Label key on every Dex container, with a value unique to the process and start attempt.
const LABEL: &str = "walle.test.dex";
/// Start attempts (each on a fresh host port) before giving up.
const ATTEMPTS: u32 = 3;

/// A user of Dex's password database.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DexUser {
    /// The login name on Dex's form, and the `email` claim.
    pub email: &'static str,
    pub password: &'static str,
    /// The `groups` claim (with the `groups` scope).
    pub groups: &'static [&'static str],
    /// The bcrypt hash of `password`, precomputed (cost 10).
    pub hash: &'static str,
}

/// `alice`, in `walle-operators`.
pub const ALICE: DexUser = DexUser {
    email: "alice@example.com",
    password: "alice-test-password",
    groups: &["walle-operators"],
    hash: "$2a$10$Z4Me9Py9aWC8ZRuy1U6qZekW26.OEdffleyayFDcGVKSkYMhW6CfC",
};

/// `bob`, in no group.
pub const BOB: DexUser = DexUser {
    email: "bob@example.com",
    password: "bob-test-password",
    groups: &[],
    hash: "$2a$10$1v744i7cMKcy0jBzXZl.SeNySRO.B9oWR2GmxEuRRY3Zp16txyZoe",
};

/// A running Dex; removed when dropped.
pub struct DexHandle {
    /// `http://127.0.0.1:<port>/dex`.
    pub issuer: String,
    pub container: ContainerAsync<GenericImage>,
    /// Keeps the cross-process lock on the host port until Dex is gone.
    _lease: crate::ports::PortLease,
}

/// Dex's config: `issuer`, the users, and the static client allowed to return to
/// `redirect_url`.
fn config(issuer: &str, redirect_url: &str, users: &[DexUser]) -> String {
    let mut text = format!(
        "issuer: {issuer}
storage:
  type: memory
web:
  http: 0.0.0.0:{DEX_PORT}
oauth2:
  skipApprovalScreen: true
  responseTypes: [code]
enablePasswordDB: true
staticClients:
  - id: {CLIENT_ID}
    name: walle
    secret: {CLIENT_SECRET}
    redirectURIs: ['{redirect_url}']
staticPasswords:
"
    );
    for user in users {
        let name = user.email.split('@').next().unwrap_or(user.email);
        let groups: Vec<String> = user.groups.iter().map(|g| format!("'{g}'")).collect();
        text.push_str(&format!(
            "  - email: '{}'\n    hash: '{}'\n    username: '{name}'\n    userID: '{name}-id'\n    \
             groups: [{}]\n",
            user.email,
            user.hash,
            groups.join(", ")
        ));
    }
    text
}

/// Starts Dex with `users`, its client allowed to return to `redirect_url`, and waits until it
/// answers discovery.
///
/// # Panics
/// If Docker is unavailable or Dex fails to start.
pub async fn start(redirect_url: &str, users: &[DexUser]) -> DexHandle {
    let mut failures = Vec::new();
    for attempt in 1..=ATTEMPTS {
        let lease = crate::ports::free_port();
        let port = lease.port();
        match try_start(lease, redirect_url, users).await {
            Ok(dex) => return dex,
            Err(reason) => {
                eprintln!(
                    "walle-testkit: dex on host port {port} (attempt {attempt}/{ATTEMPTS}): {reason}"
                );
                failures.push(format!("port {port}: {reason}"));
            }
        }
    }
    panic!(
        "start dex: {ATTEMPTS} attempts failed:\n{}",
        failures.join("\n")
    );
}

async fn try_start(
    lease: crate::ports::PortLease,
    redirect_url: &str,
    users: &[DexUser],
) -> Result<DexHandle, String> {
    let port = lease.port();
    let issuer = format!("http://127.0.0.1:{port}/dex");
    let (name, tag) = IMAGE.split_once(':').expect("IMAGE is name:tag@digest");
    let label = crate::labelled::start_label();
    let started = GenericImage::new(name, tag)
        .with_wait_for(WaitFor::message_on_either_std("listening on"))
        .with_mapped_port(port, DEX_PORT.tcp())
        .with_startup_timeout(Duration::from_secs(120))
        .with_label(LABEL, label.as_str())
        .with_env_var("DEX_SESSIONS_ENABLED", "true")
        .with_copy_to(
            "/etc/dex/walle.yaml",
            config(&issuer, redirect_url, users).into_bytes(),
        )
        .with_cmd(["dex", "serve", "/etc/dex/walle.yaml"])
        .start()
        .await;
    let container = match started {
        Ok(container) => container,
        Err(e) => {
            crate::labelled::remove_labelled(LABEL, &label);
            let reason = e.to_string();
            if reason.contains("address already in use")
                || reason.contains("port is already allocated")
            {
                return Err(format!("start failed: {reason}"));
            }
            panic!("start dex: {e}");
        }
    };
    let dex = DexHandle {
        issuer,
        container,
        _lease: lease,
    };
    wait_for_discovery(&dex.issuer).await?;
    Ok(dex)
}

/// Polls `<issuer>/.well-known/openid-configuration` until it answers with this issuer.
async fn wait_for_discovery(issuer: &str) -> Result<(), String> {
    let url = format!("{issuer}/.well-known/openid-configuration");
    let host = url
        .trim_start_matches("http://")
        .split('/')
        .next()
        .unwrap_or_default()
        .to_owned();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    let mut last = String::new();
    while tokio::time::Instant::now() < deadline {
        match get(&host, &url).await {
            Ok(body)
                if body
                    .split_whitespace()
                    .collect::<String>()
                    .contains(&format!("\"issuer\":\"{issuer}\"")) =>
            {
                return Ok(());
            }
            Ok(body) => {
                last = format!(
                    "unexpected discovery: {}",
                    body.chars().take(200).collect::<String>()
                )
            }
            Err(e) => last = e,
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    Err(format!("discovery never answered: {last}"))
}

/// A minimal HTTP/1.0 GET of `url` on `host`, returning the body (no client dependency here).
async fn get(host: &str, url: &str) -> Result<String, String> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let path = url
        .trim_start_matches("http://")
        .split_once('/')
        .map(|(_, p)| format!("/{p}"))
        .unwrap_or_else(|| "/".into());
    let exchange = async {
        let mut stream = tokio::net::TcpStream::connect(host).await?;
        stream
            .write_all(format!("GET {path} HTTP/1.0\r\nHost: {host}\r\n\r\n").as_bytes())
            .await?;
        let mut response = Vec::new();
        stream.read_to_end(&mut response).await?;
        Ok::<_, std::io::Error>(String::from_utf8_lossy(&response).into_owned())
    };
    let response = tokio::time::timeout(Duration::from_secs(5), exchange)
        .await
        .map_err(|_| "timed out".to_owned())?
        .map_err(|e| e.to_string())?;
    let (head, body) = response.split_once("\r\n\r\n").ok_or("no response body")?;
    if !head.starts_with("HTTP/1.1 200") && !head.starts_with("HTTP/1.0 200") {
        return Err(head.lines().next().unwrap_or_default().to_owned());
    }
    Ok(body.to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn image_is_pinned_by_digest() {
        let (name, rest) = IMAGE.split_once(':').unwrap();
        assert_eq!(name, "ghcr.io/dexidp/dex");
        let (tag, digest) = rest.split_once('@').unwrap();
        assert_eq!(tag, "v2.46.1");
        assert!(
            digest.starts_with("sha256:") && digest.len() == 71,
            "{digest}"
        );
    }

    #[test]
    fn config_lists_users_with_groups() {
        let text = config(
            "http://127.0.0.1:1/dex",
            "http://127.0.0.1:2/auth/callback",
            &[ALICE, BOB],
        );
        assert!(text.contains("email: 'alice@example.com'"), "{text}");
        assert!(text.contains("groups: ['walle-operators']"), "{text}");
        assert!(text.contains("groups: []"), "{text}");
        assert!(
            text.contains("redirectURIs: ['http://127.0.0.1:2/auth/callback']"),
            "{text}"
        );
    }
}
