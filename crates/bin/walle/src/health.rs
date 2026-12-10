//! `walle health`: an HTTP probe of the admin listener, for container images without `curl`.

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::time::Duration;

use crate::config::AdminConfig;

#[derive(clap::Args, Debug, Clone, PartialEq, Eq)]
pub struct HealthArgs {
    /// Probe this URL instead of the configured admin listener (the config is not read).
    #[arg(long)]
    pub url: Option<String>,
    /// Probe `/livez` instead of `/readyz`.
    #[arg(long)]
    pub live: bool,
    /// Give up after this long.
    #[arg(long, default_value = "2s", value_parser = humantime::parse_duration)]
    pub timeout: Duration,
}

/// The URL to probe: `url` as given, else the admin listener from the config (an unspecified
/// listen IP becomes the loopback address of its family).
pub fn probe_url(admin: &AdminConfig, url: Option<&str>, live: bool) -> Result<String, String> {
    if let Some(url) = url {
        return Ok(url.to_owned());
    }
    if !admin.enabled {
        return Err("the admin listener is disabled (admin.enabled: false); pass --url".into());
    }
    let ip = match admin.listen.ip() {
        IpAddr::V4(ip) if ip.is_unspecified() => IpAddr::V4(Ipv4Addr::LOCALHOST),
        IpAddr::V6(ip) if ip.is_unspecified() => IpAddr::V6(Ipv6Addr::LOCALHOST),
        ip => ip,
    };
    let addr = SocketAddr::new(ip, admin.listen.port());
    let path = if live { "livez" } else { "readyz" };
    Ok(format!("http://{addr}/{path}"))
}

/// GETs `url`. `Ok` carries the 2xx status; anything else is an `Err` naming the cause (for a
/// non-2xx, the status and the first 200 bytes of the body).
pub async fn probe(url: &str, timeout: Duration) -> Result<u16, String> {
    let client = reqwest::Client::builder()
        .timeout(timeout)
        // The probe targets this container; a proxy from the environment must not see it.
        .no_proxy()
        .build()
        .map_err(|e| e.to_string())?;
    let response = client.get(url).send().await.map_err(|e| describe(&e))?;
    let status = response.status();
    if status.is_success() {
        return Ok(status.as_u16());
    }
    let body = response.bytes().await.map_err(|e| describe(&e))?;
    let body = String::from_utf8_lossy(&body[..body.len().min(200)]);
    Err(format!("{status}: {}", body.trim()))
}

fn describe(e: &reqwest::Error) -> String {
    if e.is_timeout() {
        "timed out".into()
    } else {
        use std::error::Error as _;
        let mut text = e.to_string();
        let mut source = e.source();
        while let Some(s) = source {
            text.push_str(": ");
            text.push_str(&s.to_string());
            source = s.source();
        }
        text
    }
}

/// Probes and writes the one result line (`ok 200 <url>` or `fail <reason>`); `false` on failure.
pub async fn run_health(
    admin: &AdminConfig,
    args: &HealthArgs,
    out: &mut impl std::io::Write,
) -> std::io::Result<bool> {
    let result = match probe_url(admin, args.url.as_deref(), args.live) {
        Ok(url) => probe(&url, args.timeout)
            .await
            .map(|status| format!("ok {status} {url}")),
        Err(e) => Err(e),
    };
    match result {
        Ok(line) => writeln!(out, "{line}").map(|()| true),
        Err(e) => writeln!(out, "fail {e}").map(|()| false),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::admin::{AdminState, bind, serve};
    use walle_core::health::Readiness;

    fn admin(listen: &str) -> AdminConfig {
        AdminConfig {
            enabled: true,
            listen: listen.parse().unwrap(),
        }
    }

    #[test]
    fn url_from_default_admin() {
        assert_eq!(
            probe_url(&AdminConfig::default(), None, false).unwrap(),
            "http://127.0.0.1:9464/readyz"
        );
    }

    #[test]
    fn url_from_listen_ipv6() {
        assert_eq!(
            probe_url(&admin("[::]:9000"), None, false).unwrap(),
            "http://[::1]:9000/readyz"
        );
        assert_eq!(
            probe_url(&admin("[2001:db8::1]:9000"), None, false).unwrap(),
            "http://[2001:db8::1]:9000/readyz"
        );
        assert_eq!(
            probe_url(&admin("10.0.0.5:9000"), None, false).unwrap(),
            "http://10.0.0.5:9000/readyz"
        );
    }

    #[test]
    fn explicit_url_wins() {
        let disabled = AdminConfig {
            enabled: false,
            ..AdminConfig::default()
        };
        assert_eq!(
            probe_url(&disabled, Some("http://x:1/y"), true).unwrap(),
            "http://x:1/y"
        );
    }

    #[test]
    fn live_uses_livez() {
        assert_eq!(
            probe_url(&AdminConfig::default(), None, true).unwrap(),
            "http://127.0.0.1:9464/livez"
        );
    }

    #[test]
    fn disabled_admin_without_url_errors() {
        let disabled = AdminConfig {
            enabled: false,
            ..AdminConfig::default()
        };
        assert_eq!(
            probe_url(&disabled, None, false).unwrap_err(),
            "the admin listener is disabled (admin.enabled: false); pass --url"
        );
    }

    async fn serve_with(readiness: Readiness) -> crate::admin::AdminServer {
        let bound = bind("127.0.0.1:0".parse().unwrap()).await.unwrap();
        serve(
            bound,
            AdminState {
                readiness,
                metrics: None,
            },
        )
    }

    #[tokio::test]
    async fn probe_ok_on_ready() {
        let readiness = Readiness::new();
        readiness.set_started();
        let server = serve_with(readiness).await;
        let url = format!("http://{}/readyz", server.addr());
        assert_eq!(probe(&url, Duration::from_secs(2)).await, Ok(200));
        server.stop().await;
    }

    #[tokio::test]
    async fn probe_fails_on_503() {
        let readiness = Readiness::new();
        readiness.set_started();
        let _flag = readiness.register("reader");
        let server = serve_with(readiness).await;
        let url = format!("http://{}/readyz", server.addr());
        let err = probe(&url, Duration::from_secs(2)).await.unwrap_err();
        assert!(err.contains("503"), "{err}");
        server.stop().await;
    }

    #[tokio::test]
    async fn probe_fails_on_refused() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        drop(listener);
        let err = probe(&format!("http://{addr}/readyz"), Duration::from_secs(2))
            .await
            .unwrap_err();
        assert!(!err.is_empty());
    }

    /// Body of the child process of `probe_ignores_proxy_env`; a no-op in a normal run.
    #[tokio::test]
    async fn proxy_child() {
        if std::env::var_os("WALLE_PROXY_CHILD").is_none() {
            return;
        }
        let readiness = Readiness::new();
        readiness.set_started();
        let server = serve_with(readiness).await;
        let url = format!("http://{}/readyz", server.addr());
        assert_eq!(probe(&url, Duration::from_secs(2)).await, Ok(200));
        server.stop().await;
    }

    #[test]
    fn probe_ignores_proxy_env() {
        // Re-runs `proxy_child` in a process whose proxy variables point at a dead port, so the
        // test needs no mutation of this process's environment. The child inherits this
        // process's descriptors until its exec: no lock drop-then-reacquire runs meanwhile.
        let spawning = crate::test_spawn::spawning();
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["health::tests::proxy_child", "--exact"])
            .env("WALLE_PROXY_CHILD", "1")
            .env("HTTP_PROXY", "http://127.0.0.1:1")
            .env("http_proxy", "http://127.0.0.1:1")
            .env("ALL_PROXY", "http://127.0.0.1:1")
            .env("all_proxy", "http://127.0.0.1:1")
            .output()
            .unwrap();
        drop(spawning);
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stdout)
        );
    }

    #[tokio::test]
    async fn probe_times_out_on_silent_server() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let _accept = tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok(conn) = listener.accept().await {
                held.push(conn);
            }
        });
        let started = std::time::Instant::now();
        let err = probe(&format!("http://{addr}/readyz"), Duration::from_millis(300))
            .await
            .unwrap_err();
        assert!(started.elapsed() < Duration::from_secs(1), "{err}");
    }
}
