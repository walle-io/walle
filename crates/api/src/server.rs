//! The API listener: bind eagerly, serve over plain HTTP or TLS, stop gracefully.

use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;

use axum_server::tls_rustls::RustlsConfig;
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use crate::config::{ApiConfig, TlsConfig};
use crate::state::ApiState;

/// How long a stop waits for in-flight requests, over plain HTTP and TLS alike. The TLS server
/// closes the connections left after it; the binary bounds [`ApiServer::stop`] by it too.
pub const STOP_TIMEOUT: Duration = Duration::from_secs(2);

#[derive(Debug, thiserror::Error)]
pub enum ApiServerError {
    #[error("cannot bind the api listener on {addr}: {source}")]
    Bind {
        addr: SocketAddr,
        source: std::io::Error,
    },
    #[error(
        "api.tls: cannot load cert_file {} and key_file {}: {source}",
        cert_file.display(),
        key_file.display()
    )]
    Tls {
        cert_file: PathBuf,
        key_file: PathBuf,
        source: std::io::Error,
    },
}

/// A bound listener; the server task starts with [`serve`].
pub struct ApiBound {
    listener: TcpListener,
    addr: SocketAddr,
    tls: Option<RustlsConfig>,
}

impl std::fmt::Debug for ApiBound {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ApiBound")
            .field("addr", &self.addr)
            .field("tls", &self.tls.is_some())
            .finish()
    }
}

impl ApiBound {
    /// The bound address (resolves a port 0 request).
    pub fn addr(&self) -> SocketAddr {
        self.addr
    }
}

/// Binds eagerly so a busy port is a startup error that names the address. Serves plain HTTP;
/// [`bind_config`] also loads `api.tls`.
pub async fn bind(addr: SocketAddr) -> Result<ApiBound, ApiServerError> {
    let bind_error = |source| ApiServerError::Bind { addr, source };
    let listener = TcpListener::bind(addr).await.map_err(bind_error)?;
    let addr = listener.local_addr().map_err(bind_error)?;
    Ok(ApiBound {
        listener,
        addr,
        tls: None,
    })
}

/// Binds `config.listen` like [`bind`], after loading `config.tls` when it is set, so a missing
/// or invalid certificate or key is a startup error that names the files.
pub async fn bind_config(config: &ApiConfig) -> Result<ApiBound, ApiServerError> {
    let tls = match &config.tls {
        Some(tls) => Some(load_tls(tls).await?),
        None => None,
    };
    let mut bound = bind(config.listen).await?;
    bound.tls = tls;
    Ok(bound)
}

/// Reads the PEM files once (no reload), with the aws-lc-rs provider as the process default
/// when no other is installed.
async fn load_tls(tls: &TlsConfig) -> Result<RustlsConfig, ApiServerError> {
    if rustls::crypto::CryptoProvider::get_default().is_none() {
        // Fails only when another thread installed one first, which is as good.
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    }
    RustlsConfig::from_pem_file(&tls.cert_file, &tls.key_file)
        .await
        .map_err(|source| ApiServerError::Tls {
            cert_file: tls.cert_file.clone(),
            key_file: tls.key_file.clone(),
            source,
        })
}

#[derive(Debug)]
pub struct ApiServer {
    addr: SocketAddr,
    shutdown: oneshot::Sender<()>,
    /// Ends the open live tail streams, which would otherwise keep the graceful shutdown
    /// waiting.
    streams: CancellationToken,
    task: JoinHandle<()>,
}

impl ApiServer {
    pub fn addr(&self) -> SocketAddr {
        self.addr
    }

    /// Ends the live tail streams, stops accepting and waits for in-flight requests.
    pub async fn stop(self) {
        self.streams.cancel();
        let _ = self.shutdown.send(());
        let _ = self.task.await;
    }
}

/// Serves the API on `bound` until [`ApiServer::stop`], over TLS when `bound` came from
/// [`bind_config`] with `api.tls` set. Handlers see the TCP peer as `ConnectInfo<SocketAddr>`.
pub fn serve(bound: ApiBound, state: ApiState) -> ApiServer {
    let meter = state.meter.clone();
    let sensitive_headers = state.sensitive_headers.clone();
    let streams = state.tail.shutdown_token();
    serve_app(
        bound,
        crate::trace::layers(crate::app::router(state), &meter, &sensitive_headers),
        streams,
    )
}

/// Serves `app` on `bound`, with the peer as `ConnectInfo<SocketAddr>`; [`ApiServer::stop`]
/// cancels `streams` first.
pub(crate) fn serve_app(
    bound: ApiBound,
    app: axum::Router,
    streams: CancellationToken,
) -> ApiServer {
    let (shutdown, stopped) = oneshot::channel::<()>();
    let ApiBound {
        listener,
        addr,
        tls,
    } = bound;
    let service = app.into_make_service_with_connect_info::<SocketAddr>();
    let task = tokio::spawn(async move {
        let result = match tls {
            None => {
                axum::serve(listener, service)
                    .with_graceful_shutdown(async {
                        let _ = stopped.await;
                    })
                    .await
            }
            Some(tls) => {
                let handle = axum_server::Handle::new();
                let stopper = handle.clone();
                tokio::spawn(async move {
                    let _ = stopped.await;
                    stopper.graceful_shutdown(Some(STOP_TIMEOUT));
                });
                match listener.into_std() {
                    Ok(listener) => match axum_server::from_tcp_rustls(listener, tls) {
                        Ok(server) => server.handle(handle).serve(service).await,
                        Err(error) => Err(error),
                    },
                    Err(error) => Err(error),
                }
            }
        };
        if let Err(error) = result {
            tracing::warn!(%error, "api listener stopped");
        }
    });
    ApiServer {
        addr,
        shutdown,
        streams,
        task,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn start() -> (ApiServer, String) {
        let bound = bind("127.0.0.1:0".parse().unwrap()).await.unwrap();
        let server = serve(bound, ApiState::for_tests());
        let base = format!("http://{}", server.addr());
        (server, base)
    }

    async fn problem(response: reqwest::Response) -> serde_json::Value {
        assert_eq!(
            response.headers()["content-type"],
            "application/problem+json"
        );
        response.json().await.unwrap()
    }

    #[tokio::test]
    async fn unknown_path_is_problem_404() {
        let (server, base) = start().await;
        for path in ["/api/v1/nope", "/api/v1/", "/api/v1"] {
            let response = reqwest::get(format!("{base}{path}")).await.unwrap();
            assert_eq!(response.status(), 404, "{path}");
            let request_id = response.headers()["x-request-id"]
                .to_str()
                .unwrap()
                .to_owned();
            let body = problem(response).await;
            assert_eq!(body["status"], 404, "{body}");
            assert_eq!(body["title"], "Not Found", "{body}");
            assert_eq!(body["request_id"], request_id.as_str(), "{body}");
        }
        server.stop().await;
    }

    #[tokio::test]
    async fn request_id_is_echoed() {
        let (server, base) = start().await;
        let client = reqwest::Client::new();
        let response = client
            .get(format!("{base}/api/v1/me"))
            .header("x-request-id", "client-id-42")
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 200);
        assert_eq!(response.headers()["x-request-id"], "client-id-42");

        for bad in ["x".repeat(65), "tab\there".to_owned()] {
            let response = client
                .get(format!("{base}/api/v1/nope"))
                .header("x-request-id", &bad)
                .send()
                .await
                .unwrap();
            let id = response.headers()["x-request-id"]
                .to_str()
                .unwrap()
                .to_owned();
            let parsed = uuid::Uuid::parse_str(&id).expect("a uuid replaces the bad id");
            assert_eq!(parsed.get_version_num(), 7);
            assert_eq!(problem(response).await["request_id"], id.as_str());
        }

        let response = reqwest::get(format!("{base}/api/v1/me")).await.unwrap();
        let id = response.headers()["x-request-id"].to_str().unwrap();
        assert_eq!(uuid::Uuid::parse_str(id).unwrap().get_version_num(), 7);
        server.stop().await;
    }

    #[tokio::test]
    async fn body_over_64k_is_413() {
        let (server, base) = start().await;
        let response = reqwest::Client::new()
            .post(format!("{base}/api/v1/me"))
            .header("content-type", "application/json")
            .body(vec![b' '; 64 * 1024 + 1])
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 413);
        assert_eq!(problem(response).await["status"], 413);
        server.stop().await;
    }

    #[tokio::test]
    async fn layer_errors_become_problems() {
        let (server, base) = start().await;
        // JSON, so the request guard lets it reach the router.
        let response = reqwest::Client::new()
            .post(format!("{base}/api/v1/me"))
            .header("content-type", "application/json")
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 405);
        assert_eq!(response.headers()["allow"], "GET,HEAD");
        assert!(response.headers().contains_key("x-request-id"));
        assert_eq!(problem(response).await["status"], 405);
        server.stop().await;
    }

    /// The shipped router on a fresh port, with the api section `yaml`.
    async fn start_with(yaml: &str) -> (ApiServer, String) {
        let config: ApiConfig = serde_saphyr::from_str(yaml).unwrap();
        config.validate().unwrap();
        let bound = bind_config(&config).await.unwrap();
        let server = serve(bound, ApiState::for_tests_with_config(&config));
        let base = format!("http://{}", server.addr());
        (server, base)
    }

    const CONSOLE: &str = "https://console.example";

    async fn preflight(base: &str, origin: &str) -> reqwest::Response {
        reqwest::Client::new()
            .request(reqwest::Method::OPTIONS, format!("{base}/api/v1/me"))
            .header("origin", origin)
            .header("access-control-request-method", "POST")
            .header(
                "access-control-request-headers",
                "authorization,content-type",
            )
            .send()
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn cors_off_by_default() {
        let (server, base) = start().await;
        let response = preflight(&base, CONSOLE).await;
        assert!(
            !response
                .headers()
                .contains_key("access-control-allow-origin"),
            "{:?}",
            response.headers()
        );
        server.stop().await;
    }

    #[tokio::test]
    async fn cors_allows_listed_origin_only() {
        let (_, hash) = crate::auth::tokens::generate("ci-bot").unwrap();
        let (server, base) = start_with(&format!(
            "listen: \"127.0.0.1:0\"
auth: {{ methods: [tokens], tokens: [{{ id: ci-bot, hash: \"{hash}\", role: viewer }}] }}
cors: {{ allowed_origins: [\"{CONSOLE}\"] }}"
        ))
        .await;

        // The preflight is answered without credentials and before the guard.
        let response = preflight(&base, CONSOLE).await;
        assert_eq!(response.status(), 200);
        let headers = response.headers();
        assert_eq!(headers["access-control-allow-origin"], CONSOLE);
        assert_eq!(headers["access-control-allow-methods"], "GET,POST");
        assert_eq!(
            headers["access-control-allow-headers"],
            "authorization,content-type"
        );
        assert_eq!(headers["access-control-max-age"], "600");
        assert!(!headers.contains_key("access-control-allow-credentials"));

        let response = preflight(&base, "https://evil.example").await;
        assert!(
            !response
                .headers()
                .contains_key("access-control-allow-origin"),
            "{:?}",
            response.headers()
        );

        // The actual request still needs credentials.
        let response = reqwest::Client::new()
            .get(format!("{base}/api/v1/me"))
            .header("origin", CONSOLE)
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 401);
        assert_eq!(response.headers()["access-control-allow-origin"], CONSOLE);
        server.stop().await;
    }

    /// Behind a proxy that rewrites `Host`, the own-origin check fails; a listed CORS origin
    /// passes the guard anyway.
    #[tokio::test]
    async fn listed_origin_passes_the_guard() {
        let (server, base) =
            start_with(&format!("cors: {{ allowed_origins: [\"{CONSOLE}\"] }}")).await;
        let post = |origin: &'static str| {
            reqwest::Client::new()
                .post(format!("{base}/api/v1/pipelines/nope/pause"))
                .header("content-type", "application/json")
                .header("origin", origin)
                .body("{}")
                .send()
        };
        // Past the guard: the pipeline does not exist.
        assert_eq!(post(CONSOLE).await.unwrap().status(), 404);
        assert_eq!(post("https://evil.example").await.unwrap().status(), 403);
        server.stop().await;
    }

    #[tokio::test]
    async fn json_body_rejections_are_400_problems() {
        let (server, base) = start().await;
        let client = reqwest::Client::new();
        for (path, body) in [
            ("/api/v1/pipelines/p/pause", r#"{"nope": "secret-value"}"#),
            ("/api/v1/pipelines/p/pause", r#"{"reason": 42}"#),
            ("/api/v1/pipelines/p/pause", r#"{"reason": "#),
            ("/api/v1/pipelines/p/resume", r#"{"nope": 1}"#),
            ("/api/v1/pipelines/p/dlq/retry", "not json secret-value"),
            ("/api/v1/pipelines/p/dlq/skip", r#"{"nope": 1}"#),
            ("/api/v1/pipelines/p/dlq/discard", r#"{"nope": 1}"#),
            ("/api/v1/backfills", r#"{"nope": "secret-value"}"#),
        ] {
            let response = client
                .post(format!("{base}{path}"))
                .header("content-type", "application/json")
                .body(body)
                .send()
                .await
                .unwrap();
            assert_eq!(response.status(), 400, "{path} {body}");
            let problem = problem(response).await;
            assert_eq!(problem["status"], 400, "{path} {body}: {problem}");
            let detail = problem["detail"].as_str().unwrap();
            assert!(detail.contains("request body"), "{path} {body}: {detail}");
            assert!(!detail.contains("secret-value"), "{path} {body}: {detail}");
            assert!(!detail.contains("nope"), "{path} {body}: {detail}");
        }
        server.stop().await;
    }

    #[tokio::test]
    async fn none_host_refusal_is_generic() {
        let (server, base) = start().await;
        let response = reqwest::Client::new()
            .get(format!("{base}/api/v1/me"))
            .header("host", "evil.example")
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 403);
        assert_eq!(problem(response).await["detail"], "Host not allowed");
        server.stop().await;
    }

    #[tokio::test]
    async fn bind_busy_port_names_address() {
        let first = bind("127.0.0.1:0".parse().unwrap()).await.unwrap();
        let error = bind(first.addr()).await.unwrap_err().to_string();
        assert!(error.contains(&first.addr().to_string()), "{error}");
        assert!(error.contains("api"), "{error}");
    }
}
