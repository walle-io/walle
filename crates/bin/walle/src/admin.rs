//! The internal admin listener: `GET /livez`, `GET /readyz` and `GET /metrics`.
//!
//! Only the long-running process binds it. Keep the port off public networks.

use std::net::SocketAddr;

use axum::Router;
use axum::extract::State;
use axum::http::{HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use walle_core::health::Readiness;
use walle_telemetry::MetricsEncoder;

#[derive(Debug, thiserror::Error)]
pub enum AdminError {
    #[error("cannot bind the admin listener on {addr}: {source}")]
    Bind {
        addr: SocketAddr,
        source: std::io::Error,
    },
}

/// What the routes serve.
#[derive(Clone)]
pub struct AdminState {
    pub readiness: Readiness,
    /// `Some` when `telemetry.prometheus` is on; `/metrics` is `404` otherwise.
    pub metrics: Option<MetricsEncoder>,
}

/// A bound listener; the server task starts with [`serve`].
#[derive(Debug)]
pub struct AdminBound {
    listener: TcpListener,
    addr: SocketAddr,
}

impl AdminBound {
    /// The bound address (resolves a port 0 request).
    pub fn addr(&self) -> SocketAddr {
        self.addr
    }
}

/// Binds eagerly so a busy port is a startup error that names the address.
pub async fn bind(addr: SocketAddr) -> Result<AdminBound, AdminError> {
    let bind_error = |source| AdminError::Bind { addr, source };
    let listener = TcpListener::bind(addr).await.map_err(bind_error)?;
    let addr = listener.local_addr().map_err(bind_error)?;
    Ok(AdminBound { listener, addr })
}

#[derive(Debug)]
pub struct AdminServer {
    addr: SocketAddr,
    shutdown: oneshot::Sender<()>,
    task: JoinHandle<()>,
}

impl AdminServer {
    pub fn addr(&self) -> SocketAddr {
        self.addr
    }

    /// Stops accepting and waits for in-flight requests.
    pub async fn stop(self) {
        let _ = self.shutdown.send(());
        let _ = self.task.await;
    }
}

pub fn serve(bound: AdminBound, state: AdminState) -> AdminServer {
    let app = Router::new()
        .route("/livez", get(livez))
        .route("/readyz", get(readyz))
        .route("/metrics", get(metrics))
        .with_state(state);
    let (shutdown, stopped) = oneshot::channel();
    let addr = bound.addr;
    let task = tokio::spawn(async move {
        let result = axum::serve(bound.listener, app)
            .with_graceful_shutdown(async {
                let _ = stopped.await;
            })
            .await;
        if let Err(error) = result {
            tracing::warn!(%error, "admin listener stopped");
        }
    });
    AdminServer {
        addr,
        shutdown,
        task,
    }
}

async fn livez() -> Response {
    ([(header::CONTENT_TYPE, "text/plain; charset=utf-8")], "ok").into_response()
}

async fn readyz(State(state): State<AdminState>) -> Response {
    let report = state.readiness.report();
    let status = if report.ready {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };
    match serde_json::to_vec(&report) {
        Ok(body) => (
            status,
            [(
                header::CONTENT_TYPE,
                HeaderValue::from_static("application/json"),
            )],
            body,
        )
            .into_response(),
        Err(error) => {
            tracing::warn!(%error, "readiness report encoding failed");
            StatusCode::INTERNAL_SERVER_ERROR.into_response()
        }
    }
}

async fn metrics(State(state): State<AdminState>) -> Response {
    let Some(encoder) = state.metrics else {
        return StatusCode::NOT_FOUND.into_response();
    };
    match encoder.encode() {
        Ok(body) => (
            [(
                header::CONTENT_TYPE,
                HeaderValue::from_static("text/plain; version=0.0.4; charset=utf-8"),
            )],
            body,
        )
            .into_response(),
        Err(error) => {
            tracing::warn!(%error, "prometheus encoding failed");
            StatusCode::INTERNAL_SERVER_ERROR.into_response()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use walle_telemetry::{Telemetry, TelemetryConfig};

    async fn start(metrics: Option<MetricsEncoder>) -> (AdminServer, Readiness, String) {
        let readiness = Readiness::new();
        let bound = bind("127.0.0.1:0".parse().unwrap()).await.unwrap();
        let server = serve(
            bound,
            AdminState {
                readiness: readiness.clone(),
                metrics,
            },
        );
        let base = format!("http://{}", server.addr());
        (server, readiness, base)
    }

    #[tokio::test]
    async fn livez_is_ok() {
        let (server, _readiness, base) = start(None).await;
        let response = reqwest::get(format!("{base}/livez")).await.unwrap();
        assert_eq!(response.status(), 200);
        assert_eq!(response.text().await.unwrap(), "ok");
        server.stop().await;
    }

    #[tokio::test]
    async fn readyz_503_until_ready_then_200() {
        let (server, readiness, base) = start(None).await;
        let flag = readiness.register("reader:main");
        readiness.set_started();
        let response = reqwest::get(format!("{base}/readyz")).await.unwrap();
        assert_eq!(response.status(), 503);
        assert_eq!(response.headers()["content-type"], "application/json");
        let body = response.text().await.unwrap();
        assert!(body.contains("\"ready\":false"), "{body}");
        assert!(body.contains("reader:main"), "{body}");

        flag.set(true);
        let response = reqwest::get(format!("{base}/readyz")).await.unwrap();
        assert_eq!(response.status(), 200);
        let body = response.text().await.unwrap();
        assert!(body.contains("\"ready\":true"), "{body}");
        server.stop().await;
    }

    /// A blocked instance stays ready (D8); the body says why its readers wait.
    #[tokio::test]
    async fn readyz_stays_200_while_blocked_and_names_the_block() {
        let (server, readiness, base) = start(None).await;
        readiness.register("reader:main").set(true);
        readiness.set_started();
        let (tx, gate) = walle_core::emit::AppendGate::channel();
        readiness.watch_blocked(gate);
        tx.send_replace(walle_core::emit::BlockMap::from([(
            "main".into(),
            walle_core::emit::Blocked {
                pipelines: vec!["orders".into()],
                reasons: vec![walle_core::retention::LimitKind::Bytes],
            },
        )]));
        let response = reqwest::get(format!("{base}/readyz")).await.unwrap();
        assert_eq!(response.status(), 200);
        let body: serde_json::Value = response.json().await.unwrap();
        assert_eq!(
            body["blocked"],
            serde_json::json!({ "main": { "pipelines": ["orders"], "reasons": ["bytes"] } }),
            "{body}"
        );
        tx.send_replace(walle_core::emit::BlockMap::new());
        let body: serde_json::Value = reqwest::get(format!("{base}/readyz"))
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(body["blocked"], serde_json::Value::Null, "{body}");
        server.stop().await;
    }

    /// Single mode: the body is exactly what it was before distributed mode (no `role_state`).
    #[tokio::test]
    async fn readyz_body_in_single_mode_has_no_role_state() {
        let (server, readiness, base) = start(None).await;
        readiness.register("reader:main").set(true);
        readiness.register("worker:p").set(true);
        readiness.set_started();
        let body: serde_json::Value = reqwest::get(format!("{base}/readyz"))
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(
            body,
            serde_json::json!({
                "ready": true,
                "starting": false,
                "shutting_down": false,
                "components": [
                    { "name": "reader:main", "ready": true },
                    { "name": "worker:p", "ready": true },
                ],
                "blocked": null,
            })
        );
        server.stop().await;
    }

    /// Distributed mode: a standby reader is ready (200) and each reader names its role.
    #[tokio::test]
    async fn readyz_names_reader_roles_and_a_standby_is_ready() {
        let (server, readiness, base) = start(None).await;
        readiness.register("reader:a").set_standby();
        let leader = readiness.register("reader:b");
        leader.set_leader();
        leader.set(true);
        readiness.register("worker:p").set(true);
        readiness.set_started();
        let response = reqwest::get(format!("{base}/readyz")).await.unwrap();
        assert_eq!(response.status(), 200);
        let body: serde_json::Value = response.json().await.unwrap();
        assert_eq!(
            body["components"],
            serde_json::json!([
                { "name": "reader:a", "ready": true, "role_state": "standby" },
                { "name": "reader:b", "ready": true, "role_state": "leader" },
                { "name": "worker:p", "ready": true },
            ])
        );
        server.stop().await;
    }

    #[tokio::test]
    async fn readyz_503_when_shutting_down() {
        let (server, readiness, base) = start(None).await;
        readiness.register("worker:p").set(true);
        readiness.set_started();
        assert_eq!(
            reqwest::get(format!("{base}/readyz"))
                .await
                .unwrap()
                .status(),
            200
        );
        readiness.set_shutting_down();
        let response = reqwest::get(format!("{base}/readyz")).await.unwrap();
        assert_eq!(response.status(), 503);
        let body = response.text().await.unwrap();
        assert!(body.contains("\"shutting_down\":true"), "{body}");
        server.stop().await;
    }

    #[tokio::test]
    async fn metrics_404_without_encoder() {
        let (server, _readiness, base) = start(None).await;
        let response = reqwest::get(format!("{base}/metrics")).await.unwrap();
        assert_eq!(response.status(), 404);
        server.stop().await;
    }

    #[tokio::test]
    async fn metrics_text_with_encoder() {
        let config: TelemetryConfig = serde_saphyr::from_str("prometheus: true").unwrap();
        let telemetry = Telemetry::start(Some(&config)).await.unwrap();
        let (server, _readiness, base) = start(telemetry.metrics_encoder()).await;
        let response = reqwest::get(format!("{base}/metrics")).await.unwrap();
        assert_eq!(response.status(), 200);
        assert_eq!(
            response.headers()["content-type"],
            "text/plain; version=0.0.4; charset=utf-8"
        );
        server.stop().await;
        telemetry.shutdown().await;
    }

    #[tokio::test]
    async fn unknown_path_404() {
        let (server, _readiness, base) = start(None).await;
        for path in ["/", "/healthz", "/api/v1/anything"] {
            let response = reqwest::get(format!("{base}{path}")).await.unwrap();
            assert_eq!(response.status(), 404, "{path}");
        }
        server.stop().await;
    }

    #[tokio::test]
    async fn bind_busy_port_names_address() {
        let first = bind("127.0.0.1:0".parse().unwrap()).await.unwrap();
        let error = bind(first.addr()).await.unwrap_err().to_string();
        assert!(error.contains(&first.addr().to_string()), "{error}");
        assert!(error.contains("admin"), "{error}");
    }
}
