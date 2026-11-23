//! The `GET /metrics` endpoint, served from the Prometheus registry fed by the OTel reader.

use std::net::SocketAddr;

use axum::Router;
use axum::extract::State;
use axum::http::{HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use prometheus::{Registry, TextEncoder};
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

use crate::TelemetryError;

/// A bound listener; the server task starts with [`serve`].
pub(crate) struct Bound {
    pub(crate) listener: TcpListener,
    pub(crate) addr: SocketAddr,
}

/// Binds eagerly so a busy port is a startup error that names the address.
pub(crate) async fn bind(addr: SocketAddr) -> Result<Bound, TelemetryError> {
    let listener = TcpListener::bind(addr)
        .await
        .map_err(|source| TelemetryError::PrometheusBind { addr, source })?;
    let addr = listener
        .local_addr()
        .map_err(|source| TelemetryError::PrometheusBind { addr, source })?;
    Ok(Bound { listener, addr })
}

pub(crate) struct Server {
    shutdown: oneshot::Sender<()>,
    task: JoinHandle<()>,
}

impl std::fmt::Debug for Server {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Server").finish_non_exhaustive()
    }
}

impl Server {
    /// Stops accepting and waits for in-flight scrapes.
    pub(crate) async fn stop(self) {
        let _ = self.shutdown.send(());
        let _ = self.task.await;
    }
}

pub(crate) fn serve(bound: Bound, registry: Registry) -> Server {
    let app = Router::new()
        .route("/metrics", get(metrics))
        .with_state(registry);
    let (shutdown, stopped) = oneshot::channel();
    let task = tokio::spawn(async move {
        let result = axum::serve(bound.listener, app)
            .with_graceful_shutdown(async {
                let _ = stopped.await;
            })
            .await;
        if let Err(error) = result {
            tracing::warn!(%error, "prometheus endpoint stopped");
        }
    });
    Server { shutdown, task }
}

async fn metrics(State(registry): State<Registry>) -> Response {
    match TextEncoder::new().encode_to_string(&registry.gather()) {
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
