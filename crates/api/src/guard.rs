//! Browser protections that run before authentication (D4).
//!
//! A web page in the operator's browser can reach a loopback API: a cross-site form POST, or DNS
//! rebinding a page's own name to `127.0.0.1`. So:
//! - with auth `none`, the `Host` must be `localhost`, `127.0.0.1` or `[::1]` (any port), which a
//!   rebound name is not
//! - in every mode, an unsafe method must send `Content-Type: application/json`, which a form
//!   cannot and which forces a CORS preflight, and an `Origin`, when present, must be the request's
//!   own or an allowed CORS origin
//!
//! The request's own origin is a literal match: the `Origin` must equal `http://` or `https://`
//! followed by the `Host` header, ignoring ASCII case. Nothing is derived from the listener or
//! from forwarded headers. Behind a proxy that rewrites `Host`, a browser's own origin therefore
//! does not match; list it in `api.cors.allowed_origins`, which this guard also accepts.
//!
//! The guard wraps the whole app (`crate::app::router`): the API, `/auth` and the web UI. A CORS
//! preflight (`OPTIONS`) is a safe method, so it passes the guard unless the auth mode `none` refuses
//! its `Host`; the CORS layer, inside it, answers it without credentials.

use std::sync::Arc;

use axum::extract::{Request, State};
use axum::http::{HeaderMap, Method, header};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};

use crate::config::{ApiConfig, AuthMethod};
use crate::error::ApiError;

/// What the guard checks.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GuardConfig {
    /// Refuse a `Host` that is not loopback; on with auth `none`.
    pub loopback_host_only: bool,
    /// Origins other than the request's own that may send unsafe requests:
    /// `api.cors.allowed_origins`.
    pub allowed_origins: Vec<String>,
}

impl GuardConfig {
    pub fn from_config(config: &ApiConfig) -> Self {
        Self {
            loopback_host_only: config.auth.methods == [AuthMethod::None],
            allowed_origins: config
                .cors
                .allowed_origins
                .iter()
                .filter_map(|origin| origin.to_str().ok().map(str::to_owned))
                .collect(),
        }
    }
}

/// Middleware: refuses a non-loopback `Host` in `none` mode (`403`), an unsafe method without a
/// JSON body type (`415`) and an unsafe method from a foreign `Origin` (`403`).
pub async fn request_guard(
    State(config): State<Arc<GuardConfig>>,
    request: Request,
    next: Next,
) -> Response {
    match check(&config, request.method(), request.headers()) {
        Ok(()) => next.run(request).await,
        Err(error) => error.into_response(),
    }
}

fn check(config: &GuardConfig, method: &Method, headers: &HeaderMap) -> Result<(), ApiError> {
    let host = headers
        .get(header::HOST)
        .and_then(|v| v.to_str().ok())
        .unwrap_or_default();
    if config.loopback_host_only && !is_loopback_host(host) {
        // Generic: the caller is not authenticated, so the detail does not name the auth mode.
        return Err(ApiError::Forbidden("Host not allowed".into()));
    }
    if is_safe(method) {
        return Ok(());
    }
    let is_json = headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.split(';').next())
        .is_some_and(|essence| essence.trim().eq_ignore_ascii_case("application/json"));
    if !is_json {
        return Err(ApiError::UnsupportedMediaType);
    }
    if let Some(origin) = headers.get(header::ORIGIN) {
        let origin = origin.to_str().unwrap_or_default();
        // A literal `scheme://Host` match; see the module docs.
        let own = ["http://", "https://"].iter().any(|scheme| {
            origin
                .strip_prefix(scheme)
                .is_some_and(|rest| !host.is_empty() && rest.eq_ignore_ascii_case(host))
        });
        let allowed = config
            .allowed_origins
            .iter()
            .any(|allowed| allowed.eq_ignore_ascii_case(origin));
        if !own && !allowed {
            return Err(ApiError::Forbidden(
                "the Origin is neither this API's nor an allowed CORS origin".into(),
            ));
        }
    }
    Ok(())
}

/// GET, HEAD, OPTIONS and TRACE.
pub(crate) fn is_safe(method: &Method) -> bool {
    matches!(
        *method,
        Method::GET | Method::HEAD | Method::OPTIONS | Method::TRACE
    )
}

/// `localhost`, `127.0.0.1` or `[::1]`, each with an optional numeric port.
fn is_loopback_host(host: &str) -> bool {
    // `port` is empty or `:` and the port.
    let (name, port) = match host.strip_prefix('[') {
        Some(rest) => match rest.find(']') {
            Some(end) => host.split_at(end + 2),
            None => return false,
        },
        None => host.split_at(host.find(':').unwrap_or(host.len())),
    };
    let port_ok = match port.strip_prefix(':') {
        Some(digits) => !digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit()),
        None => port.is_empty(),
    };
    port_ok
        && ["localhost", "127.0.0.1", "[::1]"]
            .iter()
            .any(|loopback| loopback.eq_ignore_ascii_case(name))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use axum::Router;
    use axum::middleware;
    use axum::routing::get;

    use super::*;

    async fn start(config: GuardConfig) -> (String, tokio::task::JoinHandle<()>) {
        let app = Router::new()
            .route(
                "/echo",
                get(|| async { "get" }).post(|body: String| async { body }),
            )
            .layer(middleware::from_fn_with_state(
                Arc::new(config),
                request_guard,
            ));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let task = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        (base, task)
    }

    fn none_mode() -> GuardConfig {
        GuardConfig {
            loopback_host_only: true,
            allowed_origins: Vec::new(),
        }
    }

    fn any_host() -> GuardConfig {
        GuardConfig {
            loopback_host_only: false,
            allowed_origins: Vec::new(),
        }
    }

    #[tokio::test]
    async fn none_rejects_foreign_host() {
        let (base, task) = start(none_mode()).await;
        let client = reqwest::Client::new();
        let status = |host: &'static str| {
            let request = client.get(format!("{base}/echo")).header("host", host);
            async move { request.send().await.unwrap().status().as_u16() }
        };
        for host in [
            "evil.example:8464",
            "evil.example",
            "localhost.evil.example",
            "127.0.0.2",
        ] {
            assert_eq!(status(host).await, 403, "{host}");
        }
        for host in [
            "localhost:8464",
            "127.0.0.1:1",
            "[::1]:8464",
            "localhost",
            "LocalHost:1",
        ] {
            assert_eq!(status(host).await, 200, "{host}");
        }
        // The same guard without `none` takes any host.
        let (other, other_task) = start(any_host()).await;
        let response = client
            .get(format!("{other}/echo"))
            .header("host", "walle.example.com")
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 200);
        task.abort();
        other_task.abort();
    }

    #[tokio::test]
    async fn unsafe_method_requires_json() {
        let (base, task) = start(none_mode()).await;
        let client = reqwest::Client::new();
        let post = |content_type: Option<&'static str>| {
            let mut request = client.post(format!("{base}/echo")).body("{}");
            if let Some(value) = content_type {
                request = request.header("content-type", value);
            }
            async move { request.send().await.unwrap().status().as_u16() }
        };
        for content_type in [
            None,
            Some("text/plain"),
            Some("application/x-www-form-urlencoded"),
            Some("multipart/form-data; boundary=x"),
            Some("application/jsonx"),
        ] {
            assert_eq!(post(content_type).await, 415, "{content_type:?}");
        }
        for content_type in [
            "application/json",
            "application/json; charset=utf-8",
            "Application/JSON",
        ] {
            assert_eq!(post(Some(content_type)).await, 200, "{content_type}");
        }
        task.abort();
    }

    #[tokio::test]
    async fn foreign_origin_is_refused() {
        let (base, task) = start(none_mode()).await;
        let host = base.trim_start_matches("http://").to_owned();
        let client = reqwest::Client::new();
        let post = |origin: String| {
            let request = client
                .post(format!("{base}/echo"))
                .header("content-type", "application/json")
                .header("origin", origin)
                .body("{}");
            async move { request.send().await.unwrap().status().as_u16() }
        };
        for origin in [
            "https://evil.example".to_owned(),
            "null".to_owned(),
            format!("http://{host}.evil.example"),
            "http://localhost:1".to_owned(),
        ] {
            assert_eq!(post(origin.clone()).await, 403, "{origin}");
        }
        assert_eq!(post(format!("http://{host}")).await, 200);
        task.abort();

        let (base, task) = start(GuardConfig {
            loopback_host_only: false,
            allowed_origins: vec!["https://console.example".into()],
        })
        .await;
        let response = client
            .post(format!("{base}/echo"))
            .header("content-type", "application/json")
            .header("origin", "https://console.example")
            .body("{}")
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 200);
        task.abort();
    }

    #[tokio::test]
    async fn get_is_not_content_type_checked() {
        let (base, task) = start(none_mode()).await;
        let response = reqwest::Client::new()
            .get(format!("{base}/echo"))
            .header("content-type", "text/plain")
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 200);
        assert_eq!(response.text().await.unwrap(), "get");
        task.abort();
    }
}
