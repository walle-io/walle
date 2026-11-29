//! Request handling shared by every route (D24): request ids, sensitive headers, the body limit,
//! tracing spans and the request duration histogram.

use std::time::{Duration, Instant};

use axum::Router;
use axum::extract::{MatchedPath, Request};
use axum::http::{HeaderName, HeaderValue, Method, header};
use axum::middleware::{self, Next};
use axum::response::Response;
use opentelemetry::KeyValue;
use opentelemetry::metrics::{Histogram, Meter};
use tower_http::limit::RequestBodyLimitLayer;
use tower_http::request_id::{
    MakeRequestId, PropagateRequestIdLayer, RequestId, SetRequestIdLayer,
};
use tower_http::sensitive_headers::{
    SetSensitiveRequestHeadersLayer, SetSensitiveResponseHeadersLayer,
};
use tower_http::trace::TraceLayer;
use tracing::Span;
use tracing::field::Empty;
use tracing_opentelemetry::OpenTelemetrySpanExt as _;

use crate::config::AuthConfig;

/// The request id header, set on every request and echoed on every response.
pub const X_REQUEST_ID: HeaderName = HeaderName::from_static("x-request-id");

/// Largest request body.
pub const BODY_LIMIT: usize = 64 * 1024;

/// How long a non-streaming request may take.
pub const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);

/// Longest client-supplied request id that is kept.
const MAX_REQUEST_ID: usize = 64;

/// Wraps every route of `router`, the fallback included. Outermost first:
/// - a client `x-request-id` that is empty, longer than 64 bytes or not printable ASCII is dropped,
///   and a missing one is set to a uuid v7
/// - `sensitive_headers` (see [`sensitive_headers`]) are marked sensitive, on the request and on
///   the response
/// - a span `HTTP {method} {route}` that continues an incoming `traceparent`
/// - the `http.server.request.duration` histogram on `meter`
/// - the request id is copied onto the response
/// - error responses become problems
/// - bodies over 64 KiB get `413`
pub fn layers(router: Router, meter: &Meter, sensitive_headers: &[HeaderName]) -> Router {
    let duration = meter
        .f64_histogram("http.server.request.duration")
        .with_unit("s")
        .with_description("Duration of API requests")
        .build();
    router
        .layer(RequestBodyLimitLayer::new(BODY_LIMIT))
        .layer(middleware::from_fn(crate::error::problems))
        .layer(PropagateRequestIdLayer::new(X_REQUEST_ID))
        .layer(middleware::from_fn(move |request: Request, next: Next| {
            record_duration(duration.clone(), request, next)
        }))
        .layer(
            TraceLayer::new_for_http()
                .make_span_with(make_span)
                .on_response(|response: &Response, latency: Duration, span: &Span| {
                    span.record("http.response.status_code", response.status().as_u16());
                    tracing::debug!(
                        status = response.status().as_u16(),
                        latency_ms = latency.as_millis(),
                        "request finished"
                    );
                }),
        )
        .layer(SetSensitiveResponseHeadersLayer::new(
            sensitive_headers.iter().cloned(),
        ))
        .layer(SetSensitiveRequestHeadersLayer::new(
            sensitive_headers.iter().cloned(),
        ))
        .layer(SetRequestIdLayer::new(X_REQUEST_ID, MakeRequestUuidV7))
        .layer(middleware::from_fn(drop_bad_request_id))
}

/// The headers whose values are never logged: `authorization`, `cookie`, `set-cookie`,
/// `x-walle-csrf` and, with `auth.proxy` set, its `user_header`, whose value is an identity.
pub fn sensitive_headers(auth: &AuthConfig) -> Vec<HeaderName> {
    let mut headers = vec![
        header::AUTHORIZATION,
        header::COOKIE,
        header::SET_COOKIE,
        crate::auth::CSRF_HEADER,
    ];
    headers.extend(auth.proxy.as_ref().map(|proxy| proxy.user_header.clone()));
    headers
}

/// A fresh uuid v7 per request.
#[derive(Debug, Clone, Copy)]
struct MakeRequestUuidV7;

impl MakeRequestId for MakeRequestUuidV7 {
    fn make_request_id<B>(&mut self, _request: &axum::http::Request<B>) -> Option<RequestId> {
        HeaderValue::from_str(&uuid::Uuid::now_v7().to_string())
            .ok()
            .map(RequestId::new)
    }
}

fn is_valid_request_id(value: &HeaderValue) -> bool {
    let bytes = value.as_bytes();
    !bytes.is_empty()
        && bytes.len() <= MAX_REQUEST_ID
        && bytes.iter().all(|b| (0x20..=0x7e).contains(b))
}

async fn drop_bad_request_id(mut request: Request, next: Next) -> Response {
    let ids = request.headers().get_all(&X_REQUEST_ID);
    let keep = ids.iter().count() == 1 && ids.iter().all(is_valid_request_id);
    if !keep {
        request.headers_mut().remove(&X_REQUEST_ID);
    }
    next.run(request).await
}

fn route(request: &Request) -> Option<&str> {
    request
        .extensions()
        .get::<MatchedPath>()
        .map(MatchedPath::as_str)
}

/// The `http.request.method` of `method` (OpenTelemetry semantic conventions): a standard
/// method's name, `_OTHER` for any other, so a client cannot mint attribute values (requests
/// are traced before they are authenticated).
fn method_name(method: &Method) -> &'static str {
    match *method {
        Method::GET => "GET",
        Method::HEAD => "HEAD",
        Method::POST => "POST",
        Method::PUT => "PUT",
        Method::DELETE => "DELETE",
        Method::CONNECT => "CONNECT",
        Method::OPTIONS => "OPTIONS",
        Method::TRACE => "TRACE",
        Method::PATCH => "PATCH",
        _ => "_OTHER",
    }
}

fn make_span(request: &Request) -> Span {
    let method = method_name(request.method());
    let route = route(request);
    let request_id = request
        .headers()
        .get(&X_REQUEST_ID)
        .and_then(|v| v.to_str().ok())
        .unwrap_or_default();
    let name = match route {
        Some(route) => format!("HTTP {method} {route}"),
        None => format!("HTTP {method}"),
    };
    let span = tracing::info_span!(
        "http.request",
        otel.name = name,
        otel.kind = "server",
        http.request.method = method,
        http.route = route,
        url.path = request.uri().path(),
        http.response.status_code = Empty,
        request_id,
    );
    if let Some(context) = request
        .headers()
        .get("traceparent")
        .and_then(|v| v.to_str().ok())
        .and_then(walle_telemetry::trace::context_from_traceparent)
    {
        // Fails only when no trace layer is installed, where there is nothing to parent.
        let _ = span.set_parent(context);
    }
    span
}

async fn record_duration(histogram: Histogram<f64>, request: Request, next: Next) -> Response {
    let started = Instant::now();
    let mut attributes = vec![KeyValue::new(
        "http.request.method",
        method_name(request.method()),
    )];
    if let Some(route) = route(&request) {
        attributes.push(KeyValue::new("http.route", route.to_owned()));
    }
    let response = next.run(request).await;
    attributes.push(KeyValue::new(
        "http.response.status_code",
        i64::from(response.status().as_u16()),
    ));
    histogram.record(started.elapsed().as_secs_f64(), &attributes);
    response
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn extension_methods_are_other() {
        for method in ["GET", "POST", "PATCH", "OPTIONS", "DELETE"] {
            assert_eq!(
                method_name(&Method::from_bytes(method.as_bytes()).unwrap()),
                method
            );
        }
        for method in ["BREW", "get", "PROPFIND", "X-SECRET-TOKEN"] {
            let method = Method::from_bytes(method.as_bytes()).unwrap();
            assert_eq!(method_name(&method), "_OTHER", "{method}");
        }
    }

    use axum::http::HeaderMap;
    use axum::routing::get;
    use opentelemetry::metrics::MeterProvider as _;
    use tower::ServiceExt as _;

    /// The names of the request headers that reach the handler marked sensitive.
    async fn marked(auth: &str) -> String {
        let auth: AuthConfig = serde_saphyr::from_str(auth).unwrap();
        let router = Router::new().route(
            "/",
            get(|headers: HeaderMap| async move {
                let mut names: Vec<&str> = headers
                    .iter()
                    .filter(|(_, value)| value.is_sensitive())
                    .map(|(name, _)| name.as_str())
                    .collect();
                names.sort();
                names.join(",")
            }),
        );
        let meter = opentelemetry::metrics::noop::NoopMeterProvider::new().meter("walle");
        let request = Request::builder()
            .uri("/")
            .header("authorization", "Bearer x")
            .header("cookie", "a=b")
            .header("x-forwarded-user", "alice")
            .header("x-remote-user", "alice")
            .header("x-forwarded-groups", "staff")
            .header("x-walle-csrf", "token")
            .body(axum::body::Body::empty())
            .unwrap();
        let response = layers(router, &meter, &sensitive_headers(&auth))
            .oneshot(request)
            .await
            .unwrap();
        let body = axum::body::to_bytes(response.into_body(), 1024)
            .await
            .unwrap();
        String::from_utf8(body.to_vec()).unwrap()
    }

    #[tokio::test]
    async fn configured_user_header_is_sensitive() {
        assert_eq!(marked("{}").await, "authorization,cookie,x-walle-csrf");
        assert_eq!(
            marked("proxy: { trusted_cidrs: [\"10.0.0.0/8\"] }").await,
            "authorization,cookie,x-forwarded-user,x-walle-csrf"
        );
        assert_eq!(
            marked("proxy: { trusted_cidrs: [\"10.0.0.0/8\"], user_header: X-Remote-User }").await,
            "authorization,cookie,x-remote-user,x-walle-csrf"
        );
    }

    #[tokio::test]
    async fn set_cookie_is_sensitive_on_the_response() {
        let router = Router::new().route(
            "/",
            get(|| async { ([(header::SET_COOKIE, "walle_session=secret")], "ok") }),
        );
        let meter = opentelemetry::metrics::noop::NoopMeterProvider::new().meter("walle");
        let auth: AuthConfig = serde_saphyr::from_str("{}").unwrap();
        let request = Request::builder()
            .uri("/")
            .body(axum::body::Body::empty())
            .unwrap();
        let response = layers(router, &meter, &sensitive_headers(&auth))
            .oneshot(request)
            .await
            .unwrap();
        assert!(response.headers()[header::SET_COOKIE].is_sensitive());
    }
}
