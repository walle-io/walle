//! The OpenAPI 3.1 document and the router it describes.
//!
//! Handlers are registered through `utoipa_axum::routes!`, so a route cannot exist without its
//! path doc. The document is committed as `openapi.json` at the repo root; `just openapi`
//! regenerates it, and `openapi_json_is_current` fails on drift.

use std::time::Duration;

use axum::Router;
use axum::http::{HeaderValue, Method, StatusCode, Uri, header};
use axum::middleware;
use tower_http::cors::{AllowOrigin, CorsLayer};
use tower_http::timeout::TimeoutLayer;
use utoipa::OpenApi;
use utoipa_axum::router::OpenApiRouter;
use utoipa_axum::routes;

use crate::error::{ApiError, Problem};
use crate::routes::{
    audit, backfills, controls, dlq, instances, meta, pipelines, schemas, sources, tail,
};
use crate::state::ApiState;
use crate::trace::REQUEST_TIMEOUT;

#[derive(OpenApi)]
#[openapi(
    info(
        title = "walle management API",
        description = "Status and operations of a walle deployment. Errors are \
                       application/problem+json (RFC 9457)."
    ),
    components(schemas(Problem)),
    tags(
        (name = "meta", description = "The caller and this document"),
        (name = "status", description = "Instances, sources and pipelines"),
        (name = "dlq", description = "A pipeline's parked changes"),
        (name = "controls", description = "Pausing and resuming pipelines"),
        (name = "backfills", description = "Table backfills"),
        (name = "schemas", description = "Table schema history"),
        (name = "tail", description = "A pipeline's changes, live"),
        (name = "audit", description = "The audit log of mutations"),
    ),
)]
pub struct ApiDoc;

fn api_router() -> OpenApiRouter<ApiState> {
    let routes = OpenApiRouter::with_openapi(ApiDoc::openapi())
        .routes(routes!(meta::me))
        .routes(routes!(meta::openapi_json))
        .routes(routes!(instances::list))
        .routes(routes!(sources::list))
        .routes(routes!(sources::get))
        .routes(routes!(pipelines::list))
        .routes(routes!(pipelines::get))
        .routes(routes!(dlq::list))
        .routes(routes!(dlq::tombstones))
        .routes(routes!(dlq::get))
        .routes(routes!(dlq::retry))
        .routes(routes!(dlq::skip))
        .routes(routes!(dlq::discard))
        .routes(routes!(controls::pause))
        .routes(routes!(controls::resume))
        .routes(routes!(backfills::list, backfills::start))
        .routes(routes!(backfills::get))
        .routes(routes!(backfills::cancel))
        .routes(routes!(schemas::history))
        .routes(routes!(audit::list));
    // Every route above; streaming routes are added after this, so they have no timeout.
    with_timeout(routes, REQUEST_TIMEOUT).routes(routes!(tail::tail))
}

/// Answers `503` for a request on the routes so far that takes longer than `timeout`.
fn with_timeout(routes: OpenApiRouter<ApiState>, timeout: Duration) -> OpenApiRouter<ApiState> {
    routes.layer(TimeoutLayer::with_status_code(
        StatusCode::SERVICE_UNAVAILABLE,
        timeout,
    ))
}

/// The routes, with a problem `404` for any other path, behind CORS (when
/// `api.cors.allowed_origins` is set), then the request guard, then authentication. Shared
/// layers come from [`crate::trace::layers`].
pub fn router(state: ApiState) -> Router {
    finish(api_router(), state)
}

fn finish(routes: OpenApiRouter<ApiState>, state: ApiState) -> Router {
    let (router, _) = routes.split_for_parts();
    let router = router
        .fallback(not_found)
        .layer(middleware::from_fn_with_state(
            state.clone(),
            crate::auth::authenticate,
        ))
        .layer(middleware::from_fn_with_state(
            state.guard.clone(),
            crate::guard::request_guard,
        ));
    // Outside the guard and authentication: a preflight carries no credentials, so the layer
    // answers it itself. Other requests go through and get the CORS headers on the way back.
    let router = match cors(&state.cors_origins) {
        Some(cors) => router.layer(cors),
        None => router,
    };
    router.with_state(state)
}

/// CORS (D22) for exactly `origins`: methods GET and POST, request headers `authorization` and
/// `content-type`, no credentials, preflights cached for 10 minutes. `None` when `origins` is
/// empty.
fn cors(origins: &[HeaderValue]) -> Option<CorsLayer> {
    if origins.is_empty() {
        return None;
    }
    Some(
        CorsLayer::new()
            .allow_origin(AllowOrigin::list(origins.iter().cloned()))
            .allow_methods([Method::GET, Method::POST])
            .allow_headers([header::AUTHORIZATION, header::CONTENT_TYPE])
            .allow_credentials(false)
            .max_age(CORS_MAX_AGE),
    )
}

/// How long a browser may cache a preflight answer.
const CORS_MAX_AGE: Duration = Duration::from_secs(10 * 60);

/// The document `router` serves at `/api/v1/openapi.json`.
pub fn document() -> utoipa::openapi::OpenApi {
    api_router().split_for_parts().1
}

async fn not_found(uri: Uri) -> ApiError {
    ApiError::NotFound {
        kind: "route",
        id: uri.path().to_owned(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const COMMITTED: &str = include_str!("../../../openapi.json");

    #[test]
    fn openapi_json_is_current() {
        let generated = document().to_pretty_json().unwrap() + "\n";
        if std::env::var_os("WALLE_BLESS_OPENAPI").is_some_and(|v| v == "1") {
            let path = concat!(env!("CARGO_MANIFEST_DIR"), "/../../openapi.json");
            std::fs::write(path, generated).unwrap();
            return;
        }
        assert!(
            generated == COMMITTED,
            "openapi.json is out of date: run `just openapi` and commit the result"
        );
    }

    #[test]
    fn document_is_openapi_3_1_with_problem_schema() {
        let value = serde_json::to_value(document()).unwrap();
        assert!(
            value["openapi"].as_str().unwrap().starts_with("3.1"),
            "{}",
            value["openapi"]
        );
        let problem = &value["components"]["schemas"]["Problem"];
        for member in ["type", "title", "status", "detail", "request_id"] {
            assert!(
                problem["properties"].get(member).is_some(),
                "{member} in {problem}"
            );
        }
        for path in [
            "/api/v1/me",
            "/api/v1/openapi.json",
            "/api/v1/audit",
            "/api/v1/instances",
            "/api/v1/sources",
            "/api/v1/sources/{source}",
            "/api/v1/pipelines",
            "/api/v1/pipelines/{pipeline}",
            "/api/v1/pipelines/{pipeline}/dlq",
            "/api/v1/pipelines/{pipeline}/dlq/{id}",
            "/api/v1/pipelines/{pipeline}/dlq/tombstones",
        ] {
            let responses = &value["paths"][path]["get"]["responses"];
            for status in ["401", "403", "500", "503"] {
                let problem = &responses[status]["content"]["application/problem+json"];
                assert_eq!(
                    problem["schema"]["$ref"], "#/components/schemas/Problem",
                    "{path} {status}: {responses}"
                );
            }
        }
    }

    #[test]
    fn principal_role_is_required() {
        let value = serde_json::to_value(document()).unwrap();
        let principal = &value["components"]["schemas"]["Principal"];
        let required = principal["required"].as_array().unwrap();
        for member in ["subject", "kind", "role", "permissions", "groups"] {
            assert!(
                required.iter().any(|r| r == member),
                "{member} in {principal}"
            );
        }
    }

    #[tokio::test]
    async fn slow_request_times_out_with_503_problem() {
        use axum::routing::get;
        let routes = OpenApiRouter::new().route(
            "/slow",
            get(|| async {
                tokio::time::sleep(Duration::from_secs(60)).await;
                "late"
            }),
        );
        let state = ApiState::for_tests();
        let app = crate::trace::layers(
            finish(
                with_timeout(routes, Duration::from_millis(50)),
                state.clone(),
            ),
            &state.meter,
            &state.sensitive_headers,
        );
        let bound = crate::server::bind("127.0.0.1:0".parse().unwrap())
            .await
            .unwrap();
        let server = crate::server::serve_app(bound, app, state.tail.shutdown_token());
        let response = reqwest::get(format!("http://{}/slow", server.addr()))
            .await
            .unwrap();
        assert_eq!(response.status(), 503);
        assert_eq!(
            response.headers()["content-type"],
            crate::error::PROBLEM_JSON
        );
        let body: serde_json::Value = response.json().await.unwrap();
        assert_eq!(body["status"], 503, "{body}");
        server.stop().await;
    }
}
