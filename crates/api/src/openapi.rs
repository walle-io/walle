//! The OpenAPI 3.1 document and the router it describes.
//!
//! Handlers are registered through `utoipa_axum::routes!`, so a route cannot exist without its
//! path doc. The document is committed as `openapi.json` at the repo root; `just openapi`
//! regenerates it, and `openapi_json_is_current` fails on drift.

use std::time::Duration;

use axum::Router;
use axum::http::{HeaderValue, Method, StatusCode, Uri, header};
use axum::middleware;
use axum::routing::any;
use tower_http::cors::{AllowOrigin, CorsLayer};
use tower_http::timeout::TimeoutLayer;
use utoipa::OpenApi;
use utoipa::openapi::extensions::Extensions;
use utoipa_axum::router::OpenApiRouter;
use utoipa_axum::routes;

use crate::authz::{self, Action};
use crate::error::{ApiError, Problem};
use crate::routes::{
    audit, backfills, cluster, controls, devloop, dlq, instances, log, meta, pipelines, replays,
    schemas, sources, tail,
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
        (name = "replays", description = "Replays of the log"),
        (name = "schemas", description = "Table schema history"),
        (name = "tail", description = "A pipeline's changes, live"),
        (name = "devloop", description = "Dry runs and sample exports of a pipeline"),
        (name = "audit", description = "The audit log of mutations"),
    ),
)]
pub struct ApiDoc;

fn api_router() -> OpenApiRouter<ApiState> {
    let routes = OpenApiRouter::with_openapi(ApiDoc::openapi())
        .routes(routes!(meta::me))
        .routes(routes!(meta::openapi_json))
        .routes(routes!(instances::list))
        .routes(routes!(cluster::get))
        .routes(routes!(sources::list))
        .routes(routes!(sources::get))
        .routes(routes!(pipelines::list))
        .routes(routes!(pipelines::get))
        .routes(routes!(pipelines::discards))
        .routes(routes!(log::get))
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
        .routes(routes!(replays::start))
        .routes(routes!(replays::list))
        .routes(routes!(replays::get))
        .routes(routes!(replays::cancel))
        .routes(routes!(schemas::history))
        .routes(routes!(audit::list));
    // Every route above. Streaming routes, and the dev loop's with its own 25 s deadline, are
    // added after this, so they have no timeout.
    with_timeout(routes, REQUEST_TIMEOUT)
        .routes(routes!(tail::tail))
        .routes(routes!(devloop::dry_run))
        .routes(routes!(devloop::export))
}

/// Answers `503` for a request on the routes so far that takes longer than `timeout`.
fn with_timeout(routes: OpenApiRouter<ApiState>, timeout: Duration) -> OpenApiRouter<ApiState> {
    routes.layer(TimeoutLayer::with_status_code(
        StatusCode::SERVICE_UNAVAILABLE,
        timeout,
    ))
}

/// The routes, with a problem `404` for any other path, behind CORS (when
/// `api.cors.allowed_origins` is set), then authentication. The browser guard is not here: it
/// wraps the whole app, in [`crate::app::router`]. Shared layers come from
/// [`crate::trace::layers`].
pub fn router(state: ApiState) -> Router {
    finish(api_router(), state, true)
}

/// [`router`] without the fallback, for [`crate::app::router`] to merge into the app. Every
/// path under `/api/v1` that is not a route still gets the problem `404` (behind authentication),
/// from catch-all routes, so the app's own fallback never answers one. These are ordinary routes
/// of one router, not a nested mount, so handlers' `Path` extractors see only their own
/// parameters.
pub(crate) fn routes(state: ApiState) -> Router {
    finish(api_router(), state, false)
}

fn finish(routes: OpenApiRouter<ApiState>, state: ApiState, fallback: bool) -> Router {
    let (router, _) = routes.split_for_parts();
    let mut router = router
        .route("/api/v1", any(not_found))
        .route("/api/v1/", any(not_found))
        .route("/api/v1/{*rest}", any(not_found));
    if fallback {
        router = router.fallback(not_found);
    }
    let router = router.layer(middleware::from_fn_with_state(
        state.clone(),
        crate::auth::authenticate,
    ));
    // Outside authentication: a preflight carries no credentials, so the layer answers it
    // itself. Other requests go through and get the CORS headers on the way back.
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
///
/// Every operation carries `x-walle-role` (the lowest role it needs) and `x-walle-data-read`
/// (`required`, `optional` when the action has a data variant, or `none`), taken from
/// [`authz::ROUTES`]; the web UI generates its permission table from them.
pub fn document() -> utoipa::openapi::OpenApi {
    let mut document = api_router().split_for_parts().1;
    for &(method, path, action) in authz::ROUTES {
        let Some(item) = document.paths.paths.get_mut(path) else {
            continue;
        };
        let operation = match method {
            "GET" => item.get.as_mut(),
            "POST" => item.post.as_mut(),
            _ => None,
        };
        if let Some(operation) = operation {
            operation.extensions = Some(role_extensions(action));
        }
    }
    document
}

/// [`document`] as the pretty JSON committed in `openapi.json`. Extensions are a `HashMap` in
/// utoipa, so the two walle keys come out in random order when served (harmless); this swaps
/// them into a fixed order (role, then data-read) so the committed file is stable.
#[cfg(test)]
fn canonical_json() -> String {
    let json = document().to_pretty_json().unwrap();
    let mut lines: Vec<String> = json.lines().map(str::to_owned).collect();
    for i in 0..lines.len().saturating_sub(1) {
        let (first, second) = (lines[i].trim_start(), lines[i + 1].trim_start());
        if first.starts_with("\"x-walle-data-read\"") && second.starts_with("\"x-walle-role\"") {
            let indent = &lines[i][..lines[i].len() - first.len()];
            let data = first.trim_end_matches(',');
            let role = second.trim_end_matches(',');
            let (role, data) = (format!("{indent}{role},"), format!("{indent}{data}"));
            lines[i] = role;
            lines[i + 1] = data;
        }
    }
    lines.join("\n") + "\n"
}

fn role_extensions(action: Action) -> Extensions {
    let (role, data) = authz::required(action);
    let data_read = match (data, authz::data_variant(action)) {
        (true, _) => "required",
        (false, Some(_)) => "optional",
        (false, None) => "none",
    };
    [
        ("x-walle-role", role.as_str()),
        ("x-walle-data-read", data_read),
    ]
    .into_iter()
    .collect()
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
        let generated = canonical_json();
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
            "/api/v1/cluster",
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
    fn every_operation_has_role_extensions() {
        let value = serde_json::to_value(document()).unwrap();
        let mut seen = 0;
        for (path, item) in value["paths"].as_object().unwrap() {
            for (method, operation) in item.as_object().unwrap() {
                assert!(operation["x-walle-role"].is_string(), "{method} {path}");
                assert!(
                    operation["x-walle-data-read"].is_string(),
                    "{method} {path}"
                );
                seen += 1;
            }
        }
        assert_eq!(seen, crate::authz::ROUTES.len());
        for (method, path, role, data) in [
            (
                "post",
                "/api/v1/pipelines/{pipeline}/pause",
                "operator",
                "none",
            ),
            (
                "get",
                "/api/v1/pipelines/{pipeline}/tail",
                "viewer",
                "required",
            ),
            (
                "get",
                "/api/v1/pipelines/{pipeline}/dlq",
                "viewer",
                "optional",
            ),
            ("get", "/api/v1/audit", "admin", "none"),
        ] {
            let operation = &value["paths"][path][method];
            assert_eq!(operation["x-walle-role"], role, "{method} {path}");
            assert_eq!(operation["x-walle-data-read"], data, "{method} {path}");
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
            "/api/v1/slow",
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
                true,
            ),
            &state.meter,
            &state.sensitive_headers,
        );
        let bound = crate::server::bind("127.0.0.1:0".parse().unwrap())
            .await
            .unwrap();
        let server = crate::server::serve_app(bound, app, state.tail.shutdown_token());
        let response = reqwest::get(format!("http://{}/api/v1/slow", server.addr()))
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
