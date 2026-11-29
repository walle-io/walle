//! `GET /api/v1/me` and `GET /api/v1/openapi.json`.

use std::sync::LazyLock;

use axum::Json;
use axum::http::{HeaderValue, header};
use axum::response::{IntoResponse, Response};

use crate::auth::Principal;
use crate::authz::{Action, Resource};
use crate::context::ApiContext;
use crate::error::{ApiError, ProblemResponses};

/// The caller's identity: subject, role, permissions, groups and any browser session.
#[utoipa::path(
    get,
    path = "/api/v1/me",
    tag = "meta",
    responses((status = 200, description = "The caller", body = Principal), ProblemResponses),
)]
pub async fn me(context: ApiContext) -> Result<Json<Principal>, ApiError> {
    context.authorize(Action::ReadMeta, Resource::Global)?;
    Ok(Json(context.principal))
}

static DOCUMENT: LazyLock<String> = LazyLock::new(|| {
    crate::openapi::document()
        .to_json()
        .unwrap_or_else(|_| "{}".into())
});

/// This document.
#[utoipa::path(
    get,
    path = "/api/v1/openapi.json",
    tag = "meta",
    responses(
        (status = 200, description = "The OpenAPI 3.1 document", content_type = "application/json"),
        ProblemResponses,
    ),
)]
pub async fn openapi_json(context: ApiContext) -> Result<Response, ApiError> {
    context.authorize(Action::ReadMeta, Resource::Global)?;
    Ok((
        [(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/json"),
        )],
        DOCUMENT.as_str(),
    )
        .into_response())
}
