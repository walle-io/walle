//! `GET /api/v1/sources` and `GET /api/v1/sources/{source}`.

use axum::Json;
use axum::extract::Path;

use crate::authz::{Action, Resource};
use crate::context::ApiContext;
use crate::dto::SourceStatus;
use crate::error::{ApiError, ProblemResponses};

/// Every configured source, in config order.
#[utoipa::path(
    get,
    path = "/api/v1/sources",
    operation_id = "list_sources",
    tag = "status",
    responses(
        (status = 200, description = "The sources, in config order", body = [SourceStatus]),
        ProblemResponses,
    ),
)]
pub async fn list(context: ApiContext) -> Result<Json<Vec<SourceStatus>>, ApiError> {
    context.authorize(Action::ReadStatus, Resource::Global)?;
    Ok(Json(context.state.status.sources().await?))
}

/// One configured source.
#[utoipa::path(
    get,
    path = "/api/v1/sources/{source}",
    operation_id = "get_source",
    tag = "status",
    params(("source" = String, Path, description = "The source id from the config")),
    responses(
        (status = 200, description = "The source", body = SourceStatus),
        (status = 404, description = "No source has this id", body = crate::error::Problem, content_type = "application/problem+json"),
        ProblemResponses,
    ),
)]
pub async fn get(
    context: ApiContext,
    Path(source): Path<String>,
) -> Result<Json<SourceStatus>, ApiError> {
    context.authorize(Action::ReadStatus, Resource::Source(source.clone()))?;
    Ok(Json(context.state.status.source(&source).await?))
}
