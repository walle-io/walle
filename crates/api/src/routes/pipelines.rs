//! `GET /api/v1/pipelines` and `GET /api/v1/pipelines/{pipeline}`. A pipeline's sink is nested
//! in it (D16): there is no `/sinks` collection.

use axum::Json;
use axum::extract::Path;

use crate::authz::{Action, Resource};
use crate::context::ApiContext;
use crate::dto::PipelineStatus;
use crate::error::{ApiError, ProblemResponses};

/// Every configured pipeline, in config order.
#[utoipa::path(
    get,
    path = "/api/v1/pipelines",
    operation_id = "list_pipelines",
    tag = "status",
    responses(
        (status = 200, description = "The pipelines, in config order", body = [PipelineStatus]),
        ProblemResponses,
    ),
)]
pub async fn list(context: ApiContext) -> Result<Json<Vec<PipelineStatus>>, ApiError> {
    context.authorize(Action::ReadStatus, Resource::Global)?;
    Ok(Json(context.state.status.pipelines().await?))
}

/// One configured pipeline.
#[utoipa::path(
    get,
    path = "/api/v1/pipelines/{pipeline}",
    operation_id = "get_pipeline",
    tag = "status",
    params(("pipeline" = String, Path, description = "The pipeline id from the config")),
    responses(
        (status = 200, description = "The pipeline", body = PipelineStatus),
        (status = 404, description = "No pipeline has this id", body = crate::error::Problem, content_type = "application/problem+json"),
        ProblemResponses,
    ),
)]
pub async fn get(
    context: ApiContext,
    Path(pipeline): Path<String>,
) -> Result<Json<PipelineStatus>, ApiError> {
    context.authorize(Action::ReadStatus, Resource::Pipeline(pipeline.clone()))?;
    Ok(Json(context.state.status.pipeline(&pipeline).await?))
}
