//! `GET /api/v1/pipelines` and `GET /api/v1/pipelines/{pipeline}`. A pipeline's sink is nested
//! in it (D16): there is no `/sinks` collection.

use axum::Json;
use axum::extract::{Path, Query};
use serde::Deserialize;
use utoipa::IntoParams;

use crate::authz::{Action, Resource};
use crate::context::ApiContext;
use crate::dto::{DiscardView, PipelineStatus};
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

/// The page size of the discards without `limit`.
pub const DISCARDS_DEFAULT_LIMIT: u32 = 100;

/// The largest `limit` of the discards.
pub const DISCARDS_MAX_LIMIT: u32 = 500;

#[derive(Debug, Deserialize, IntoParams)]
#[into_params(parameter_in = Query)]
pub struct DiscardsQuery {
    /// Only discards with a `seq` above this one (the last `seq` of the previous page).
    pub after: Option<i64>,
    /// At most this many, between 1 and 500; default 100.
    pub limit: Option<u32>,
}

/// The ranges of entries a pipeline gave up under `discard: old` (D10), oldest first.
#[utoipa::path(
    get,
    path = "/api/v1/pipelines/{pipeline}/discards",
    operation_id = "list_discards",
    tag = "status",
    params(
        ("pipeline" = String, Path, description = "The pipeline id from the config"),
        DiscardsQuery,
    ),
    responses(
        (status = 200, description = "A page of discards, by `seq`", body = [DiscardView]),
        (status = 400, description = "`limit` is out of range", body = crate::error::Problem, content_type = "application/problem+json"),
        (status = 404, description = "No pipeline has this id", body = crate::error::Problem, content_type = "application/problem+json"),
        ProblemResponses,
    ),
)]
pub async fn discards(
    context: ApiContext,
    Path(pipeline): Path<String>,
    Query(query): Query<DiscardsQuery>,
) -> Result<Json<Vec<DiscardView>>, ApiError> {
    context.authorize(Action::ReadDlq, Resource::Pipeline(pipeline.clone()))?;
    let limit = query.limit.unwrap_or(DISCARDS_DEFAULT_LIMIT);
    if !(1..=DISCARDS_MAX_LIMIT).contains(&limit) {
        return Err(ApiError::BadRequest(format!(
            "limit must be between 1 and {DISCARDS_MAX_LIMIT}"
        )));
    }
    Ok(Json(
        context
            .state
            .status
            .discards(&pipeline, query.after, limit)
            .await?,
    ))
}
