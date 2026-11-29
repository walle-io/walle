//! `POST /api/v1/pipelines/{pipeline}/pause` and `…/resume` (D19), through
//! [`ApiContext::mutate`].
//!
//! Both write the pipeline's row in `walle.pipeline_controls` (with a `NOTIFY` that every
//! process's watcher hears) and answer the pause state as it is then. Workers apply it between
//! batches, within 5 s even when the notification is missed; `observed` shows which instances'
//! workers have received it (a batch in flight may still be finishing). A
//! repeated pause or resume answers `200`, is audited, and only updates who, when and the reason.

use axum::Json;
use axum::extract::Path;
use serde::Deserialize;
use utoipa::ToSchema;
use walle_core::control::ControlError;

use crate::authz::{Action, Resource};
use crate::context::ApiContext;
use crate::dto::PauseView;
use crate::error::{ApiError, JsonBody, ProblemResponses};

/// The longest `reason`, in characters.
pub const MAX_REASON: usize = 512;

#[derive(Debug, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct PauseRequest {
    /// Why, shown in the status and the audit log. At most 512 characters.
    #[schema(max_length = 512)]
    pub reason: Option<String>,
}

/// No members.
#[derive(Debug, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct ResumeRequest {}

fn unavailable(error: ControlError) -> ApiError {
    tracing::error!(%error, "cannot change a pipeline's pause state");
    ApiError::Unavailable("pipeline controls unavailable".into())
}

/// Pauses or resumes `pipeline` as `context`'s caller, audited as `action` with `params`.
async fn set(
    context: ApiContext,
    action: Action,
    pipeline: String,
    paused: bool,
    reason: Option<String>,
    params: serde_json::Value,
) -> Result<Json<PauseView>, ApiError> {
    let (status, controls) = (context.state.status.clone(), context.state.controls.clone());
    let by = context.principal.subject.clone();
    let resource = Resource::Pipeline(pipeline.clone());
    let op = async move {
        if reason
            .as_ref()
            .is_some_and(|r| r.chars().count() > MAX_REASON)
        {
            return Err(ApiError::BadRequest(format!(
                "reason is longer than {MAX_REASON} characters"
            )));
        }
        // A 404 before anything is written.
        status.pipeline_entry(&pipeline)?;
        let control = controls
            .set_paused(&pipeline, paused, reason.as_deref(), &by)
            .await
            .map_err(unavailable)?;
        status.pause(&pipeline, &control).await
    };
    Ok(Json(context.mutate(action, resource, params, op).await?))
}

/// Pause a pipeline's workers (operator). Its reader keeps streaming into the log.
#[utoipa::path(
    post,
    path = "/api/v1/pipelines/{pipeline}/pause",
    operation_id = "pause_pipeline",
    tag = "controls",
    params(("pipeline" = String, Path, description = "The pipeline id from the config")),
    request_body = PauseRequest,
    responses(
        (status = 200, description = "Paused; `observed` shows which workers have applied it", body = PauseView),
        (status = 400, description = "The body is not valid, or `reason` is over 512 characters", body = crate::error::Problem, content_type = "application/problem+json"),
        (status = 404, description = "No pipeline has this id", body = crate::error::Problem, content_type = "application/problem+json"),
        (status = 429, description = "Over the caller's mutation rate limit", body = crate::error::Problem, content_type = "application/problem+json"),
        ProblemResponses,
    ),
)]
pub async fn pause(
    context: ApiContext,
    Path(pipeline): Path<String>,
    JsonBody(body): JsonBody<PauseRequest>,
) -> Result<Json<PauseView>, ApiError> {
    let params = serde_json::json!({ "reason": body.reason });
    let action = Action::PausePipeline;
    set(context, action, pipeline, true, body.reason, params).await
}

/// Resume a paused pipeline (operator): its workers deliver the backlog.
#[utoipa::path(
    post,
    path = "/api/v1/pipelines/{pipeline}/resume",
    operation_id = "resume_pipeline",
    tag = "controls",
    params(("pipeline" = String, Path, description = "The pipeline id from the config")),
    request_body = ResumeRequest,
    responses(
        (status = 200, description = "Resumed; `observed` shows which workers have applied it", body = PauseView),
        (status = 400, description = "The body is not valid", body = crate::error::Problem, content_type = "application/problem+json"),
        (status = 404, description = "No pipeline has this id", body = crate::error::Problem, content_type = "application/problem+json"),
        (status = 429, description = "Over the caller's mutation rate limit", body = crate::error::Problem, content_type = "application/problem+json"),
        ProblemResponses,
    ),
)]
pub async fn resume(
    context: ApiContext,
    Path(pipeline): Path<String>,
    JsonBody(ResumeRequest {}): JsonBody<ResumeRequest>,
) -> Result<Json<PauseView>, ApiError> {
    let action = Action::ResumePipeline;
    set(
        context,
        action,
        pipeline,
        false,
        None,
        serde_json::json!({}),
    )
    .await
}
