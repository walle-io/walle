//! `GET /api/v1/log`: the internal log as a whole (D12).

use axum::Json;

use crate::authz::{Action, Resource};
use crate::context::ApiContext;
use crate::dto::LogStatus;
use crate::error::{ApiError, ProblemResponses};

/// What the log holds, who is holding it back, and which consumer groups are orphaned.
#[utoipa::path(
    get,
    path = "/api/v1/log",
    operation_id = "get_log",
    tag = "status",
    responses(
        (status = 200, description = "The log's usage, any block and the orphaned groups", body = LogStatus),
        ProblemResponses,
    ),
)]
pub async fn get(context: ApiContext) -> Result<Json<LogStatus>, ApiError> {
    context.authorize(Action::ReadStatus, Resource::Global)?;
    Ok(Json(context.state.status.log_status().await?))
}
