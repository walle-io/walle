//! `GET /api/v1/cluster`.

use axum::Json;

use crate::authz::{Action, Resource};
use crate::context::ApiContext;
use crate::dto::ClusterViewBody;
use crate::error::{ApiError, ProblemResponses};

/// The cluster of walle processes sharing this system DB: members per scope and every lease.
/// Empty in `single` mode.
#[utoipa::path(
    get,
    path = "/api/v1/cluster",
    operation_id = "get_cluster",
    tag = "status",
    responses(
        (status = 200, description = "The members and leases; empty in `single` mode", body = ClusterViewBody),
        ProblemResponses,
    ),
)]
pub async fn get(context: ApiContext) -> Result<Json<ClusterViewBody>, ApiError> {
    context.authorize(Action::ReadStatus, Resource::Global)?;
    Ok(Json(context.state.status.cluster().await?))
}
