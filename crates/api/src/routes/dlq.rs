//! `/api/v1/pipelines/{pipeline}/dlq`: a pipeline's parked changes (D17), the same actions as
//! `walle dlq`, through [`crate::ops::dlq`].
//!
//! Reading needs `read_dlq`. Without `read_dlq_data` (`data:read`), entries lose `last_error`,
//! `key` and `change`, and tombstones lose `key`: the fields are absent, and the
//! `x-walle-redacted` header names them. `error_kind` and `error_status` are always shown (D9).
//!
//! Ids in the bodies are `i64`, as [`ParkedId`] is.

use std::time::{SystemTime, UNIX_EPOCH};

use axum::Json;
use axum::extract::{Path, Query};
use axum::http::{HeaderName, HeaderValue};
use axum::response::{IntoResponse, Response};
use serde::{Deserialize, Serialize};
use utoipa::{IntoParams, ToSchema};
use walle_core::parking::{
    ErrorKind, ParkError, Parked, ParkedFilter, ParkedId, ParkedStatus, Tombstone,
};
use walle_core::payload::{ChangeV1, hex};

use crate::authz::{Action, Resource};
use crate::catalog::Catalog;
use crate::context::ApiContext;
use crate::error::{ApiError, JsonBody, ProblemResponses};
use crate::ops::dlq::{self as ops, OpError, PipelineInfo, Target};
use crate::routes::audit::rfc3339;

/// The page size without `limit`.
pub const DEFAULT_LIMIT: usize = 50;

/// The largest `limit`.
pub const MAX_LIMIT: usize = 1000;

/// Names the fields a response left out because the caller lacks `data:read`.
pub const X_WALLE_REDACTED: HeaderName = HeaderName::from_static("x-walle-redacted");

/// What an entry loses without `data:read`.
const ENTRY_REDACTED: &str = "last_error,key,change";

/// What a tombstone loses without `data:read`.
const TOMBSTONE_REDACTED: &str = "key";

/// Whether a parked change is still retried.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
#[schema(as = ParkedStatus)]
pub enum ParkedStatusDto {
    /// Redelivered when due.
    Retrying,
    /// In the dead-letter queue until an operator acts.
    Dead,
}

impl From<ParkedStatusDto> for ParkedStatus {
    fn from(status: ParkedStatusDto) -> Self {
        match status {
            ParkedStatusDto::Retrying => Self::Retrying,
            ParkedStatusDto::Dead => Self::Dead,
        }
    }
}

impl From<ParkedStatus> for ParkedStatusDto {
    fn from(status: ParkedStatus) -> Self {
        match status {
            ParkedStatus::Retrying => Self::Retrying,
            ParkedStatus::Dead => Self::Dead,
        }
    }
}

/// What kind of failure an entry's last error was.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, ToSchema)]
#[serde(rename_all = "snake_case")]
#[schema(as = ErrorKind)]
pub enum ErrorKindDto {
    /// The sink said retrying could succeed.
    Retryable,
    /// The sink said retrying cannot succeed.
    Fatal,
    /// The pipeline's transform failed on the change.
    Transform,
    /// Not known: the entry never failed, or was parked before kinds were recorded.
    Unknown,
}

impl From<ErrorKind> for ErrorKindDto {
    fn from(kind: ErrorKind) -> Self {
        match kind {
            ErrorKind::Retryable => Self::Retryable,
            ErrorKind::Fatal => Self::Fatal,
            ErrorKind::Transform => Self::Transform,
            ErrorKind::Unknown => Self::Unknown,
        }
    }
}

/// One parked change.
#[derive(Debug, Serialize, ToSchema)]
pub struct ParkedView {
    pub id: i64,
    pub partition: u32,
    /// Its offset in the partition's log.
    pub offset: u64,
    pub status: ParkedStatusDto,
    /// Delivery attempts so far.
    pub attempts: u32,
    /// When it is next due (RFC 3339, UTC); `null` when due now or dead.
    #[schema(required = true)]
    pub next_attempt_at: Option<String>,
    pub error_kind: ErrorKindDto,
    /// The sink's protocol status of the last error, e.g. the webhook's HTTP status.
    #[schema(required = true)]
    pub error_status: Option<u16>,
    /// When it was parked (RFC 3339, UTC).
    pub created_at: String,
    /// The size of the change.
    pub bytes: u64,
    /// The full last error, which can hold row values; `null` when it never failed. Only with
    /// `data:read`.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(value_type = Option<String>)]
    pub last_error: Option<Option<String>>,
    /// The group key, hex. Only with `data:read`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub key: Option<String>,
    /// The change as payload v1. Only with `data:read`.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(value_type = Option<Object>)]
    pub change: Option<serde_json::Value>,
}

impl ParkedView {
    /// `entry`, with its data only when `data` is true.
    fn new(entry: Parked, data: bool) -> Result<Self, ApiError> {
        let change = match data {
            true => Some(
                serde_json::to_value(ChangeV1::new(&entry.change)).map_err(|error| {
                    tracing::error!(%error, id = entry.id, "cannot encode a parked change");
                    ApiError::Internal
                })?,
            ),
            false => None,
        };
        Ok(Self {
            id: entry.id,
            partition: entry.partition,
            offset: entry.log_offset.0,
            status: entry.status.into(),
            attempts: entry.attempts,
            next_attempt_at: entry.next_attempt_at.map(rfc3339),
            error_kind: entry.error_info.kind.into(),
            error_status: entry.error_info.status,
            created_at: rfc3339(entry.created_at),
            bytes: entry.bytes,
            last_error: data.then_some(entry.last_error),
            key: data.then(|| hex(&entry.group_key)),
            change,
        })
    }
}

/// A change that left the pipeline undelivered.
#[derive(Debug, Serialize, ToSchema)]
pub struct TombstoneView {
    pub partition: u32,
    pub offset: u64,
    /// Why it left, e.g. `skipped_by_operator`, `expired`.
    pub reason: String,
    /// When (RFC 3339, UTC).
    pub at: String,
    /// The group key, hex. Only with `data:read`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub key: Option<String>,
}

impl TombstoneView {
    fn new(t: Tombstone, data: bool) -> Self {
        Self {
            partition: t.partition,
            offset: t.log_offset.0,
            reason: t.reason,
            at: rfc3339(t.at),
            key: data.then(|| hex(&t.group_key)),
        }
    }
}

#[derive(Debug, Deserialize, IntoParams)]
#[into_params(parameter_in = Query)]
pub struct DlqQuery {
    /// Only entries with this status.
    pub status: Option<ParkedStatusDto>,
    /// Only entries of this partition.
    pub partition: Option<u32>,
    /// Entries per page, 1 to 1000. Default 50.
    #[param(minimum = 1, maximum = 1000)]
    pub limit: Option<usize>,
    /// Only entries with a greater id: the `next_after` of the previous page.
    pub after: Option<i64>,
}

#[derive(Debug, Deserialize, IntoParams)]
#[into_params(parameter_in = Query)]
pub struct TombstoneQuery {
    /// Tombstones to return, 1 to 1000. Default 50.
    #[param(minimum = 1, maximum = 1000)]
    pub limit: Option<usize>,
}

/// A page of parked changes, in id order.
#[derive(Debug, Serialize, ToSchema)]
pub struct DlqPage {
    pub items: Vec<ParkedView>,
    /// The `after` of the next page; `null` on the last page.
    #[schema(required = true)]
    pub next_after: Option<i64>,
}

/// `ids` or `all_dead: true`, not both.
#[derive(Debug, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct RetryRequest {
    /// These entries.
    pub ids: Option<Vec<i64>>,
    /// Every dead entry.
    #[serde(default)]
    pub all_dead: bool,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct RetryResponse {
    /// Entries made due now, with their attempts reset.
    pub retried: u64,
    /// What the operator should know, e.g. that the pipeline delivers retried dead changes
    /// out of order.
    pub warnings: Vec<String>,
}

#[derive(Debug, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct SkipRequest {
    /// The entries to drop without delivering them.
    pub ids: Vec<i64>,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct SkipResponse {
    /// Entries dropped, each leaving a `skipped_by_operator` tombstone.
    pub skipped: u64,
}

/// Exactly one of `ids`, `all_dead: true` and `all: true`; `all` also needs `confirm: true`.
#[derive(Debug, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct DiscardRequest {
    /// These entries.
    pub ids: Option<Vec<i64>>,
    /// Every dead entry.
    #[serde(default)]
    pub all_dead: bool,
    /// Every entry, retrying ones included.
    #[serde(default)]
    pub all: bool,
    /// Confirms `all`.
    #[serde(default)]
    pub confirm: bool,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct DiscardResponse {
    /// Entries deleted, each leaving a `discarded_by_operator` tombstone.
    pub discarded: u64,
}

/// What the actions know of `pipeline`, or a `404`.
fn pipeline_info(catalog: &Catalog, pipeline: &str) -> Result<PipelineInfo, ApiError> {
    catalog
        .pipelines
        .iter()
        .find(|p| p.description.id == pipeline)
        .map(|p| PipelineInfo {
            id: p.description.id.clone(),
            exhausted_skip: p.exhausted_skip,
        })
        .ok_or_else(|| ApiError::NotFound {
            kind: "pipeline",
            id: pipeline.to_owned(),
        })
}

fn limit(limit: Option<usize>) -> Result<usize, ApiError> {
    let limit = limit.unwrap_or(DEFAULT_LIMIT);
    match (1..=MAX_LIMIT).contains(&limit) {
        true => Ok(limit),
        false => Err(ApiError::BadRequest(format!(
            "limit must be between 1 and {MAX_LIMIT}"
        ))),
    }
}

fn unavailable(error: ParkError) -> ApiError {
    tracing::error!(%error, "cannot read or change parked changes");
    ApiError::Unavailable("parking store unavailable".into())
}

fn op_error(error: OpError) -> ApiError {
    match error {
        OpError::RetryAll => ApiError::BadRequest(error.to_string()),
        OpError::Park(error) => unavailable(error),
    }
}

fn now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_micros()).unwrap_or(i64::MAX))
}

/// Authorizes reading the DLQ of `pipeline` and finds it; `true` when the caller may also see
/// its data.
fn read_access(context: &ApiContext, pipeline: &str) -> Result<(PipelineInfo, bool), ApiError> {
    let resource = Resource::Pipeline(pipeline.to_owned());
    context.authorize(Action::ReadDlq, resource.clone())?;
    let info = pipeline_info(&context.state.catalog, pipeline)?;
    Ok((
        info,
        context.authorize(Action::ReadDlqData, resource).is_ok(),
    ))
}

/// `body` as JSON, with the redaction header when `data` is false.
fn respond(body: impl Serialize, data: bool, redacted: &'static str) -> Response {
    let mut response = Json(body).into_response();
    if !data {
        response
            .headers_mut()
            .insert(X_WALLE_REDACTED, HeaderValue::from_static(redacted));
    }
    response
}

/// The audit `params` of an action on `target`: the target kind, and the ids and their count.
/// Never a payload.
fn params(target: &Result<Target, ApiError>) -> serde_json::Value {
    match target {
        Ok(Target::Ids(ids)) => {
            serde_json::json!({ "target": "ids", "ids": ids, "count": ids.len() })
        }
        Ok(Target::AllDead) => serde_json::json!({ "target": "all_dead" }),
        Ok(Target::All) => serde_json::json!({ "target": "all" }),
        Err(_) => serde_json::json!({ "target": "invalid" }),
    }
}

/// A pipeline's parked changes, in id order.
#[utoipa::path(
    get,
    path = "/api/v1/pipelines/{pipeline}/dlq",
    operation_id = "list_dlq",
    tag = "dlq",
    params(("pipeline" = String, Path, description = "The pipeline id from the config"), DlqQuery),
    responses(
        (status = 200, description = "A page of parked changes", body = DlqPage,
         headers(("x-walle-redacted" = String, description = "Without data:read: `last_error,key,change`, the fields left out"))),
        (status = 400, description = "A query parameter is not valid", body = crate::error::Problem, content_type = "application/problem+json"),
        (status = 404, description = "No pipeline has this id", body = crate::error::Problem, content_type = "application/problem+json"),
        ProblemResponses,
    ),
)]
pub async fn list(
    context: ApiContext,
    Path(pipeline): Path<String>,
    Query(query): Query<DlqQuery>,
) -> Result<Response, ApiError> {
    let (info, data) = read_access(&context, &pipeline)?;
    let limit = limit(query.limit)?;
    let filter = ParkedFilter {
        status: query.status.map(Into::into),
        partition: query.partition,
        after: query.after,
        // One more tells whether there is a next page.
        limit: limit + 1,
    };
    let mut entries = context
        .state
        .parking
        .list(&info.id, filter)
        .await
        .map_err(unavailable)?;
    let next_after = match entries.len() > limit {
        true => {
            entries.truncate(limit);
            entries.last().map(|e| e.id)
        }
        false => None,
    };
    let items = entries
        .into_iter()
        .map(|e| ParkedView::new(e, data))
        .collect::<Result<_, _>>()?;
    Ok(respond(DlqPage { items, next_after }, data, ENTRY_REDACTED))
}

/// One parked change.
#[utoipa::path(
    get,
    path = "/api/v1/pipelines/{pipeline}/dlq/{id}",
    operation_id = "get_dlq_entry",
    tag = "dlq",
    params(
        ("pipeline" = String, Path, description = "The pipeline id from the config"),
        ("id" = i64, Path, description = "The parked entry's id"),
    ),
    responses(
        (status = 200, description = "The parked change", body = ParkedView,
         headers(("x-walle-redacted" = String, description = "Without data:read: `last_error,key,change`, the fields left out"))),
        (status = 400, description = "The id is not a number", body = crate::error::Problem, content_type = "application/problem+json"),
        (status = 404, description = "No such pipeline, or no such entry in it", body = crate::error::Problem, content_type = "application/problem+json"),
        ProblemResponses,
    ),
)]
pub async fn get(
    context: ApiContext,
    Path((pipeline, id)): Path<(String, ParkedId)>,
) -> Result<Response, ApiError> {
    let (info, data) = read_access(&context, &pipeline)?;
    let entry = context
        .state
        .parking
        .get(&info.id, id)
        .await
        .map_err(unavailable)?
        .ok_or_else(|| ApiError::NotFound {
            kind: "parked entry",
            id: id.to_string(),
        })?;
    Ok(respond(ParkedView::new(entry, data)?, data, ENTRY_REDACTED))
}

/// What left the pipeline undelivered, most recent first.
#[utoipa::path(
    get,
    path = "/api/v1/pipelines/{pipeline}/dlq/tombstones",
    operation_id = "list_dlq_tombstones",
    tag = "dlq",
    params(("pipeline" = String, Path, description = "The pipeline id from the config"), TombstoneQuery),
    responses(
        (status = 200, description = "The most recent tombstones", body = [TombstoneView],
         headers(("x-walle-redacted" = String, description = "Without data:read: `key`, the field left out"))),
        (status = 400, description = "A query parameter is not valid", body = crate::error::Problem, content_type = "application/problem+json"),
        (status = 404, description = "No pipeline has this id", body = crate::error::Problem, content_type = "application/problem+json"),
        ProblemResponses,
    ),
)]
pub async fn tombstones(
    context: ApiContext,
    Path(pipeline): Path<String>,
    Query(query): Query<TombstoneQuery>,
) -> Result<Response, ApiError> {
    let (info, data) = read_access(&context, &pipeline)?;
    let limit = limit(query.limit)?;
    let tombstones: Vec<TombstoneView> = context
        .state
        .parking
        .tombstones(&info.id, limit)
        .await
        .map_err(unavailable)?
        .into_iter()
        .map(|t| TombstoneView::new(t, data))
        .collect();
    Ok(respond(tombstones, data, TOMBSTONE_REDACTED))
}

/// Make parked changes due now, with their attempts reset (operator).
#[utoipa::path(
    post,
    path = "/api/v1/pipelines/{pipeline}/dlq/retry",
    operation_id = "retry_dlq",
    tag = "dlq",
    params(("pipeline" = String, Path, description = "The pipeline id from the config")),
    request_body = RetryRequest,
    responses(
        (status = 200, description = "The entries retried", body = RetryResponse),
        (status = 400, description = "Not exactly one of `ids` and `all_dead`", body = crate::error::Problem, content_type = "application/problem+json"),
        (status = 404, description = "No pipeline has this id", body = crate::error::Problem, content_type = "application/problem+json"),
        (status = 429, description = "Over the caller's mutation rate limit", body = crate::error::Problem, content_type = "application/problem+json"),
        ProblemResponses,
    ),
)]
pub async fn retry(
    context: ApiContext,
    Path(pipeline): Path<String>,
    JsonBody(body): JsonBody<RetryRequest>,
) -> Result<Json<RetryResponse>, ApiError> {
    let target = match (body.ids, body.all_dead) {
        (Some(ids), false) => Ok(Target::Ids(ids)),
        (None, true) => Ok(Target::AllDead),
        _ => Err(ApiError::BadRequest(
            "give exactly one of ids and all_dead: true".into(),
        )),
    };
    let params = params(&target);
    let (catalog, store) = (context.state.catalog.clone(), context.state.parking.clone());
    let resource = Resource::Pipeline(pipeline.clone());
    let op = async move {
        let target = target?;
        let info = pipeline_info(&catalog, &pipeline)?;
        let outcome = ops::retry(&*store, &info, target, now())
            .await
            .map_err(op_error)?;
        Ok(RetryResponse {
            retried: outcome.retried,
            warnings: outcome.warnings,
        })
    };
    let response = context
        .mutate(Action::RetryDlq, resource, params, op)
        .await?;
    Ok(Json(response))
}

/// Drop parked changes without delivering them, leaving tombstones (operator).
#[utoipa::path(
    post,
    path = "/api/v1/pipelines/{pipeline}/dlq/skip",
    operation_id = "skip_dlq",
    tag = "dlq",
    params(("pipeline" = String, Path, description = "The pipeline id from the config")),
    request_body = SkipRequest,
    responses(
        (status = 200, description = "The entries skipped; ids of no entry count nothing", body = SkipResponse),
        (status = 400, description = "The body is not valid", body = crate::error::Problem, content_type = "application/problem+json"),
        (status = 404, description = "No pipeline has this id", body = crate::error::Problem, content_type = "application/problem+json"),
        (status = 429, description = "Over the caller's mutation rate limit", body = crate::error::Problem, content_type = "application/problem+json"),
        ProblemResponses,
    ),
)]
pub async fn skip(
    context: ApiContext,
    Path(pipeline): Path<String>,
    JsonBody(body): JsonBody<SkipRequest>,
) -> Result<Json<SkipResponse>, ApiError> {
    let params = params(&Ok(Target::Ids(body.ids.clone())));
    let (catalog, store) = (context.state.catalog.clone(), context.state.parking.clone());
    let resource = Resource::Pipeline(pipeline.clone());
    let op = async move {
        let info = pipeline_info(&catalog, &pipeline)?;
        let skipped = ops::skip(&*store, &info, &body.ids, now())
            .await
            .map_err(op_error)?;
        Ok(SkipResponse { skipped })
    };
    let response = context
        .mutate(Action::SkipDlq, resource, params, op)
        .await?;
    Ok(Json(response))
}

/// Delete parked changes, leaving tombstones (operator).
#[utoipa::path(
    post,
    path = "/api/v1/pipelines/{pipeline}/dlq/discard",
    operation_id = "discard_dlq",
    tag = "dlq",
    params(("pipeline" = String, Path, description = "The pipeline id from the config")),
    request_body = DiscardRequest,
    responses(
        (status = 200, description = "The entries discarded", body = DiscardResponse),
        (status = 400, description = "Not exactly one target, or `all` without `confirm: true`", body = crate::error::Problem, content_type = "application/problem+json"),
        (status = 404, description = "No pipeline has this id", body = crate::error::Problem, content_type = "application/problem+json"),
        (status = 429, description = "Over the caller's mutation rate limit", body = crate::error::Problem, content_type = "application/problem+json"),
        ProblemResponses,
    ),
)]
pub async fn discard(
    context: ApiContext,
    Path(pipeline): Path<String>,
    JsonBody(body): JsonBody<DiscardRequest>,
) -> Result<Json<DiscardResponse>, ApiError> {
    let target = match (body.ids, body.all_dead, body.all) {
        (Some(ids), false, false) => Ok(Target::Ids(ids)),
        (None, true, false) => Ok(Target::AllDead),
        (None, false, true) if body.confirm => Ok(Target::All),
        (None, false, true) => Err(ApiError::BadRequest(
            "all deletes every parked change of the pipeline; pass confirm: true".into(),
        )),
        _ => Err(ApiError::BadRequest(
            "give exactly one of ids, all_dead: true and all: true".into(),
        )),
    };
    let params = params(&target);
    let (catalog, store) = (context.state.catalog.clone(), context.state.parking.clone());
    let resource = Resource::Pipeline(pipeline.clone());
    let op = async move {
        let target = target?;
        let info = pipeline_info(&catalog, &pipeline)?;
        let discarded = ops::discard(&*store, &info, target, now())
            .await
            .map_err(op_error)?;
        Ok(DiscardResponse { discarded })
    };
    let response = context
        .mutate(Action::DiscardDlq, resource, params, op)
        .await?;
    Ok(Json(response))
}
