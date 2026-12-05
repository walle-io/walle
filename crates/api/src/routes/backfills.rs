//! `/api/v1/backfills`: table backfills (D18), the same actions as `walle backfill`, through
//! [`crate::ops::backfill`]. Starting and cancelling only record intent; the source's reader acts
//! within its poll interval.
//!
//! A backfill's `filter` is SQL that can hold row values (`email = '…'`), so it is shown only with
//! `read_backfill_data` (`data:read`); without it, it is left out and the `x-walle-redacted`
//! header names it. The audit log, which only admins read, keeps it. So are the given-up keys
//! (`gave_up.recent_keys`) and the bounds of each key range (`ranges[].lo`, `ranges[].hi`), which
//! are row data; their counts stay visible.

use axum::Json;
use axum::extract::{Path, RawQuery};
use axum::http::{HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use serde::{Deserialize, Serialize};
use utoipa::{IntoParams, ToSchema};
use walle_core::SourceId;
use walle_core::backfill::{Backfill, BackfillError, BackfillState, KeySource, RangeState};

use crate::authz::{Action, Resource};
use crate::context::ApiContext;
use crate::error::{ApiError, JsonBody, ProblemResponses};
use crate::ops::backfill::{self as ops, OpError, SourceInfo, StartError, StartRequest};
use crate::routes::audit::rfc3339;
use crate::routes::dlq::X_WALLE_REDACTED;

/// The fields a backfill loses without `data:read`, as the `x-walle-redacted` header names them.
const REDACTED: &str = "filter,gave_up.recent_keys,ranges.lo,ranges.hi";

/// Where a backfill is in its life.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, ToSchema)]
#[serde(rename_all = "snake_case")]
#[schema(as = BackfillState)]
pub enum BackfillStateDto {
    /// Waiting for the source's reader.
    Pending,
    /// The reader is copying it.
    Running,
    /// Every row was copied.
    Completed,
    /// Stopped by an operator; rows already copied stay delivered.
    Cancelled,
    /// Stopped by an error, in `error`.
    Failed,
}

impl From<BackfillState> for BackfillStateDto {
    fn from(state: BackfillState) -> Self {
        match state {
            BackfillState::Pending => Self::Pending,
            BackfillState::Running => Self::Running,
            BackfillState::Completed => Self::Completed,
            BackfillState::Cancelled => Self::Cancelled,
            BackfillState::Failed => Self::Failed,
        }
    }
}

/// Where a backfill's key columns come from.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, ToSchema)]
#[serde(rename_all = "snake_case")]
#[schema(as = KeySource)]
pub enum KeySourceDto {
    /// The table's primary key.
    PrimaryKey,
    /// The table's replica identity index (no primary key).
    ReplicaIdentity,
    /// The unique key the operator declared (`key`).
    Declared,
}

impl From<KeySource> for KeySourceDto {
    fn from(source: KeySource) -> Self {
        match source {
            KeySource::PrimaryKey => Self::PrimaryKey,
            KeySource::ReplicaIdentity => Self::ReplicaIdentity,
            KeySource::Declared => Self::Declared,
        }
    }
}

/// The state names a `state` query parameter accepts.
fn parse_state(name: &str) -> Option<BackfillState> {
    Some(match name {
        "pending" => BackfillState::Pending,
        "running" => BackfillState::Running,
        "completed" => BackfillState::Completed,
        "cancelled" => BackfillState::Cancelled,
        "failed" => BackfillState::Failed,
        _ => return None,
    })
}

/// The follow-up keys a backfill gave up on: a key evicted by partial updates on each of its
/// three re-reads keeps its unchanged TOAST columns absent until its next full image.
#[derive(Debug, Serialize, ToSchema)]
pub struct GaveUpView {
    /// How many keys were given up, in total.
    pub count: u64,
    /// The most recent given-up keys (at most 100, oldest first), one entry per key column as
    /// text (`null` for NULL). Key values are row data: only with `data:read`.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(value_type = Option<Vec<Vec<Option<String>>>>)]
    pub recent_keys: Option<Vec<Vec<Option<String>>>>,
}

/// One key range of a backfill: the rows whose first key column is in `lo..hi`.
#[derive(Debug, Serialize, ToSchema)]
pub struct RangeView {
    /// The range's number, from 0, in key order.
    pub no: u32,
    /// The first key column's lower bound, inclusive, as text; `null` for no lower bound. Bounds
    /// are row data: only with `data:read`.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(value_type = Option<String>)]
    pub lo: Option<Option<String>>,
    /// The upper bound, exclusive; `null` for no upper bound. Only with `data:read`.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(value_type = Option<String>)]
    pub hi: Option<Option<String>>,
    /// The range's scan reached its end (follow-ups may still be pending).
    pub exhausted: bool,
    /// Rows copied from the range so far.
    pub rows: u64,
    pub chunks: u64,
    /// Rows of the range dropped because a pipeline's filter or table selection excluded them.
    pub evicted: u64,
    /// Keys of the range waiting to be read again.
    pub followups: u64,
    /// Keys of the range given up on.
    pub gave_up: u64,
}

impl RangeView {
    fn new(r: RangeState, data: bool) -> Self {
        Self {
            no: r.spec.no,
            lo: data.then_some(r.spec.lo),
            hi: data.then_some(r.spec.hi),
            exhausted: r.exhausted,
            rows: r.rows,
            chunks: r.chunks,
            evicted: r.evicted,
            followups: r.followups.len() as u64,
            gave_up: r.gave_up,
        }
    }
}

/// One table backfill. The resume cursor, which holds key values, is not shown.
#[derive(Debug, Serialize, ToSchema)]
pub struct BackfillView {
    /// `bf-<n>`.
    pub id: String,
    pub source: String,
    pub namespace: String,
    pub table: String,
    /// The SQL expression restricting the copied rows, which can hold row values; `null` for
    /// every row. Only with `data:read`.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(value_type = Option<String>)]
    pub filter: Option<Option<String>>,
    /// The pipelines that receive the rows; `null` for every pipeline of the source.
    #[schema(required = true)]
    pub pipelines: Option<Vec<String>>,
    /// The initial-snapshot key (`source` or `pipeline:<id>`) of a backfill walle created itself;
    /// `null` for an operator's.
    #[schema(required = true)]
    pub initial: Option<String>,
    pub state: BackfillStateDto,
    /// The key columns the operator declared; `null` to resolve them from the table.
    #[schema(required = true)]
    pub key: Option<Vec<String>>,
    /// Where the key the table is read in comes from; `null` until the reader starts it.
    #[schema(required = true)]
    pub key_source: Option<KeySourceDto>,
    /// The key columns the table is read in, in order; `null` until the reader resolved them.
    #[schema(required = true)]
    pub key_columns: Option<Vec<String>>,
    /// Rows copied so far.
    pub rows: u64,
    pub chunks: u64,
    /// Rows dropped because a pipeline's filter or table selection excluded them.
    pub evicted: u64,
    /// How many key ranges are read at once (1 to 64) as the start asked; `null` for the
    /// source's `backfill.parallelism`.
    #[schema(required = true)]
    pub parallelism: Option<u32>,
    /// The key ranges the table is read in, in order, with their own progress; empty until the
    /// reader planned the table. One range for a table read as a whole.
    pub ranges: Vec<RangeView>,
    /// Keys waiting to be read again, over all ranges.
    pub followups: u64,
    /// The follow-up keys given up on; the backfill still completes.
    pub gave_up: GaveUpView,
    /// The planner's row estimate, once the reader started; `null` before.
    #[schema(required = true)]
    pub estimated_rows: Option<u64>,
    /// Why it failed; while pending or running, the last failure the reader retried.
    #[schema(required = true)]
    pub error: Option<String>,
    /// RFC 3339, UTC.
    pub created_at: String,
    /// RFC 3339, UTC.
    pub updated_at: String,
    /// When it completed, was cancelled or failed (RFC 3339, UTC); `null` while it runs.
    #[schema(required = true)]
    pub finished_at: Option<String>,
}

impl BackfillView {
    /// The view of `b`; its `filter`, given-up keys and range bounds only when `data` (the caller
    /// has `data:read`).
    fn new(b: Backfill, data: bool) -> Self {
        Self {
            id: b.id,
            source: b.source_id.0,
            namespace: b.namespace,
            table: b.table,
            filter: data.then_some(b.filter),
            pipelines: b.pipelines,
            initial: b.initial,
            state: b.state.into(),
            key: b.key,
            key_source: b.key_source.map(Into::into),
            key_columns: b.key_columns,
            rows: b.rows,
            chunks: b.chunks,
            evicted: b.evicted,
            parallelism: b.parallelism,
            followups: b.ranges.iter().map(|r| r.followups.len() as u64).sum(),
            ranges: b
                .ranges
                .into_iter()
                .map(|r| RangeView::new(r, data))
                .collect(),
            gave_up: GaveUpView {
                count: b.gave_up,
                recent_keys: data.then_some(b.gave_up_keys),
            },
            estimated_rows: b.estimated_rows,
            error: b.error,
            created_at: rfc3339(b.created_at),
            updated_at: rfc3339(b.updated_at),
            finished_at: b.finished_at.map(rfc3339),
        }
    }
}

/// Whether the caller may see backfill filters for `resource`.
fn data_access(context: &ApiContext, resource: Resource) -> bool {
    context
        .authorize(Action::ReadBackfillData, resource)
        .is_ok()
}

/// `body` as JSON with `status`, with the redaction header when `data` is false.
fn respond(status: StatusCode, body: impl Serialize, data: bool) -> Response {
    let mut response = (status, Json(body)).into_response();
    if !data {
        response
            .headers_mut()
            .insert(X_WALLE_REDACTED, HeaderValue::from_static(REDACTED));
    }
    response
}

/// The query of the list; `state` repeats (`?state=pending&state=running`).
#[derive(Debug, Deserialize, IntoParams)]
#[into_params(parameter_in = Query)]
#[allow(dead_code, reason = "read through RawQuery, since `state` repeats")]
pub struct BackfillQuery {
    /// Only this source's backfills.
    pub source: Option<String>,
    /// Only backfills in one of these states: `pending`, `running`, `completed`, `cancelled` or
    /// `failed`.
    #[param(style = Form, explode, inline)]
    pub state: Option<Vec<String>>,
}

/// Starts one backfill per table.
#[derive(Debug, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct StartBackfillRequest {
    /// The source id from the config.
    pub source: String,
    /// Tables to copy, as `schema.table`, at least one. A table must be published and have a
    /// key (its primary key, its replica identity index, or `key`), or its backfill fails with the
    /// reason.
    pub tables: Vec<String>,
    /// A SQL boolean expression restricting the copied rows (checked by the reader).
    #[serde(default)]
    pub filter: Option<String>,
    /// Deliver only to these pipelines of the source; empty or absent is every pipeline.
    #[serde(default)]
    pub pipelines: Vec<String>,
    /// Key columns to read the tables in, in order: exactly the key columns of a valid,
    /// non-partial, non-expression, non-deferrable unique btree index over NOT NULL columns
    /// (checked by the reader). Absent: the primary key, else the replica identity index.
    #[serde(default)]
    pub key: Option<Vec<String>>,
    /// Key ranges to read each table in at once, 1 to 64. Absent: the source's
    /// `backfill.parallelism`. A value above the source's `backfill.max_connections` is accepted:
    /// reads are capped by the source's connection permits, so the extra ranges wait for one.
    #[serde(default)]
    pub parallelism: Option<u32>,
}

fn store_unavailable(error: &BackfillError) -> ApiError {
    tracing::error!(%error, "cannot read or change backfills");
    ApiError::Unavailable("backfill store unavailable".into())
}

fn backfill_error(error: BackfillError) -> ApiError {
    match error {
        BackfillError::NotFound(id) => ApiError::NotFound {
            kind: "backfill",
            id,
        },
        BackfillError::InvalidTransition { .. } | BackfillError::Fenced { .. } => {
            ApiError::Conflict(error.to_string())
        }
        BackfillError::Backend(_) | BackfillError::EmptyPlan(_) => store_unavailable(&error),
    }
}

fn op_error(error: OpError) -> ApiError {
    match error {
        OpError::UnknownSource(source) => ApiError::NotFound {
            kind: "source",
            id: source,
        },
        OpError::UnknownPipeline { .. }
        | OpError::BadTable(_)
        | OpError::DuplicateTable(_)
        | OpError::NoTables
        | OpError::BadKey(_)
        | OpError::BadParallelism(_) => ApiError::BadRequest(error.to_string()),
    }
}

/// A failed start. When some backfills exist already, the detail names them, since a retry of
/// the whole start would create them again.
fn start_error(failed: StartError) -> ApiError {
    if failed.created.is_empty() {
        return backfill_error(failed.error);
    }
    let ids: Vec<&str> = failed.created.iter().map(|b| b.id.as_str()).collect();
    tracing::error!(error = %failed.error, created = ?ids, "cannot create every backfill");
    ApiError::Unavailable(format!(
        "backfill store unavailable after creating {}; do not start those tables again",
        ids.join(", ")
    ))
}

/// Backfills in id order, optionally of one source or some states.
#[utoipa::path(
    get,
    path = "/api/v1/backfills",
    operation_id = "list_backfills",
    tag = "backfills",
    params(BackfillQuery),
    responses(
        (status = 200, description = "The backfills, in id order", body = [BackfillView],
         headers(("x-walle-redacted" = String, description = "Without data:read: `filter,gave_up.recent_keys,ranges.lo,ranges.hi`, the fields left out"))),
        (status = 400, description = "A query parameter is not valid", body = crate::error::Problem, content_type = "application/problem+json"),
        (status = 404, description = "No source has the id in `source`", body = crate::error::Problem, content_type = "application/problem+json"),
        ProblemResponses,
    ),
)]
pub async fn list(context: ApiContext, RawQuery(query): RawQuery) -> Result<Response, ApiError> {
    context.authorize(Action::ReadBackfills, Resource::Global)?;
    let data = data_access(&context, Resource::Global);
    let mut source = None;
    let mut states = Vec::new();
    for (key, value) in url::form_urlencoded::parse(query.unwrap_or_default().as_bytes()) {
        match &*key {
            "source" => source = Some(value.into_owned()),
            "state" => states.push(parse_state(&value).ok_or_else(|| {
                ApiError::BadRequest(format!(
                    "state {value:?} is not one of pending, running, completed, cancelled, failed"
                ))
            })?),
            other => {
                return Err(ApiError::BadRequest(format!(
                    "unknown query parameter {other:?}"
                )));
            }
        }
    }
    if let Some(source) = &source
        && !context
            .state
            .catalog
            .sources
            .iter()
            .any(|s| s.description.id == *source)
    {
        return Err(ApiError::NotFound {
            kind: "source",
            id: source.clone(),
        });
    }
    let source = source.map(SourceId);
    let backfills = context
        .state
        .backfills
        .list(source.as_ref(), &states)
        .await
        .map_err(backfill_error)?;
    let views: Vec<BackfillView> = backfills
        .into_iter()
        .map(|b| BackfillView::new(b, data))
        .collect();
    Ok(respond(StatusCode::OK, views, data))
}

/// One backfill with its progress.
#[utoipa::path(
    get,
    path = "/api/v1/backfills/{id}",
    operation_id = "get_backfill",
    tag = "backfills",
    params(("id" = String, Path, description = "The backfill id, `bf-<n>`")),
    responses(
        (status = 200, description = "The backfill", body = BackfillView,
         headers(("x-walle-redacted" = String, description = "Without data:read: `filter,gave_up.recent_keys,ranges.lo,ranges.hi`, the fields left out"))),
        (status = 404, description = "No backfill has this id", body = crate::error::Problem, content_type = "application/problem+json"),
        ProblemResponses,
    ),
)]
pub async fn get(context: ApiContext, Path(id): Path<String>) -> Result<Response, ApiError> {
    context.authorize(Action::ReadBackfills, Resource::Backfill(id.clone()))?;
    let data = data_access(&context, Resource::Backfill(id.clone()));
    let backfill = context
        .state
        .backfills
        .get(&id)
        .await
        .map_err(backfill_error)?
        .ok_or(ApiError::NotFound {
            kind: "backfill",
            id,
        })?;
    Ok(respond(
        StatusCode::OK,
        BackfillView::new(backfill, data),
        data,
    ))
}

/// Start a backfill of each table (operator). Only records intent: the source's reader copies
/// the tables within its poll interval.
#[utoipa::path(
    post,
    path = "/api/v1/backfills",
    operation_id = "start_backfills",
    tag = "backfills",
    request_body = StartBackfillRequest,
    responses(
        (status = 201, description = "The backfills created, one per table, in request order", body = [BackfillView],
         headers(("x-walle-redacted" = String, description = "Without data:read: `filter,gave_up.recent_keys,ranges.lo,ranges.hi`, the fields left out"))),
        (status = 400, description = "No table, a table that is not `schema.table` or is given twice, a pipeline that does not read the source, a `key` with no column, an empty one or one given twice, or a `parallelism` outside 1 to 64", body = crate::error::Problem, content_type = "application/problem+json"),
        (status = 404, description = "No source has this id", body = crate::error::Problem, content_type = "application/problem+json"),
        (status = 429, description = "Over the caller's mutation rate limit", body = crate::error::Problem, content_type = "application/problem+json"),
        ProblemResponses,
    ),
)]
pub async fn start(
    context: ApiContext,
    JsonBody(body): JsonBody<StartBackfillRequest>,
) -> Result<Response, ApiError> {
    let mut params = serde_json::json!({
        "source": body.source,
        "tables": body.tables,
        "filter": body.filter,
        "pipelines": body.pipelines,
    });
    if let Some(key) = &body.key {
        params["key"] = serde_json::json!(key);
    }
    if let Some(parallelism) = body.parallelism {
        params["parallelism"] = serde_json::json!(parallelism);
    }
    let resource = Resource::Source(body.source.clone());
    let data = data_access(&context, resource.clone());
    let state = context.state.clone();
    let op = async move {
        let sources = SourceInfo::from_catalog(&state.catalog);
        let plan = ops::plan_start(
            &sources,
            &StartRequest {
                source: body.source,
                tables: body.tables,
                filter: body.filter,
                pipelines: body.pipelines,
                key: body.key,
                parallelism: body.parallelism,
            },
        )
        .map_err(op_error)?;
        let created = ops::start(&*state.backfills, plan)
            .await
            .map_err(start_error)?;
        Ok(created
            .into_iter()
            .map(|b| BackfillView::new(b, data))
            .collect::<Vec<_>>())
    };
    let created = context
        .mutate_with_status(
            Action::StartBackfill,
            resource,
            params,
            StatusCode::CREATED,
            op,
        )
        .await?;
    Ok(respond(StatusCode::CREATED, created, data))
}

/// Stop a pending or running backfill (operator). Rows already copied stay delivered.
#[utoipa::path(
    post,
    path = "/api/v1/backfills/{id}/cancel",
    operation_id = "cancel_backfill",
    tag = "backfills",
    params(("id" = String, Path, description = "The backfill id, `bf-<n>`")),
    responses(
        (status = 200, description = "The cancelled backfill", body = BackfillView,
         headers(("x-walle-redacted" = String, description = "Without data:read: `filter,gave_up.recent_keys,ranges.lo,ranges.hi`, the fields left out"))),
        (status = 404, description = "No backfill has this id", body = crate::error::Problem, content_type = "application/problem+json"),
        (status = 409, description = "The backfill already completed, failed or was cancelled", body = crate::error::Problem, content_type = "application/problem+json"),
        (status = 429, description = "Over the caller's mutation rate limit", body = crate::error::Problem, content_type = "application/problem+json"),
        ProblemResponses,
    ),
)]
pub async fn cancel(context: ApiContext, Path(id): Path<String>) -> Result<Response, ApiError> {
    let params = serde_json::json!({ "id": id });
    let resource = Resource::Backfill(id.clone());
    let data = data_access(&context, resource.clone());
    let store = context.state.backfills.clone();
    let op = async move {
        let cancelled = store.cancel(&id).await.map_err(backfill_error)?;
        Ok(BackfillView::new(cancelled, data))
    };
    let view = context
        .mutate(Action::CancelBackfill, resource, params, op)
        .await?;
    Ok(respond(StatusCode::OK, view, data))
}
