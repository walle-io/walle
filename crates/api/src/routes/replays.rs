//! `/api/v1/pipelines/{pipeline}/replays` and `/api/v1/replays`: replays of the log, the same
//! actions as `walle replay`, through [`crate::ops::replay`]. Starting and cancelling only record
//! intent; a runner picks a replay up.
//!
//! A replay's `keys` are row data, so they are shown only with `read_replay_data` (`data:read`),
//! as a backfill's `filter` is; without it they are left out and the `x-walle-redacted` header
//! names them. So is the message of a failure at one change, which can quote its values. The
//! audit log holds how many keys were given and their table, never a key.

use axum::Json;
use axum::extract::{Path, RawQuery};
use axum::http::{HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use utoipa::{IntoParams, ToSchema};
use walle_core::log::Offset;
use walle_core::replay::{Replay, ReplayFailure, ReplayState, RequestedRange, Selection};

use crate::authz::{Action, Resource};
use crate::context::ApiContext;
use crate::dto::{ReplayErrorView, ReplayRangeView, ReplaySelectionView, ReplayView};
use crate::error::{ApiError, JsonBody, ProblemResponses};
use crate::ops::replay::{self as ops, Deps, OpError, Preview, Progress, StartRequest};
use crate::routes::audit::rfc3339;
use crate::routes::dlq::X_WALLE_REDACTED;
use crate::state::ApiState;

/// The fields a replay loses without `data:read`, as the `x-walle-redacted` header names them.
const REDACTED: &str = "keys,error.message";

/// What stands for the keys of a replay whose stored keys do not decode.
const UNDECODABLE_KEYS: &str = "the stored keys do not decode";

/// How the API says to replay what is left of a trimmed selection.
const FROM_LOG_START: &str = "set from_log_start to replay what is left";

/// One partition's offsets to replay, `[from, to)`.
#[derive(Debug, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct ReplayRangeRequest {
    pub partition: u32,
    pub from: u64,
    /// Absent: the partition's end now.
    #[serde(default)]
    pub to: Option<u64>,
}

/// A replay to start: a time range (`since`, `until`) or offset `ranges`, not both.
#[derive(Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct StartReplayRequest {
    /// Replay what was appended to the log from this time on: RFC 3339 with an offset.
    #[serde(default)]
    pub since: Option<String>,
    /// Up to this time, exclusive: RFC 3339 with an offset. Absent: now.
    #[serde(default)]
    pub until: Option<String>,
    /// Offsets to replay, at most one range per partition.
    #[serde(default)]
    #[schema(max_items = 1024)]
    pub ranges: Vec<ReplayRangeRequest>,
    /// Only these tables, as `schema.table`; absent or empty is every table the pipeline selects.
    #[serde(default)]
    #[schema(max_items = 100)]
    pub tables: Vec<String>,
    /// Only the changes with these keys, of the one table in `tables`: each an object of exactly
    /// its key columns.
    #[serde(default)]
    #[schema(value_type = Vec<Object>, max_items = 1000)]
    pub keys: Vec<Map<String, Value>>,
    /// A `replay.targets` name of the pipeline; absent is its own sink.
    #[serde(default)]
    pub target: Option<String>,
    /// Most changes per second; absent is no limit.
    #[serde(default)]
    #[schema(minimum = 1)]
    pub rate: Option<u32>,
    /// Where part of the selection was trimmed, replay what is left instead of refusing.
    #[serde(default)]
    pub from_log_start: bool,
    /// Only answer what would be replayed, or why not.
    #[serde(default)]
    pub dry_run: bool,
}

impl From<StartReplayRequest> for StartRequest {
    fn from(body: StartReplayRequest) -> Self {
        let range = |r: ReplayRangeRequest| RequestedRange {
            partition: r.partition,
            from: Offset(r.from),
            to: r.to.map(Offset),
        };
        Self {
            since: body.since,
            until: body.until,
            ranges: body.ranges.into_iter().map(range).collect(),
            tables: body.tables,
            keys: body.keys,
            target: body.target,
            rate: body.rate,
            from_log_start: body.from_log_start,
        }
    }
}

/// One partition's range of a dry run.
#[derive(Debug, Serialize, ToSchema)]
pub struct ReplayPreviewRange {
    pub partition: u32,
    pub from: u64,
    pub to: u64,
}

/// What a start would replay now.
#[derive(Debug, Serialize, ToSchema)]
pub struct ReplayPreview {
    pub ranges: Vec<ReplayPreviewRange>,
    /// The log entries in the ranges: an upper bound of the deliveries, counted before the
    /// table, key and pipeline filters.
    pub max_entries: u64,
}

impl From<Preview> for ReplayPreview {
    fn from(preview: Preview) -> Self {
        Self {
            ranges: preview
                .ranges
                .into_iter()
                .map(|r| ReplayPreviewRange {
                    partition: r.partition,
                    from: r.from.0,
                    to: r.to.0,
                })
                .collect(),
            max_entries: preview.max_entries,
        }
    }
}

/// The view of `replay`; its keys and the message of a failure at one change only when `data`.
fn view(replay: Replay, progress: Progress, data: bool) -> ReplayView {
    let warning = replay.warning().map(str::to_owned);
    let (keys, key_count) = match replay.keys {
        Ok(keys) => {
            let count = keys.len() as u64;
            let keys = data.then(|| Value::Array(keys.into_iter().map(Value::Object).collect()));
            (keys, Some(count))
        }
        // Not row data: everyone is told.
        Err(_) => (Some(Value::from(UNDECODABLE_KEYS)), None),
    };
    let error = replay.failure.map(|failure| {
        let row_data = matches!(failure, ReplayFailure::Rejected { .. });
        let (message, partition, offset) = failure.to_columns();
        ReplayErrorView {
            message: (data || !row_data).then_some(message),
            partition,
            offset: offset.map(|o| o.0),
        }
    });
    ReplayView {
        id: replay.id.0,
        pipeline: replay.pipeline,
        source: replay.namespace.0,
        target: replay.target,
        delivery: progress.delivery,
        state: replay.state.into(),
        selection: match replay.selection {
            Selection::Time { since, until } => ReplaySelectionView::Time {
                since: rfc3339(since),
                until: rfc3339(until),
            },
            Selection::Offsets => ReplaySelectionView::Offsets,
        },
        ranges: progress
            .ranges
            .into_iter()
            .map(|r| ReplayRangeView {
                partition: r.partition,
                from: r.from.0,
                to: r.to.0,
                cursor: r.cursor.map(|c| c.0),
            })
            .collect(),
        tables: replay.tables,
        keys,
        key_count,
        rate: replay.rate,
        delivered: replay.counters.delivered,
        filtered: replay.counters.filtered,
        skipped: replay.counters.skipped,
        entries_left: progress.entries_left,
        held_entries: progress.held.map(|h| h.entries),
        held_bytes: progress.held.map(|h| h.bytes),
        error,
        warning,
        epoch: replay.epoch,
        created_by: replay.created_by,
        created_at: rfc3339(replay.created_at),
        updated_at: rfc3339(replay.updated_at),
        finished_at: replay.finished_at.map(rfc3339),
    }
}

/// Whether the caller may see replay keys for `resource`.
fn data_access(context: &ApiContext, resource: Resource) -> bool {
    context.authorize(Action::ReadReplayData, resource).is_ok()
}

fn deps(state: &ApiState) -> Deps<'_> {
    Deps {
        catalog: &state.catalog,
        logs: &state.logs,
        replays: state.replays.as_ref(),
        schemas: state.schemas.as_ref(),
        instances: state.instances.as_ref(),
        retention: state.retention.as_ref(),
    }
}

fn op_error(error: OpError) -> ApiError {
    let coded = |code, error: &OpError| ApiError::Coded {
        status: StatusCode::from_u16(error.status()).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR),
        code,
        detail: error.message(FROM_LOG_START),
        partitions: error.partitions(),
    };
    let not_found = |kind, id| ApiError::NotFound { kind, id };
    match error {
        OpError::UnknownPipeline(id) => not_found("pipeline", id),
        OpError::UnknownTarget(id) => not_found("replay target", id),
        OpError::NotFound(id) => not_found("replay", id),
        OpError::Invalid(_) => coded("invalid_replay", &error),
        OpError::Trimmed { .. } => coded("replay_range_trimmed", &error),
        OpError::Empty(_) => coded("replay_empty", &error),
        OpError::Finished(_) => ApiError::Conflict(error.to_string()),
        OpError::Unavailable(what) => ApiError::Unavailable(what.into()),
    }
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

/// The view of a replay a mutation just changed. The change is made whatever can be read now,
/// so a failed read shows the record alone instead of failing the request.
async fn changed(state: &ApiState, replay: Replay, data: bool) -> ReplayView {
    let progress = match ops::progress(deps(state), std::slice::from_ref(&replay)).await {
        Ok(mut progress) => progress.pop(),
        Err(_) => None,
    };
    let progress = progress.unwrap_or_else(|| ops::recorded_progress(&state.catalog, &replay));
    view(replay, progress, data)
}

/// Start a replay of a pipeline (operator), or with `dry_run` answer what it would replay.
#[utoipa::path(
    post,
    path = "/api/v1/pipelines/{pipeline}/replays",
    operation_id = "start_replay",
    tag = "replays",
    params(("pipeline" = String, Path, description = "The pipeline id from the config")),
    request_body = StartReplayRequest,
    responses(
        (status = 200, description = "With `dry_run`: what a start would replay now; nothing is created or held", body = ReplayPreview),
        (status = 201, description = "The replay created, `pending`", body = ReplayView,
         headers(("x-walle-redacted" = String, description = "Without data:read: `keys,error.message`, the fields left out"))),
        (status = 400, description = "`invalid_replay`: not exactly one of a time range and offset ranges, a time that is not RFC 3339 with an offset, a bad range, table, key or rate, or too many of them", body = crate::error::Problem, content_type = "application/problem+json"),
        (status = 404, description = "No pipeline has this id, or it has no such replay target", body = crate::error::Problem, content_type = "application/problem+json"),
        (status = 409, description = "`replay_range_trimmed`: entries of the selection were trimmed; `partitions` lists them", body = crate::error::Problem, content_type = "application/problem+json"),
        (status = 422, description = "`replay_empty`: nothing in the log matches", body = crate::error::Problem, content_type = "application/problem+json"),
        (status = 429, description = "Over the caller's mutation rate limit", body = crate::error::Problem, content_type = "application/problem+json"),
        ProblemResponses,
    ),
)]
pub async fn start(
    context: ApiContext,
    Path(pipeline): Path<String>,
    JsonBody(body): JsonBody<StartReplayRequest>,
) -> Result<Response, ApiError> {
    let dry_run = body.dry_run;
    let request = StartRequest::from(body);
    let params = ops::audit_params(&pipeline, &request, dry_run);
    let resource = Resource::Pipeline(pipeline.clone());
    let data = data_access(&context, resource.clone());
    let state = context.state.clone();
    if dry_run {
        let op = async move {
            let preview = ops::dry_run(deps(&state), &pipeline, &request)
                .await
                .map_err(op_error)?;
            Ok(ReplayPreview::from(preview))
        };
        let preview = context
            .mutate(Action::StartReplay, resource, params, op)
            .await?;
        return Ok((StatusCode::OK, Json(preview)).into_response());
    }
    let by = context.principal.subject.clone();
    let op = async move {
        let replay = ops::start(deps(&state), &pipeline, &request, Some(&by))
            .await
            .map_err(op_error)?;
        (state.wake_replays)();
        Ok(changed(&state, replay, data).await)
    };
    let created = context
        .mutate_with_status(
            Action::StartReplay,
            resource,
            params,
            StatusCode::CREATED,
            op,
        )
        .await?;
    Ok(respond(StatusCode::CREATED, created, data))
}

/// The query of the list; `state` repeats (`?state=pending&state=running`).
#[derive(Debug, Deserialize, IntoParams)]
#[into_params(parameter_in = Query)]
#[allow(dead_code, reason = "read through RawQuery, since `state` repeats")]
pub struct ReplayQuery {
    /// Only this pipeline's replays.
    pub pipeline: Option<String>,
    /// Only replays in one of these states: `pending`, `running`, `completed`, `cancelled` or
    /// `failed`.
    #[param(style = Form, explode, inline)]
    pub state: Option<Vec<String>>,
}

/// Replays, newest first, optionally of one pipeline or some states.
#[utoipa::path(
    get,
    path = "/api/v1/replays",
    operation_id = "list_replays",
    tag = "replays",
    params(ReplayQuery),
    responses(
        (status = 200, description = "The replays, newest first", body = [ReplayView],
         headers(("x-walle-redacted" = String, description = "Without data:read: `keys,error.message`, the fields left out"))),
        (status = 400, description = "A query parameter is not valid", body = crate::error::Problem, content_type = "application/problem+json"),
        (status = 404, description = "No pipeline has the id in `pipeline`", body = crate::error::Problem, content_type = "application/problem+json"),
        ProblemResponses,
    ),
)]
pub async fn list(context: ApiContext, RawQuery(query): RawQuery) -> Result<Response, ApiError> {
    context.authorize(Action::ReadReplays, Resource::Global)?;
    let data = data_access(&context, Resource::Global);
    let mut pipeline = None;
    let mut states = Vec::new();
    for (key, value) in url::form_urlencoded::parse(query.unwrap_or_default().as_bytes()) {
        match &*key {
            "pipeline" => pipeline = Some(value.into_owned()),
            "state" => states.push(ReplayState::parse(&value).ok_or_else(|| {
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
    if let Some(pipeline) = &pipeline {
        context.state.status.pipeline_entry(pipeline)?;
    }
    let mut replays = context
        .state
        .replays
        .list(pipeline.as_deref(), &states)
        .await
        .map_err(|error| {
            tracing::error!(%error, "cannot read the replays");
            ApiError::Unavailable("replay store unavailable".into())
        })?;
    replays.reverse();
    let progress = ops::progress(deps(&context.state), &replays)
        .await
        .map_err(op_error)?;
    let views: Vec<ReplayView> = replays
        .into_iter()
        .zip(progress)
        .map(|(replay, progress)| view(replay, progress, data))
        .collect();
    Ok(respond(StatusCode::OK, views, data))
}

/// One replay with its progress.
#[utoipa::path(
    get,
    path = "/api/v1/replays/{id}",
    operation_id = "get_replay",
    tag = "replays",
    params(("id" = String, Path, description = "The replay id, `rp-<n>-<random>`")),
    responses(
        (status = 200, description = "The replay", body = ReplayView,
         headers(("x-walle-redacted" = String, description = "Without data:read: `keys,error.message`, the fields left out"))),
        (status = 404, description = "No replay has this id", body = crate::error::Problem, content_type = "application/problem+json"),
        ProblemResponses,
    ),
)]
pub async fn get(context: ApiContext, Path(id): Path<String>) -> Result<Response, ApiError> {
    context.authorize(Action::ReadReplays, Resource::Replay(id.clone()))?;
    let data = data_access(&context, Resource::Replay(id.clone()));
    let replay = ops::find(context.state.replays.as_ref(), &id)
        .await
        .map_err(op_error)?;
    let mut progress = ops::progress(deps(&context.state), std::slice::from_ref(&replay))
        .await
        .map_err(op_error)?;
    let progress = progress.pop().ok_or(ApiError::Internal)?;
    Ok(respond(StatusCode::OK, view(replay, progress, data), data))
}

/// Stop a pending or running replay (operator). Changes already delivered stay delivered. A
/// replay that is cancelled already is answered as it is.
#[utoipa::path(
    post,
    path = "/api/v1/replays/{id}/cancel",
    operation_id = "cancel_replay",
    tag = "replays",
    params(("id" = String, Path, description = "The replay id, `rp-<n>-<random>`")),
    responses(
        (status = 200, description = "The cancelled replay", body = ReplayView,
         headers(("x-walle-redacted" = String, description = "Without data:read: `keys,error.message`, the fields left out"))),
        (status = 404, description = "No replay has this id", body = crate::error::Problem, content_type = "application/problem+json"),
        (status = 409, description = "The replay already completed or failed", body = crate::error::Problem, content_type = "application/problem+json"),
        (status = 429, description = "Over the caller's mutation rate limit", body = crate::error::Problem, content_type = "application/problem+json"),
        ProblemResponses,
    ),
)]
pub async fn cancel(context: ApiContext, Path(id): Path<String>) -> Result<Response, ApiError> {
    let resource = Resource::Replay(id.clone());
    let data = data_access(&context, resource.clone());
    let state = context.state.clone();
    // A caller who may not cancel goes straight to `mutate`, which records the refusal.
    let mut turn = None;
    if context
        .authorize(Action::CancelReplay, resource.clone())
        .is_ok()
    {
        turn = Some(state.replay_cancels.clone().lock_owned().await);
        // One that is cancelled already changes nothing, so it leaves no record. A failed read
        // is the cancel's to report, on record.
        if let Ok(replay) = ops::find(state.replays.as_ref(), &id).await
            && replay.state == ReplayState::Cancelled
        {
            return Ok(respond(
                StatusCode::OK,
                changed(&state, replay, data).await,
                data,
            ));
        }
    }
    let params = serde_json::json!({ "id": id });
    let op = async move {
        // Held until the replay has ended, also when the request is given up.
        let _turn = turn;
        let replay = ops::cancel(deps(&state), &id).await.map_err(op_error)?;
        (state.wake_replays)();
        Ok(changed(&state, replay, data).await)
    };
    let view = context
        .mutate(Action::CancelReplay, resource, params, op)
        .await?;
    Ok(respond(StatusCode::OK, view, data))
}
