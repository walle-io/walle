//! `POST /api/v1/pipelines/{pipeline}/dry-run` and `GET /api/v1/pipelines/{pipeline}/samples`:
//! the developer loop (plan 16d, D7 to D11).
//!
//! Both read the newest changes the log still retains for the pipeline ([`samples::latest`]),
//! waiting up to `wait_ms` for new ones when it holds fewer than `limit`, then run them through
//! the pipeline's [`DevLoop`] chain, which delivers nothing. A dry run answers each sample's
//! change as step 5 receives it and its outcome; an export answers those changes as JSON Lines.
//! Neither returns the raw log row (D7).
//!
//! Both are audited through [`ApiContext::mutate`] with their parameters only, never row data,
//! and count against the mutation rate limit (D9). One of them runs at a time per pipeline in
//! this process: another answers `409` (D10). They sit outside the API's 30 s request timeout,
//! with a 25 s deadline of their own: a chain still running at it goes on in the background
//! (holding the pipeline's busy flag) and the request answers `503`. Each one that gets past
//! authorization and finds the pipeline is counted in `walle.devloop.runs`: `ok`, `busy` (`409`,
//! or the stuck calls' `503`) or `error` (any other refusal or failure, every `400` the handler returns: the extractors' own `400`s, a
//! malformed JSON body or an unparsable query, come before it and are not counted).

use std::sync::Arc;
use std::time::Duration;

use axum::Json;
use axum::extract::{Path, Query};
use axum::http::{HeaderName, HeaderValue, header};
use axum::response::{IntoResponse, Response};
use opentelemetry::KeyValue;
use serde::{Deserialize, Serialize};
use tokio::time::Instant;
use utoipa::{IntoParams, ToSchema};
use walle_core::log::LogStore;
use walle_core::payload::ChangeV1;
use walle_core::{Change, Op, Route, RouteValue, SourceId};
use walle_worker::chain::{Skipped, Trial, TrialOutcome};

use crate::authz::{Action, Resource};
use crate::context::ApiContext;
use crate::devloop::{DevLoop, Running};
use crate::error::{ApiError, JsonBody, ProblemResponses};
use crate::ops::backfill::parse_table;
use crate::ops::samples::{self, SCAN_BOUND, SampleQuery, Samples};
use crate::routes::tail::parse_op;
use crate::state::ApiState;

/// The largest `limit` (D10).
pub const MAX_LIMIT: u16 = 200;

/// `limit` when it is not given.
pub const DEFAULT_LIMIT: u16 = 20;

/// The largest `wait_ms` (D3).
pub const MAX_WAIT_MS: u32 = 20_000;

/// `wait_ms` when it is not given (D3).
pub const DEFAULT_WAIT_MS: u32 = 10_000;

/// The media type of an export.
pub const JSONL: &str = "application/jsonl";

/// The export's header with how many sampled changes failed or would retry before step 5, and
/// so are not in its body (ruling P8).
pub const SKIPPED: HeaderName = HeaderName::from_static("walle-skipped");

/// The export's header with why the first of them was left out, when any was, in its stage
/// form only (`<stage> failed` or `would_retry`): never the message text, which can quote row
/// data.
pub const SKIPPED_REASON: HeaderName = HeaderName::from_static("walle-skipped-reason");

/// The export's header with what to do about an empty body (ruling P16).
pub const HINT: HeaderName = HeaderName::from_static("walle-hint");

/// The dry run's hint when the log held none of the pipeline's changes (D7).
pub const EMPTY_LOG_HINT: &str = "the log holds none of this pipeline's changes: set \
                                  `log.retention.keep` to keep delivered changes to try against";

/// The export's hint when the scan read log entries but none was a row change of the pipeline
/// (an export samples row changes only).
pub const NO_ROW_CHANGES_HINT: &str =
    "the log holds no row changes (insert, update, delete, read) for this pipeline";

/// Why an export has no lines, though `sampled` changes were sampled: none (the log held none of
/// the pipeline's changes, `log_hint`, or, when the scan `scanned` entries, no row changes of
/// it), or each was filtered before the Python functions or skipped.
pub fn empty_export_hint(sampled: usize, scanned: usize, log_hint: &str) -> String {
    match sampled {
        0 if scanned > 0 => NO_ROW_CHANGES_HINT.to_owned(),
        0 => log_hint.to_owned(),
        1 => "the one change sampled was filtered before the Python functions, or skipped".into(),
        n => format!(
            "none of the {n} changes sampled reached the Python functions: each was filtered or skipped"
        ),
    }
}

/// The message of a dry run or export of a pipeline whose functions failed to load in this
/// API-only process (ruling P15).
pub fn functions_unavailable(reason: &str) -> String {
    format!("dry runs are unavailable: functions failed to load: {reason}")
}

/// Why an export is refused for `op`: Python functions receive row changes only, and the export
/// is their input, so it holds row changes only. A dry run takes every op.
pub fn export_op_check(op: Option<Op>) -> Result<(), String> {
    match op {
        Some(op @ (Op::Truncate | Op::Message)) => Err(format!(
            "an export holds row changes only: op {} is not an input of Python functions \
             (use insert, update, delete or read)",
            if op == Op::Truncate {
                "truncate"
            } else {
                "message"
            }
        )),
        _ => Ok(()),
    }
}

/// Why a request was refused while its chain's stuck Python calls are at their cap (D5).
const BUSY_STUCK: &str = "dry runs are busy (stuck calls)";

fn default_limit() -> u16 {
    DEFAULT_LIMIT
}

fn default_wait_ms() -> u32 {
    DEFAULT_WAIT_MS
}

/// What to dry-run.
#[derive(Debug, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct DryRunRequest {
    /// Most samples, 1 to 200.
    #[serde(default = "default_limit")]
    #[schema(minimum = 1, maximum = 200, default = 20)]
    pub limit: u16,
    /// Only changes of this table, as `schema.table`.
    pub table: Option<String>,
    /// Only changes with this op: `insert`, `update`, `delete`, `truncate`, `message` or
    /// `read`.
    pub op: Option<String>,
    /// How long to wait for new changes when the log holds fewer than `limit`, in
    /// milliseconds, 0 to 20000.
    #[serde(default = "default_wait_ms")]
    #[schema(maximum = 20000, default = 10000)]
    pub wait_ms: u32,
}

/// What to export.
#[derive(Debug, Deserialize, IntoParams)]
#[into_params(parameter_in = Query)]
pub struct SamplesQuery {
    /// Most samples, 1 to 200 (default 20).
    #[param(minimum = 1, maximum = 200)]
    pub limit: Option<u16>,
    /// Only changes of this table, as `schema.table`.
    pub table: Option<String>,
    /// Only changes with this op: `insert`, `update`, `delete` or `read` (a backfill row). An
    /// export holds row changes only, so `truncate` and `message` are refused.
    pub op: Option<String>,
    /// How long to wait for new changes when the log holds fewer than `limit`, in
    /// milliseconds, 0 to 20000 (default 10000).
    #[param(maximum = 20000)]
    pub wait_ms: Option<u32>,
}

/// A dry run's samples, newest first.
#[derive(Debug, Serialize, ToSchema)]
pub struct DryRunResponse {
    pub samples: Vec<DryRunSample>,
    /// How many samples the log held when the request began.
    pub from_log: u32,
    /// How many samples were appended while it waited.
    pub waited: u32,
    /// Log entries read, matching or not.
    pub scanned: u32,
    /// What to do when the log held none of the pipeline's changes.
    #[schema(required = true)]
    pub hint: Option<String>,
}

/// One sample: where it is in the log, the change as the pipeline's functions receive it, and
/// how it would leave the transform.
#[derive(Debug, Serialize, ToSchema)]
pub struct DryRunSample {
    /// Its partition of the internal log.
    pub partition: u32,
    /// Its offset in that partition.
    pub offset: u64,
    /// The change in payload v1 as step 5 (the Python functions) receives it: after
    /// enrichment and the built-ins, so masks and hashes are applied. One per built-in output;
    /// empty when the change was filtered, failed or would retry before step 5.
    #[schema(value_type = Vec<Object>)]
    pub staged: Vec<serde_json::Value>,
    pub outcome: DryRunOutcome,
}

/// How a change would leave the transform.
#[derive(Debug, Serialize, ToSchema)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum DryRunOutcome {
    /// The outputs the sink would receive.
    Delivered { outputs: Vec<DryRunOutput> },
    /// Dropped: `table`, `op`, `filter`, `drop_if`, `explode_empty` or `python`.
    Filtered { reason: String },
    /// A stage failed it: `filter`, `route`, `columns`, `compute`, `enrich`, `python` or
    /// `schema` (the schema registry could not be read for it).
    Failed { stage: String, message: String },
    /// A failure the worker would retry: an enrichment lookup error, a Python timeout, or the
    /// dry runs' stuck calls at their cap.
    WouldRetry { reason: String },
}

/// One output of a delivered change.
#[derive(Debug, Serialize, ToSchema)]
pub struct DryRunOutput {
    /// The change in payload v1.
    #[schema(value_type = Object)]
    pub change: serde_json::Value,
    /// What the pipeline's `route` expressions chose: each field's text, or map of text.
    #[schema(value_type = Option<Object>, required = true)]
    pub route: Option<serde_json::Value>,
}

/// The request's parameters, as given and as audited.
#[derive(Debug, Clone)]
struct Params {
    limit: u16,
    table: Option<String>,
    op: Option<String>,
    wait_ms: u32,
}

impl Params {
    /// The audit log's params: never row data (D9).
    fn audit(&self) -> serde_json::Value {
        serde_json::json!({
            "limit": self.limit,
            "table": self.table,
            "op": self.op,
            "wait_ms": self.wait_ms,
        })
    }

    fn query(&self, kind: Kind) -> Result<SampleQuery, ApiError> {
        if !(1..=MAX_LIMIT).contains(&self.limit) {
            return Err(ApiError::BadRequest(format!(
                "limit {} is not between 1 and {MAX_LIMIT}",
                self.limit
            )));
        }
        if self.wait_ms > MAX_WAIT_MS {
            return Err(ApiError::BadRequest(format!(
                "wait_ms {} is over {MAX_WAIT_MS}",
                self.wait_ms
            )));
        }
        let table = self
            .table
            .as_deref()
            .map(|t| {
                parse_table(t)
                    .map(|(ns, t)| (ns.to_owned(), t.to_owned()))
                    .map_err(|e| ApiError::BadRequest(e.to_string()))
            })
            .transpose()?;
        let op = self.op.as_deref().map(parse_op).transpose()?;
        let rows_only = matches!(kind, Kind::Export);
        if rows_only {
            export_op_check(op).map_err(ApiError::BadRequest)?;
        }
        Ok(SampleQuery {
            limit: usize::from(self.limit),
            table,
            op,
            rows_only,
            wait: Duration::from_millis(u64::from(self.wait_ms)),
            scan: SCAN_BOUND,
        })
    }
}

#[derive(Debug, Clone, Copy)]
enum Kind {
    DryRun,
    Export,
}

impl Kind {
    fn as_str(self) -> &'static str {
        match self {
            Self::DryRun => "dry_run",
            Self::Export => "export",
        }
    }

    fn action(self) -> Action {
        match self {
            Self::DryRun => Action::DryRunPipeline,
            Self::Export => Action::ExportSamples,
        }
    }
}

/// When a request must have finished, and how long after it began that is.
#[derive(Debug, Clone, Copy)]
struct Deadline {
    at: Instant,
    limit: Duration,
}

/// A failed run, and the `outcome` it counts as; `None` (an unknown pipeline) counts nothing,
/// so a caller cannot make up label values.
struct Failed {
    error: ApiError,
    outcome: Option<&'static str>,
}

impl From<ApiError> for Failed {
    fn from(error: ApiError) -> Self {
        Self {
            error,
            outcome: Some("error"),
        }
    }
}

fn busy(error: ApiError) -> Failed {
    Failed {
        error,
        outcome: Some("busy"),
    }
}

fn past_deadline(kind: Kind, limit: Duration) -> ApiError {
    let what = match kind {
        Kind::DryRun => "the dry run",
        Kind::Export => "the export",
    };
    ApiError::Unavailable(format!(
        "{what} did not finish within {} s; try a smaller limit or wait_ms",
        limit.as_secs_f64()
    ))
}

fn log_unavailable(error: impl std::fmt::Display, pipeline: &str) -> ApiError {
    tracing::error!(%error, pipeline, "cannot read the samples of a dry run or export");
    ApiError::Unavailable("the log is unavailable".into())
}

/// The samples of `pipeline` for `params`, with the pipeline marked busy until the returned
/// guard drops, and the request's deadline, its dev loop's from `started`.
async fn sample(
    state: &ApiState,
    pipeline: &str,
    params: &Params,
    kind: Kind,
    started: Instant,
) -> Result<(Samples, Running, Deadline), Failed> {
    let not_found = || Failed {
        error: ApiError::NotFound {
            kind: "pipeline",
            id: pipeline.to_owned(),
        },
        outcome: None,
    };
    let entry = state
        .catalog
        .pipelines
        .iter()
        .find(|p| p.description.id == pipeline)
        .ok_or_else(not_found)?;
    if let Some(reason) = state.devloop_unavailable.get(pipeline) {
        return Err(ApiError::Unavailable(functions_unavailable(reason)).into());
    }
    let devloop: &Arc<DevLoop> = state.devloop.get(pipeline).ok_or_else(not_found)?;
    let query = params.query(kind)?;
    let source = SourceId(entry.description.source.clone());
    let log: &Arc<dyn LogStore> = state
        .logs
        .get(&source)
        .ok_or_else(|| log_unavailable("no view of the source's log", pipeline))?;
    // Only a dry run calls Python; an export stops before step 5.
    if matches!(kind, Kind::DryRun) && devloop.chain().busy_stuck() {
        return Err(busy(ApiError::Unavailable(BUSY_STUCK.into())));
    }
    let deadline = Deadline {
        at: started + devloop.deadline(),
        limit: devloop.deadline(),
    };
    let running = devloop.start().ok_or_else(|| {
        busy(ApiError::Conflict(format!(
            "a dry run or export of pipeline {pipeline:?} is running"
        )))
    })?;
    let read = samples::latest(
        log,
        Some(&state.tail),
        state.tail.schemas(),
        &source,
        pipeline,
        &entry.transform,
        &query,
    );
    let samples = tokio::time::timeout_at(deadline.at, read)
        .await
        .map_err(|_| past_deadline(kind, deadline.limit))?
        .map_err(|error| log_unavailable(error, pipeline))?;
    Ok((samples, running, deadline))
}

/// `work` on the pipeline's chain, in a task of its own that keeps the pipeline busy (holds
/// `running`) until it ends: past `deadline` the request stops waiting for it, the task goes on.
async fn on_chain<T: Send + 'static>(
    running: Running,
    kind: Kind,
    deadline: Deadline,
    work: impl Future<Output = T> + Send + 'static,
) -> Result<T, ApiError> {
    let task = tokio::spawn(async move {
        let done = work.await;
        drop(running);
        done
    });
    match tokio::time::timeout_at(deadline.at, task).await {
        Ok(Ok(done)) => Ok(done),
        Ok(Err(error)) => {
            tracing::error!(%error, "a dry run or export stopped unexpectedly");
            Err(ApiError::Internal)
        }
        Err(_) => Err(past_deadline(kind, deadline.limit)),
    }
}

/// Runs `run` as `context`'s caller, audited as `kind`'s action on `pipeline` with `params`,
/// and counts it.
async fn audited<T: Send + 'static>(
    context: &ApiContext,
    pipeline: &str,
    params: &Params,
    kind: Kind,
    run: impl Future<Output = Result<T, Failed>> + Send + 'static,
) -> Result<T, ApiError> {
    let metrics = context.state.devloop_metrics.clone();
    let label = pipeline.to_owned();
    let op = async move {
        let (result, outcome) = match run.await {
            Ok(done) => (Ok(done), Some("ok")),
            Err(Failed { error, outcome }) => (Err(error), outcome),
        };
        if let Some(outcome) = outcome {
            metrics.runs.add(
                1,
                &[
                    KeyValue::new("pipeline", label),
                    KeyValue::new("kind", kind.as_str()),
                    KeyValue::new("outcome", outcome),
                ],
            );
        }
        result
    };
    let resource = Resource::Pipeline(pipeline.to_owned());
    context
        .mutate(kind.action(), resource, params.audit(), op)
        .await
}

fn v1(change: &Change) -> Result<serde_json::Value, serde_json::Error> {
    serde_json::to_value(ChangeV1::new(change))
}

fn route_json(route: &Route) -> serde_json::Value {
    route
        .0
        .iter()
        .map(|(field, value)| {
            let value = match value {
                RouteValue::Text(text) => serde_json::Value::String(text.clone()),
                RouteValue::Map(map) => serde_json::json!(map),
            };
            (field.clone(), value)
        })
        .collect::<serde_json::Map<_, _>>()
        .into()
}

fn outcome(outcome: TrialOutcome) -> Result<DryRunOutcome, serde_json::Error> {
    Ok(match outcome {
        TrialOutcome::Delivered(outputs) => DryRunOutcome::Delivered {
            outputs: outputs
                .as_slice()
                .iter()
                .map(|change| {
                    Ok(DryRunOutput {
                        change: v1(change)?,
                        route: change.route.as_deref().map(route_json),
                    })
                })
                .collect::<Result<_, serde_json::Error>>()?,
        },
        TrialOutcome::Filtered(reason) => DryRunOutcome::Filtered {
            reason: reason.as_str().to_owned(),
        },
        TrialOutcome::Failed(error) => DryRunOutcome::Failed {
            stage: error.stage.as_str().to_owned(),
            message: error.message,
        },
        TrialOutcome::WouldRetry(reason) => DryRunOutcome::WouldRetry { reason },
    })
}

fn count(n: usize) -> u32 {
    u32::try_from(n).unwrap_or(u32::MAX)
}

async fn dry_run_op(
    state: ApiState,
    pipeline: String,
    params: Params,
) -> Result<DryRunResponse, Failed> {
    let started = Instant::now();
    let kind = Kind::DryRun;
    let (samples, running, deadline) = sample(&state, &pipeline, &params, kind, started).await?;
    let changes: Vec<Change> = samples.items.iter().map(|s| s.change.clone()).collect();
    let devloop = Arc::clone(running.devloop());
    let trials = on_chain(running, kind, deadline, async move {
        devloop.chain().try_changes(changes).await
    })
    .await?;
    dry_run_response(&samples, trials).map_err(|error| {
        tracing::error!(%error, "cannot serialize a dry-run change");
        Failed::from(ApiError::Internal)
    })
}

/// The dry run's answer for `samples` and their `trials`, one per sample in the same order:
/// the shape of `POST /api/v1/pipelines/{pipeline}/dry-run`, which `walle dev run --json` prints
/// too.
pub fn dry_run_response(
    samples: &Samples,
    trials: Vec<Trial>,
) -> Result<DryRunResponse, serde_json::Error> {
    let samples_out = samples
        .items
        .iter()
        .zip(trials)
        .map(|(sample, Trial { staged, outcome: o })| {
            Ok(DryRunSample {
                partition: sample.partition,
                offset: sample.offset.0,
                staged: staged
                    .iter()
                    .map(v1)
                    .collect::<Result<_, serde_json::Error>>()?,
                outcome: outcome(o)?,
            })
        })
        .collect::<Result<_, serde_json::Error>>()?;
    Ok(DryRunResponse {
        samples: samples_out,
        from_log: count(samples.from_log),
        waited: count(samples.waited),
        scanned: count(samples.scanned),
        hint: (samples.from_log == 0).then(|| EMPTY_LOG_HINT.to_owned()),
    })
}

/// An export's body, the changes it could not stage, and what to do when the body is empty.
struct Export {
    body: String,
    skipped: Vec<Skipped>,
    hint: Option<String>,
}

/// `text` as a header value: each character printable ASCII (anything else becomes `?`).
fn header_text(text: &str) -> HeaderValue {
    let text: String = text
        .chars()
        .map(|c| match c {
            ' '..='~' => c,
            _ => '?',
        })
        .collect();
    HeaderValue::from_str(&text).unwrap_or_else(|_| HeaderValue::from_static("?"))
}

async fn export_op(state: ApiState, pipeline: String, params: Params) -> Result<Export, Failed> {
    let started = Instant::now();
    let kind = Kind::Export;
    let (samples, running, deadline) = sample(&state, &pipeline, &params, kind, started).await?;
    // Oldest first, the order the pipeline reads them in.
    let sampled = samples.items.len();
    let scanned = samples.scanned;
    let changes: Vec<Change> = samples.items.into_iter().rev().map(|s| s.change).collect();
    let devloop = Arc::clone(running.devloop());
    let staged = on_chain(running, kind, deadline, async move {
        devloop.chain().staged(changes).await
    })
    .await?;
    let mut body = String::new();
    for change in &staged.changes {
        let line = serde_json::to_string(&ChangeV1::new(change)).map_err(|error| {
            tracing::error!(%error, "cannot serialize an exported change");
            ApiError::Internal
        })?;
        body.push_str(&line);
        body.push('\n');
    }
    Ok(Export {
        hint: body
            .is_empty()
            .then(|| empty_export_hint(sampled, scanned, EMPTY_LOG_HINT)),
        body,
        skipped: staged.skipped,
    })
}

/// Dry-run a pipeline on its newest retained changes (operator and `data:read`).
///
/// Reads the newest `limit` changes the log still retains for the pipeline, across its
/// partitions, newest first (scanning at most 50000 entries); with fewer, waits up to `wait_ms`
/// for new ones. Runs each through the pipeline's deployed transform (selection, filter,
/// enrichment, built-ins, Python functions and route) and delivers nothing: no sink, offsets,
/// parking or pipeline metrics. Each sample shows the change as the Python functions receive it
/// (never the raw log row) and how it would leave the transform. A retryable failure is
/// `would_retry`, never retried.
///
/// The log keeps delivered changes only for `log.retention.keep` (default 0): with none
/// retained the answer has no samples and a `hint`. The request is audited with its parameters
/// only, counts against the mutation rate limit, and finishes within 25 s. One dry run or
/// export of a pipeline runs at a time per process.
#[utoipa::path(
    post,
    path = "/api/v1/pipelines/{pipeline}/dry-run",
    operation_id = "dry_run_pipeline",
    tag = "devloop",
    params(("pipeline" = String, Path, description = "The pipeline id from the config")),
    request_body = DryRunRequest,
    responses(
        (status = 200, description = "The samples, newest first, and their outcomes", body = DryRunResponse),
        (status = 400, description = "The body is not valid, `table` is not `schema.table`, `op` is not an op name, `limit` is not 1 to 200, or `wait_ms` is over 20000", body = crate::error::Problem, content_type = "application/problem+json"),
        (status = 404, description = "No pipeline has this id", body = crate::error::Problem, content_type = "application/problem+json"),
        (status = 409, description = "A dry run or export of this pipeline is running", body = crate::error::Problem, content_type = "application/problem+json"),
        (status = 429, description = "Over the caller's mutation rate limit", body = crate::error::Problem, content_type = "application/problem+json"),
        ProblemResponses,
        (status = 503, description = "Unavailable: the log cannot be read, the dry runs' stuck Python calls are at their cap, the pipeline's functions failed to load in this API-only process, or the run did not finish within 25 s", body = crate::error::Problem, content_type = "application/problem+json"),
    ),
)]
pub async fn dry_run(
    context: ApiContext,
    Path(pipeline): Path<String>,
    JsonBody(body): JsonBody<DryRunRequest>,
) -> Result<Json<DryRunResponse>, ApiError> {
    let params = Params {
        limit: body.limit,
        table: body.table,
        op: body.op,
        wait_ms: body.wait_ms,
    };
    let run = dry_run_op(context.state.clone(), pipeline.clone(), params.clone());
    let response = audited(&context, &pipeline, &params, Kind::DryRun, run).await?;
    Ok(Json(response))
}

/// Export a pipeline's newest retained changes as JSON Lines (viewer and `data:read`).
///
/// Reads the samples as the dry run does, then answers, oldest first, one payload v1 object per
/// line of each change as the pipeline's Python functions would receive it: after enrichment and
/// the built-ins (masks and hashes applied), never the raw log row. A change the built-ins drop
/// is left out; a fan-out gives each output. A change that fails or would retry before the
/// functions (an enrichment outage, say) is left out too, and counted in the `walle-skipped`
/// header, with the first one's stage in `walle-skipped-reason` (`<stage> failed` or
/// `would_retry`, never the message). This is the input of the Python SDK's
/// `walle.testing.load_changes`. Only row changes are sampled and exported, so `limit` counts
/// them: a truncate or a message is passed over (not counted as skipped), and `op=truncate` or
/// `op=message` answers `400`. When nothing can be exported (the log holds none of the
/// pipeline's changes, see `log.retention.keep`), the body is empty and the `walle-hint` header
/// says why.
///
/// Audited with its parameters only, counted against the mutation rate limit, and finished
/// within 25 s. One dry run or export of a pipeline runs at a time per process.
#[utoipa::path(
    get,
    path = "/api/v1/pipelines/{pipeline}/samples",
    operation_id = "export_samples",
    tag = "devloop",
    params(("pipeline" = String, Path, description = "The pipeline id from the config"), SamplesQuery),
    responses(
        (status = 200, description = "One payload v1 change per line", body = String, content_type = "application/jsonl", headers(
            ("walle-skipped" = u32, description = "How many sampled changes failed or would retry before the Python functions, and so are not in the body"),
            ("walle-skipped-reason" = String, description = "Why the first of them was left out, as its stage only: `<stage> failed` or `would_retry` (never the message); only when `walle-skipped` is above 0"),
            ("walle-hint" = String, description = "Why the body is empty and what to do about it; only when it is empty"),
        )),
        (status = 400, description = "`table` is not `schema.table`, `op` is not an op name or is not a row op (`truncate` and `message` are refused: an export holds row changes only), `limit` is not 1 to 200, or `wait_ms` is over 20000", body = crate::error::Problem, content_type = "application/problem+json"),
        (status = 404, description = "No pipeline has this id", body = crate::error::Problem, content_type = "application/problem+json"),
        (status = 409, description = "A dry run or export of this pipeline is running", body = crate::error::Problem, content_type = "application/problem+json"),
        (status = 429, description = "Over the caller's mutation rate limit", body = crate::error::Problem, content_type = "application/problem+json"),
        ProblemResponses,
        (status = 503, description = "Unavailable: the log cannot be read, the pipeline's functions failed to load in this API-only process, or the export did not finish within 25 s", body = crate::error::Problem, content_type = "application/problem+json"),
    ),
)]
pub async fn export(
    context: ApiContext,
    Path(pipeline): Path<String>,
    Query(query): Query<SamplesQuery>,
) -> Result<Response, ApiError> {
    let params = Params {
        limit: query.limit.unwrap_or(DEFAULT_LIMIT),
        table: query.table,
        op: query.op,
        wait_ms: query.wait_ms.unwrap_or(DEFAULT_WAIT_MS),
    };
    let run = export_op(context.state.clone(), pipeline.clone(), params.clone());
    let export = audited(&context, &pipeline, &params, Kind::Export, run).await?;
    let mut response = ([(header::CONTENT_TYPE, JSONL)], export.body).into_response();
    let headers = response.headers_mut();
    headers.insert(SKIPPED, HeaderValue::from(export.skipped.len()));
    if let Some(first) = export.skipped.first() {
        headers.insert(SKIPPED_REASON, header_text(&first.kind));
    }
    if let Some(hint) = &export.hint {
        headers.insert(HINT, header_text(hint));
    }
    Ok(response)
}
