//! `GET /api/v1/pipelines/{pipeline}/tail`: a pipeline's transformed changes, live, as
//! Server-Sent Events (D20).
//!
//! Every stream reads from the process's [`TailHub`](crate::tail::TailHub), so opening one adds
//! no log reads, and shows each change as the pipeline's sink would receive it
//! ([`PipelineView`]). A read, not a mutation: it is not audited, but each stream's open and
//! close is logged at INFO with the caller and the pipeline (and, on close, why). The route has
//! no 30 s request timeout; a stream ends at `limit`, at `api.tail.max_duration`, when the client
//! goes away, or at shutdown.

use std::convert::Infallible;
use std::sync::Arc;
use std::time::Duration;

use axum::extract::{Path, Query};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use serde::Deserialize;
use tokio::sync::{broadcast, mpsc};
use tokio_stream::wrappers::ReceiverStream;
use tokio_util::sync::CancellationToken;
use tracing::Instrument as _;
use utoipa::IntoParams;
use walle_core::payload::ChangeV1;
use walle_core::{Op, SourceId};

use crate::authz::{Action, Resource};
use crate::context::ApiContext;
use crate::error::{ApiError, ProblemResponses};
use crate::ops::backfill::parse_table;
use crate::tail::{PipelineView, StreamSlot, TailError, TailItem};

/// The largest `limit`.
pub const MAX_LIMIT: usize = 10_000;

/// How often a comment line keeps an idle stream open.
pub const KEEP_ALIVE: Duration = Duration::from_secs(15);

/// The `Retry-After` of a `429` when every stream slot is taken.
pub const STREAMS_RETRY_AFTER: Duration = Duration::from_secs(5);

/// Events queued for the client's connection; past this, changes queue in the hub, where a
/// slow client loses them (`event: lagged`).
const EVENT_QUEUE: usize = 16;

/// Longest wait to hand the final `end` event to a client that is not reading.
const END_TIMEOUT: Duration = Duration::from_secs(1);

#[derive(Debug, Deserialize, IntoParams)]
#[into_params(parameter_in = Query)]
pub struct TailQuery {
    /// Only changes of this table, as `schema.table`.
    pub table: Option<String>,
    /// Only changes with this op: `insert`, `update`, `delete`, `truncate`, `message` or
    /// `read`.
    pub op: Option<String>,
    /// Close the stream after this many `change` events, 1 to 10000. Without it the stream runs
    /// until `api.tail.max_duration`.
    #[param(minimum = 1, maximum = 10000)]
    pub limit: Option<usize>,
}

/// Why a stream closed, as logged and as the `end` event's `reason`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Close {
    Limit,
    MaxDuration,
    ClientGone,
    Shutdown,
}

impl Close {
    fn as_str(self) -> &'static str {
        match self {
            Self::Limit => "limit",
            Self::MaxDuration => "max_duration",
            Self::ClientGone => "client_gone",
            Self::Shutdown => "shutdown",
        }
    }
}

/// `text` as an op name: a `400` naming the op names otherwise.
pub(crate) fn parse_op(text: &str) -> Result<Op, ApiError> {
    op_name(text).map_err(ApiError::BadRequest)
}

/// `text` as an op name (`insert`, `update`, `delete`, `truncate`, `message` or `read`), as the
/// API and `walle dev --op` take it; otherwise why not.
pub fn op_name(text: &str) -> Result<Op, String> {
    serde_json::from_value(serde_json::Value::String(text.to_owned())).map_err(|_| {
        format!("op {text:?} is not one of insert, update, delete, truncate, message or read")
    })
}

/// Stream a pipeline's changes live, after its transform, as Server-Sent Events (viewer and
/// `data:read`).
///
/// The stream starts at the log's end when it opens: there is no history and no resume
/// (`Last-Event-ID` is ignored). It shows what the pipeline's sink receives: the pipeline's
/// source only, after its table and op selection, filter and columns, in payload v1. Changes the
/// filter drops are not shown. Events:
///
/// - `change`: `id` is `<partition>-<offset>` in the internal log; `data` is the change in
///   payload v1 (the webhook sink's JSON form).
/// - `lagged`: the client fell behind, or retention trimmed entries before the tail read them,
///   and `data.dropped` log entries were skipped for it, e.g. `{"dropped": 120}`. They are
///   counted before the pipeline's source and transform are applied, so this is an upper bound
///   on the pipeline's changes the client missed. Other streams and the pipeline's delivery are
///   not affected.
/// - `end`: the last event, with `data.reason` `limit` (`limit` changes sent), `max_duration`
///   (`api.tail.max_duration`, default 1 h) or `shutdown`.
///
/// A comment line (`:`) is sent every 15 s while nothing else is. At most `api.tail.max_streams`
/// streams (default 8) are open per process; another is refused with `429`.
#[utoipa::path(
    get,
    path = "/api/v1/pipelines/{pipeline}/tail",
    operation_id = "tail_pipeline",
    tag = "tail",
    params(("pipeline" = String, Path, description = "The pipeline id from the config"), TailQuery),
    responses(
        (status = 200, description = "The event stream: `change`, `lagged` and `end` events", body = String, content_type = "text/event-stream"),
        (status = 400, description = "`table` is not `schema.table`, `op` is not an op name, or `limit` is not 1 to 10000", body = crate::error::Problem, content_type = "application/problem+json"),
        (status = 404, description = "No pipeline has this id", body = crate::error::Problem, content_type = "application/problem+json"),
        (status = 429, description = "`api.tail.max_streams` streams are open", body = crate::error::Problem, content_type = "application/problem+json"),
        ProblemResponses,
        (status = 503, description = "Unavailable: the log cannot be read, authentication took longer than 30 s, or the api is shutting down", body = crate::error::Problem, content_type = "application/problem+json"),
    ),
)]
pub async fn tail(
    context: ApiContext,
    Path(pipeline): Path<String>,
    Query(query): Query<TailQuery>,
) -> Result<Response, ApiError> {
    context.authorize(Action::Tail, Resource::Pipeline(pipeline.clone()))?;
    let state = &context.state;
    let entry = state
        .catalog
        .pipelines
        .iter()
        .find(|p| p.description.id == pipeline)
        .ok_or_else(|| ApiError::NotFound {
            kind: "pipeline",
            id: pipeline.clone(),
        })?;
    if let Some(limit) = query.limit
        && !(1..=MAX_LIMIT).contains(&limit)
    {
        return Err(ApiError::BadRequest(format!(
            "limit {limit} is not between 1 and {MAX_LIMIT}"
        )));
    }
    let table = query
        .table
        .as_deref()
        .map(|t| {
            parse_table(t)
                .map(|(ns, t)| (ns.to_owned(), t.to_owned()))
                .map_err(|e| ApiError::BadRequest(e.to_string()))
        })
        .transpose()?;
    let op = query.op.as_deref().map(parse_op).transpose()?;

    let slot = state
        .tail
        .open_stream(state.tail_config.max_streams)
        .ok_or(ApiError::TooManyRequests {
            retry_after: STREAMS_RETRY_AFTER,
        })?;
    let source = SourceId(entry.description.source.clone());
    let receiver = state
        .tail
        .subscribe(&source)
        .await
        .map_err(|error| match error {
            TailError::ShuttingDown => ApiError::Unavailable("the api is shutting down".into()),
            TailError::NoSuchSource(source) => {
                tracing::error!(%source, "cannot start the live tail: no view of the source's log");
                ApiError::Unavailable("the log is unavailable".into())
            }
            TailError::Timeout => {
                tracing::error!("cannot start the live tail: reading the log end timed out");
                ApiError::Unavailable("the log is unavailable".into())
            }
            TailError::Log(error) => {
                tracing::error!(%error, "cannot start the live tail");
                ApiError::Unavailable("the log is unavailable".into())
            }
        })?;
    let view = PipelineView::new(
        Arc::clone(&state.tail),
        &pipeline,
        source,
        Arc::clone(&entry.transform),
        table,
        op,
    );
    tracing::info!(
        subject = %context.principal.subject,
        pipeline = %pipeline,
        table = query.table.as_deref(),
        op = query.op.as_deref(),
        limit = query.limit,
        "tail stream opened"
    );
    let (events, queued) = mpsc::channel(EVENT_QUEUE);
    let stream = Stream {
        subject: context.principal.subject.clone(),
        pipeline,
        view,
        receiver,
        events,
        limit: query.limit,
        max_duration: state.tail_config.max_duration,
        shutdown: state.tail.shutdown_token(),
        _slot: slot,
    };
    tokio::spawn(stream.run().instrument(tracing::Span::current()));
    Ok(Sse::new(ReceiverStream::new(queued))
        .keep_alive(KeepAlive::new().interval(KEEP_ALIVE))
        .into_response())
}

/// One open stream: takes the hub's entries, keeps what the pipeline shows and queues them as
/// events for the connection.
struct Stream {
    subject: String,
    pipeline: String,
    view: PipelineView,
    receiver: broadcast::Receiver<Arc<TailItem>>,
    events: mpsc::Sender<Result<Event, Infallible>>,
    limit: Option<usize>,
    max_duration: Duration,
    shutdown: CancellationToken,
    /// Given back when the stream ends.
    _slot: StreamSlot,
}

impl Stream {
    async fn run(mut self) {
        let deadline = tokio::time::sleep(self.max_duration);
        tokio::pin!(deadline);
        let (mut sent, mut dropped) = (0usize, 0u64);
        let close = 'stream: loop {
            let received = tokio::select! {
                biased;
                () = self.shutdown.cancelled() => break Close::Shutdown,
                () = self.events.closed() => break Close::ClientGone,
                () = &mut deadline => break Close::MaxDuration,
                received = self.receiver.recv() => received,
            };
            let (events, is_change) = match received.as_deref() {
                // Retention trimmed `n` entries before the hub read them: shown like a lag.
                Ok(&TailItem::Gap { dropped: n, .. }) => {
                    dropped += n;
                    (
                        vec![json_event("lagged", serde_json::json!({ "dropped": n }))],
                        false,
                    )
                }
                Ok(TailItem::Entry(entry)) => {
                    // A schema lookup can wait on the system DB: shutdown, the client going away
                    // and `max_duration` still end the stream meanwhile.
                    let change = tokio::select! {
                        biased;
                        () = self.shutdown.cancelled() => break Close::Shutdown,
                        () = self.events.closed() => break Close::ClientGone,
                        () = &mut deadline => break Close::MaxDuration,
                        change = self.view.apply(entry) => change,
                    };
                    let Some(outputs) = change else { continue };
                    // Every output of a fan-out, in order, under the entry's id.
                    let id = format!("{}-{}", entry.partition, entry.entry.offset.0);
                    let events = outputs
                        .as_slice()
                        .iter()
                        .filter_map(|change| {
                            match Event::default()
                                .event("change")
                                .id(&id)
                                .json_data(ChangeV1::new(change))
                            {
                                Ok(event) => Some(event),
                                Err(error) => {
                                    tracing::warn!(
                                        pipeline = %self.pipeline,
                                        %error,
                                        "tail cannot encode a change"
                                    );
                                    None
                                }
                            }
                        })
                        .collect();
                    (events, true)
                }
                // `n` counts log entries of every source, before the view: an upper bound on
                // this pipeline's changes.
                Err(&broadcast::error::RecvError::Lagged(n)) => {
                    dropped += n;
                    (
                        vec![json_event("lagged", serde_json::json!({ "dropped": n }))],
                        false,
                    )
                }
                // The hub keeps a sender while any stream is subscribed, so this is not expected;
                // end the stream as at shutdown.
                Err(broadcast::error::RecvError::Closed) => break Close::Shutdown,
            };
            for event in events {
                let queued = tokio::select! {
                    biased;
                    () = self.shutdown.cancelled() => Err(Close::Shutdown),
                    () = &mut deadline => Err(Close::MaxDuration),
                    queued = self.events.send(Ok(event)) => queued.map_err(|_| Close::ClientGone),
                };
                if let Err(close) = queued {
                    break 'stream close;
                }
                if is_change {
                    sent += 1;
                    if self.limit.is_some_and(|limit| sent >= limit) {
                        break 'stream Close::Limit;
                    }
                }
            }
        };
        if close != Close::ClientGone {
            let end = json_event("end", serde_json::json!({ "reason": close.as_str() }));
            match close {
                // Do not hold up the shutdown for a client that is not reading.
                Close::Shutdown => {
                    let _ = self.events.try_send(Ok(end));
                }
                _ => {
                    let _ = tokio::time::timeout(END_TIMEOUT, self.events.send(Ok(end))).await;
                }
            }
        }
        tracing::info!(
            subject = %self.subject,
            pipeline = %self.pipeline,
            reason = close.as_str(),
            changes = sent,
            dropped,
            "tail stream closed"
        );
    }
}

/// An event named `name` whose data is `data`.
fn json_event(name: &str, data: serde_json::Value) -> Event {
    Event::default().event(name).data(data.to_string())
}
