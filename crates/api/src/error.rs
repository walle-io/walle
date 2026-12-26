//! Errors as RFC 9457 `application/problem+json`.
//!
//! Every error response carries the request's id (`request_id`, the `x-request-id` header).
//! Bodies never hold an internal error chain: those can contain URLs and are logged instead.

use crate::authz::Action;
use crate::ops::replay::is_replay_id;
use std::time::Duration;

use axum::body::Body;
use axum::extract::rejection::JsonRejection;
use axum::extract::{FromRequest, Request};
use axum::http::{HeaderValue, StatusCode, header};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use serde::Serialize;
use serde::de::DeserializeOwned;
use utoipa::ToSchema;

/// The media type of every error body.
pub const PROBLEM_JSON: &str = "application/problem+json";

/// Longest text body of a 4xx response from a layer or an extractor that becomes `detail`.
const MAX_DETAIL: usize = 1024;

tokio::task_local! {
    /// The id of the request being handled, for error bodies.
    static REQUEST_ID: String;
}

#[derive(Debug, thiserror::Error)]
pub enum ApiError {
    #[error("authentication required")]
    Unauthenticated,
    #[error("{0}")]
    Forbidden(String),
    #[error("{kind} {id:?} not found")]
    NotFound { kind: &'static str, id: String },
    #[error("{0}")]
    BadRequest(String),
    #[error("{0}")]
    Conflict(String),
    #[error("the request body must be application/json")]
    UnsupportedMediaType,
    #[error("too many requests")]
    TooManyRequests { retry_after: Duration },
    #[error("{0}")]
    Unavailable(String),
    /// A refusal that a client can tell apart by its `code`.
    #[error("{detail}")]
    Coded {
        status: StatusCode,
        code: &'static str,
        detail: String,
        /// With `replay_range_trimmed`: the partitions whose entries are gone.
        partitions: Vec<TrimmedPartition>,
    },
    #[error("internal error")]
    Internal,
}

/// `fut` with the id of the request being handled, so a [`Problem`] it builds carries it
/// even when it runs in a task of its own.
pub(crate) fn with_request_id<F: Future>(fut: F) -> impl Future<Output = F::Output> {
    REQUEST_ID.scope(REQUEST_ID.try_with(Clone::clone).unwrap_or_default(), fut)
}

/// Test only: `fut` as if it served the request `id`.
#[cfg(test)]
pub(crate) fn with_request_id_for_tests<F: Future>(
    id: &str,
    fut: F,
) -> impl Future<Output = F::Output> {
    REQUEST_ID.scope(id.to_owned(), fut)
}

impl ApiError {
    /// The text the audit record of `action` keeps: a replay's refusals quote no unknown
    /// pipeline or target and no id that is no replay id, as each can be row data typed into the
    /// wrong field.
    pub(crate) fn audit_detail(&self, action: Action) -> String {
        let replay = matches!(action, Action::StartReplay | Action::CancelReplay);
        match self {
            Self::NotFound { kind, id } if replay => match *kind {
                "pipeline" => "unknown pipeline".to_owned(),
                "replay target" => "unknown replay target".to_owned(),
                "replay" if !is_replay_id(id) => "replay not found".to_owned(),
                _ => self.to_string(),
            },
            other => other.to_string(),
        }
    }

    pub fn status(&self) -> StatusCode {
        match self {
            Self::Unauthenticated => StatusCode::UNAUTHORIZED,
            Self::Forbidden(_) => StatusCode::FORBIDDEN,
            Self::NotFound { .. } => StatusCode::NOT_FOUND,
            Self::BadRequest(_) => StatusCode::BAD_REQUEST,
            Self::Conflict(_) => StatusCode::CONFLICT,
            Self::UnsupportedMediaType => StatusCode::UNSUPPORTED_MEDIA_TYPE,
            Self::TooManyRequests { .. } => StatusCode::TOO_MANY_REQUESTS,
            Self::Unavailable(_) => StatusCode::SERVICE_UNAVAILABLE,
            Self::Coded { status, .. } => *status,
            Self::Internal => StatusCode::INTERNAL_SERVER_ERROR,
        }
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let mut problem = Problem::new(self.status(), Some(self.to_string()));
        if let Self::NotFound { kind, id } = &self {
            problem.resource_kind = Some((*kind).to_owned());
            problem.id = Some(id.clone());
        }
        if let Self::Coded {
            code, partitions, ..
        } = &self
        {
            problem.code = Some((*code).to_owned());
            problem.partitions = (!partitions.is_empty()).then(|| partitions.clone());
        }
        let mut response = problem.into_response();
        if let Self::TooManyRequests { retry_after } = self {
            let seconds = retry_after.as_secs() + u64::from(retry_after.subsec_nanos() > 0);
            response
                .headers_mut()
                .insert(header::RETRY_AFTER, HeaderValue::from(seconds.max(1)));
        }
        response
    }
}

/// An RFC 9457 problem.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, ToSchema)]
pub struct Problem {
    /// Always `about:blank`: `title` and `status` say what happened.
    #[serde(rename = "type")]
    pub kind: String,
    /// The status code's reason phrase.
    pub title: String,
    /// The HTTP status code.
    pub status: u16,
    /// What went wrong, for a human.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
    /// The request's `x-request-id`, for finding it in the logs.
    pub request_id: String,
    /// On a `404`: what kind of thing was not found, e.g. `pipeline` or `parked entry`.
    #[serde(rename = "kind", skip_serializing_if = "Option::is_none")]
    pub resource_kind: Option<String>,
    /// On a `404`: the id that was not found.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    /// What kind of refusal it is, where a client has to tell them apart: `invalid_replay`,
    /// `replay_empty` or `replay_range_trimmed`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub code: Option<String>,
    /// With `replay_range_trimmed`: the partitions whose entries are gone.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub partitions: Option<Vec<TrimmedPartition>>,
}

/// One partition of a `replay_range_trimmed` refusal.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, ToSchema)]
pub struct TrimmedPartition {
    pub partition: u32,
    /// Whether entries of the selection are known to be deleted. False for a time range when they
    /// only may be: an older walle version trimmed this partition and kept no record of what.
    pub deleted: bool,
    /// The first offset asked for; absent for a time range.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub from: Option<u64>,
    /// Where the log starts now.
    pub start: u64,
    /// For a time range: when the oldest retained batch was appended (RFC 3339, UTC); absent
    /// when nothing is retained.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub oldest_append_at: Option<String>,
}

impl Problem {
    /// A problem with `status`, for the request being handled.
    pub fn new(status: StatusCode, detail: Option<String>) -> Self {
        Self {
            kind: "about:blank".into(),
            title: status.canonical_reason().unwrap_or("Error").into(),
            status: status.as_u16(),
            detail,
            request_id: REQUEST_ID.try_with(Clone::clone).unwrap_or_default(),
            resource_kind: None,
            id: None,
            code: None,
            partitions: None,
        }
    }
}

impl IntoResponse for Problem {
    fn into_response(self) -> Response {
        let status = StatusCode::from_u16(self.status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
        match serde_json::to_vec(&self) {
            Ok(body) => (
                status,
                [(header::CONTENT_TYPE, HeaderValue::from_static(PROBLEM_JSON))],
                body,
            )
                .into_response(),
            Err(_) => status.into_response(),
        }
    }
}

/// A response extension that keeps an error response's own body: [`problems`] leaves it alone.
/// The OIDC callback's refusals are pages for the browser (D10, D13), not problems.
#[derive(Debug, Clone, Copy)]
pub(crate) struct KeepBody;

/// Middleware: makes the request's id available to error bodies, and turns an error response
/// that is not a problem (a layer's `413` or `503`, axum's `405` or an extractor rejection) into
/// one with the same status and headers. A short text body of a `4xx` becomes `detail`. Only
/// for `/api/v1` and `/auth`: the web UI's own plain `404` and `405` stay as they are.
pub(crate) async fn problems(request: Request, next: Next) -> Response {
    let problem_path = ["/api/v1", "/auth"].iter().any(|prefix| {
        request
            .uri()
            .path()
            .strip_prefix(prefix)
            .is_some_and(|rest| rest.is_empty() || rest.starts_with('/'))
    });
    let id = request
        .headers()
        .get(crate::trace::X_REQUEST_ID)
        .and_then(|v| v.to_str().ok())
        .unwrap_or_default()
        .to_owned();
    REQUEST_ID
        .scope(id, async move {
            let response = next.run(request).await;
            let status = response.status();
            let is_problem = response
                .headers()
                .get(header::CONTENT_TYPE)
                .is_some_and(|v| v.as_bytes().starts_with(PROBLEM_JSON.as_bytes()));
            if !problem_path
                || !(status.is_client_error() || status.is_server_error())
                || is_problem
                || response.extensions().get::<KeepBody>().is_some()
            {
                return response;
            }
            let is_text = response
                .headers()
                .get(header::CONTENT_TYPE)
                .is_some_and(|v| v.as_bytes().starts_with(b"text/plain"));
            let (mut parts, body) = response.into_parts();
            let detail = match status.is_client_error() && is_text {
                true => axum::body::to_bytes(body, MAX_DETAIL)
                    .await
                    .ok()
                    .and_then(|bytes| String::from_utf8(bytes.to_vec()).ok())
                    .filter(|text| !text.is_empty()),
                false => None,
            };
            let problem = Problem::new(status, detail).into_response();
            let (problem_parts, problem_body) = problem.into_parts();
            parts.headers.remove(header::CONTENT_LENGTH);
            parts
                .headers
                .insert(header::CONTENT_TYPE, HeaderValue::from_static(PROBLEM_JSON));
            drop(problem_parts);
            Response::from_parts(parts, Body::new(problem_body))
        })
        .await
}

/// A JSON request body, as `axum::Json` reads it, whose rejections are problems with this API's
/// statuses: a body that is not JSON, or does not match the request schema (an unknown field, a
/// missing one, a wrong type), is a `400` rather than axum's `422`, and a missing JSON content
/// type a `415`, as the request guard answers it. The detail names the kind of problem and never
/// quotes the body. A body that cannot be read keeps its status (`413` over the limit).
#[derive(Debug, Clone, Copy, Default)]
pub struct JsonBody<T>(pub T);

impl<T, S> FromRequest<S> for JsonBody<T>
where
    T: DeserializeOwned,
    S: Send + Sync,
{
    type Rejection = Response;

    async fn from_request(request: Request, state: &S) -> Result<Self, Self::Rejection> {
        match axum::Json::<T>::from_request(request, state).await {
            Ok(axum::Json(value)) => Ok(Self(value)),
            Err(rejection) => Err(json_rejection(rejection)),
        }
    }
}

fn json_rejection(rejection: JsonRejection) -> Response {
    let bad_request = |detail: &str| ApiError::BadRequest(detail.to_owned()).into_response();
    match rejection {
        JsonRejection::JsonSyntaxError(_) => bad_request("the request body is not valid JSON"),
        JsonRejection::JsonDataError(_) => bad_request(
            "the request body does not match the request schema: an unknown field, a missing \
             field or a value of the wrong type",
        ),
        JsonRejection::MissingJsonContentType(_) => ApiError::UnsupportedMediaType.into_response(),
        // The body could not be read; `problems` turns it into a problem with its status.
        other => other.into_response(),
    }
}

/// The problem responses every route can give, for `#[utoipa::path(responses(...))]`:
/// `401`, `403`, `500` and `503`. Each is an `application/problem+json` [`Problem`].
pub struct ProblemResponses;

impl utoipa::IntoResponses for ProblemResponses {
    fn responses() -> std::collections::BTreeMap<
        String,
        utoipa::openapi::RefOr<utoipa::openapi::response::Response>,
    > {
        use utoipa::openapi::header::HeaderBuilder;
        use utoipa::openapi::{ContentBuilder, ObjectBuilder, Ref, ResponseBuilder, Type};
        [
            (
                StatusCode::UNAUTHORIZED,
                "Not authenticated: no credentials, or credentials that are not valid",
            ),
            (
                StatusCode::FORBIDDEN,
                "Not allowed: the caller lacks the role or permission, or a browser protection \
                 refused the request",
            ),
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                "An internal error; the details are logged",
            ),
            (
                StatusCode::SERVICE_UNAVAILABLE,
                "Unavailable, or the request took longer than 30 s",
            ),
        ]
        .into_iter()
        .map(|(status, description)| {
            let content = ContentBuilder::new()
                .schema(Some(Ref::from_schema_name("Problem")))
                .build();
            let mut response = ResponseBuilder::new()
                .description(description)
                .content(PROBLEM_JSON, content);
            if status == StatusCode::UNAUTHORIZED {
                response = response.header(
                    "WWW-Authenticate",
                    HeaderBuilder::new()
                        .schema(Some(ObjectBuilder::new().schema_type(Type::String)))
                        .description(Some(r#"Always `Bearer realm="walle"`"#))
                        .build(),
                );
            }
            (status.as_u16().to_string(), response.build().into())
        })
        .collect()
    }
}
