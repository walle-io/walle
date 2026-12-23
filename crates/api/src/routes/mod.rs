//! The route handlers, one module per resource group.

pub mod audit;
pub mod auth;
pub mod backfills;
pub mod cluster;
pub mod controls;
pub mod devloop;
pub mod dlq;
pub mod instances;
pub mod log;
pub mod meta;
pub mod pipelines;
pub mod replays;
pub mod schemas;
pub mod sources;
pub mod tail;

use axum::Json;
use axum::http::{HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use serde::Serialize;

use crate::authz::{Action, Resource};
use crate::context::ApiContext;

/// Whether the caller may see the row data `action` reads of `resource`.
fn data_access(context: &ApiContext, action: Action, resource: Resource) -> bool {
    context.authorize(action, resource).is_ok()
}

/// `body` as JSON with `status`; when `data` is false, with the header that names the `redacted`
/// fields it lacks.
fn respond(
    status: StatusCode,
    body: impl Serialize,
    data: bool,
    redacted: &'static str,
) -> Response {
    let mut response = (status, Json(body)).into_response();
    if !data {
        response
            .headers_mut()
            .insert(dlq::X_WALLE_REDACTED, HeaderValue::from_static(redacted));
    }
    response
}
