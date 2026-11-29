//! The whole HTTP app: the API, the sign-in flow and the web UI behind one browser guard.
//!
//! - `/api/v1/*`: [`crate::openapi::router`], with authentication, CORS and problem errors.
//! - `/auth/*`: the sign-in flow ([`crate::routes::auth`], its own `404` for any path it does
//!   not know).
//! - everything else: the web UI, or a plain `404` when it is off.
//!
//! With `api.session` set, the session layer ([`crate::session::layer`]) wraps the API and
//! `/auth`, outside authentication; the UI's static files need no session. The browser guard
//! (D4) wraps all three, so it runs once per request and a rebound `Host` is refused for the UI
//! as well.

use axum::Router;
use axum::http::{StatusCode, header};
use axum::middleware;
use axum::response::{IntoResponse, Response};

use crate::state::ApiState;

/// What every path outside `/api/v1` and `/auth` answers without the UI.
pub const NO_UI_BODY: &str = "this walle was built without the web UI";

pub fn router(state: ApiState) -> Router {
    let guard = state.guard.clone();
    let ui_enabled = state.ui.enabled;
    let session = state.session.clone();
    let router = crate::openapi::routes(state.clone()).merge(crate::routes::auth::router(state));
    let router = match session {
        Some(session) => router.layer(session.layer()),
        None => router,
    };
    let router = match ui_router(ui_enabled) {
        Some(ui) => router.fallback_service(ui),
        None => router.fallback(no_ui),
    };
    router.layer(middleware::from_fn_with_state(
        guard,
        crate::guard::request_guard,
    ))
}

#[cfg(feature = "ui")]
fn ui_router(enabled: bool) -> Option<Router> {
    enabled.then(walle_ui::router)
}

#[cfg(not(feature = "ui"))]
fn ui_router(_enabled: bool) -> Option<Router> {
    None
}

async fn no_ui() -> Response {
    (
        StatusCode::NOT_FOUND,
        [(header::CONTENT_TYPE, "text/plain; charset=utf-8")],
        NO_UI_BODY,
    )
        .into_response()
}
