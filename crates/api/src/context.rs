//! What a handler knows about the request it serves. Mutations run through
//! [`ApiContext::mutate`] (in [`crate::audit`]), which authorizes, rate-limits and audits them.

use std::net::SocketAddr;

use axum::extract::{ConnectInfo, FromRequestParts};
use axum::http::request::Parts;

use crate::auth::{Permission, Principal};
use crate::authz::{Action, Resource};
use crate::error::ApiError;
use crate::state::ApiState;

/// The caller, the peer, the request id and the shared state. Extracting it needs the
/// authentication middleware to have run: without a principal it is a `401`.
#[derive(Clone)]
pub struct ApiContext {
    pub principal: Principal,
    /// The direct TCP peer.
    pub peer: SocketAddr,
    /// The request's `x-request-id`.
    pub request_id: String,
    pub state: ApiState,
}

impl ApiContext {
    /// Asks the authorizer; a denial is a `403` that names the action and the missing grant.
    pub fn authorize(&self, action: Action, resource: Resource) -> Result<(), ApiError> {
        self.state
            .authorizer
            .authorize(&self.principal, action, &resource)
            .map_err(|denied| ApiError::Forbidden(denied.to_string()))
    }

    pub fn has(&self, permission: Permission) -> bool {
        self.principal.has(permission)
    }
}

impl FromRequestParts<ApiState> for ApiContext {
    type Rejection = ApiError;

    async fn from_request_parts(parts: &mut Parts, state: &ApiState) -> Result<Self, ApiError> {
        let principal = parts
            .extensions
            .get::<Principal>()
            .cloned()
            .ok_or(ApiError::Unauthenticated)?;
        let peer = parts
            .extensions
            .get::<ConnectInfo<SocketAddr>>()
            .map(|ConnectInfo(peer)| *peer)
            .ok_or(ApiError::Internal)?;
        let request_id = parts
            .headers
            .get(crate::trace::X_REQUEST_ID)
            .and_then(|v| v.to_str().ok())
            .unwrap_or_default()
            .to_owned();
        Ok(Self {
            principal,
            peer,
            request_id,
            state: state.clone(),
        })
    }
}
