//! `GET /api/v1/audit`.

use std::net::IpAddr;
use std::time::{Duration, UNIX_EPOCH};

use axum::Json;
use axum::extract::Query;
use serde::{Deserialize, Serialize};
use utoipa::{IntoParams, ToSchema};
use walle_core::audit::{AuditEvent, AuditFilter, AuditResult};

use crate::authz::{Action, Resource};
use crate::context::ApiContext;
use crate::error::{ApiError, ProblemResponses};

/// The page size without `limit`.
pub const DEFAULT_LIMIT: usize = 100;

/// The largest `limit`.
pub const MAX_LIMIT: usize = 1000;

#[derive(Debug, Deserialize, IntoParams)]
#[into_params(parameter_in = Query)]
pub struct AuditQuery {
    /// Only events older than this id: the `next` of the previous page.
    pub after: Option<i64>,
    /// Events per page, 1 to 1000. Default 100.
    #[param(minimum = 1, maximum = 1000)]
    pub limit: Option<usize>,
    /// Only this principal subject.
    pub actor: Option<String>,
    /// Only this action, e.g. `pause_pipeline`.
    pub action: Option<String>,
}

/// One audited mutation.
#[derive(Debug, Serialize, ToSchema)]
pub struct AuditEntry {
    pub id: i64,
    /// When the mutation was received (RFC 3339, UTC).
    pub at: String,
    /// When its outcome was recorded; `null` while `started`, and for `denied`.
    #[schema(required = true)]
    pub finished_at: Option<String>,
    /// The principal's subject.
    pub actor: String,
    /// `anonymous`, `token`, `proxy` or `oidc`.
    pub actor_kind: String,
    pub action: String,
    /// `global`, `source:<id>`, `pipeline:<id>`, `backfill:<id>` or `replay:<id>`.
    pub resource: String,
    pub request_id: String,
    /// The direct TCP peer.
    #[schema(value_type = String)]
    pub source_addr: IpAddr,
    /// The request parameters, without payloads.
    pub params: serde_json::Value,
    /// `started` (outcome unknown: still running, or the process stopped), `ok`, `error` or
    /// `denied`.
    pub result: AuditResultDto,
    /// The response status; `null` while `started`.
    #[schema(required = true)]
    pub status: Option<u16>,
    /// The error or the refusal, for `error` and `denied`.
    #[schema(required = true)]
    pub detail: Option<String>,
}

/// What an audit entry says about its mutation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, ToSchema)]
#[serde(rename_all = "snake_case")]
#[schema(as = AuditResult)]
pub enum AuditResultDto {
    Started,
    Ok,
    Error,
    Denied,
}

impl From<AuditResult> for AuditResultDto {
    fn from(result: AuditResult) -> Self {
        match result {
            AuditResult::Started => Self::Started,
            AuditResult::Ok => Self::Ok,
            AuditResult::Error => Self::Error,
            AuditResult::Denied => Self::Denied,
        }
    }
}

/// A page of the audit log, newest first.
#[derive(Debug, Serialize, ToSchema)]
pub struct AuditPage {
    pub events: Vec<AuditEntry>,
    /// The `after` of the next page; `null` on the last page.
    #[schema(required = true)]
    pub next: Option<i64>,
}

/// Unix microseconds as RFC 3339, UTC, with microseconds.
pub(crate) fn rfc3339(micros: i64) -> String {
    let at = UNIX_EPOCH + Duration::from_micros(u64::try_from(micros).unwrap_or(0));
    humantime::format_rfc3339_micros(at).to_string()
}

impl From<AuditEvent> for AuditEntry {
    fn from(e: AuditEvent) -> Self {
        Self {
            id: e.id,
            at: rfc3339(e.at),
            finished_at: e.finished_at.map(rfc3339),
            actor: e.actor,
            actor_kind: e.actor_kind,
            action: e.action,
            resource: e.resource,
            request_id: e.request_id,
            source_addr: e.source_addr,
            params: e.params,
            result: e.result.into(),
            status: e.status,
            detail: e.detail,
        }
    }
}

/// The audit log of mutations, newest first (admin only).
#[utoipa::path(
    get,
    path = "/api/v1/audit",
    operation_id = "list_audit",
    tag = "audit",
    params(AuditQuery),
    responses(
        (status = 200, description = "A page of audit entries", body = AuditPage),
        (status = 400, description = "A query parameter is not valid", body = crate::error::Problem, content_type = "application/problem+json"),
        ProblemResponses,
    ),
)]
pub async fn list(
    context: ApiContext,
    Query(query): Query<AuditQuery>,
) -> Result<Json<AuditPage>, ApiError> {
    context.authorize(Action::ReadAudit, Resource::Global)?;
    let limit = query.limit.unwrap_or(DEFAULT_LIMIT);
    if !(1..=MAX_LIMIT).contains(&limit) {
        return Err(ApiError::BadRequest(format!(
            "limit must be between 1 and {MAX_LIMIT}"
        )));
    }
    let events = context
        .state
        .audit
        .list(AuditFilter {
            after: query.after,
            limit,
            actor: query.actor,
            action: query.action,
        })
        .await
        .map_err(|error| {
            tracing::error!(%error, "cannot read the audit log");
            ApiError::Unavailable(crate::audit::UNAVAILABLE.into())
        })?;
    let next = (events.len() == limit)
        .then(|| events.last().map(|e| e.id))
        .flatten();
    Ok(Json(AuditPage {
        events: events.into_iter().map(Into::into).collect(),
        next,
    }))
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use std::net::SocketAddr;
    use std::sync::Arc;

    use axum::body::Body;
    use axum::extract::ConnectInfo;
    use axum::http::request::Parts;
    use axum::http::{Request, StatusCode};
    use tower::ServiceExt as _;
    use walle_core::audit::{AuditStore, NewAuditEvent};
    use walle_testkit::MemoryAudit;

    use crate::auth::{AuthChain, AuthOutcome, Authenticator, Principal, PrincipalKind, Role};
    use crate::state::ApiState;

    /// Authenticates every request with `role`.
    struct As(Role);

    #[async_trait::async_trait]
    impl Authenticator for As {
        fn name(&self) -> &'static str {
            "as"
        }

        async fn authenticate(&self, _parts: &Parts, _peer: SocketAddr) -> AuthOutcome {
            AuthOutcome::Authenticated(Principal {
                subject: "someone".into(),
                kind: PrincipalKind::Token,
                role: Some(self.0),
                permissions: BTreeSet::new(),
                groups: Vec::new(),
                session: None,
            })
        }
    }

    async fn app(role: Role, events: usize) -> axum::Router {
        let store = Arc::new(MemoryAudit::new());
        for i in 0..events {
            let id = store
                .begin(NewAuditEvent {
                    actor: format!("actor-{}", i % 2),
                    actor_kind: "token".into(),
                    action: "skip_dlq".into(),
                    resource: "pipeline:orders".into(),
                    request_id: format!("req-{i}"),
                    source_addr: "10.1.2.3".parse().unwrap(),
                    params: serde_json::json!({ "ids": [i] }),
                })
                .await
                .unwrap();
            store
                .finish(id, walle_core::audit::AuditResult::Ok, 200, None)
                .await
                .unwrap();
        }
        let mut state = ApiState::for_tests();
        state.audit = store;
        state.auth = Arc::new(AuthChain::new(vec![Arc::new(As(role))]));
        crate::trace::layers(
            crate::openapi::router(state.clone()),
            &state.meter,
            &state.sensitive_headers,
        )
    }

    async fn get(app: &axum::Router, uri: &str) -> (StatusCode, serde_json::Value) {
        let mut request = Request::builder()
            .uri(uri)
            .header("host", "localhost")
            .body(Body::empty())
            .unwrap();
        let peer: SocketAddr = "127.0.0.1:1".parse().unwrap();
        request.extensions_mut().insert(ConnectInfo(peer));
        let response = app.clone().oneshot(request).await.unwrap();
        let status = response.status();
        let body = axum::body::to_bytes(response.into_body(), 1 << 20)
            .await
            .unwrap();
        (status, serde_json::from_slice(&body).unwrap())
    }

    #[tokio::test]
    async fn lists_newest_first_with_cursor_and_filters() {
        let app = app(Role::Admin, 5).await;
        let (status, page) = get(&app, "/api/v1/audit?limit=2").await;
        assert_eq!(status, StatusCode::OK, "{page}");
        let ids: Vec<i64> = page["events"]
            .as_array()
            .unwrap()
            .iter()
            .map(|e| e["id"].as_i64().unwrap())
            .collect();
        assert_eq!(ids, [5, 4]);
        assert_eq!(page["next"], 4);
        let first = &page["events"][0];
        assert_eq!(first["action"], "skip_dlq");
        assert_eq!(first["result"], "ok");
        assert_eq!(first["status"], 200);
        assert_eq!(first["source_addr"], "10.1.2.3");
        assert_eq!(first["params"], serde_json::json!({ "ids": [4] }));
        assert!(first["at"].as_str().unwrap().ends_with('Z'), "{first}");
        assert!(first["finished_at"].is_string(), "{first}");
        assert!(first["detail"].is_null(), "{first}");

        let (_, page) = get(&app, "/api/v1/audit?limit=2&after=4").await;
        assert_eq!(page["events"].as_array().unwrap().len(), 2);
        assert_eq!(page["next"], 2);
        let (_, page) = get(&app, "/api/v1/audit?limit=2&after=2").await;
        assert_eq!(page["events"].as_array().unwrap().len(), 1);
        assert!(page["next"].is_null(), "{page}");

        let (_, page) = get(&app, "/api/v1/audit?actor=actor-0").await;
        assert_eq!(page["events"].as_array().unwrap().len(), 3);
        assert!(page["next"].is_null(), "{page}");
        let (_, page) = get(&app, "/api/v1/audit?action=pause_pipeline").await;
        assert!(page["events"].as_array().unwrap().is_empty(), "{page}");
    }

    #[tokio::test]
    async fn limit_is_bounded() {
        let app = app(Role::Admin, 1).await;
        for uri in ["/api/v1/audit?limit=0", "/api/v1/audit?limit=1001"] {
            let (status, body) = get(&app, uri).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{uri}: {body}");
            assert!(body["detail"].as_str().unwrap().contains("limit"), "{body}");
        }
        let (status, _) = get(&app, "/api/v1/audit?limit=1000").await;
        assert_eq!(status, StatusCode::OK);
        let (status, body) = get(&app, "/api/v1/audit?after=nope").await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    }

    #[tokio::test]
    async fn only_admins_read_the_audit_log() {
        for role in [Role::Viewer, Role::Operator] {
            let (status, body) = get(&app(role, 1).await, "/api/v1/audit").await;
            assert_eq!(status, StatusCode::FORBIDDEN, "{role}: {body}");
            assert!(
                body["detail"].as_str().unwrap().contains("read_audit"),
                "{body}"
            );
        }
    }
}
