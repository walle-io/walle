//! `GET /api/v1/instances`.

use std::time::{Duration, UNIX_EPOCH};

use axum::Json;
use serde::Serialize;
use utoipa::ToSchema;
use walle_core::health::{ComponentStatus, ReadinessReport};
use walle_core::instances::InstanceListing;

use crate::authz::{Action, Resource};
use crate::context::ApiContext;
use crate::error::{ApiError, ProblemResponses};

/// An instance not seen for longer than this is stale (D13).
pub const STALE_AFTER: Duration = Duration::from_secs(30);

/// One running walle process, as its last heartbeat reported it.
#[derive(Debug, Serialize, ToSchema)]
pub struct InstanceEntry {
    /// A uuid v7 chosen at start; a restart is a new instance.
    pub id: String,
    pub hostname: String,
    pub version: String,
    /// `reader`, `worker`, `api`.
    pub roles: Vec<String>,
    /// RFC 3339, UTC.
    pub started_at: String,
    /// The last heartbeat (RFC 3339, UTC).
    pub last_seen: String,
    /// No heartbeat for over 30 s: the process stopped without a clean shutdown, or cannot
    /// reach the system DB.
    pub stale: bool,
    /// The blake3 hex digest of its `walle describe --json` output.
    pub config_digest: String,
    /// Its config digest equals this instance's: both run the same config.
    pub config_matches: bool,
    pub readiness: Readiness,
}

/// A process's readiness, as its `/readyz` reports it.
#[derive(Debug, Serialize, ToSchema)]
pub struct Readiness {
    pub ready: bool,
    /// Its components are not all registered yet.
    pub starting: bool,
    pub shutting_down: bool,
    pub components: Vec<Component>,
}

/// One reader (`reader:<source>`) or worker (`worker:<pipeline>`).
#[derive(Debug, Serialize, ToSchema)]
pub struct Component {
    pub name: String,
    pub ready: bool,
}

impl From<ReadinessReport> for Readiness {
    fn from(r: ReadinessReport) -> Self {
        Self {
            ready: r.ready,
            starting: r.starting,
            shutting_down: r.shutting_down,
            components: r.components.into_iter().map(Into::into).collect(),
        }
    }
}

impl From<ComponentStatus> for Component {
    fn from(c: ComponentStatus) -> Self {
        Self {
            name: c.name,
            ready: c.ready,
        }
    }
}

fn rfc3339(micros: i64) -> String {
    let at = UNIX_EPOCH + Duration::from_micros(u64::try_from(micros).unwrap_or(0));
    humantime::format_rfc3339_micros(at).to_string()
}

/// Whether an instance last seen at `last_seen` is stale at `now`, both on the registry's
/// clock (`InstanceListing::now`), the one that stamped `last_seen`, so a skewed clock on the
/// API's host changes nothing.
pub(crate) fn is_stale(now: i64, last_seen: i64) -> bool {
    last_seen < now.saturating_sub(i64::try_from(STALE_AFTER.as_micros()).unwrap_or(i64::MAX))
}

/// `listing` compared with this instance's config `digest`; staleness per [`is_stale`].
fn entries(listing: InstanceListing, digest: &str) -> Vec<InstanceEntry> {
    let now = listing.now;
    listing
        .instances
        .into_iter()
        .map(|i| InstanceEntry {
            id: i.id.to_string(),
            hostname: i.hostname,
            version: i.version,
            roles: i.roles,
            started_at: rfc3339(i.started_at),
            last_seen: rfc3339(i.last_seen),
            stale: is_stale(now, i.last_seen),
            config_matches: i.config_digest == digest,
            config_digest: i.config_digest,
            readiness: i.report.readiness.into(),
        })
        .collect()
}

/// Every running walle process that shares this system DB, this one included.
#[utoipa::path(
    get,
    path = "/api/v1/instances",
    operation_id = "list_instances",
    tag = "status",
    responses(
        (status = 200, description = "The instances, oldest first", body = [InstanceEntry]),
        ProblemResponses,
    ),
)]
pub async fn list(context: ApiContext) -> Result<Json<Vec<InstanceEntry>>, ApiError> {
    context.authorize(Action::ReadStatus, Resource::Global)?;
    let listing = context.state.instances.list().await.map_err(|error| {
        tracing::error!(%error, "cannot read the instance registry");
        ApiError::Unavailable("the instance registry is unavailable".into())
    })?;
    Ok(Json(entries(listing, &context.state.catalog.digest)))
}

#[cfg(test)]
mod tests {
    use std::net::SocketAddr;
    use std::sync::Arc;

    use axum::body::Body;
    use axum::extract::ConnectInfo;
    use axum::http::{Request, StatusCode};
    use tower::ServiceExt as _;
    use walle_core::instances::InstanceRegistry;
    use walle_testkit::MemoryInstances;
    use walle_testkit::instances_conformance::instance;

    use super::*;
    use crate::state::ApiState;

    #[test]
    fn instances_marks_stale_and_digest_mismatch() {
        // Far from this host's clock: only the registry's clock counts.
        let now_micros = 1_800_000_000_000_000;
        let mut fresh = instance(1);
        fresh.last_seen = now_micros - 30_000_000;
        fresh.config_digest = "same".into();
        let mut stale = instance(2);
        stale.last_seen = now_micros - 30_000_001;
        stale.config_digest = "other".into();

        let listing = InstanceListing {
            now: now_micros,
            instances: vec![fresh.clone(), stale],
        };
        let listed = entries(listing, "same");
        assert_eq!(listed.len(), 2);
        assert!(!listed[0].stale, "exactly 30 s is not stale");
        assert!(listed[0].config_matches);
        assert!(listed[1].stale);
        assert!(!listed[1].config_matches);
        assert_eq!(listed[1].config_digest, "other");

        let entry = &listed[0];
        assert_eq!(entry.id, fresh.id.to_string());
        assert_eq!(entry.hostname, fresh.hostname);
        assert_eq!(entry.roles, fresh.roles);
        assert_eq!(entry.last_seen, "2027-01-15T07:59:30.000000Z");
        assert_eq!(entry.readiness.components.len(), 2);
        assert_eq!(entry.readiness.components[0].name, "reader:main");
    }

    #[tokio::test]
    async fn lists_the_registry_without_totals_or_slots() {
        let registry = Arc::new(MemoryInstances::new());
        let mut state = ApiState::for_tests();
        let mut sent = instance(1);
        sent.config_digest = state.catalog.digest.clone();
        registry.heartbeat(&sent).await.unwrap();
        state.instances = registry;
        let app = crate::trace::layers(
            crate::openapi::router(state.clone()),
            &state.meter,
            &state.sensitive_headers,
        );
        let mut request = Request::builder()
            .uri("/api/v1/instances")
            .header("host", "localhost")
            .body(Body::empty())
            .unwrap();
        let peer: SocketAddr = "127.0.0.1:1".parse().unwrap();
        request.extensions_mut().insert(ConnectInfo(peer));
        let response = app.oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body = axum::body::to_bytes(response.into_body(), 1 << 20)
            .await
            .unwrap();
        let listed: serde_json::Value = serde_json::from_slice(&body).unwrap();
        let entry = &listed[0];
        assert_eq!(entry["id"], sent.id.to_string(), "{listed}");
        assert_eq!(entry["stale"], false);
        assert_eq!(entry["config_matches"], true);
        assert_eq!(entry["readiness"]["components"][0]["ready"], true);
        let mut keys: Vec<&str> = entry
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect();
        keys.sort_unstable();
        assert_eq!(
            keys,
            [
                "config_digest",
                "config_matches",
                "hostname",
                "id",
                "last_seen",
                "readiness",
                "roles",
                "stale",
                "started_at",
                "version"
            ]
        );
    }
}
