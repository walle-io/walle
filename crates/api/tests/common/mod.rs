//! A router over memory stores with a token per role, and a way to call it.

#![allow(dead_code, reason = "each test crate uses some of it")]

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::Arc;

use argon2::PasswordHasher as _;
use axum::Router;
use axum::body::Body;
use axum::extract::ConnectInfo;
use axum::http::{HeaderMap, Method, Request, StatusCode};
use opentelemetry::metrics::MeterProvider as _;
use tower::ServiceExt as _;
use walle_api::catalog::{
    Catalog, PipelineDescription, PipelineEntry, ReplayTarget, SourceDescription, SourceEntry,
};
use walle_api::config::ApiConfig;
use walle_api::state::{ApiState, InstanceInfo, Stores};
use walle_core::SourceId;
use walle_core::audit::{AuditEvent, AuditFilter, AuditStore as _};
use walle_core::backfill::{
    Backfill, BackfillError, BackfillState, BackfillStore, ChunkDone, KeySource, NewBackfill,
    RangeSpec, StartPlan,
};
use walle_core::log::{LogNamespaces as _, LogStore};
use walle_testkit::{
    MemoryAudit, MemoryBackfills, MemoryControls, MemoryInstances, MemoryLog, MemoryReplays,
    MemorySchemaRegistry,
};
use walle_transform::{Transform, TransformConfig};

pub const VIEWER: &str = "viewer";
/// A viewer with `data:read`.
pub const DATA_VIEWER: &str = "data-viewer";
pub const OPERATOR: &str = "operator";

pub struct App {
    router: Router,
    pub backfills: Arc<MemoryBackfills>,
    pub schemas: Arc<MemorySchemaRegistry>,
    pub audit: Arc<MemoryAudit>,
    pub controls: Arc<MemoryControls>,
    pub instances: Arc<MemoryInstances>,
    /// One partition, or two in [`replay_app`].
    pub log: Arc<MemoryLog>,
    pub replays: Arc<MemoryReplays>,
    /// Each source's view of the log.
    pub views: BTreeMap<SourceId, Arc<dyn LogStore>>,
    /// The turns of replay resolves.
    pub resolves: Arc<tokio::sync::Semaphore>,
    /// How often the replay runner was woken.
    pub wakes: Arc<std::sync::atomic::AtomicUsize>,
    tokens: BTreeMap<&'static str, String>,
}

pub struct Reply {
    pub status: StatusCode,
    pub headers: HeaderMap,
    pub body: serde_json::Value,
}

fn source(id: &str) -> SourceEntry {
    SourceEntry {
        description: SourceDescription {
            id: id.into(),
            connection: "postgres://db/app".into(),
            publication: "walle".into(),
            slot: "walle".into(),
            initial_snapshot: false,
            published_tables: None,
            namespace: None,
        },
    }
}

fn pipeline(id: &str, source: &str) -> PipelineEntry {
    PipelineEntry {
        description: PipelineDescription {
            id: id.into(),
            source: source.into(),
            sink_kind: "webhook".into(),
            delivery: "at_least_once".into(),
            tables_include: None,
            tables_exclude: Vec::new(),
            ops: vec!["insert".into()],
            filter: None,
            route: BTreeMap::new(),
            columns: Vec::new(),
            enrich: Vec::new(),
            functions: Vec::new(),
            on_failure: "retry 1s..10m".into(),
            backlog: "max_bytes 10.0 GiB (default)".into(),
            on_transform_error: "dead".into(),
            initial_snapshot: false,
            selected_tables: None,
        },
        exhausted_skip: false,
        replay_targets: Default::default(),
        limits: walle_core::retention::BacklogLimits {
            max_bytes: Some(10 << 30),
            ..Default::default()
        },
        transform: Arc::new(walle_transform::Transform::identity()),
    }
}

/// Sources `main` (pipelines `orders`, `audit`) and `other` (pipeline `elsewhere`).
pub fn catalog() -> Catalog {
    Catalog::new(
        vec![source("main"), source("other")],
        vec![
            pipeline("orders", "main"),
            pipeline("audit", "main"),
            pipeline("elsewhere", "other"),
        ],
        b"{}",
    )
}

/// A token for `id` and its Argon2id hash at the lowest cost.
pub fn token(id: &str) -> (String, String) {
    let token = format!("walle.{id}.secret-of-{id}");
    let argon2 = argon2::Argon2::new(
        argon2::Algorithm::Argon2id,
        argon2::Version::V0x13,
        argon2::Params::new(8, 1, 1, None).unwrap(),
    );
    let hash = argon2.hash_password(token.as_bytes()).unwrap().to_string();
    (token, hash)
}

/// Sources `main` (pipelines `orders`, `audit`) and `other` (pipeline `elsewhere`).
pub async fn app() -> App {
    build(None, None).await
}

/// [`app`], with `fail_on` the call (from 1) of `BackfillStore::create` that fails.
pub async fn app_failing_create(fail_on: usize) -> App {
    build(Some(fail_on), None).await
}

/// [`app`] for replays, with `log.retention.keep` of `keep`: each source reads its own namespace
/// of a two-partition log, pipeline `orders` has the replay target `warehouse` (exactly once) and
/// does not select `public.secret`.
pub async fn replay_app(keep: std::time::Duration) -> App {
    build(None, Some(keep)).await
}

fn replay_catalog(keep: std::time::Duration) -> Catalog {
    let mut catalog = catalog();
    let orders = &mut catalog.pipelines[0];
    let warehouse = ReplayTarget {
        kind: "kafka".into(),
        delivery: "exactly_once".into(),
        routed_by: Vec::new(),
    };
    // The pipeline's route sets its topic.
    let routed = ReplayTarget {
        routed_by: vec!["topic".into()],
        ..warehouse.clone()
    };
    orders.replay_targets =
        BTreeMap::from([("warehouse".into(), warehouse), ("routed".into(), routed)]);
    let mut config = TransformConfig::default();
    config.tables.exclude = vec!["public.secret".into()];
    orders.transform = Arc::new(Transform::compile(&config, &[]).unwrap());
    let log = walle_api::catalog::LogSettings {
        keep,
        ..Default::default()
    };
    catalog.with_log_settings(log)
}

async fn build(fail_on: Option<usize>, replay: Option<std::time::Duration>) -> App {
    let backfills = Arc::new(MemoryBackfills::new());
    let store: Arc<dyn BackfillStore> = match fail_on {
        Some(fail_on) => Arc::new(FailingCreate {
            inner: backfills.clone(),
            fail_on,
            calls: 0.into(),
        }),
        None => backfills.clone(),
    };
    let schemas = Arc::new(MemorySchemaRegistry::new());
    let audit = Arc::new(MemoryAudit::new());
    let controls = Arc::new(MemoryControls::new());
    let instances = Arc::new(MemoryInstances::new());
    let log = Arc::new(MemoryLog::new(if replay.is_some() { 2 } else { 1 }));
    let mut views: BTreeMap<SourceId, Arc<dyn LogStore>> = BTreeMap::new();
    for source in ["main", "other"] {
        let view = match replay {
            Some(_) => log.open(&source.into()).await.unwrap(),
            // One view for both sources: these tests do not look at namespaces.
            None => log.clone() as Arc<dyn LogStore>,
        };
        views.insert(source.into(), view);
    }
    let replays = Arc::new(MemoryReplays::new(log.clone()));
    let mut tokens = BTreeMap::new();
    let mut entries = Vec::new();
    for (id, role, permissions) in [
        (VIEWER, "viewer", "[]"),
        (DATA_VIEWER, "viewer", "[\"data:read\"]"),
        (OPERATOR, "operator", "[]"),
    ] {
        let (token, hash) = token(id);
        entries.push(format!(
            "{{ id: {id}, hash: \"{hash}\", role: {role}, permissions: {permissions} }}"
        ));
        tokens.insert(id, token);
    }
    let yaml = format!(
        "listen: \"0.0.0.0:8464\"\nauth: {{ methods: [tokens], tokens: [{}] }}",
        entries.join(", ")
    );
    let config: ApiConfig = serde_saphyr::from_str(&yaml).unwrap();
    config.validate().unwrap();
    let mut state = ApiState::new(
        &config,
        replay.map_or_else(catalog, replay_catalog),
        InstanceInfo::new("test", vec!["api".into()]),
        opentelemetry::metrics::noop::NoopMeterProvider::new().meter("walle"),
        Stores {
            audit: audit.clone(),
            backfills: store,
            schemas: schemas.clone(),
            controls: controls.clone(),
            instances: instances.clone(),
            logs: views.clone(),
            retention: log.clone(),
            replays: replays.clone(),
            ..Stores::memory()
        },
    )
    .unwrap();
    let wakes = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let woken = wakes.clone();
    state.wake_replays = Arc::new(move || {
        woken.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    });
    let router = walle_api::trace::layers(
        walle_api::openapi::router(state.clone()),
        &state.meter,
        &state.sensitive_headers,
    );
    App {
        resolves: state.replay_resolves.clone(),
        router,
        backfills,
        schemas,
        audit,
        controls,
        instances,
        log,
        replays,
        views,
        wakes,
        tokens,
    }
}

impl App {
    pub async fn call(&self, who: &str, method: Method, path: &str, body: Option<&str>) -> Reply {
        let mut request = Request::builder()
            .method(method)
            .uri(path)
            .header("authorization", format!("Bearer {}", self.tokens[who]));
        if body.is_some() {
            request = request.header("content-type", "application/json");
        }
        let mut request = request
            .body(body.map_or_else(Body::empty, |b| Body::from(b.to_owned())))
            .unwrap();
        let peer: SocketAddr = "127.0.0.1:1".parse().unwrap();
        request.extensions_mut().insert(ConnectInfo(peer));
        let response = self.router.clone().oneshot(request).await.unwrap();
        let status = response.status();
        let headers = response.headers().clone();
        let bytes = axum::body::to_bytes(response.into_body(), 1 << 20)
            .await
            .unwrap();
        let body = serde_json::from_slice(&bytes).unwrap_or(serde_json::Value::Null);
        Reply {
            status,
            headers,
            body,
        }
    }

    pub async fn get(&self, who: &str, path: &str) -> Reply {
        self.call(who, Method::GET, path, None).await
    }

    pub async fn post(&self, who: &str, path: &str, body: &str) -> Reply {
        self.call(who, Method::POST, path, Some(body)).await
    }

    /// The audit rows, newest first.
    pub async fn audit_rows(&self) -> Vec<AuditEvent> {
        self.audit
            .list(AuditFilter {
                after: None,
                limit: 100,
                actor: None,
                action: None,
            })
            .await
            .unwrap()
    }
}

/// Fails the `fail_on`th `create` and delegates everything else.
struct FailingCreate {
    inner: Arc<MemoryBackfills>,
    fail_on: usize,
    calls: std::sync::atomic::AtomicUsize,
}

#[async_trait::async_trait]
impl BackfillStore for FailingCreate {
    async fn create(&self, new: NewBackfill) -> Result<Backfill, BackfillError> {
        let n = self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1;
        if n == self.fail_on {
            return Err(BackfillError::Backend(
                "connection to db.internal refused".into(),
            ));
        }
        self.inner.create(new).await
    }
    async fn create_initial(
        &self,
        source: &SourceId,
        initial: &str,
        pipelines: Option<Vec<String>>,
        tables: Vec<(String, String)>,
    ) -> Result<Vec<Backfill>, BackfillError> {
        self.inner
            .create_initial(source, initial, pipelines, tables)
            .await
    }
    async fn get(&self, id: &str) -> Result<Option<Backfill>, BackfillError> {
        self.inner.get(id).await
    }
    async fn list(
        &self,
        source: Option<&SourceId>,
        states: &[BackfillState],
    ) -> Result<Vec<Backfill>, BackfillError> {
        self.inner.list(source, states).await
    }
    async fn start(
        &self,
        id: &str,
        e: Option<u64>,
        plan: StartPlan,
        fence: Option<&walle_core::log::WriterLease>,
    ) -> Result<Backfill, BackfillError> {
        self.inner.start(id, e, plan, fence).await
    }
    async fn chunk_done(
        &self,
        id: &str,
        range: u32,
        d: ChunkDone,
        fence: Option<&walle_core::log::WriterLease>,
    ) -> Result<Backfill, BackfillError> {
        self.inner.chunk_done(id, range, d, fence).await
    }
    async fn record_key(
        &self,
        id: &str,
        key_source: walle_core::backfill::KeySource,
        key_columns: Vec<String>,
        fence: Option<&walle_core::log::WriterLease>,
    ) -> Result<Backfill, BackfillError> {
        self.inner
            .record_key(id, key_source, key_columns, fence)
            .await
    }
    async fn note_error(
        &self,
        id: &str,
        e: &str,
        fence: Option<&walle_core::log::WriterLease>,
    ) -> Result<Backfill, BackfillError> {
        self.inner.note_error(id, e, fence).await
    }
    async fn fail(
        &self,
        id: &str,
        e: &str,
        fence: Option<&walle_core::log::WriterLease>,
    ) -> Result<Backfill, BackfillError> {
        self.inner.fail(id, e, fence).await
    }
    async fn cancel(&self, id: &str) -> Result<Backfill, BackfillError> {
        self.inner.cancel(id).await
    }
    async fn record_throttle(
        &self,
        source: &SourceId,
        view: &walle_core::backfill::ThrottleView,
        fence: Option<&walle_core::log::WriterLease>,
    ) -> Result<(), BackfillError> {
        self.inner.record_throttle(source, view, fence).await
    }
    async fn throttle(
        &self,
        source: &SourceId,
    ) -> Result<Option<walle_core::backfill::ThrottleView>, BackfillError> {
        self.inner.throttle(source).await
    }
}

/// The plan the manager records: one range over the whole table.
pub fn one_range() -> StartPlan {
    StartPlan {
        key_source: KeySource::PrimaryKey,
        key_columns: Vec::new(),
        ranges: vec![RangeSpec {
            no: 0,
            lo: None,
            hi: None,
        }],
    }
}
