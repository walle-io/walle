//! What every handler shares.

use std::collections::BTreeMap;
use std::sync::Arc;

use axum::http::{HeaderName, HeaderValue};
use opentelemetry::metrics::{Counter, Meter};
use uuid::Uuid;
use walle_core::SourceId;
use walle_core::audit::AuditStore;
use walle_core::backfill::BackfillStore;
use walle_core::control::ControlStore;
use walle_core::instances::InstanceRegistry;
use walle_core::log::LogStore;
use walle_core::parking::ParkingStore;
use walle_core::replay::ReplayStore;
use walle_core::retention::LogRetention;
use walle_core::schema::SchemaRegistry;
use walle_telemetry::DevloopMetrics;

use crate::auth::AuthChain;
use crate::auth::tokens::TokenAuthenticator;
use crate::authz::{Authorizer, RoleAuthorizer};
use crate::catalog::Catalog;
use crate::cluster::ClusterSource;
use crate::config::{ApiConfig, ApiConfigError, AuthMethod, TailConfig, UiConfig};
use crate::devloop::DevLoop;
use crate::guard::GuardConfig;
use crate::limit::Limits;
use crate::oidc::Oidc;
use crate::session::SessionSettings;
use crate::status::StatusService;
use crate::tail::TailHub;

/// Shared by every handler; cheap to clone.
#[derive(Clone)]
pub struct ApiState {
    /// The redacted sources and pipelines this process was configured with.
    pub catalog: Arc<Catalog>,
    pub instance: Arc<InstanceInfo>,
    /// The process meter, for the HTTP instruments.
    pub meter: Meter,
    /// Who the caller is.
    pub auth: Arc<AuthChain>,
    /// `api.auth.methods`.
    pub auth_methods: Arc<[AuthMethod]>,
    /// The `tokens` method, also used by token sign-in; `None` when it is off.
    pub tokens: Option<Arc<TokenAuthenticator>>,
    /// Browser sessions: `None` without `api.session`.
    pub session: Option<SessionSettings>,
    /// OIDC sign-in: `None` unless the `oidc` method is on (which needs `api.session`).
    pub oidc: Option<Arc<Oidc>>,
    /// `walle.api.auth.failures`, built once.
    pub auth_failures: Counter<u64>,
    /// What the caller may do.
    pub authorizer: Arc<dyn Authorizer>,
    /// The browser protections that run before authentication.
    pub guard: Arc<GuardConfig>,
    /// `api.cors.allowed_origins`; empty means no CORS layer.
    pub cors_origins: Arc<[HeaderValue]>,
    /// Request headers whose values are never logged (see [`crate::trace::sensitive_headers`]).
    pub sensitive_headers: Arc<[HeaderName]>,
    /// Where every mutation is recorded before it runs ([`crate::context::ApiContext::mutate`]).
    pub audit: Arc<dyn AuditStore>,
    /// The mutation and authentication-failure rate limits.
    pub limits: Arc<Limits>,
    /// `walle.api.audit{action,result}`, built once.
    pub audit_events: Counter<u64>,
    /// `walle.api.rate_limited{limit}`, built once.
    pub rate_limited: Counter<u64>,
    /// Every running instance's heartbeat (D13).
    pub instances: Arc<dyn InstanceRegistry>,
    /// Each configured source's view of the internal log (its namespace), read for its
    /// pipelines' lag and its live tail.
    pub logs: BTreeMap<SourceId, Arc<dyn LogStore>>,
    /// Every pipeline's parked changes.
    pub parking: Arc<dyn ParkingStore>,
    /// Table backfills, which the API lists, starts and cancels.
    pub backfills: Arc<dyn BackfillStore>,
    /// The table schema history, read only.
    pub schemas: Arc<dyn SchemaRegistry>,
    /// Replays of the log, which the API lists, starts and cancels.
    pub replays: Arc<dyn ReplayStore>,
    /// The log's usage, read for what replays hold.
    pub retention: Arc<dyn LogRetention>,
    /// Tells this process's replay runner to look at the replays now, not at its next poll. Does
    /// nothing until the binary sets it.
    pub wake_replays: Arc<dyn Fn() + Send + Sync>,
    /// The turns of replay resolves ([`crate::ops::replay::MAX_CONCURRENT_RESOLVES`]).
    pub replay_resolves: Arc<tokio::sync::Semaphore>,
    /// Every pipeline's pause state (D19), which the API sets.
    pub controls: Arc<dyn ControlStore>,
    /// The member and lease tables; `Some` exactly in distributed mode.
    pub cluster: Option<Arc<dyn ClusterSource>>,
    /// The status of the sources and pipelines, from the stores above. Its rate sampler is
    /// started by whoever serves the API ([`StatusService::spawn_sampler`]).
    pub status: Arc<StatusService>,
    /// The live tail's shared log readers (D20); its shutdown token ends every stream.
    pub tail: Arc<TailHub>,
    /// `api.tail`: how many streams, and for how long.
    pub tail_config: TailConfig,
    /// `api.ui`.
    pub ui: Arc<UiConfig>,
    /// Each pipeline's dry-run chain (plan 16d), by pipeline id; empty until the binary fills
    /// it. A pipeline missing here answers `404` to its dry run and export.
    pub devloop: BTreeMap<String, Arc<DevLoop>>,
    /// Why a pipeline has no dry-run chain in this API-only process: its functions failed to
    /// load (ruling P15). Its dry run and export answer `503` with the reason.
    pub devloop_unavailable: BTreeMap<String, String>,
    /// `walle.devloop.runs`, built once.
    pub devloop_metrics: DevloopMetrics,
}

/// The system DB stores the API reads and writes.
#[derive(Clone)]
pub struct Stores {
    /// Where mutations are recorded.
    pub audit: Arc<dyn AuditStore>,
    pub instances: Arc<dyn InstanceRegistry>,
    /// Each configured source's view of the log; a source without one has no lag or tail.
    pub logs: BTreeMap<SourceId, Arc<dyn LogStore>>,
    /// The log's usage, orphans and discards, read for the log status and pipeline backlogs.
    pub retention: Arc<dyn LogRetention>,
    pub parking: Arc<dyn ParkingStore>,
    pub backfills: Arc<dyn BackfillStore>,
    pub schemas: Arc<dyn SchemaRegistry>,
    pub replays: Arc<dyn ReplayStore>,
    pub controls: Arc<dyn ControlStore>,
    /// The member and lease tables, read only; `Some` exactly when `cluster.mode` is
    /// `distributed` (D11).
    pub cluster: Option<Arc<dyn ClusterSource>>,
    /// Where browser sessions live (`walle.sessions`); needed when `api.session` is set.
    pub sessions: Option<Arc<dyn tower_sessions::SessionStore>>,
}

/// This process.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InstanceInfo {
    /// A uuid v7 chosen at start.
    pub id: Uuid,
    /// The walle version.
    pub version: &'static str,
    /// The roles this process runs.
    pub roles: Vec<String>,
}

impl InstanceInfo {
    /// This process, with a fresh id.
    pub fn new(version: &'static str, roles: Vec<String>) -> Self {
        Self::with_id(Uuid::now_v7(), version, roles)
    }

    /// This process, with the `id` its heartbeat uses.
    pub fn with_id(id: Uuid, version: &'static str, roles: Vec<String>) -> Self {
        Self { id, version, roles }
    }
}

/// Logs, once at start, how browser sessions are set up, and warns about setups where sign-in
/// cannot work or the cookie is weaker than it looks.
fn log_session_setup(config: &ApiConfig) {
    let tokens = config.auth.methods.contains(&AuthMethod::Tokens);
    let Some(session) = &config.session else {
        if config.ui.enabled && config.ui.token_sign_in && tokens {
            tracing::warn!(
                "the web UI is on and api.auth.methods lists tokens, but api.session is missing: \
                 token sign-in is unavailable until it is set (make a key with `walle \
                 session-key`; see https://walle-io.github.io/walle/operations/web-ui/)"
            );
        }
        return;
    };
    let secure = config.session_cookie_secure();
    let name = match secure {
        true => crate::session::SECURE_COOKIE,
        false => crate::session::COOKIE,
    };
    tracing::info!(cookie = name, secure, "api session cookie");
    let loopback = config.listen.ip().to_canonical().is_loopback();
    match session.cookie_secure {
        Some(false) if !loopback => tracing::warn!(
            listen = %config.listen,
            "api.session.cookie_secure is false on a listener that is not loopback: the session \
             cookie is sent without Secure, so it also travels over plain HTTP"
        ),
        None if secure && config.tls.is_none() && !loopback => tracing::warn!(
            listen = %config.listen,
            "the session cookie is Secure but the listener is plain HTTP on an address that is \
             not loopback: browser sign-in works only behind a TLS-terminating proxy (else set \
             api.tls, or api.session.cookie_secure: false)"
        ),
        _ => {}
    }
}

impl ApiState {
    /// The state `config` describes, with the [`RoleAuthorizer`], over `stores`.
    pub fn new(
        config: &ApiConfig,
        catalog: Catalog,
        instance: InstanceInfo,
        meter: Meter,
        stores: Stores,
    ) -> Result<Self, ApiConfigError> {
        let catalog = Arc::new(catalog);
        let status = Arc::new(
            StatusService::new(
                stores.logs.clone(),
                Arc::clone(&stores.retention),
                Arc::clone(&stores.parking),
                Arc::clone(&stores.instances),
                Arc::clone(&stores.controls),
                Arc::clone(&catalog),
            )
            .with_cluster(stores.cluster.clone())
            .with_backfills(Arc::clone(&stores.backfills)),
        );
        let tail = TailHub::new(
            stores.logs.clone(),
            Arc::new(walle_worker::SchemaCache::new(Arc::clone(&stores.schemas))),
            config.tail.buffer,
        )
        .with_meter(&meter);
        let tokens = match config.auth.methods.contains(&AuthMethod::Tokens) {
            true => Some(Arc::new(TokenAuthenticator::new(&config.auth.tokens)?)),
            false => None,
        };
        let session = match (&config.session, stores.sessions) {
            (Some(session), Some(store)) => Some(SessionSettings {
                store,
                config: session.clone(),
                secure: config.session_cookie_secure(),
            }),
            (Some(_), None) => {
                return Err(ApiConfigError::Invalid(
                    "api.session is set but no session store was given".into(),
                ));
            }
            (None, _) => None,
        };
        // Discovery starts in the background, and stops with the API server (which ends the
        // tail hub's token).
        let oidc = match (config.oidc(), &session) {
            (Some(oidc), Some(_)) => {
                if tokio::runtime::Handle::try_current().is_err() {
                    return Err(ApiConfigError::Invalid(
                        "api.auth.oidc needs a Tokio runtime to discover the provider".into(),
                    ));
                }
                let oidc = Oidc::spawn(
                    oidc,
                    &config.auth,
                    &meter,
                    tail.shutdown_token().child_token(),
                )
                .map_err(|e| ApiConfigError::Invalid(format!("api.auth.oidc: {e}")))?;
                Some(Arc::new(oidc))
            }
            _ => None,
        };
        let auth = AuthChain::from_parts(&config.auth, tokens.clone(), config.session.as_ref())?;
        log_session_setup(config);
        Ok(Self {
            oidc,
            auth_methods: config.auth.methods.clone().into(),
            tokens,
            session,
            tail: Arc::new(tail),
            tail_config: config.tail,
            ui: Arc::new(config.ui.clone()),
            audit: stores.audit,
            instances: stores.instances,
            logs: stores.logs,
            parking: stores.parking,
            backfills: stores.backfills,
            schemas: stores.schemas,
            replays: stores.replays,
            retention: stores.retention,
            wake_replays: Arc::new(|| {}),
            replay_resolves: Arc::new(tokio::sync::Semaphore::new(
                crate::ops::replay::MAX_CONCURRENT_RESOLVES,
            )),
            controls: stores.controls,
            cluster: stores.cluster,
            status,
            limits: Arc::new(Limits::new(&config.rate_limit)?),
            audit_events: crate::audit::events_counter(&meter),
            rate_limited: crate::limit::rate_limited_counter(&meter),
            catalog,
            devloop: BTreeMap::new(),
            devloop_unavailable: BTreeMap::new(),
            devloop_metrics: DevloopMetrics::new(&meter),
            instance: Arc::new(instance),
            auth: Arc::new(auth),
            auth_failures: crate::auth::failures_counter(&meter),
            meter,
            authorizer: Arc::new(RoleAuthorizer),
            guard: Arc::new(GuardConfig::from_config(config)),
            cors_origins: config.cors.allowed_origins.clone().into(),
            sensitive_headers: crate::trace::sensitive_headers(&config.auth).into(),
        })
    }

    /// Test only: the default config (auth `none`, so every caller is the anonymous admin), an
    /// empty catalog, a fresh instance id, a no-op meter and [`Stores::memory`]. Tests that need
    /// another chain replace `auth`.
    #[cfg(any(test, feature = "testing"))]
    pub fn for_tests() -> Self {
        Self::for_tests_with(
            Catalog::new(Vec::new(), Vec::new(), b"{}"),
            Stores::memory(),
        )
    }

    /// Test only: [`ApiState::for_tests`] with `catalog` and `stores`.
    #[cfg(any(test, feature = "testing"))]
    pub fn for_tests_with(catalog: Catalog, stores: Stores) -> Self {
        Self::for_tests_from(&ApiConfig::default(), catalog, stores)
    }

    /// Test only: [`ApiState::for_tests`] with `config`, which must be valid.
    #[cfg(any(test, feature = "testing"))]
    pub fn for_tests_with_config(config: &ApiConfig) -> Self {
        Self::for_tests_from(
            config,
            Catalog::new(Vec::new(), Vec::new(), b"{}"),
            Stores::memory(),
        )
    }

    #[cfg(any(test, feature = "testing"))]
    fn for_tests_from(config: &ApiConfig, catalog: Catalog, stores: Stores) -> Self {
        use opentelemetry::metrics::MeterProvider as _;
        Self::new(
            config,
            catalog,
            InstanceInfo::new(env!("CARGO_PKG_VERSION"), vec!["api".into()]),
            opentelemetry::metrics::noop::NoopMeterProvider::new().meter("walle"),
            stores,
        )
        .expect("a valid api config")
    }
}

impl Stores {
    /// The views of one source, `source`'s `log`: the map [`Stores::logs`] holds.
    pub fn log_of(source: &str, log: Arc<dyn LogStore>) -> BTreeMap<SourceId, Arc<dyn LogStore>> {
        BTreeMap::from([(SourceId::from(source), log)])
    }

    /// Test only: in-memory stores, with a one-partition log whose default namespace is the view
    /// of source `main`.
    #[cfg(any(test, feature = "testing"))]
    pub fn memory() -> Self {
        let log = Arc::new(walle_testkit::MemoryLog::new(1));
        Self {
            audit: Arc::new(walle_testkit::MemoryAudit::new()),
            instances: Arc::new(walle_testkit::MemoryInstances::new()),
            replays: Arc::new(walle_testkit::MemoryReplays::new(log.clone())),
            retention: log.clone(),
            logs: Self::log_of("main", log),
            parking: Arc::new(walle_testkit::MemoryParking::new()),
            backfills: Arc::new(walle_testkit::MemoryBackfills::new()),
            schemas: Arc::new(walle_testkit::MemorySchemaRegistry::new()),
            controls: Arc::new(walle_testkit::MemoryControls::new()),
            cluster: None,
            sessions: None,
        }
    }
}
