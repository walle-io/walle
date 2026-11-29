//! What every handler shares.

use std::sync::Arc;

use axum::http::{HeaderName, HeaderValue};
use opentelemetry::metrics::{Counter, Meter};
use uuid::Uuid;
use walle_core::audit::AuditStore;
use walle_core::backfill::BackfillStore;
use walle_core::control::ControlStore;
use walle_core::instances::InstanceRegistry;
use walle_core::log::LogStore;
use walle_core::parking::ParkingStore;
use walle_core::schema::SchemaRegistry;

use crate::auth::AuthChain;
use crate::authz::{Authorizer, RoleAuthorizer};
use crate::catalog::Catalog;
use crate::config::{ApiConfig, ApiConfigError, TailConfig};
use crate::guard::GuardConfig;
use crate::limit::Limits;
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
    /// The internal log, read for lag.
    pub log: Arc<dyn LogStore>,
    /// Every pipeline's parked changes.
    pub parking: Arc<dyn ParkingStore>,
    /// Table backfills, which the API lists, starts and cancels.
    pub backfills: Arc<dyn BackfillStore>,
    /// The table schema history, read only.
    pub schemas: Arc<dyn SchemaRegistry>,
    /// Every pipeline's pause state (D19), which the API sets.
    pub controls: Arc<dyn ControlStore>,
    /// The status of the sources and pipelines, from the stores above. Its rate sampler is
    /// started by whoever serves the API ([`StatusService::spawn_sampler`]).
    pub status: Arc<StatusService>,
    /// The live tail's shared log readers (D20); its shutdown token ends every stream.
    pub tail: Arc<TailHub>,
    /// `api.tail`: how many streams, and for how long.
    pub tail_config: TailConfig,
}

/// The system DB stores the API reads and writes.
#[derive(Clone)]
pub struct Stores {
    /// Where mutations are recorded.
    pub audit: Arc<dyn AuditStore>,
    pub instances: Arc<dyn InstanceRegistry>,
    pub log: Arc<dyn LogStore>,
    pub parking: Arc<dyn ParkingStore>,
    pub backfills: Arc<dyn BackfillStore>,
    pub schemas: Arc<dyn SchemaRegistry>,
    pub controls: Arc<dyn ControlStore>,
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
        let status = Arc::new(StatusService::new(
            Arc::clone(&stores.log),
            Arc::clone(&stores.parking),
            Arc::clone(&stores.instances),
            Arc::clone(&stores.controls),
            Arc::clone(&catalog),
        ));
        let tail = TailHub::new(
            Arc::clone(&stores.log),
            Arc::new(walle_worker::SchemaCache::new(Arc::clone(&stores.schemas))),
            config.tail.buffer,
        )
        .with_meter(&meter);
        Ok(Self {
            tail: Arc::new(tail),
            tail_config: config.tail,
            audit: stores.audit,
            instances: stores.instances,
            log: stores.log,
            parking: stores.parking,
            backfills: stores.backfills,
            schemas: stores.schemas,
            controls: stores.controls,
            status,
            limits: Arc::new(Limits::new(&config.rate_limit)?),
            audit_events: crate::audit::events_counter(&meter),
            rate_limited: crate::limit::rate_limited_counter(&meter),
            catalog,
            instance: Arc::new(instance),
            auth: Arc::new(AuthChain::from_config(&config.auth)?),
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
    /// Test only: in-memory stores, with a one-partition log.
    #[cfg(any(test, feature = "testing"))]
    pub fn memory() -> Self {
        Self {
            audit: Arc::new(walle_testkit::MemoryAudit::new()),
            instances: Arc::new(walle_testkit::MemoryInstances::new()),
            log: Arc::new(walle_testkit::MemoryLog::new(1)),
            parking: Arc::new(walle_testkit::MemoryParking::new()),
            backfills: Arc::new(walle_testkit::MemoryBackfills::new()),
            schemas: Arc::new(walle_testkit::MemorySchemaRegistry::new()),
            controls: Arc::new(walle_testkit::MemoryControls::new()),
        }
    }
}
