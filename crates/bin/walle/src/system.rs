//! The system DB's composition point (S2): every store of the configured backend
//! ([`Config::system_backend`]), handed out as the `walle_core` trait objects the worker, janitor,
//! API and operator commands consume.
//!
//! Every store is asked for with the [`PoolRole`] that uses it. For a `walle run` on Postgres the
//! role picks today's pool ([`pool_spec`]), all lazy, so a role the process does not run opens
//! nothing:
//!
//! - [`PoolRole::Reader`]: `system_db_pool.reader` connections (default `log.partitions + 4`),
//!   shared: appends, readers' schema registration, backfills.
//! - [`PoolRole::Worker`]: `system_db_pool.worker` (default `log.partitions + 8`), shared: reads,
//!   commits, parking, workers' schema lookups.
//! - [`PoolRole::Api`]: `system_db_pool.api` (default `log.partitions + 4`), shared: the API's own
//!   log, parking, schemas, backfills, audit, instances, controls and sessions.
//! - [`PoolRole::Heartbeat`], [`PoolRole::ModeGuard`], [`PoolRole::Controls`]: one connection
//!   each, a new pool per store (`heartbeat`, `cluster mode guard`, `pipeline controls`).
//!
//! The process's log appends on the reader pool and reads on the worker pool; the API's log
//! ([`PoolRole::Api`]) is a second log on the API pool alone ([`log_pools`]).
//!
//! For an operator command on Postgres the role is ignored: its log, parking, schemas and
//! backfills `connect` on their own and the rest share one lazy connection. On SQLite every role
//! maps onto the file's one writer and its reader pool, sized for the purpose (S5).
//!
//! Neither backend takes the data-file lock (S6): `walle run` and `walle migrate` do, before
//! connecting; operator commands never do. Cluster leases stay Postgres-only, outside this module.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use sqlx::postgres::{PgPool, PgPoolOptions};
use tokio::sync::{OnceCell, watch};
use tokio_util::sync::CancellationToken;
use walle_core::audit::{AuditError, AuditStore};
use walle_core::backfill::{BackfillError, BackfillStore};
use walle_core::control::{ControlError, ControlStore, PauseGate};
use walle_core::instances::{Instance, InstanceError, InstanceListing, InstanceRegistry};
use walle_core::log::{AppendObserver, LogError, LogNamespaces};
use walle_core::parking::{ParkError, ParkingStore};
use walle_core::replay::{ReplayError, ReplayStore};
use walle_core::retention::LogRetention;
use walle_core::schema::{SchemaError, SchemaRegistry};
use walle_log_sql::{
    ControlWatcher, PgAudit, PgBackfills, PgControls, PgInstances, PgLog, PgLogPools, PgParking,
    PgReplays, PgSchemaRegistry, PgSessions,
};
use walle_log_sqlite::{
    OpenOptions, SqliteAudit, SqliteBackfills, SqliteControlWatcher, SqliteControls, SqliteDb,
    SqliteInstances, SqliteLog, SqliteParking, SqliteReplays, SqliteSchemaRegistry, SqliteSessions,
};
use walle_source_postgres::StateStoreConfig;

use crate::config::{Config, SystemBackend};
use crate::run::RunError;

/// What a [`SystemDb`] is opened for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Purpose {
    /// `walle run`: Postgres pools by [`PoolRole`]; a SQLite reader pool of
    /// [`sqlite_readers`]`(log.partitions)`.
    Run,
    /// An operator command: one Postgres connection besides the stores' own; a SQLite reader
    /// pool of [`CLI_READERS`].
    Cli,
}

/// Who in a `walle run` uses a store: it picks the store's Postgres pool ([`pool_spec`]).
/// Ignored for an operator command and on SQLite.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PoolRole {
    /// Readers: appends, schema registration, backfills.
    Reader,
    /// Workers: reads, commits, parking, schema lookups.
    Worker,
    /// The management API (and an operator command's stores).
    Api,
    /// The heartbeat's instance registry when the API does not run.
    Heartbeat,
    /// The cluster-mode guard's instance registry.
    ModeGuard,
    /// The pipeline controls watcher.
    Controls,
}

/// A Postgres pool's size and the purpose its errors name.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PoolSpec {
    pub size: u32,
    pub purpose: &'static str,
    /// One pool shared by every store of the role; otherwise a new pool per store.
    pub shared: bool,
}

/// The pool `role` uses in a `walle run` on Postgres: today's split.
pub fn pool_spec(config: &Config, role: PoolRole) -> PoolSpec {
    let partitions = config.log.partitions;
    let pools = &config.system_db_pool;
    let (size, purpose, shared) = match role {
        PoolRole::Reader => (pools.reader_size(partitions), "readers", true),
        PoolRole::Worker => (pools.worker_size(partitions), "workers", true),
        PoolRole::Api => (pools.api_size(partitions), "api", true),
        PoolRole::Heartbeat => (1, "heartbeat", false),
        PoolRole::ModeGuard => (1, "cluster mode guard", false),
        PoolRole::Controls => (1, "pipeline controls", false),
    };
    PoolSpec {
        size,
        purpose,
        shared,
    }
}

/// The (append, read) pools of the log `role` asks for: the API's log is on the API pool alone;
/// every other role gets the process's log, appending on the reader pool and reading on the
/// worker pool.
pub fn log_pools(role: PoolRole) -> (PoolRole, PoolRole) {
    match role {
        PoolRole::Api => (PoolRole::Api, PoolRole::Api),
        _ => (PoolRole::Reader, PoolRole::Worker),
    }
}

/// SQLite readers of an operator command: its reads are sequential.
pub const CLI_READERS: u32 = 2;

/// The SQLite reader pool of a `walle run` with `partitions` partitions: `min(partitions + 4,
/// 32)` (S5; WAL readers never block the writer).
pub fn sqlite_readers(partitions: u32) -> u32 {
    partitions.saturating_add(4).min(32)
}

/// A lazy pool of at most `size` connections to the system DB, for `purpose` (named in its
/// error).
pub fn lazy_pool(config: &Config, size: u32, purpose: &'static str) -> Result<PgPool, RunError> {
    lazy_pool_at(&config.system_db, size, purpose)
}

fn lazy_pool_at(url: &str, size: u32, purpose: &'static str) -> Result<PgPool, RunError> {
    PgPoolOptions::new()
        .max_connections(size)
        .connect_lazy(url)
        .map_err(|source| RunError::SystemDbPool { purpose, source })
}

/// The Postgres pools of a [`SystemDb`]. Lazy: none opens a connection before its first use.
#[derive(Clone, Debug)]
pub enum PgPools {
    /// An operator command's one connection (instances, audit, controls, sessions, the log's
    /// start check); its log, parking, schemas and backfills `connect` on their own, as before.
    Cli(PgPool),
    /// `walle run`'s shared pools ([`PoolRole::Reader`], [`PoolRole::Worker`], [`PoolRole::Api`]);
    /// the one-connection roles get a new pool per store, built from `specs`.
    Run {
        reader: PgPool,
        worker: PgPool,
        api: PgPool,
        /// [`pool_spec`] of every role, from the config, in [`ROLES`] order.
        specs: [PoolSpec; 6],
    },
}

/// Every [`PoolRole`], in declaration order (`role as usize` indexes it).
pub const ROLES: [PoolRole; 6] = [
    PoolRole::Reader,
    PoolRole::Worker,
    PoolRole::Api,
    PoolRole::Heartbeat,
    PoolRole::ModeGuard,
    PoolRole::Controls,
];

/// The system DB of one process, by backend. Cheap to clone; a log is opened on first use (so a
/// read-only command never creates it) and shared afterwards.
#[derive(Clone)]
pub enum SystemDb {
    Postgres {
        url: String,
        partitions: u32,
        /// `api.session` is configured.
        sessions: bool,
        pools: PgPools,
        /// The process's log (reader and worker pools; a command's `PgLog::connect`).
        log: Arc<OnceCell<Arc<PgLog>>>,
        /// The API's log, on the API pool.
        api_log: Arc<OnceCell<Arc<PgLog>>>,
    },
    Sqlite {
        db: SqliteDb,
        partitions: u32,
        /// `api.session` is configured.
        sessions: bool,
        log: Arc<OnceCell<SqliteLog>>,
    },
}

/// The pause state watcher of a process's pipelines, by backend.
pub enum ControlsHandle {
    Pg(ControlWatcher),
    Sqlite(SqliteControlWatcher),
}

impl ControlsHandle {
    /// The gate of `pipeline`; [`PauseGate::never`] for a pipeline not watched.
    pub fn gate(&self, pipeline: &str) -> PauseGate {
        match self {
            ControlsHandle::Pg(watcher) => watcher.gate(pipeline),
            ControlsHandle::Sqlite(watcher) => watcher.gate(pipeline),
        }
    }

    /// Every watched pipeline and whether it is paused now.
    pub fn observed(&self) -> BTreeMap<String, bool> {
        match self {
            ControlsHandle::Pg(watcher) => watcher.observed(),
            ControlsHandle::Sqlite(watcher) => watcher.observed(),
        }
    }

    /// [`observed`](Self::observed), marked changed whenever a pipeline is paused or resumed.
    pub fn subscribe(&self) -> watch::Receiver<BTreeMap<String, bool>> {
        match self {
            ControlsHandle::Pg(watcher) => watcher.subscribe(),
            ControlsHandle::Sqlite(watcher) => watcher.subscribe(),
        }
    }
}

/// The cluster-mode guard's registry, by backend: [`register_exclusive`](Self::register_exclusive)
/// is not part of [`InstanceRegistry`].
pub enum ModeGuard {
    Pg(PgInstances),
    Sqlite(SqliteInstances),
}

impl ModeGuard {
    /// Upserts `i` unless `conflict` finds one among the listed instances, serialized against
    /// another process registering at once (Postgres: an advisory transaction lock; SQLite: the
    /// write lock of `BEGIN IMMEDIATE`). Returns what `conflict` found, writing nothing then.
    pub async fn register_exclusive<C>(
        &self,
        i: &Instance,
        conflict: impl FnOnce(&InstanceListing) -> Option<C>,
    ) -> Result<Option<C>, InstanceError> {
        match self {
            ModeGuard::Pg(registry) => registry.register_exclusive(i, conflict).await,
            ModeGuard::Sqlite(registry) => registry.register_exclusive(i, conflict).await,
        }
    }
}

/// The browser session store, by backend: the API reads and writes sessions through
/// [`store`](Self::store), and [`spawn_deletion`](Self::spawn_deletion) deletes the expired ones.
#[derive(Clone, Debug)]
pub enum SessionStores {
    Pg(PgSessions),
    Sqlite(SqliteSessions),
}

impl SessionStores {
    /// The store as the API takes it.
    pub fn store(&self) -> Arc<dyn tower_sessions::SessionStore> {
        match self {
            SessionStores::Pg(store) => Arc::new(store.clone()),
            SessionStores::Sqlite(store) => Arc::new(store.clone()),
        }
    }

    /// [`walle_api::session::spawn_deletion`] on this store.
    pub fn spawn_deletion(
        self,
        every: Duration,
        stop: CancellationToken,
    ) -> tokio::task::JoinHandle<()> {
        match self {
            SessionStores::Pg(store) => walle_api::session::spawn_deletion(store, every, stop),
            SessionStores::Sqlite(store) => walle_api::session::spawn_deletion(store, every, stop),
        }
    }
}

/// The log of a `walle run`'s readers and workers, as its namespaces and its retention (one
/// log).
pub struct ProcessLog {
    pub namespaces: Arc<dyn LogNamespaces>,
    pub retention: Arc<dyn LogRetention>,
}

impl SystemDb {
    /// Open `config`'s system DB for `purpose`. Postgres: lazy pools, nothing connects yet.
    /// SQLite: the file must exist (`walle migrate`, or a start with `auto`, creates it). Never
    /// migrates and never takes the data-file lock.
    pub async fn connect(config: &Config, purpose: Purpose) -> Result<SystemDb, RunError> {
        let partitions = config.log.partitions;
        let sessions = config.api.as_ref().is_some_and(|api| api.session.is_some());
        match config.system_backend() {
            SystemBackend::Postgres => {
                let pools = match purpose {
                    Purpose::Cli => PgPools::Cli(lazy_pool(config, 1, "command")?),
                    Purpose::Run => {
                        let specs = ROLES.map(|role| pool_spec(config, role));
                        let shared = |role: PoolRole| {
                            let spec = specs[role as usize];
                            lazy_pool(config, spec.size, spec.purpose)
                        };
                        PgPools::Run {
                            reader: shared(PoolRole::Reader)?,
                            worker: shared(PoolRole::Worker)?,
                            api: shared(PoolRole::Api)?,
                            specs,
                        }
                    }
                };
                Ok(SystemDb::Postgres {
                    url: config.system_db.clone(),
                    partitions,
                    sessions,
                    pools,
                    log: Arc::default(),
                    api_log: Arc::default(),
                })
            }
            SystemBackend::Sqlite(url) => {
                let readers = match purpose {
                    Purpose::Run => sqlite_readers(partitions),
                    Purpose::Cli => CLI_READERS,
                };
                let options = OpenOptions {
                    create: false,
                    readers,
                };
                let db = SqliteDb::open(&url, options).await?;
                Ok(SystemDb::Sqlite {
                    db,
                    partitions,
                    sessions,
                    log: Arc::default(),
                })
            }
        }
    }

    /// The backend this system DB is on.
    pub fn is_sqlite(&self) -> bool {
        matches!(self, SystemDb::Sqlite { .. })
    }

    /// The Postgres pool `role` uses: a run's shared pool of the role, or a new one-connection
    /// pool for the one-connection roles; a command's one connection whatever the role. `None`
    /// on SQLite.
    pub fn pg_pool(&self, role: PoolRole) -> Option<Result<PgPool, RunError>> {
        let SystemDb::Postgres { url, pools, .. } = self else {
            return None;
        };
        Some(match pools {
            PgPools::Cli(pool) => Ok(pool.clone()),
            PgPools::Run {
                reader,
                worker,
                api,
                specs,
            } => match role {
                PoolRole::Reader => Ok(reader.clone()),
                PoolRole::Worker => Ok(worker.clone()),
                PoolRole::Api => Ok(api.clone()),
                PoolRole::Heartbeat | PoolRole::ModeGuard | PoolRole::Controls => {
                    let spec = specs[role as usize];
                    lazy_pool_at(url, spec.size, spec.purpose)
                }
            },
        })
    }

    /// [`pg_pool`](Self::pg_pool) of a Postgres system DB, its error as the store's.
    fn pool_for<E>(&self, role: PoolRole, error: impl FnOnce(RunError) -> E) -> Result<PgPool, E> {
        match self.pg_pool(role) {
            Some(pool) => pool.map_err(error),
            None => unreachable!("pool_for on a SQLite system DB"),
        }
    }

    fn is_cli(&self) -> bool {
        matches!(
            self,
            SystemDb::Postgres {
                pools: PgPools::Cli(_),
                ..
            }
        )
    }

    /// Whether a walle process has created the log (its `log_meta` row exists). Read-only: an
    /// operator command that only reads stops here when it has not, since opening the log would
    /// create it with this config's partition count. On Postgres, read on `role`'s pool.
    pub async fn log_started(&self, role: PoolRole) -> Result<bool, sqlx::Error> {
        match self {
            SystemDb::Postgres { .. } => {
                let pool =
                    self.pool_for(role, |e| sqlx::Error::Configuration(e.to_string().into()))?;
                let started: Option<i32> =
                    sqlx::query_scalar("SELECT partitions FROM walle.log_meta")
                        .fetch_optional(&pool)
                        .await?;
                Ok(started.is_some())
            }
            SystemDb::Sqlite { db, .. } => {
                let started: Option<i64> = sqlx::query_scalar("SELECT partitions FROM log_meta")
                    .fetch_optional(db.reader())
                    .await?;
                Ok(started.is_some())
            }
        }
    }

    /// The namespaces of the log `role` asks for ([`log_pools`]); opened on first use, created
    /// when missing.
    pub async fn log_namespaces(&self, role: PoolRole) -> Result<Arc<dyn LogNamespaces>, LogError> {
        Ok(match self {
            SystemDb::Postgres { .. } => self.pg_log(role).await? as Arc<dyn LogNamespaces>,
            SystemDb::Sqlite { .. } => Arc::new(self.sqlite_log().await?),
        })
    }

    /// The retention of the log `role` asks for: the same log as
    /// [`log_namespaces`](Self::log_namespaces) with that role.
    pub async fn retention(&self, role: PoolRole) -> Result<Arc<dyn LogRetention>, LogError> {
        Ok(match self {
            SystemDb::Postgres { .. } => self.pg_log(role).await? as Arc<dyn LogRetention>,
            SystemDb::Sqlite { .. } => Arc::new(self.sqlite_log().await?),
        })
    }

    /// The Postgres log: [`PgLog::connect`] for a command; for a run [`PgLog::with_pools`] on
    /// [`log_pools`]`(role)`, one log per (append, read) pair.
    async fn pg_log(&self, role: PoolRole) -> Result<Arc<PgLog>, LogError> {
        let SystemDb::Postgres {
            url,
            partitions,
            pools,
            log,
            api_log,
            ..
        } = self
        else {
            unreachable!("pg_log on a SQLite system DB");
        };
        let (append, read) = log_pools(role);
        let cell = match append {
            PoolRole::Api => api_log,
            _ => log,
        };
        let log = cell
            .get_or_try_init(|| async {
                let log = match pools {
                    PgPools::Cli(_) => PgLog::connect(url, *partitions).await?,
                    PgPools::Run { .. } => {
                        let pool =
                            |role| self.pool_for(role, |e| LogError::Backend(e.to_string().into()));
                        PgLog::with_pools(
                            url,
                            *partitions,
                            PgLogPools {
                                append: pool(append)?,
                                read: pool(read)?,
                            },
                        )
                        .await?
                    }
                };
                Ok::<_, LogError>(Arc::new(log))
            })
            .await?;
        Ok(Arc::clone(log))
    }

    async fn sqlite_log(&self) -> Result<SqliteLog, LogError> {
        let SystemDb::Sqlite {
            db,
            partitions,
            log,
            ..
        } = self
        else {
            unreachable!("sqlite_log on a Postgres system DB");
        };
        let log = log
            .get_or_try_init(|| SqliteLog::open(db.clone(), *partitions))
            .await?;
        Ok(log.clone())
    }

    /// Parking (the DLQ), on `role`'s pool.
    pub async fn parking(&self, role: PoolRole) -> Result<Arc<dyn ParkingStore>, ParkError> {
        Ok(match self {
            SystemDb::Sqlite { db, .. } => Arc::new(SqliteParking::new(db.clone())),
            SystemDb::Postgres { url, .. } if self.is_cli() => {
                Arc::new(PgParking::connect(url).await?)
            }
            SystemDb::Postgres { .. } => {
                let pool = self.pool_for(role, |e| ParkError::Backend(Box::new(e)))?;
                Arc::new(PgParking::from_pool(pool).await?)
            }
        })
    }

    /// The schema registry, on `role`'s pool (readers register on theirs, workers look up on
    /// theirs).
    pub async fn schemas(&self, role: PoolRole) -> Result<Arc<dyn SchemaRegistry>, SchemaError> {
        Ok(match self {
            SystemDb::Sqlite { db, .. } => Arc::new(SqliteSchemaRegistry::new(db.clone())),
            SystemDb::Postgres { url, .. } if self.is_cli() => {
                Arc::new(PgSchemaRegistry::connect(url).await?)
            }
            SystemDb::Postgres { .. } => {
                let pool = self.pool_for(role, |e| SchemaError::Backend(Box::new(e)))?;
                Arc::new(PgSchemaRegistry::from_pool(pool).await?)
            }
        })
    }

    /// The replays of the log, on `role`'s pool.
    pub async fn replays(&self, role: PoolRole) -> Result<Arc<dyn ReplayStore>, ReplayError> {
        Ok(match self {
            SystemDb::Sqlite { db, .. } => Arc::new(SqliteReplays::new(db.clone())),
            SystemDb::Postgres { .. } => {
                let pool = self.pool_for(role, |e| ReplayError::Backend(Box::new(e)))?;
                Arc::new(PgReplays::from_pool(pool).await?)
            }
        })
    }

    /// The backfills, on `role`'s pool.
    pub async fn backfills(&self, role: PoolRole) -> Result<Arc<dyn BackfillStore>, BackfillError> {
        Ok(match self {
            SystemDb::Sqlite { db, .. } => Arc::new(SqliteBackfills::new(db.clone())),
            SystemDb::Postgres { url, .. } if self.is_cli() => {
                Arc::new(PgBackfills::connect(url).await?)
            }
            SystemDb::Postgres { .. } => {
                let pool = self.pool_for(role, |e| BackfillError::Backend(Box::new(e)))?;
                Arc::new(PgBackfills::from_pool(pool).await?)
            }
        })
    }

    /// The audit log, on `role`'s pool.
    pub async fn audit(&self, role: PoolRole) -> Result<Arc<dyn AuditStore>, AuditError> {
        Ok(match self {
            SystemDb::Sqlite { db, .. } => Arc::new(SqliteAudit::new(db.clone())),
            SystemDb::Postgres { .. } => {
                let pool = self.pool_for(role, |e| AuditError::Backend(Box::new(e)))?;
                Arc::new(PgAudit::from_pool(pool).await?)
            }
        })
    }

    /// The instance registry, on `role`'s pool ([`PoolRole::Api`], [`PoolRole::Heartbeat`] or
    /// [`PoolRole::ModeGuard`] in a run).
    pub async fn instances(
        &self,
        role: PoolRole,
    ) -> Result<Arc<dyn InstanceRegistry>, InstanceError> {
        Ok(match self {
            SystemDb::Sqlite { db, .. } => Arc::new(SqliteInstances::new(db.clone())),
            SystemDb::Postgres { .. } => {
                let pool = self.pool_for(role, |e| InstanceError::Backend(Box::new(e)))?;
                Arc::new(PgInstances::from_pool(pool).await?)
            }
        })
    }

    /// The pipeline controls' rows, on `role`'s pool; see
    /// [`watch_controls`](Self::watch_controls) for the watcher.
    pub async fn controls_store(
        &self,
        role: PoolRole,
    ) -> Result<Arc<dyn ControlStore>, ControlError> {
        Ok(match self {
            SystemDb::Sqlite { db, .. } => Arc::new(SqliteControls::new(db.clone())),
            SystemDb::Postgres { .. } => {
                let pool = self.pool_for(role, |e| ControlError::Backend(Box::new(e)))?;
                Arc::new(PgControls::from_pool(pool).await?)
            }
        })
    }

    /// The browser session store, when `api.session` is configured: on the API pool (a
    /// command's one connection). Its table comes from the migrations.
    pub fn sessions(&self) -> Option<Arc<dyn tower_sessions::SessionStore>> {
        self.session_stores().map(|stores| stores.store())
    }

    /// [`sessions`](Self::sessions) with its expired-session deletion.
    pub fn session_stores(&self) -> Option<SessionStores> {
        match self {
            SystemDb::Postgres {
                pools, sessions, ..
            } => sessions.then(|| {
                let pool = match pools {
                    PgPools::Cli(pool) | PgPools::Run { api: pool, .. } => pool,
                };
                SessionStores::Pg(PgSessions::new(pool.clone()))
            }),
            SystemDb::Sqlite { db, sessions, .. } => {
                sessions.then(|| SessionStores::Sqlite(SqliteSessions::new(db.clone())))
            }
        }
    }

    /// The cluster-mode guard's registry, on a [`PoolRole::ModeGuard`] pool of its own.
    pub async fn mode_guard(&self) -> Result<ModeGuard, InstanceError> {
        Ok(match self {
            SystemDb::Sqlite { db, .. } => ModeGuard::Sqlite(SqliteInstances::new(db.clone())),
            SystemDb::Postgres { .. } => {
                let pool =
                    self.pool_for(PoolRole::ModeGuard, |e| InstanceError::Backend(Box::new(e)))?;
                ModeGuard::Pg(PgInstances::from_pool(pool).await?)
            }
        })
    }

    /// The readers' and workers' log, reporting append timings to `observer`. Postgres: a log of
    /// its own, appending on the reader pool and reading on the worker pool (not the one
    /// [`log_namespaces`](Self::log_namespaces) shares); SQLite: the file's one log.
    pub async fn process_log(
        &self,
        observer: Arc<dyn AppendObserver>,
    ) -> Result<ProcessLog, LogError> {
        let log = match self {
            SystemDb::Postgres {
                url,
                partitions,
                pools,
                ..
            } => {
                let log = match pools {
                    PgPools::Cli(_) => PgLog::connect(url, *partitions).await?,
                    PgPools::Run { .. } => {
                        let pool =
                            |role| self.pool_for(role, |e| LogError::Backend(e.to_string().into()));
                        PgLog::with_pools(
                            url,
                            *partitions,
                            PgLogPools {
                                append: pool(PoolRole::Reader)?,
                                read: pool(PoolRole::Worker)?,
                            },
                        )
                        .await?
                    }
                };
                let log = Arc::new(log.with_observer(observer));
                ProcessLog {
                    namespaces: Arc::clone(&log) as Arc<dyn LogNamespaces>,
                    retention: log,
                }
            }
            SystemDb::Sqlite { .. } => {
                let log = Arc::new(self.sqlite_log().await?.with_observer(observer));
                ProcessLog {
                    namespaces: Arc::clone(&log) as Arc<dyn LogNamespaces>,
                    retention: log,
                }
            }
        };
        Ok(log)
    }

    /// Where etl keeps a source's replication state.
    pub fn state_store(&self) -> StateStoreConfig {
        match self {
            SystemDb::Postgres { url, .. } => StateStoreConfig::Postgres(url.clone()),
            SystemDb::Sqlite { db, .. } => StateStoreConfig::Sqlite(db.clone()),
        }
    }

    /// The highest epoch the log records: the floor a `single` process's epoch must exceed. On
    /// Postgres, read on `role`'s pool (a run: the pool of a role it runs).
    pub async fn max_recorded_epoch(&self, role: PoolRole) -> Result<u64, RunError> {
        Ok(match self {
            SystemDb::Postgres { .. } => {
                let pool = self.pool_for(role, |e| e)?;
                walle_log_sql::max_recorded_epoch(&pool).await?
            }
            SystemDb::Sqlite { db, .. } => walle_log_sqlite::max_recorded_epoch(db).await?,
        })
    }

    /// Watch the pause state of `pipelines`, re-read every `poll`, until `stop` fires. Postgres:
    /// on a [`PoolRole::Controls`] pool of its own besides its `LISTEN`; SQLite: the in-process
    /// signal and the poll (which sees a command's writes).
    pub async fn watch_controls(
        &self,
        pipelines: &[String],
        poll: Duration,
        stop: CancellationToken,
    ) -> Result<ControlsHandle, RunError> {
        Ok(match self {
            SystemDb::Postgres { .. } => {
                let pool = self.pool_for(PoolRole::Controls, |e| e)?;
                let store = PgControls::from_pool(pool).await?;
                ControlsHandle::Pg(store.watch(pipelines, poll, stop).await?)
            }
            SystemDb::Sqlite { db, .. } => ControlsHandle::Sqlite(
                SqliteControls::new(db.clone())
                    .watch(pipelines, poll, stop)
                    .await?,
            ),
        })
    }

    /// Close the shared pools this handle opened (stores taken from it keep working only until
    /// then).
    pub async fn close(&self) {
        match self {
            SystemDb::Postgres { pools, .. } => match pools {
                PgPools::Cli(pool) => pool.close().await,
                PgPools::Run {
                    reader,
                    worker,
                    api,
                    ..
                } => {
                    reader.close().await;
                    worker.close().await;
                    api.close().await;
                }
            },
            SystemDb::Sqlite { db, .. } => {
                db.writer().close().await;
                db.reader().close().await;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sqlite_config(dir: &std::path::Path, extra: &str) -> Config {
        let yaml = format!(
            "system_db: \"sqlite://{}\"\nlog: {{ partitions: 3 }}\n{extra}",
            dir.join("walle.db").display()
        );
        Config::parse_with_env(&yaml, |_| None).unwrap()
    }

    #[test]
    fn sqlite_reader_pool_is_bounded() {
        assert_eq!(sqlite_readers(1), 5);
        assert_eq!(sqlite_readers(16), 20);
        assert_eq!(sqlite_readers(28), 32);
        assert_eq!(sqlite_readers(256), 32);
    }

    #[tokio::test]
    async fn sqlite_connect_needs_a_migrated_file_and_never_creates_one() {
        let dir = tempfile::tempdir().unwrap();
        let config = sqlite_config(dir.path(), "");
        let error = SystemDb::connect(&config, Purpose::Cli)
            .await
            .err()
            .unwrap()
            .to_string();
        assert!(error.contains("run `walle migrate`"), "{error}");
        assert!(!dir.path().join("walle.db").exists());
    }

    #[tokio::test]
    async fn sqlite_stores_share_one_file() {
        let dir = tempfile::tempdir().unwrap();
        let config = sqlite_config(dir.path(), "");
        crate::migrate::prepare(&config).await.unwrap();
        for purpose in [Purpose::Cli, Purpose::Run] {
            let system = SystemDb::connect(&config, purpose).await.unwrap();
            assert!(system.is_sqlite());
            let SystemDb::Sqlite { db, .. } = &system else {
                unreachable!()
            };
            let readers = match purpose {
                Purpose::Cli => CLI_READERS,
                Purpose::Run => sqlite_readers(3),
            };
            assert_eq!(db.reader().options().get_max_connections(), readers);
            assert!(matches!(system.state_store(), StateStoreConfig::Sqlite(_)));
            assert!(system.sessions().is_none());
            system.close().await;
        }

        let system = SystemDb::connect(&config, Purpose::Cli).await.unwrap();
        // A read does not start the log; opening it does, once.
        assert!(!system.log_started(PoolRole::Api).await.unwrap());
        let namespaces = system.log_namespaces(PoolRole::Api).await.unwrap();
        assert!(system.log_started(PoolRole::Api).await.unwrap());
        let ns = namespaces.open(&"src".into()).await.unwrap();
        assert_eq!(ns.partitions(), 3);
        let usage = system
            .retention(PoolRole::Worker)
            .await
            .unwrap()
            .usage()
            .await
            .unwrap();
        assert!(
            usage.partitions.iter().any(|p| p.physical >= 3),
            "{usage:?}"
        );
        assert_eq!(
            system.max_recorded_epoch(PoolRole::Reader).await.unwrap(),
            0
        );
        assert!(
            system
                .instances(PoolRole::Heartbeat)
                .await
                .unwrap()
                .list()
                .await
                .is_ok()
        );
        assert!(system.parking(PoolRole::Worker).await.is_ok());
        assert!(system.schemas(PoolRole::Reader).await.is_ok());
        assert!(system.backfills(PoolRole::Reader).await.is_ok());
        assert!(system.replays(PoolRole::Worker).await.is_ok());
        assert!(system.audit(PoolRole::Api).await.is_ok());
        assert!(system.controls_store(PoolRole::Api).await.is_ok());

        let stop = CancellationToken::new();
        let controls = system
            .watch_controls(&["p1".to_owned()], Duration::from_secs(4), stop.clone())
            .await
            .unwrap();
        assert_eq!(
            controls.observed(),
            BTreeMap::from([("p1".to_owned(), false)])
        );
        assert!(!controls.gate("p1").is_paused());
        stop.cancel();
        system.close().await;
    }

    #[tokio::test]
    async fn sqlite_sessions_follow_api_session() {
        let dir = tempfile::tempdir().unwrap();
        let key = walle_api::config::SessionKey::generate().unwrap();
        let config = sqlite_config(dir.path(), &format!("api:\n  session:\n    key: {key}\n"));
        crate::migrate::prepare(&config).await.unwrap();
        let system = SystemDb::connect(&config, Purpose::Cli).await.unwrap();
        assert!(system.sessions().is_some());
        system.close().await;
    }

    #[tokio::test]
    async fn postgres_connect_opens_nothing() {
        let config =
            Config::parse_with_env("system_db: postgres://u@127.0.0.1:1/walle\n", |_| None)
                .unwrap();
        for purpose in [Purpose::Cli, Purpose::Run] {
            let system = SystemDb::connect(&config, purpose).await.unwrap();
            assert!(!system.is_sqlite());
            assert!(matches!(
                system.state_store(),
                StateStoreConfig::Postgres(url) if url == "postgres://u@127.0.0.1:1/walle"
            ));
            assert!(system.sessions().is_none());
        }
    }

    fn postgres_config(extra: &str) -> Config {
        let yaml = format!(
            "system_db: postgres://u@127.0.0.1:1/walle\nlog: {{ partitions: 16 }}\n{extra}"
        );
        Config::parse_with_env(&yaml, |_| None).unwrap()
    }

    /// Today's split (run.rs before Task 8): readers, workers and the API on pools sized from
    /// `system_db_pool` (defaults from `log.partitions`), and one-connection pools named for the
    /// heartbeat, the cluster-mode guard and the controls watcher.
    #[test]
    fn pool_spec_is_todays_split() {
        let spec = |size, purpose, shared| PoolSpec {
            size,
            purpose,
            shared,
        };
        let config = postgres_config("");
        let expected = [
            (PoolRole::Reader, spec(20, "readers", true)),
            (PoolRole::Worker, spec(24, "workers", true)),
            (PoolRole::Api, spec(20, "api", true)),
            (PoolRole::Heartbeat, spec(1, "heartbeat", false)),
            (PoolRole::ModeGuard, spec(1, "cluster mode guard", false)),
            (PoolRole::Controls, spec(1, "pipeline controls", false)),
        ];
        for (role, want) in expected {
            assert_eq!(pool_spec(&config, role), want, "{role:?}");
        }
        let config = postgres_config("system_db_pool: { reader: 7, worker: 9, api: 3 }\n");
        assert_eq!(pool_spec(&config, PoolRole::Reader).size, 7);
        assert_eq!(pool_spec(&config, PoolRole::Worker).size, 9);
        assert_eq!(pool_spec(&config, PoolRole::Api).size, 3);
        assert_eq!(pool_spec(&config, PoolRole::Heartbeat).size, 1);
        for (i, role) in ROLES.iter().enumerate() {
            assert_eq!(*role as usize, i);
        }
    }

    /// The process's log appends on the reader pool and reads on the worker pool; the API's log
    /// is on the API pool alone (run.rs's `api_state`).
    #[test]
    fn log_pools_split_the_process_log_from_the_apis() {
        for role in [PoolRole::Reader, PoolRole::Worker] {
            assert_eq!(log_pools(role), (PoolRole::Reader, PoolRole::Worker));
        }
        assert_eq!(log_pools(PoolRole::Api), (PoolRole::Api, PoolRole::Api));
    }

    /// A run's pools carry those specs without connecting; a command has one connection for
    /// every role.
    #[tokio::test]
    async fn postgres_run_pools_follow_the_roles() {
        let config = postgres_config("system_db_pool: { reader: 7, worker: 9, api: 3 }\n");
        let system = SystemDb::connect(&config, Purpose::Run).await.unwrap();
        for (role, size) in [
            (PoolRole::Reader, 7),
            (PoolRole::Worker, 9),
            (PoolRole::Api, 3),
            (PoolRole::Heartbeat, 1),
            (PoolRole::ModeGuard, 1),
            (PoolRole::Controls, 1),
        ] {
            let pool = system.pg_pool(role).unwrap().unwrap();
            assert_eq!(pool.options().get_max_connections(), size, "{role:?}");
            assert_eq!(pool.size(), 0, "{role:?} connected");
        }
        let system = SystemDb::connect(&config, Purpose::Cli).await.unwrap();
        for role in ROLES {
            let pool = system.pg_pool(role).unwrap().unwrap();
            assert_eq!(pool.options().get_max_connections(), 1, "{role:?}");
        }
        let error = {
            let mut config = config.clone();
            config.system_db = "not a url".into();
            SystemDb::connect(&config, Purpose::Run)
                .await
                .err()
                .unwrap()
        };
        assert!(
            error
                .to_string()
                .starts_with("system DB pool for the readers: "),
            "{error}"
        );
    }

    #[tokio::test]
    async fn sqlite_has_no_pg_pools() {
        let dir = tempfile::tempdir().unwrap();
        let config = sqlite_config(dir.path(), "");
        crate::migrate::prepare(&config).await.unwrap();
        let system = SystemDb::connect(&config, Purpose::Run).await.unwrap();
        for role in ROLES {
            assert!(system.pg_pool(role).is_none());
        }
        system.close().await;
    }
}
