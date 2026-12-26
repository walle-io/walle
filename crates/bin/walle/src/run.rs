//! A walle process: readers, log and workers wired from a `Config`.
//!
//! In `cluster.mode: single` every reader and worker runs here. In `distributed` (D4-D6) one
//! [`Coordinator`] per process holds leases in the system DB: readers run through a
//! [`ReaderSupervisor`] (the source runs only while this process leads it) and workers run the
//! partitions they hold ([`Assignment::Leased`]).

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use clap::ValueEnum as _;

use tokio::sync::watch;
use tokio::task::{JoinHandle, JoinSet};
use tokio_util::sync::CancellationToken;
use tokio_util::task::AbortOnDropHandle;
use walle_api::devloop::DevLoop;
use walle_api::server::{ApiBound, ApiServer};
use walle_api::state::{ApiState, InstanceInfo, Stores};
use walle_core::audit::AuditError;
use walle_core::backfill::{BackfillError, BackfillStore};
use walle_core::cluster::{
    ClusterMode, ClusterSettings, Coordinator, CoordinatorHandle, CoordinatorObserver,
    CoordinatorStatus, LeaseError, LeaseStore, MemberId, ScopeKind, ScopeSpec, TokioClock,
};
use walle_core::control::{ControlError, PauseGate};
use walle_core::emit::{AppendGate, Emitter, LogEmitter};
use walle_core::health::{Readiness, ReadyFlag};
use walle_core::instances::{InstanceError, InstanceRegistry, STALE_AFTER};
use walle_core::log::{ConsumerGroup, ConsumerLease, LogError, LogStore, WriterLease};
use walle_core::migrations::MigrationError;
use walle_core::parking::{ParkError, ParkingStore};
use walle_core::retention::LogRetention;
use walle_core::schema::{SchemaError, SchemaRegistry};
use walle_core::sink::{DeliveryGuarantee, Sink, SinkError, SinkRegistry, TransactionalSink};
use walle_core::source::{Source, SourceError};
use walle_core::{EnrichError, Enricher, PythonStep, SourceId};
use walle_log_sql::PgLeases;
use walle_log_sqlite::DataFileLock;
use walle_source_postgres::{
    EnrichSpec, EnrichStartError, InitialSnapshot, MemoryBackpressure, PgEnricher, PostgresSource,
    PostgresSourceConfig, RetentionBacklog, SlotStatsHandle, TakeoverPolicy,
};
use walle_telemetry::{
    ClusterMetrics, LogMetrics, MeteredLog, ReplayMetrics, SourceMetrics, Telemetry, WorkerMetrics,
};
use walle_transform::Transform;
use walle_worker::chain::Chain;
use walle_worker::{
    Assignment, FailurePolicy, INFRA_RETRY, PartitionStatus, Worker, WorkerConfig, WorkerError,
};

use crate::cli::Role;
use crate::config::{
    Config, Interpolated, PipelineConfig, PythonRuntime, SourceConfig, SystemBackend,
};
use crate::heartbeat::ClusterProbe;
use crate::janitor::{JanitorReport, JanitorSettings};
use crate::reader_ha::{ReaderState, ReaderSupervisor, busy_limit, leased_emitter};
use crate::registry::sink_registry;
use crate::replay_runner::{
    Leases, PipelineReplays, REPLAYS_SCOPE, ReplayRunner, ReplayWaker, target_items,
};
use crate::sampler::{self, SamplerContext, SlotSamplerContext, SlotTarget};
use crate::system::{ControlsHandle, PoolRole, Purpose, SessionStores, SystemDb, lazy_pool};

#[derive(Debug, thiserror::Error)]
pub enum RunError {
    #[error("log: {0}")]
    Log(#[from] LogError),
    #[error("parking store: {0}")]
    Parking(#[from] ParkError),
    #[error("schema registry: {0}")]
    Schema(#[from] SchemaError),
    #[error("backfill store: {0}")]
    Backfill(#[from] BackfillError),
    #[error("audit log: {0}")]
    Audit(#[from] AuditError),
    #[error("instance registry: {0}")]
    Instances(#[from] InstanceError),
    #[error("pipeline controls: {0}")]
    Controls(#[from] ControlError),
    #[error("cluster leases: {0}")]
    Leases(#[from] LeaseError),
    #[error("pipeline {pipeline}: cannot build sink: {source}")]
    Sink { pipeline: String, source: SinkError },
    #[error("source {id}: {source}")]
    Source { id: String, source: SourceError },
    #[error("worker for pipeline {pipeline}: {source}")]
    Worker {
        pipeline: String,
        source: WorkerError,
    },
    #[error("{task} exited unexpectedly")]
    Exited { task: String },
    #[error("{task} panicked")]
    Panicked { task: String },
    #[error("system DB pool for the {purpose}: {source}")]
    SystemDbPool {
        purpose: &'static str,
        source: sqlx::Error,
    },
    /// Another walle process on this system DB runs in the other cluster mode.
    #[error(
        "cannot start in {ours} mode: instance {instance} on {hostname} runs in {theirs} mode; \
         stop it first (see Upgrades -> single to distributed)"
    )]
    ClusterModeConflict {
        ours: ClusterMode,
        theirs: ClusterMode,
        instance: uuid::Uuid,
        hostname: String,
    },
    #[error("{0}")]
    Config(String),
    #[error("{0}")]
    Migrations(MigrationError),
    /// Opening a SQLite system DB (single-container mode).
    #[error("{0}")]
    Sqlite(#[from] walle_log_sqlite::SqliteError),
    /// Another error whose message quoted an interpolated value, with the value masked.
    #[error("{0}")]
    Masked(String),
}

impl RunError {
    /// `self`, or its message with every interpolated value shown as its `${NAME}` reference
    /// when it quotes one (a source or system DB error can echo its DSN, password included).
    pub fn masked(self, interpolated: &Interpolated) -> RunError {
        let message = self.to_string();
        let masked = interpolated.mask(message.as_str());
        if masked == message {
            self
        } else {
            RunError::Masked(masked)
        }
    }
}

/// Run the requested `roles` until `shutdown` fires, or until a source or worker fails (the rest
/// is then stopped and that error returned).
///
/// Each pipeline receives the changes of its own source only, through its own transform (table and
/// op selection, filter, route, columns).
///
/// `telemetry` supplies the meter every component records into; the gauge sampler runs when the
/// config has a `telemetry` section, and the slot sampler whenever readers run. The caller shuts
/// `telemetry` down after this returns.
///
/// Every store is in the system DB `config.system_db` names ([`SystemDb`]): Postgres, or a SQLite
/// file (single-container mode). On SQLite the process takes the file's data-file lock (S6)
/// before it touches the file (so before the migrations) and holds it until this returns: a
/// second process on the same file is refused.
///
/// Once the system DB is prepared, the process writes its heartbeat to `walle.instances` (with
/// its readiness, `telemetry`'s counter totals, its readers' slot stats and the pause state its
/// workers observe) until it stops, whatever its roles.
///
/// Workers pause while their pipeline is paused in `walle.pipeline_controls` (D19): one
/// controls watcher per process, polling every [`CONTROL_POLL`] (besides its `LISTEN` on
/// Postgres), gives each worker its pipeline's gate.
///
/// Every reader (`reader:<source id>`) and worker (`worker:<pipeline id>`) is registered in
/// `readiness` before it starts, and reports into it.
///
/// `api` is the management API's listener, bound by the caller when the config has an `api`
/// section and `roles` has `api`. It is served once the system DB is prepared and stopped before
/// this returns.
pub async fn run(
    config: Config,
    roles: BTreeSet<Role>,
    api: Option<ApiBound>,
    shutdown: CancellationToken,
    telemetry: &Telemetry,
    readiness: &Readiness,
) -> Result<(), RunError> {
    run_with_hooks(
        config,
        roles,
        api,
        shutdown,
        telemetry,
        readiness,
        RunHooks::default(),
    )
    .await
}

/// Seams for tests to reach into a running process; the binary passes [`RunHooks::default`].
#[derive(Debug, Default)]
pub struct RunHooks {
    /// The gate every reader's emitter holds its appends at, scoped to the reader's source
    /// (its source's entry holds it, decision N7). A test keeps the sender of
    /// [`AppendGate::channel`] to block and release the log writes; the janitor then still runs
    /// but never publishes to it. Without it, the readers wait at the janitor's block state.
    pub append_gate: Option<AppendGate>,
    /// Wraps each source's log view, which its reader (and backfills) append through and its
    /// pipelines' workers read through (after walle's own metering), e.g. to time each operation
    /// exactly. The janitor and the workers' skip records use the unwrapped store.
    pub log_layer: Option<LogLayer>,
    /// Wraps the lease store of a `distributed` process's coordinator, e.g. to cut it off from
    /// the system DB's leases. Unused in `single` mode.
    pub lease_layer: Option<LeaseLayer>,
}

/// A [`RunHooks::log_layer`]: given a source and its log view, returns the view to use instead.
#[derive(Clone)]
pub struct LogLayer(pub Arc<WrapLog>);

/// The function of a [`LogLayer`], called once per configured source.
pub type WrapLog = dyn Fn(&SourceId, Arc<dyn LogStore>) -> Arc<dyn LogStore> + Send + Sync;

impl std::fmt::Debug for LogLayer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("LogLayer")
    }
}

/// A [`RunHooks::lease_layer`]: given the coordinator's lease store, returns the one to use
/// instead.
#[derive(Clone)]
pub struct LeaseLayer(pub Arc<WrapLeases>);

/// The function of a [`LeaseLayer`].
pub type WrapLeases = dyn Fn(Arc<dyn LeaseStore>) -> Arc<dyn LeaseStore> + Send + Sync;

impl std::fmt::Debug for LeaseLayer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("LeaseLayer")
    }
}

/// [`run`] with `hooks`.
pub async fn run_with_hooks(
    config: Config,
    roles: BTreeSet<Role>,
    api: Option<ApiBound>,
    shutdown: CancellationToken,
    telemetry: &Telemetry,
    readiness: &Readiness,
    hooks: RunHooks,
) -> Result<(), RunError> {
    let interpolated = Arc::clone(&config.interpolated);
    run_unmasked(config, roles, api, shutdown, telemetry, readiness, hooks)
        .await
        .map_err(|e| e.masked(&interpolated))
}

/// [`run`], whose errors are not yet masked.
async fn run_unmasked(
    config: Config,
    roles: BTreeSet<Role>,
    api: Option<ApiBound>,
    shutdown: CancellationToken,
    telemetry: &Telemetry,
    readiness: &Readiness,
    hooks: RunHooks,
) -> Result<(), RunError> {
    for role in &roles {
        if !matches!(role, Role::Reader | Role::Worker | Role::Api) {
            tracing::warn!(?role, "role not implemented yet");
        }
    }
    if roles.contains(&Role::Api) && config.api.is_none() {
        tracing::info!("no api section in the config: the api listener is off");
    }
    let run_workers = roles.contains(&Role::Worker);
    // The catalog is built before touching the network, so bad config fails fast; the rest of
    // the API state needs the system DB.
    let api_catalog = match api {
        Some(_) => Some(crate::describe::catalog(&config).map_err(RunError::Config)?),
        None => None,
    };

    // Build every sink and transform before touching the network, so bad config fails fast.
    let registry = sink_registry(&telemetry.meter());
    let mut sinks: Vec<BuiltPipeline<'_>> = Vec::new();
    let mut enrich_retry = None;
    if run_workers {
        // One enricher per process: enrichments on one DSN share its pool, whichever pipeline
        // they belong to. Lazy: it connects at its first prepare.
        let slots = enrich_slots(&config);
        let enricher = (!slots.is_empty()).then(|| {
            Arc::new(PgEnricher::new(
                slots.iter().map(|s| s.spec.clone()).collect(),
            ))
        });
        for pipeline in &config.pipelines {
            let transform = build_transform(&registry, pipeline)?;
            let pipeline_enricher = enricher
                .as_ref()
                .filter(|_| !pipeline.enrich.is_empty())
                .map(|e| PipelineEnricher::of(pipeline, Arc::clone(e) as Arc<dyn Enricher>));
            sinks.push((
                pipeline,
                build_sink(&registry, pipeline)?,
                transform,
                pipeline_enricher,
            ));
        }
        if let Some(enricher) = enricher {
            enrich_retry = start_enrichment(
                &config,
                &slots,
                enricher,
                readiness,
                WorkerMetrics::new(&telemetry.meter()),
                &shutdown,
            )
            .await?;
        }
    }

    let role_names: Vec<String> = roles
        .iter()
        .filter_map(|role| role.to_possible_value())
        .map(|value| value.get_name().to_owned())
        .collect();
    let instance = crate::heartbeat::instance(
        &config,
        // Distributed mode: the id `service.instance.id` carries, so traces and metrics join
        // `walle.instances`.
        telemetry.instance_id().unwrap_or_else(uuid::Uuid::now_v7),
        role_names,
    )
    .map_err(RunError::Config)?;

    // SQLite: one process per data file (S6), checked before the file is touched and held for
    // the whole run. Declared before every store, so it is dropped after them.
    let _data_file_lock = match config.system_backend() {
        SystemBackend::Sqlite(url) => Some(DataFileLock::acquire(&url)?),
        SystemBackend::Postgres => None,
    };
    // Refuse a system DB this binary must not run on, and apply or verify its migrations.
    crate::migrate::prepare(&config).await?;
    // Every store comes from here. Postgres: lazy pools by role, so a role this process does not
    // run opens nothing.
    let system = SystemDb::connect(&config, Purpose::Run).await?;
    // An enrichment whose database was unreachable at start is prepared in the background.
    let retry_stop = shutdown.child_token();
    let retry = enrich_retry.map(|retry| tokio::spawn(retry.run(retry_stop.clone())));
    let result = run_on(
        &config,
        &system,
        roles,
        api,
        api_catalog,
        sinks,
        instance,
        shutdown,
        telemetry,
        readiness,
        hooks,
    )
    .await;
    retry_stop.cancel();
    if let Some(retry) = retry {
        let _ = retry.await;
    }
    // SQLite: close the file before the lock is released, so the next process finds it at rest.
    if system.is_sqlite() {
        system.close().await;
    }
    result
}

/// [`run_unmasked`] once the system DB is prepared: every role on `system`.
#[allow(clippy::too_many_arguments)]
async fn run_on(
    config: &Config,
    system: &SystemDb,
    roles: BTreeSet<Role>,
    api: Option<ApiBound>,
    api_catalog: Option<walle_api::catalog::Catalog>,
    sinks: Vec<BuiltPipeline<'_>>,
    instance: walle_core::instances::Instance,
    shutdown: CancellationToken,
    telemetry: &Telemetry,
    readiness: &Readiness,
    hooks: RunHooks,
) -> Result<(), RunError> {
    let run_readers = roles.contains(&Role::Reader);
    let run_workers = roles.contains(&Role::Worker);
    // Refuse to run beside a process in the other cluster mode, and register this one in the
    // same transaction so two processes starting together cannot both pass.
    if run_readers || run_workers {
        let ours = config.cluster_mode();
        let registry = system.mode_guard().await?;
        let admitted = admit_mode(
            ours,
            || async {
                registry
                    .register_exclusive(&instance, |listing| {
                        walle_core::instances::mode_conflict(ours, instance.id, listing).map(|i| {
                            ModeBlocker {
                                instance: i.id,
                                hostname: i.hostname.clone(),
                                mode: i.cluster_mode(),
                            }
                        })
                    })
                    .await
            },
            MODE_GUARD_WAIT,
            MODE_GUARD_POLL,
            &shutdown,
        )
        .await?;
        if !admitted {
            return Ok(());
        }
    }
    let mut api_state = match api_catalog {
        Some(catalog) => Some(api_state(config, system, &instance, telemetry, catalog).await?),
        None => None,
    };
    // The API lists instances on its own pool; without it, the heartbeat gets one connection.
    let instances: Arc<dyn InstanceRegistry> = match &api_state {
        Some((state, _)) => Arc::clone(&state.instances),
        None => system.instances(PoolRole::Heartbeat).await?,
    };
    let slots = SlotStatsHandle::new();
    let heartbeat = |paused: crate::heartbeat::PausedReader,
                     janitor: Option<watch::Receiver<JanitorReport>>,
                     cluster: Option<ClusterProbe>,
                     stop: CancellationToken| {
        crate::heartbeat::spawn(
            Arc::clone(&instances),
            instance.clone(),
            readiness.clone(),
            telemetry.totals_reader(),
            slots.clone(),
            paused,
            janitor,
            cluster,
            crate::heartbeat::INTERVAL,
            stop,
        )
    };

    // No readers or workers: serve the API, if it runs, and heartbeat until `shutdown`.
    if !run_readers && !run_workers {
        if let Some((state, _)) = &mut api_state {
            fill_devloops(config, state, None, &telemetry.meter()).await;
        }
        let server = api
            .zip(api_state)
            .map(|(bound, state)| serve_api(config, bound, state, shutdown.clone()));
        let heartbeat = heartbeat(None, None, None, shutdown.clone());
        readiness.set_started();
        shutdown.cancelled().await;
        let _ = heartbeat.await;
        stop_api(server).await;
        return Ok(());
    }

    // Readers and workers get pools of their own on Postgres, sized from the config. Lazy pools
    // open connections on first use, so a process running one role never opens the other's.
    // SQLite: readers and workers share the file's one log, writer and reader pool (S5).
    let meter = telemetry.meter();
    let log_metrics = LogMetrics::new(&meter);
    let process_log = system.process_log(Arc::new(log_metrics.clone())).await?;
    let parking: Option<Arc<dyn ParkingStore>> = if run_workers {
        Some(system.parking(PoolRole::Worker).await?)
    } else {
        None
    };
    // Readers register schemas on the append pool; workers resolve them on the worker pool.
    let reader_schemas: Option<Arc<dyn SchemaRegistry>> = if run_readers {
        Some(system.schemas(PoolRole::Reader).await?)
    } else {
        None
    };
    // Every reader runs its source's backfills; their state lives in the same system DB.
    let backfills: Option<Arc<dyn BackfillStore>> = if run_readers {
        Some(system.backfills(PoolRole::Reader).await?)
    } else {
        None
    };
    let worker_schemas: Option<Arc<dyn SchemaRegistry>> = if run_workers {
        Some(system.schemas(PoolRole::Worker).await?)
    } else {
        None
    };
    // Every pipeline's Python functions, loaded and type checked before any reader or worker
    // starts: a load error stops the start (plan 16c).
    #[cfg(feature = "python")]
    let mut python_steps = match &worker_schemas {
        Some(schemas) => crate::python::load_all(config, schemas.as_ref(), &meter)
            .await
            .map_err(|e| RunError::Config(config.interpolated.mask(e)))?,
        None => BTreeMap::new(),
    };
    // The API's dry runs share the workers' steps when this process runs workers (D5).
    #[cfg(feature = "python")]
    let worker_python = workers_python(&roles, &python_steps);
    #[cfg(not(feature = "python"))]
    let worker_python: Option<&PythonSteps> = None;
    if let Some((state, _)) = &mut api_state {
        fill_devloops(config, state, worker_python, &meter).await;
    }
    let source_metrics = SourceMetrics::new(&meter);
    let worker_metrics = WorkerMetrics::new(&meter);
    // Distributed mode only: single mode registers no cluster instruments at all.
    let cluster_metrics = match config.cluster_mode() {
        ClusterMode::Single => None,
        ClusterMode::Distributed => Some(ClusterMetrics::new(&meter)),
    };
    // One log view per configured source (decision N13): a source's reader appends to its view,
    // and the workers of each pipeline read their source's. Each view is metered and wrapped by
    // the log layer.
    let mut logs: BTreeMap<String, Arc<dyn LogStore>> = BTreeMap::new();
    // The same views unmetered: a replay's reads and commits are not live delivery's.
    let mut replay_logs: BTreeMap<String, Arc<dyn LogStore>> = BTreeMap::new();
    for source in &config.sources {
        let id = SourceId(source.id.clone());
        let view = process_log.namespaces.open(&id).await?;
        replay_logs.insert(source.id.clone(), Arc::clone(&view));
        let log: Arc<dyn LogStore> =
            Arc::new(MeteredLog::new(view, &source.id, log_metrics.clone()));
        let log = match &hooks.log_layer {
            Some(layer) => (layer.0)(&id, log),
            None => log,
        };
        logs.insert(source.id.clone(), log);
    }
    // Every pipeline names a configured source (config validation).
    let log_of = |source: &str| {
        logs.get(source).cloned().ok_or_else(|| {
            RunError::Log(LogError::Backend(
                format!("no log view of source {source:?}").into(),
            ))
        })
    };
    // `single`: past every epoch a previous run (in any mode) recorded, so a restart after a
    // distributed period, or with the clock set back, is not fenced by its own history.
    // `distributed` leases carry their own epochs; this one only seeds what is not leased.
    let epoch = match config.cluster_mode() {
        ClusterMode::Single => {
            // On the pool of a role this process runs, so no other role's pool opens a connection.
            let role = if run_readers {
                PoolRole::Reader
            } else {
                PoolRole::Worker
            };
            single_epoch(unix_millis(), system.max_recorded_epoch(role)).await?
        }
        ClusterMode::Distributed => unix_millis(),
    };
    let stop = shutdown.child_token();
    // Watched only where workers run; the API reads and writes the rows on its own pool.
    let controls: Option<ControlsHandle> = if run_workers {
        let pipelines: Vec<String> = config.pipelines.iter().map(|p| p.id.clone()).collect();
        Some(
            system
                .watch_controls(&pipelines, CONTROL_POLL, stop.clone())
                .await?,
        )
    } else {
        None
    };
    // The janitor's and the replay runner's, on the log's read pool.
    let replays = system
        .replays(PoolRole::Worker)
        .await
        .map_err(|e| LogError::Backend(Box::new(e)))?;
    // `distributed`: one coordinator holds this process's leases. It stops with `stop`: it asks
    // for every lease back, waits for the readers and workers to stop at a boundary and hand
    // theirs back, then leaves. Started after the last fallible step, so an error
    // return never leaves it running.
    let cluster = match config.cluster_mode() {
        ClusterMode::Single => None,
        ClusterMode::Distributed => Some(
            start_cluster(
                config,
                MemberId(instance.id),
                run_readers,
                run_workers,
                hooks.lease_layer.as_ref(),
                cluster_metrics
                    .clone()
                    .map(|m| Arc::new(m) as Arc<dyn CoordinatorObserver>),
                stop.clone(),
            )
            .await?,
        ),
    };
    let mut tasks: JoinSet<(String, Result<(), RunError>)> = JoinSet::new();
    let mut slot_targets = Vec::new();

    // One janitor per process (D2). Its statements run one at a time on the log's read pool (the
    // worker pool, whose headroom over one connection per partition covers it), so it opens no
    // connection of its own. It owns the block state's sender for the life of the process: the
    // gate opens if that is dropped, so its task ending early fails the run.
    let (append_gate, block_tx) = match hooks.append_gate {
        Some(gate) => (gate, None),
        None if run_readers => {
            let (tx, gate) = AppendGate::channel();
            (gate, Some(tx))
        }
        None => (AppendGate::open(), None),
    };
    if run_readers {
        readiness.watch_blocked(append_gate.clone());
    }
    let sources = if run_readers {
        config.sources.iter().map(|s| s.id.clone()).collect()
    } else {
        Vec::new()
    };
    // Workers record their skips to a `discard: old` floor (D9, D10) in the store the janitor
    // raises floors in.
    let retention: Arc<dyn LogRetention> = Arc::clone(&process_log.retention);
    // `distributed`: the janitor stops after the coordinator left, so the order of a stop is
    // readers and workers, then the coordinator, then the janitor.
    let janitor_stop = match &cluster {
        Some(_) => CancellationToken::new(),
        None => stop.clone(),
    };
    let (janitor, janitor_report) = crate::janitor::spawn(
        process_log.retention,
        JanitorSettings::from_config(
            config,
            Arc::clone(&instances),
            Arc::clone(&replays),
            sources,
        ),
        crate::janitor::limits(config),
        block_tx,
        log_metrics.clone(),
        janitor_stop.clone(),
    );
    tasks.spawn(supervised_janitor(janitor));
    // What a distributed heartbeat reports besides the coordinator's view.
    let mut reader_states: Vec<(String, watch::Receiver<ReaderState>)> = Vec::new();
    let mut partition_states: Vec<(String, watch::Receiver<BTreeMap<u32, PartitionStatus>>)> =
        Vec::new();

    if let (Some(schemas), Some(backfills)) = (&reader_schemas, &backfills) {
        for source in &config.sources {
            let id = source.id.clone();
            let flag = readiness.register(format!("reader:{id}"));
            let reader = PostgresSource::new(
                PostgresSourceConfig {
                    source_id: SourceId(id.clone()),
                    connection_url: source.connection.clone(),
                    publication: source.publication.clone(),
                    state_store: system.state_store(),
                    pipeline_id: id.clone(),
                    batch_max_fill_ms: u64::try_from(source.batch_max_fill.as_millis())
                        .unwrap_or(u64::MAX),
                    max_in_flight: source.max_in_flight_batches,
                    memory_backpressure: source.memory_backpressure.map(|m| MemoryBackpressure {
                        pause_ratio: m.pause_ratio,
                        resume_ratio: m.resume_ratio,
                    }),
                },
                Arc::clone(schemas),
            )
            .with_metrics(source_metrics.clone())
            .with_backfills(Arc::clone(backfills), source.backfill_config())
            // The throttle pauses the source's backfill reads while it is blocked, and slows
            // them down as its backlog nears its `block` limits.
            .with_backfill_throttle(
                append_gate.for_source(&SourceId(id.clone())),
                Some(Arc::new(RetentionBacklog::new(
                    Arc::clone(&retention),
                    crate::janitor::limits(config),
                    config.pipeline_sources(),
                ))),
            )
            .with_initial_snapshots(initial_snapshots(config, &source.id))
            .with_readiness(flag.clone());
            slot_targets.push(SlotTarget {
                source: id.clone(),
                slot: reader.slot_name(),
                connection_url: source.connection.clone(),
            });
            if let Some(cluster) = &cluster {
                // `distributed`: the source runs while this process leads it (D6).
                let reader = match &cluster_metrics {
                    Some(metrics) => reader.with_cluster_metrics(metrics.clone()),
                    None => reader,
                };
                let takeover = ReaderTakeover::of(source, cluster.settings.lease_ttl);
                let reader = match takeover.policy {
                    Some(policy) => reader.with_takeover(policy),
                    None => reader,
                };
                let supervisor = ReaderSupervisor::new(
                    id.clone(),
                    Arc::new(reader),
                    leased_emitter(log_of(&id)?, append_gate.clone(), &id),
                    cluster.handle.subscribe(READERS_SCOPE),
                    Arc::new(cluster.handle.clone()),
                    flag,
                )
                .with_busy_limit(takeover.busy_limit);
                reader_states.push((id.clone(), supervisor.state()));
                let stop = stop.clone();
                tasks.spawn(async move {
                    tracing::info!(source = %id, "reader starting (leader or standby)");
                    supervisor.run(stop).await;
                    (format!("reader:{id}"), Ok(()))
                });
                continue;
            }
            let emitter: Arc<dyn Emitter> = Arc::new(
                LogEmitter::new(
                    log_of(&id)?,
                    WriterLease {
                        writer: format!("reader:{id}"),
                        epoch,
                    },
                )
                .with_gate(append_gate.for_source(&SourceId(id.clone()))),
            );
            let stop = stop.clone();
            tasks.spawn(async move {
                tracing::info!(source = %id, "reader starting");
                let result = reader
                    .run(emitter, stop)
                    .await
                    .map_err(|source| RunError::Source {
                        id: id.clone(),
                        source,
                    });
                (format!("reader:{id}"), result)
            });
        }
    }

    let mut sampled_pipelines = Vec::new();
    let sampled_parking = parking.clone();
    #[cfg(feature = "python")]
    let (max_stuck_calls, route_registry) = (
        config.python.max_stuck_calls,
        crate::registry::default_sink_registry(),
    );
    if let (Some(parking), Some(schemas)) = (parking, &worker_schemas) {
        for (pipeline, sink, transform, enricher) in sinks {
            let pipeline_id = pipeline.id.clone();
            let log = log_of(&pipeline.source)?;
            // Every namespace has the log's partition count (decision N3).
            let mut config = worker_config(pipeline, transform, log.partitions(), epoch);
            config.enricher = enricher;
            // Before `with_readiness`, which reports the step's degraded reasons. The route
            // fields are the ones a Python output's route may set (R18).
            #[cfg(feature = "python")]
            {
                config.python = python_steps.remove(&pipeline_id);
                config.python_max_stuck_calls = max_stuck_calls;
                config.route_fields = route_registry
                    .route_fields(&pipeline.sink.kind)
                    .unwrap_or(&[]);
            }
            if let Some(cluster) = &cluster {
                // `distributed`: the partitions this process holds (D5).
                config.assignment = Assignment::Leased {
                    member: instance.id.to_string(),
                    guards: cluster.handle.subscribe(&workers_scope(&pipeline_id)),
                    handback: Arc::new(cluster.handle.clone()),
                };
            }
            sampled_pipelines.push((pipeline_id.clone(), Arc::clone(&log)));
            let (parking, schemas) = (Arc::clone(&parking), Arc::clone(schemas));
            let worker = match sink {
                PipelineSink::Plain(sink, per_message_outcome) => Worker::new(
                    log,
                    parking,
                    schemas,
                    sink,
                    WorkerConfig {
                        per_message_outcome,
                        ..config
                    },
                ),
                PipelineSink::Transactional(sink) => {
                    Worker::exactly_once(log, parking, schemas, sink, config)
                }
            }
            .with_metrics(worker_metrics.clone())
            .with_retention(Arc::clone(&retention))
            .with_readiness(readiness.register(format!("worker:{pipeline_id}")))
            .with_pause(
                controls
                    .as_ref()
                    .map_or_else(PauseGate::never, |c| c.gate(&pipeline_id)),
            );
            if cluster.is_some() {
                partition_states.push((pipeline_id.clone(), worker.partition_status()));
            }
            let stop = stop.clone();
            tasks.spawn(async move {
                tracing::info!(pipeline = %pipeline_id, "worker starting");
                let result = worker.run(stop).await.map_err(|source| RunError::Worker {
                    pipeline: pipeline_id.clone(),
                    source,
                });
                (format!("worker:{pipeline_id}"), result)
            });
        }
    }

    // Best effort like the samplers: what happens to a replay never ends the process.
    let replay_waker = ReplayWaker::default();
    let replay_runner = (worker_schemas.as_ref())
        .filter(|_| !config.pipelines.is_empty())
        .map(|schemas| {
            let pipelines = config.pipelines.iter().map(|p| p.id.clone());
            let gate = |id: String| {
                let gate = controls.as_ref().map(|c| c.gate(&id));
                (id, gate.unwrap_or_else(PauseGate::never))
            };
            let deliver = PipelineReplays::new(
                Arc::new(config.clone()),
                replay_logs,
                Arc::clone(schemas),
                pipelines.clone().map(gate).collect(),
            );
            let leases = match &cluster {
                None => Leases::Single { epoch },
                Some(cluster) => Leases::Distributed {
                    member: MemberId(instance.id),
                    coordinator: cluster.handle.clone(),
                },
            };
            let runner = ReplayRunner {
                store: Arc::clone(&replays),
                deliver: Arc::new(deliver),
                leases,
                pipelines: pipelines.clone().collect(),
                max_running: config.log.replay.max_running,
                drain: replay_drain(config),
                metrics: ReplayMetrics::new(&meter, pipelines),
                waker: replay_waker.clone(),
                interpolated: Arc::clone(&config.interpolated),
            };
            crate::replay_runner::spawn(runner, stop.clone())
        });

    // A replay the API creates or cancels is looked at now, not at the runner's next poll.
    if let Some((state, _)) = &mut api_state {
        let waker = replay_waker.clone();
        state.wake_replays = Arc::new(move || waker.wake());
    }
    let api_server = api
        .zip(api_state)
        .map(|(bound, state)| serve_api(config, bound, state, stop.clone()));

    // Every reader and worker flag is registered: probes may now report on them.
    readiness.set_started();

    // The samplers and the heartbeat are best effort: they are not supervised, and stop with
    // the rest. The slot sampler runs whether or not telemetry is configured: the heartbeat
    // reports its samples (D15).
    let paused = controls.as_ref().map(|c| c.subscribe());
    let probe = cluster.as_ref().map(|cluster| {
        cluster_probe(
            cluster.handle.clone(),
            reader_states.clone(),
            partition_states.clone(),
        )
    });
    let cluster_sampler = cluster_metrics
        .zip(cluster.as_ref())
        .map(|(metrics, cluster)| ClusterSampler {
            metrics,
            handle: cluster.handle.clone(),
            scopes: cluster_scopes(config, run_readers, run_workers)
                .into_iter()
                .map(|spec| spec.scope)
                .collect(),
            readers: reader_states,
            partitions: partition_states,
        });
    if let Some(cluster) = cluster {
        tasks.spawn(supervised_cluster(cluster, stop.clone(), janitor_stop));
    }
    let mut background: Vec<JoinHandle<()>> =
        vec![heartbeat(paused, Some(janitor_report), probe, stop.clone())];
    if let Some(cluster_sampler) = cluster_sampler {
        background.push(tokio::spawn(
            cluster_sampler.run(telemetry.sample_interval(), stop.clone()),
        ));
    }
    if !slot_targets.is_empty() {
        background.push(tokio::spawn(sampler::run_slots(
            SlotSamplerContext {
                sources: slot_targets,
                source_metrics,
                slots: slots.clone(),
            },
            telemetry.sample_interval(),
            stop.clone(),
        )));
    }
    if config.telemetry.is_some() {
        background.push(tokio::spawn(sampler::run(
            SamplerContext {
                pipelines: sampled_pipelines,
                parking: sampled_parking,
                log_metrics,
                worker_metrics,
            },
            telemetry.sample_interval(),
            stop.clone(),
        )));
    }
    let result = supervise(tasks, stop.clone(), shutdown, &config.interpolated).await;
    stop.cancel();
    if let Some(runner) = replay_runner {
        let _ = runner.await;
    }
    for task in background {
        let _ = task.await;
    }
    stop_api(api_server).await;
    result
}

/// The janitor's task name, in errors.
const JANITOR: &str = "log janitor";

/// How often a process re-reads the pipeline controls besides its `LISTEN` (D19). Under 5 s, so
/// a missed NOTIFY still shows in the status within 5 s, the read and the heartbeat included.
pub const CONTROL_POLL: Duration = Duration::from_secs(4);

/// Longest the API listener's stop waits for in-flight requests: the server's own bound, so plain
/// HTTP and TLS stop within the same time.
const API_STOP_TIMEOUT: Duration = walle_api::server::STOP_TIMEOUT;

/// What the API serves: `catalog` (the redacted one of `config`) and this process, `instance`.
/// Its audit log, the instance registry, the log (read for lag), the parking store and, with
/// `api.session`, the browser sessions (`walle.sessions`) are in the system DB. On Postgres they
/// are on a lazy pool of `system_db_pool.api` connections (default `log.partitions + 4`: one tail
/// reader per partition of each source being tailed, besides the heartbeat, the sampler and
/// audit writes); on SQLite, on the file's writer and reader pool.
///
/// The session store is returned too, for [`serve_api`]'s deletion task.
async fn api_state(
    config: &Config,
    system: &SystemDb,
    instance: &walle_core::instances::Instance,
    telemetry: &Telemetry,
    catalog: walle_api::catalog::Catalog,
) -> Result<(ApiState, Option<SessionStores>), RunError> {
    let api = config.api.clone().unwrap_or_default();
    // The table comes from the migrations; the store's own `migrate()` is never called.
    let sessions = system.session_stores();
    let log_namespaces = system.log_namespaces(PoolRole::Api).await?;
    let retention = system.retention(PoolRole::Api).await?;
    // Read straight from the tables (the API may run without a coordinator): only a
    // `distributed` config has a cluster view, and only on Postgres.
    let cluster: Option<Arc<dyn walle_api::cluster::ClusterSource>> = match system
        .pg_pool(PoolRole::Api)
    {
        Some(pool) if config.cluster_mode() == walle_core::cluster::ClusterMode::Distributed => {
            Some(Arc::new(PoolClusterView(pool?)) as _)
        }
        _ => None,
    };
    // Each source's view (its namespace): a pipeline's lag and a source's tail read their own.
    let mut logs = std::collections::BTreeMap::new();
    for source in &config.sources {
        let id = SourceId(source.id.clone());
        logs.insert(id.clone(), log_namespaces.open(&id).await?);
    }
    let stores = Stores {
        cluster,
        audit: system.audit(PoolRole::Api).await?,
        instances: system.instances(PoolRole::Api).await?,
        retention,
        logs,
        backfills: system.backfills(PoolRole::Api).await?,
        replays: system
            .replays(PoolRole::Api)
            .await
            .map_err(|e| LogError::Backend(Box::new(e)))?,
        controls: system.controls_store(PoolRole::Api).await?,
        schemas: system.schemas(PoolRole::Api).await?,
        parking: system.parking(PoolRole::Api).await?,
        sessions: sessions.as_ref().map(SessionStores::store),
    };
    let state = ApiState::new(
        &api,
        catalog,
        InstanceInfo::with_id(
            instance.id,
            env!("CARGO_PKG_VERSION"),
            instance.roles.clone(),
        ),
        telemetry.meter(),
        stores,
    )
    .map_err(|e| RunError::Config(e.to_string()))?;
    Ok((state, sessions))
}

/// [`walle_log_sql::cluster_view`] on the API's pool.
pub(crate) struct PoolClusterView(pub(crate) sqlx::PgPool);

#[async_trait::async_trait]
impl walle_api::cluster::ClusterSource for PoolClusterView {
    async fn view(
        &self,
    ) -> Result<walle_core::cluster::ClusterView, walle_core::cluster::LeaseError> {
        walle_log_sql::cluster_view(&self.0).await
    }
}

/// Each pipeline's loaded Python step, by pipeline id.
type PythonSteps = BTreeMap<String, Arc<dyn PythonStep>>;

/// Each pipeline's Python step, or why it did not load, by pipeline id.
type PythonLoads = BTreeMap<String, Result<Arc<dyn PythonStep>, String>>;

/// The most connections the dev loop's enricher opens to one enrichment database, whatever the
/// pipelines' `max_connections`: a dry run never takes the live pipelines' pool slots.
const DEVLOOP_ENRICH_CONNECTIONS: u32 = 2;

/// The API's dry runs' own enricher (D5): every enrichment of `config`, as the workers' enricher
/// has them (same queries, DSNs and per-lookup timeouts), on pools of its own capped at
/// [`DEVLOOP_ENRICH_CONNECTIONS`]. Lazy: it connects at a dry run's first lookup. `None` when no
/// pipeline enriches.
///
/// Never prepared at start (ruling P11): an api-only process opens no connection for it, so an
/// invalid query, which a worker's start refuses, shows at the first dry run as `failed` at
/// stage `enrich` (P12). `walle check --connect` prepares these same queries beforehand.
pub(crate) fn devloop_enricher(config: &Config) -> Option<Arc<dyn Enricher>> {
    let specs: Vec<EnrichSpec> = enrich_slots(config).into_iter().map(|s| s.spec).collect();
    (!specs.is_empty()).then(|| {
        Arc::new(PgEnricher::capped(specs, DEVLOOP_ENRICH_CONNECTIONS)) as Arc<dyn Enricher>
    })
}

/// Each pipeline's dev loop for the API role (D5), by pipeline id: its compiled transform from
/// `catalog`, its view of the dev loop's `enricher`, its step in `python`, the route fields its
/// sink kind allows, and a stuck-call budget of `python.max_stuck_calls` of its own.
fn devloops(
    config: &Config,
    catalog: &walle_api::catalog::Catalog,
    enricher: Option<Arc<dyn Enricher>>,
    python: &PythonSteps,
    meter: &opentelemetry::metrics::Meter,
) -> BTreeMap<String, Arc<DevLoop>> {
    config
        .pipelines
        .iter()
        .filter_map(|pipeline| {
            // The catalog has every configured pipeline (it is built from the same config).
            let entry = catalog
                .pipelines
                .iter()
                .find(|e| e.description.id == pipeline.id)?;
            let chain = devloop_chain(
                config,
                pipeline,
                Arc::clone(&entry.transform),
                enricher.as_ref(),
                python.get(&pipeline.id).cloned(),
                meter,
            );
            Some((pipeline.id.clone(), Arc::new(DevLoop::new(chain))))
        })
        .collect()
}

/// `pipeline`'s dry-run chain, for the API's dev loop and `walle dev`: its `transform`, its view
/// of the dev loop's `enricher` when it enriches, its Python `step`, the route fields its sink
/// kind allows, and a stuck-call budget of `python.max_stuck_calls` of its own.
pub(crate) fn devloop_chain(
    config: &Config,
    pipeline: &PipelineConfig,
    transform: Arc<Transform>,
    enricher: Option<&Arc<dyn Enricher>>,
    step: Option<Arc<dyn PythonStep>>,
    meter: &opentelemetry::metrics::Meter,
) -> Chain {
    let enricher = enricher
        .filter(|_| !pipeline.enrich.is_empty())
        .map(|e| PipelineEnricher::of(pipeline, Arc::clone(e)));
    Chain::new(
        &pipeline.id,
        transform,
        enricher,
        step,
        crate::registry::default_sink_registry()
            .route_fields(&pipeline.sink.kind)
            .unwrap_or(&[]),
        config.python.max_stuck_calls,
        meter,
    )
}

/// The workers' Python steps for the API's dev loops to share: `steps` when this process runs
/// workers (which loaded them), `None` otherwise (the API role loads its own).
#[cfg_attr(not(feature = "python"), allow(dead_code))]
fn workers_python<'a>(roles: &BTreeSet<Role>, steps: &'a PythonSteps) -> Option<&'a PythonSteps> {
    roles.contains(&Role::Worker).then_some(steps)
}

/// The API role's dev loops: each pipeline's, and why a pipeline has none.
#[derive(Default)]
struct ApiDevloops {
    built: BTreeMap<String, Arc<DevLoop>>,
    /// Pipelines whose functions failed to load, with the reason (masked).
    unavailable: BTreeMap<String, String>,
}

/// [`devloops`] for a process's API role. The Python steps are the workers' (`worker`, shared:
/// the dry runs' stuck calls still count against each chain's own budget) when this process runs
/// workers, else loaded by `load`. A `process_pool` pipeline's dry runs never share the workers'
/// live pool (W11): with workers, `load` loads those pipelines' own (and only those). A pipeline
/// whose functions fail that load gets no dev loop and one ERROR: the process starts anyway, and
/// its dry runs answer `503` (ruling P15; a worker's load failure still stops the start, 16c).
/// The enricher is always the dev loop's own ([`devloop_enricher`]).
async fn api_devloops<F, Fut>(
    config: &Config,
    catalog: &walle_api::catalog::Catalog,
    worker: Option<&PythonSteps>,
    load: F,
    meter: &opentelemetry::metrics::Meter,
) -> ApiDevloops
where
    F: FnOnce() -> Fut,
    Fut: std::future::Future<Output = PythonLoads>,
{
    let mut unavailable = BTreeMap::new();
    let pooled = |id: &str| {
        config
            .pipelines
            .iter()
            .any(|p| p.id == id && p.python_runtime() == PythonRuntime::ProcessPool)
    };
    let (mut python, loads) = match worker {
        Some(steps) => (
            steps
                .iter()
                .filter(|(id, _)| !pooled(id))
                .map(|(id, step)| (id.clone(), Arc::clone(step)))
                .collect(),
            config
                .pipelines
                .iter()
                .any(|p| !p.functions.is_empty() && pooled(&p.id)),
        ),
        None => (PythonSteps::new(), true),
    };
    if loads {
        for (id, loaded) in load().await {
            // With workers, only the pool pipelines' own steps (the others are shared).
            if worker.is_some() && !pooled(&id) {
                continue;
            }
            match loaded {
                Ok(step) => {
                    python.insert(id, step);
                }
                Err(why) => {
                    let why = config.interpolated.mask(why);
                    tracing::error!(
                        pipeline = %id,
                        "{}",
                        walle_api::routes::devloop::functions_unavailable(&why)
                    );
                    unavailable.insert(id, why);
                }
            }
        }
    }
    let mut built = devloops(config, catalog, devloop_enricher(config), &python, meter);
    built.retain(|id, _| !unavailable.contains_key(id));
    ApiDevloops { built, unavailable }
}

/// Fills `state`'s dev loops ([`api_devloops`]); without the workers' steps, loads them on the
/// API's schema registry, with no meter and `dry run: ` messages
/// ([`load_for_dry_runs`](crate::python::load_for_dry_runs)); with them, loads the `process_pool`
/// pipelines' own the same way (W11). `meter` is the dev loops' own (`walle.devloop.*`).
async fn fill_devloops(
    config: &Config,
    state: &mut ApiState,
    worker: Option<&PythonSteps>,
    meter: &opentelemetry::metrics::Meter,
) {
    let schemas = Arc::clone(&state.schemas);
    let pools_only = worker.is_some();
    let load = || async move {
        #[cfg(feature = "python")]
        {
            match pools_only {
                true => crate::python::load_pools_for_dry_runs(config, schemas.as_ref()).await,
                false => crate::python::load_for_dry_runs(config, schemas.as_ref()).await,
            }
        }
        #[cfg(not(feature = "python"))]
        {
            // Without the feature no pipeline can have functions (config validation).
            let _ = (schemas, pools_only);
            PythonLoads::new()
        }
    };
    let devloops = api_devloops(config, &state.catalog, worker, load, meter).await;
    state.devloop = devloops.built;
    state.devloop_unavailable = devloops.unavailable;
}

/// The API listener, its audit pruner, its rate sampler and, with sessions, the deletion of
/// expired sessions; they stop with `stop`.
struct ApiRunning {
    server: ApiServer,
    pruner: tokio::task::JoinHandle<()>,
    sampler: tokio::task::JoinHandle<()>,
    sessions: Option<tokio::task::JoinHandle<()>>,
}

fn serve_api(
    config: &Config,
    bound: ApiBound,
    (state, sessions): (ApiState, Option<SessionStores>),
    stop: CancellationToken,
) -> ApiRunning {
    tracing::info!(addr = %bound.addr(), "api listener up");
    let retention = config.api.clone().unwrap_or_default().audit.retention;
    let pruner = walle_api::audit::spawn_pruner(state.audit.clone(), retention, stop.clone());
    let sessions = sessions
        .map(|store| store.spawn_deletion(walle_api::session::DELETE_EXPIRED_EVERY, stop.clone()));
    let sampler = Arc::clone(&state.status).spawn_sampler(stop);
    ApiRunning {
        server: walle_api::server::serve(bound, state),
        pruner,
        sampler,
        sessions,
    }
}

async fn stop_api(running: Option<ApiRunning>) {
    let Some(ApiRunning {
        server,
        pruner,
        sampler,
        sessions,
    }) = running
    else {
        return;
    };
    if tokio::time::timeout(API_STOP_TIMEOUT, server.stop())
        .await
        .is_err()
    {
        tracing::warn!(
            timeout = %humantime::format_duration(API_STOP_TIMEOUT),
            "api listener did not stop in time"
        );
    }
    // The pruner's and the sampler's token has fired by now (it is `shutdown` or `stop`).
    pruner.abort();
    let _ = pruner.await;
    let _ = sampler.await;
    if let Some(sessions) = sessions {
        sessions.abort();
        let _ = sessions.await;
    }
}

/// What a pipeline's worker is built from: its config, sink, transform and, when it has
/// enrichments, its view of the process's enricher.
type BuiltPipeline<'a> = (
    &'a PipelineConfig,
    PipelineSink,
    Arc<Transform>,
    Option<Arc<dyn Enricher>>,
);

/// One enrichment of the process's shared enricher, and where walle.yaml configures it.
#[derive(Debug, Clone)]
pub(crate) struct EnrichSlot {
    /// Its pipeline's index in `pipelines`.
    pub pipeline: usize,
    /// Its index in the pipeline's `enrich`.
    pub index: usize,
    /// Named [`scoped_name`], with `dsn` defaulted to the source's connection.
    pub spec: EnrichSpec,
}

impl EnrichSlot {
    /// Its config path, `pipelines[i].enrich[j]`.
    pub fn path(&self) -> String {
        format!("pipelines[{}].enrich[{}]", self.pipeline, self.index)
    }
}

/// The name of `pipeline`'s enrichment `name` in the process's enricher. Enrichment names are
/// unique only within a pipeline; as a CEL identifier a name holds no `/`.
fn scoped_name(pipeline: &str, name: &str) -> String {
    format!("{pipeline}/{name}")
}

/// Every enrichment of `config`'s pipelines, for the one enricher a process shares: those on
/// one DSN share its pool, across pipelines. A `dsn` defaults to the pipeline's source
/// `connection`.
pub(crate) fn enrich_slots(config: &Config) -> Vec<EnrichSlot> {
    let mut slots = Vec::new();
    for (i, pipeline) in config.pipelines.iter().enumerate() {
        let connection = config
            .sources
            .iter()
            .find(|s| s.id == pipeline.source)
            .map(|s| s.connection.as_str())
            .unwrap_or_default();
        for (j, enrich) in pipeline.enrich.iter().enumerate() {
            slots.push(EnrichSlot {
                pipeline: i,
                index: j,
                spec: EnrichSpec {
                    name: scoped_name(&pipeline.id, &enrich.name),
                    query: enrich.query.clone(),
                    key: enrich.key.clone(),
                    dsn: enrich
                        .dsn
                        .as_ref()
                        .map_or(connection, |d| d.expose())
                        .to_owned(),
                    timeout: enrich.timeout,
                    max_connections: enrich.max_connections,
                },
            });
        }
    }
    slots
}

/// One pipeline's view of the process's enricher: its enrichment names, scoped, and its error
/// messages made safe to show before the worker sees them (they reach `last_error` and logs).
pub(crate) struct PipelineEnricher {
    /// Enrichment name to ([`scoped_name`], its index in the pipeline's `enrich`), built once so
    /// a lookup allocates nothing.
    names: HashMap<String, (String, usize)>,
    /// For [`PipelineConfig::shown_enrich_error`].
    pipeline: PipelineConfig,
    inner: Arc<dyn Enricher>,
}

impl PipelineEnricher {
    pub fn of(pipeline: &PipelineConfig, inner: Arc<dyn Enricher>) -> Arc<dyn Enricher> {
        let names = pipeline
            .enrich
            .iter()
            .enumerate()
            .map(|(i, e)| (e.name.clone(), (scoped_name(&pipeline.id, &e.name), i)))
            .collect();
        Arc::new(PipelineEnricher {
            names,
            pipeline: pipeline.clone(),
            inner,
        })
    }
}

#[async_trait::async_trait]
impl Enricher for PipelineEnricher {
    async fn lookup(
        &self,
        name: &str,
        keys: &[String],
    ) -> Result<HashMap<String, serde_json::Value>, EnrichError> {
        // A name the pipeline lacks is not scoped: the inner enricher reports it unknown.
        let Some((scoped, index)) = self.names.get(name) else {
            return self.inner.lookup(name, keys).await;
        };
        // A query error can quote a token of an interpolated value (a query found invalid only
        // after the start, say), and a connection error the `dsn`'s host.
        self.inner.lookup(scoped, keys).await.map_err(|mut e| {
            e.message = self.pipeline.shown_enrich_error(*index, &e.message);
            e
        })
    }
}

/// Each enrichment's prepare result, by scoped name.
pub(crate) type Prepared = Vec<(String, Result<(), EnrichStartError>)>;

/// Prepares every enrichment query, reporting each by name: [`PgEnricher`] in a run, a fake in
/// tests.
#[async_trait::async_trait]
pub(crate) trait PrepareEnrichments: Send + Sync {
    /// Each entry gets at most `limit`; one that takes longer is `Unreachable`.
    async fn prepare_each(&self, limit: Duration) -> Prepared;
}

#[async_trait::async_trait]
impl PrepareEnrichments for PgEnricher {
    async fn prepare_each(&self, limit: Duration) -> Prepared {
        PgEnricher::prepare_each(self, limit).await
    }
}

/// The longest the start waits for the enrichment queries to prepare (R12): an entry that takes
/// longer is unreachable, retried in the background, so an unreachable enrichment database never
/// holds back the API, the readers or the workers.
const ENRICH_START_LIMIT: Duration = Duration::from_secs(2);
/// The longest one background prepare attempt of an entry may take.
const ENRICH_RETRY_LIMIT: Duration = Duration::from_secs(30);

/// At most one WARN (or ERROR) per enrichment in this long while it stays unprepared: with the
/// backoff at its ceiling, one per attempt.
const ENRICH_WARN_EVERY: Duration = INFRA_RETRY.max;

/// One enrichment's state as startup and [`EnrichRetry`] report it.
struct EnrichState {
    pipeline: String,
    name: String,
    path: String,
    flag: ReadyFlag,
    prepared: bool,
    last_warn: Option<tokio::time::Instant>,
}

impl EnrichState {
    fn set(&mut self, prepared: bool, metrics: &WorkerMetrics) {
        self.prepared = prepared;
        self.flag.set(prepared);
        metrics.enrich_ready.record(
            i64::from(prepared),
            &[
                opentelemetry::KeyValue::new("pipeline", self.pipeline.clone()),
                opentelemetry::KeyValue::new("enrichment", self.name.clone()),
            ],
        );
    }

    /// Whether to log this failed attempt (rate-limited).
    fn should_warn(&mut self, now: tokio::time::Instant) -> bool {
        let due = self
            .last_warn
            .is_none_or(|at| now.duration_since(at) >= ENRICH_WARN_EVERY);
        if due {
            self.last_warn = Some(now);
        }
        due
    }
}

/// Prepares every enrichment query once at start (R4).
///
/// An invalid query stops the start, naming `pipelines[i].enrich[j]`. An unreachable database
/// does not: the workers start (their lookups fail with `connect`, a retryable failure, until it
/// is reachable) and the returned [`EnrichRetry`] keeps preparing. Each enrichment is registered
/// in `readiness` as `enrich:<pipeline>/<name>`, not ready until its query is prepared, and
/// reported by `walle.enrich.ready`. `None` when every query is prepared.
///
/// It waits at most [`ENRICH_START_LIMIT`], and not past `shutdown`: an entry with no result by
/// then counts as unreachable.
pub(crate) async fn start_enrichment(
    config: &Config,
    slots: &[EnrichSlot],
    prepare: Arc<dyn PrepareEnrichments>,
    readiness: &Readiness,
    metrics: WorkerMetrics,
    shutdown: &CancellationToken,
) -> Result<Option<EnrichRetry>, RunError> {
    // The limit is applied per entry by the enricher and, in case one ignores it, here as well.
    let bounded = tokio::time::timeout(
        ENRICH_START_LIMIT + Duration::from_millis(100),
        prepare.prepare_each(ENRICH_START_LIMIT),
    );
    let prepared = tokio::select! {
        () = shutdown.cancelled() => Vec::new(),
        result = bounded => result.unwrap_or_default(),
    };
    let mut results: HashMap<String, Result<(), EnrichStartError>> = prepared.into_iter().collect();
    let mut states = BTreeMap::new();
    let now = tokio::time::Instant::now();
    for slot in slots {
        let pipeline = &config.pipelines[slot.pipeline];
        let name = &pipeline.enrich[slot.index].name;
        let result = results
            .remove(&slot.spec.name)
            .unwrap_or_else(|| {
                Err(EnrichStartError::Unreachable {
                    enrichment: slot.spec.name.clone(),
                    message: format!("no answer within {ENRICH_START_LIMIT:?}"),
                })
            })
            .map_err(|e| (start_message(&e), e));
        if let Err((message, EnrichStartError::Invalid { .. })) = &result {
            return Err(RunError::Config(format!(
                "pipeline {}: {} ({name}): invalid query: {}",
                pipeline.id,
                slot.path(),
                pipeline.shown_enrich_error(slot.index, message)
            )));
        }
        let mut state = EnrichState {
            pipeline: pipeline.id.clone(),
            name: name.clone(),
            path: slot.path(),
            flag: readiness.register(format!("enrich:{}", slot.spec.name)),
            prepared: false,
            last_warn: None,
        };
        state.set(result.is_ok(), &metrics);
        // Cut short by shutdown, the database was never asked: nothing to warn about.
        if let Err((message, _)) = &result
            && !shutdown.is_cancelled()
        {
            state.should_warn(now);
            tracing::warn!(
                pipeline = %state.pipeline,
                enrichment = %state.name,
                "{} ({}): cannot reach the enrichment database, retrying: {}",
                state.path,
                state.name,
                pipeline.shown_enrich_error(slot.index, message)
            );
        }
        states.insert(slot.spec.name.clone(), (state, slot.index, slot.pipeline));
    }
    if states.values().all(|(state, ..)| state.prepared) {
        return Ok(None);
    }
    let pipelines = config.pipelines.clone();
    Ok(Some(EnrichRetry {
        prepare,
        states,
        pipelines,
        metrics,
    }))
}

/// The database's message of a start error.
fn start_message(error: &EnrichStartError) -> String {
    match error {
        EnrichStartError::Invalid { message, .. }
        | EnrichStartError::Unreachable { message, .. } => message.clone(),
    }
}

/// Keeps preparing the enrichments whose database was unreachable at start, with the backoff
/// walle uses for its other connections ([`INFRA_RETRY`]: 100 ms doubling to 30 s), until every
/// query is prepared.
pub(crate) struct EnrichRetry {
    prepare: Arc<dyn PrepareEnrichments>,
    /// By scoped name: the state, its index in its pipeline's `enrich`, its pipeline's index.
    states: BTreeMap<String, (EnrichState, usize, usize)>,
    pipelines: Vec<PipelineConfig>,
    metrics: WorkerMetrics,
}

impl EnrichRetry {
    /// Runs until every query is prepared or `stop` fires.
    ///
    /// A failed attempt WARNs (at most once per [`ENRICH_WARN_EVERY`] per enrichment). A query
    /// found invalid only now (the database was unreachable at start) cannot stop the start any
    /// more: it is logged as an ERROR, the enrichment stays not ready, its lookups keep failing
    /// as retryable, and walle keeps trying, so a fixed schema is picked up.
    pub(crate) async fn run(mut self, stop: CancellationToken) {
        let mut attempt = 0;
        while self.states.values().any(|(state, ..)| !state.prepared) {
            attempt += 1;
            let unit = f64::from(
                SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap_or_default()
                    .subsec_nanos(),
            ) / 1e9;
            tokio::select! {
                () = stop.cancelled() => return,
                () = tokio::time::sleep(walle_worker::backoff(&INFRA_RETRY, attempt, unit)) => {}
            }
            // An attempt in flight (a pool acquire waiting on a silent database) never holds back
            // the stop.
            let results = tokio::select! {
                () = stop.cancelled() => return,
                results = self.prepare.prepare_each(ENRICH_RETRY_LIMIT) => results,
            };
            let now = tokio::time::Instant::now();
            for (name, result) in results {
                let Some((state, index, pipeline)) = self.states.get_mut(&name) else {
                    continue;
                };
                if state.prepared {
                    continue;
                }
                let pipeline = &self.pipelines[*pipeline];
                match result {
                    Ok(()) => {
                        state.set(true, &self.metrics);
                        tracing::info!(
                            pipeline = %state.pipeline,
                            enrichment = %state.name,
                            "{} ({}): enrichment query prepared",
                            state.path,
                            state.name
                        );
                    }
                    Err(e) if state.should_warn(now) => {
                        let message = pipeline.shown_enrich_error(*index, &start_message(&e));
                        match e {
                            EnrichStartError::Invalid { .. } => tracing::error!(
                                pipeline = %state.pipeline,
                                enrichment = %state.name,
                                "{} ({}): invalid query; its lookups fail until it is fixed: {}",
                                state.path,
                                state.name,
                                message
                            ),
                            EnrichStartError::Unreachable { .. } => tracing::warn!(
                                pipeline = %state.pipeline,
                                enrichment = %state.name,
                                "{} ({}): cannot reach the enrichment database, retrying: {}",
                                state.path,
                                state.name,
                                message
                            ),
                        }
                    }
                    Err(_) => {}
                }
            }
        }
    }
}

/// The sink a pipeline's worker delivers to.
pub(crate) enum PipelineSink {
    /// `at_most_once` and `at_least_once`, with whether the kind reports per-message outcomes.
    Plain(Arc<dyn Sink>, bool),
    /// `exactly_once`.
    Transactional(Arc<dyn TransactionalSink>),
}

/// Why a route that reads row values is worth a warning (R8).
pub(crate) const ROUTE_SPLITS_KEYS: &str = "route depends on row values: changes of one key can go \
     to different targets, and their order across targets is not kept";

/// Why a `key` route is worth a warning (T3): the sink's record key changes, the partitioning
/// does not.
pub(crate) const ROUTE_REKEYS: &str = "route re-keys records: partitioning still follows the \
     source key, so the order across source keys that share a new key is not guaranteed";

/// Compile `pipeline`'s transform (validated config compiles; this repeats it for the worker).
/// Warns once when its route reads row values (R8).
pub(crate) fn build_transform(
    registry: &SinkRegistry,
    pipeline: &PipelineConfig,
) -> Result<Arc<Transform>, RunError> {
    let transform = pipeline.compile_transform(registry).map_err(|e| {
        RunError::Config(
            pipeline
                .interpolated
                .mask(format!("pipeline {}: {e}", pipeline.id)),
        )
    })?;
    if transform.route_may_split_keys() {
        tracing::warn!(pipeline = %pipeline.id, "{ROUTE_SPLITS_KEYS}");
    }
    // Even a `key` that reads only `key` warns: the new key can merge source keys (T3).
    if pipeline.rekeys() {
        tracing::warn!(pipeline = %pipeline.id, "{ROUTE_REKEYS}");
    }
    Ok(Arc::new(transform))
}

/// Build `pipeline`'s sink from its config, without network use: the transactional form for
/// `exactly_once`, the plain one otherwise.
pub(crate) fn build_sink(
    registry: &SinkRegistry,
    pipeline: &PipelineConfig,
) -> Result<PipelineSink, RunError> {
    let sink = &pipeline.sink;
    // A sink's message can quote its config, interpolated values included (a webhook URL).
    let error = |mut source: SinkError| {
        source.message = pipeline.interpolated.mask(source.message);
        RunError::Sink {
            pipeline: pipeline.id.clone(),
            source,
        }
    };
    if sink.delivery == DeliveryGuarantee::ExactlyOnce {
        let built = registry
            .build_transactional(&sink.kind, &pipeline.id, sink.config.clone())
            .map_err(error)?;
        return Ok(PipelineSink::Transactional(built));
    }
    let built = registry
        .build(&sink.kind, sink.config.clone())
        .map_err(error)?;
    // Validated config only names registered kinds; `false` (split failed batches) is the safe
    // assumption otherwise.
    let per_message_outcome = registry
        .capabilities(&sink.kind)
        .is_some_and(|caps| caps.per_message_outcome);
    Ok(PipelineSink::Plain(Arc::from(built), per_message_outcome))
}

/// The janitor's task as a supervised one: a panic is [`RunError::Panicked`], and a return
/// before `shutdown` is [`RunError::Exited`] (by [`supervise`]), so the run never goes on with
/// the readers' gate open for good.
async fn supervised_janitor(janitor: JoinHandle<()>) -> (String, Result<(), RunError>) {
    /// Aborts the janitor when the supervised task is dropped (the `JoinSet` aborted): it never
    /// outlives its run.
    struct AbortOnDrop(JoinHandle<()>);
    impl Drop for AbortOnDrop {
        fn drop(&mut self) {
            self.0.abort();
        }
    }
    let mut janitor = AbortOnDrop(janitor);
    let result = match (&mut janitor.0).await {
        Ok(()) => Ok(()),
        Err(join) if join.is_panic() => Err(RunError::Panicked {
            task: JANITOR.into(),
        }),
        Err(_) => Err(RunError::Exited {
            task: JANITOR.into(),
        }),
    };
    (JANITOR.to_owned(), result)
}

/// The scope of every reader process (D6); items are the source ids it has configured.
pub const READERS_SCOPE: &str = "readers";

/// The scope of `pipeline`'s workers (D5); items are its partitions, `"0"` to `"P-1"`.
pub fn workers_scope(pipeline: &str) -> String {
    format!("workers:{pipeline}")
}

/// The coordinator task's name, in errors.
const COORDINATOR: &str = "cluster coordinator";

/// A `distributed` process's coordinator.
struct Cluster {
    handle: CoordinatorHandle,
    /// Aborts the coordinator when dropped: a run future that is dropped (its task aborted)
    /// never leaves a coordinator renewing leases nothing runs under.
    join: AbortOnDropHandle<()>,
    settings: ClusterSettings,
}

/// The coordinator's settings from `cluster.*`. Its drain at a stop (waiting for the readers and
/// workers to hand their leases back) gets four fifths of `shutdown_timeout`, so it leaves and the
/// janitor and telemetry still stop within the process's deadline.
fn cluster_settings(config: &Config) -> ClusterSettings {
    let cluster = config.cluster_settings();
    ClusterSettings {
        lease_ttl: cluster.lease_ttl,
        renew_interval: cluster.renew_interval,
        safety_margin: cluster.safety_margin,
        shutdown_timeout: config.shutdown_timeout.mul_f64(0.8),
    }
}

/// How long the replays may take to end at a stop: seven tenths of `shutdown_timeout`, less than
/// the coordinator's drain ([`cluster_settings`]), so that a replay that is then ended at once
/// still hands its lease back itself.
fn replay_drain(config: &Config) -> Duration {
    config.shutdown_timeout.mul_f64(0.7)
}

/// The scopes this process takes part in: `readers` with its sources (when it runs readers and
/// has any), and, when it runs workers, `workers:<pipeline>` with every partition per pipeline, and
/// `replays` with what it can deliver replays to.
/// Each membership carries the digest of the config it runs that scope with.
fn cluster_scopes(config: &Config, run_readers: bool, run_workers: bool) -> Vec<ScopeSpec> {
    let mut scopes = Vec::new();
    if run_readers && !config.sources.is_empty() {
        scopes.push(ScopeSpec {
            scope: READERS_SCOPE.to_owned(),
            items: config.sources.iter().map(|s| s.id.clone()).collect(),
            kind: ScopeKind::Readers,
            digest: crate::describe::readers_digest(config),
        });
    }
    if run_workers {
        for pipeline in &config.pipelines {
            scopes.push(ScopeSpec {
                scope: workers_scope(&pipeline.id),
                items: (0..config.log.partitions).map(|p| p.to_string()).collect(),
                kind: ScopeKind::Partitions {
                    pipeline: pipeline.id.clone(),
                },
                digest: crate::describe::pipeline_digest(config, pipeline),
            });
        }
        if !config.pipelines.is_empty() {
            scopes.push(ScopeSpec {
                scope: REPLAYS_SCOPE.to_owned(),
                items: target_items(config),
                kind: ScopeKind::Replays,
                digest: crate::describe::replays_digest(config),
            });
        }
    }
    scopes
}

/// Starts the coordinator of `member` on a lease store with a pool of 2 connections (renewals
/// and acquisitions) plus its listener's own connection.
async fn start_cluster(
    config: &Config,
    member: MemberId,
    run_readers: bool,
    run_workers: bool,
    layer: Option<&LeaseLayer>,
    observer: Option<Arc<dyn CoordinatorObserver>>,
    stop: CancellationToken,
) -> Result<Cluster, RunError> {
    let pool = lazy_pool(config, 2, "cluster leases")?;
    let store: Arc<dyn LeaseStore> = Arc::new(PgLeases::from_pool(pool).await?);
    let store = match layer {
        Some(layer) => (layer.0)(store),
        None => store,
    };
    let settings = cluster_settings(config);
    let scopes = cluster_scopes(config, run_readers, run_workers);
    let (handle, join) = match observer {
        Some(observer) => Coordinator::spawn_observed(
            store,
            member,
            settings,
            scopes,
            stop,
            Arc::new(TokioClock),
            observer,
        )?,
        None => Coordinator::spawn(store, member, settings, scopes, stop)?,
    };
    tracing::info!(
        %member,
        lease_ttl = %humantime::format_duration(settings.lease_ttl),
        "cluster coordinator started (distributed mode)"
    );
    Ok(Cluster {
        handle,
        join: AbortOnDropHandle::new(join),
        settings,
    })
}

/// How a source's reader takes over a slot a stale leader's walsender still holds
/// (`takeover_terminate`, D6): the terminate policy and the busy-start limit are both derived
/// from `lease_ttl` here, so they cannot drift apart.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ReaderTakeover {
    policy: Option<TakeoverPolicy>,
    busy_limit: Duration,
}

impl ReaderTakeover {
    fn of(source: &SourceConfig, lease_ttl: Duration) -> Self {
        if source.takeover_terminate {
            ReaderTakeover {
                policy: Some(TakeoverPolicy {
                    terminate_after: lease_ttl,
                }),
                busy_limit: busy_limit(Some(lease_ttl)),
            }
        } else {
            ReaderTakeover {
                policy: None,
                busy_limit: busy_limit(None),
            }
        }
    }
}

/// The heartbeat's cluster report: the leases the coordinator's last view shows this member
/// holding, and which of its sources and partitions are halted.
fn cluster_probe(
    handle: CoordinatorHandle,
    readers: Vec<(String, watch::Receiver<ReaderState>)>,
    partitions: Vec<(String, watch::Receiver<BTreeMap<u32, PartitionStatus>>)>,
) -> ClusterProbe {
    Arc::new(move || {
        let halted_sources = readers
            .iter()
            .filter_map(|(source, state)| match &*state.borrow() {
                ReaderState::Halted { error, .. } => Some((source.clone(), error.clone())),
                _ => None,
            })
            .collect();
        let halted_partitions = partitions
            .iter()
            .filter_map(|(pipeline, status)| {
                let halted: BTreeMap<u32, String> = status
                    .borrow()
                    .iter()
                    .filter_map(|(p, s)| s.halted.clone().map(|e| (*p, e)))
                    .collect();
                (!halted.is_empty()).then(|| (pipeline.clone(), halted))
            })
            .collect();
        crate::heartbeat::cluster_report(
            &handle.view(),
            handle.member(),
            halted_sources,
            halted_partitions,
        )
    })
}

/// What the cluster gauges are sampled from: the coordinator's last view and guards, the reader
/// supervisors' states and the workers' partition statuses.
struct ClusterSampler {
    metrics: ClusterMetrics,
    handle: CoordinatorHandle,
    /// Every scope this process takes part in.
    scopes: Vec<String>,
    readers: Vec<(String, watch::Receiver<ReaderState>)>,
    partitions: Vec<(String, watch::Receiver<BTreeMap<u32, PartitionStatus>>)>,
}

impl ClusterSampler {
    fn sample(&self) {
        let held: BTreeMap<String, usize> = self
            .scopes
            .iter()
            .map(|scope| (scope.clone(), self.handle.subscribe(scope).borrow().len()))
            .collect();
        self.metrics.record_view(&self.handle.view(), &held);
        sample_states(&self.metrics, &self.readers, &self.partitions);
    }

    async fn run(self, every: Duration, stop: CancellationToken) {
        let mut tick = tokio::time::interval(every);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                () = stop.cancelled() => return,
                _ = tick.tick() => self.sample(),
            }
        }
    }
}

/// `walle.reader.leader{source}` (1 while this process leads the source, a halted leader
/// included) and `walle.cluster.partition.halted{pipeline}`.
fn sample_states(
    metrics: &ClusterMetrics,
    readers: &[(String, watch::Receiver<ReaderState>)],
    partitions: &[(String, watch::Receiver<BTreeMap<u32, PartitionStatus>>)],
) {
    for (source, state) in readers {
        let leading = !matches!(*state.borrow(), ReaderState::Standby);
        metrics.set_reader_leader(source, leading);
    }
    for (pipeline, status) in partitions {
        let halted = status
            .borrow()
            .values()
            .filter(|s| s.halted.is_some())
            .count();
        metrics.set_partitions_halted(pipeline, halted);
    }
}

/// The coordinator as a supervised task: its store errors are logged (rate-limited) while it
/// runs; a panic or an exit before `stop` fails the run. Once `stop` fires, the coordinator asks
/// for every lease back, waits for the releases (bounded by its drain) and leaves; then
/// `janitor_stop` fires.
async fn supervised_cluster(
    cluster: Cluster,
    stop: CancellationToken,
    janitor_stop: CancellationToken,
) -> (String, Result<(), RunError>) {
    let Cluster {
        handle,
        mut join,
        settings,
    } = cluster;
    let mut log = CoordinatorLog::default();
    let mut tick = tokio::time::interval(settings.renew_interval);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let result = loop {
        tokio::select! {
            () = stop.cancelled() => break Ok(()),
            joined = &mut join => break Err(match joined {
                Err(join) if join.is_panic() => RunError::Panicked { task: COORDINATOR.into() },
                _ => RunError::Exited { task: COORDINATOR.into() },
            }),
            _ = tick.tick() => log.observe(&handle.status(), tokio::time::Instant::now()),
        }
    };
    let result = match result {
        Ok(()) => match (&mut join).await {
            Ok(()) => {
                log.observe(&handle.status(), tokio::time::Instant::now());
                tracing::info!("cluster coordinator left");
                Ok(())
            }
            Err(joined) if joined.is_panic() => Err(RunError::Panicked {
                task: COORDINATOR.into(),
            }),
            Err(_) => Err(RunError::Exited {
                task: COORDINATOR.into(),
            }),
        },
        failed => failed,
    };
    janitor_stop.cancel();
    (COORDINATOR.to_owned(), result)
}

/// Minimum time between two warnings about a failing coordinator.
const COORDINATOR_WARN_EVERY: Duration = Duration::from_secs(60);

/// Turns [`CoordinatorStatus`] changes into log lines: failing renewals and store errors at
/// most once a minute, their recovery once, and every lost lease handed back.
#[derive(Debug, Default)]
struct CoordinatorLog {
    last_warned: Option<tokio::time::Instant>,
    failing: bool,
    last_error: Option<String>,
    relinquished: u64,
}

impl CoordinatorLog {
    fn observe(&mut self, status: &CoordinatorStatus, now: tokio::time::Instant) {
        for line in self.lines(status, now) {
            match line {
                CoordinatorLine::Warn(message) => tracing::warn!("{message}"),
                CoordinatorLine::Info(message) => tracing::info!("{message}"),
            }
        }
    }

    fn lines(
        &mut self,
        status: &CoordinatorStatus,
        now: tokio::time::Instant,
    ) -> Vec<CoordinatorLine> {
        let mut lines = Vec::new();
        if status.relinquished > self.relinquished {
            let (lease, reason) = status
                .last_relinquish
                .clone()
                .unwrap_or_else(|| ("?".into(), "?".into()));
            lines.push(CoordinatorLine::Warn(format!(
                "lost lease {lease} handed back ({} since the start): {reason}",
                status.relinquished
            )));
            self.relinquished = status.relinquished;
        }
        let may_warn = self
            .last_warned
            .is_none_or(|last| now.duration_since(last) >= COORDINATOR_WARN_EVERY);
        let error = status.last_error.as_deref().unwrap_or("unknown error");
        if status.renew_failures > 0 {
            if may_warn {
                lines.push(CoordinatorLine::Warn(format!(
                    "cannot renew the cluster leases ({} failures in a row): {error}; held \
                     leases stop at their deadline",
                    status.renew_failures
                )));
                self.last_warned = Some(now);
            }
            self.failing = true;
        } else {
            if self.failing {
                lines.push(CoordinatorLine::Info(
                    "cluster lease renewals recovered".to_owned(),
                ));
                self.failing = false;
            }
            if status.last_error != self.last_error && status.last_error.is_some() && may_warn {
                lines.push(CoordinatorLine::Warn(format!(
                    "cluster lease store: {error}"
                )));
                self.last_warned = Some(now);
            }
        }
        self.last_error = status.last_error.clone();
        lines
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum CoordinatorLine {
    Warn(String),
    Info(String),
}

/// Wait for all `tasks`. The first failure cancels `stop` (so the others wind down) and is the
/// error returned. A task that returns `Ok` while `shutdown` has not fired exited without being
/// asked to, which is also a failure.
async fn supervise(
    mut tasks: JoinSet<(String, Result<(), RunError>)>,
    stop: CancellationToken,
    shutdown: CancellationToken,
    interpolated: &Interpolated,
) -> Result<(), RunError> {
    let mut first_error = None;
    while let Some(joined) = tasks.join_next().await {
        let (name, result) = match joined {
            Ok(done) => done,
            Err(join) => std::panic::resume_unwind(join.into_panic()),
        };
        let error = match result {
            Ok(()) if shutdown.is_cancelled() || first_error.is_some() => continue,
            Ok(()) => RunError::Exited { task: name },
            Err(e) => e,
        };
        // A source's error can echo its DSN: logged and returned masked.
        let error = error.masked(interpolated);
        tracing::error!(error = %error, "stopping");
        stop.cancel();
        first_error.get_or_insert(error);
    }
    first_error.map_or(Ok(()), Err)
}

/// The initial-snapshot requests of source `id`: one for the source itself when it sets
/// `initial_snapshot`, and one per pipeline of the source that does, limited to that pipeline.
fn initial_snapshots(config: &Config, id: &str) -> Vec<InitialSnapshot> {
    let source = config
        .sources
        .iter()
        .filter(|s| s.id == id && s.initial_snapshot)
        .map(|_| InitialSnapshot {
            key: "source".to_owned(),
            pipelines: None,
        });
    let pipelines = config
        .pipelines
        .iter()
        .filter(|p| p.source == id && p.initial_snapshot)
        .map(|p| InitialSnapshot {
            key: format!("pipeline:{}", p.id),
            pipelines: Some(vec![p.id.clone()]),
        });
    source.chain(pipelines).collect()
}

/// `pipeline`'s worker: its own consumer group, every partition, and only its source's changes.
pub(crate) fn worker_config(
    pipeline: &PipelineConfig,
    transform: Arc<Transform>,
    partitions: u32,
    epoch: u64,
) -> WorkerConfig {
    WorkerConfig {
        source: Some(SourceId(pipeline.source.clone())),
        transform,
        delivery: pipeline.sink.delivery,
        sink_kind: pipeline.sink.kind.clone(),
        failure: FailurePolicy::from(&pipeline.on_failure),
        ..WorkerConfig::new(
            pipeline.id.clone(),
            ConsumerGroup(pipeline.id.clone()),
            ConsumerLease {
                member: format!("worker:{}", pipeline.id),
                epoch,
            },
            (0..partitions).collect(),
        )
    }
}

/// How long a start waits for an instance in the other cluster mode to go away (stale rows
/// included) before it refuses to start.
const MODE_GUARD_WAIT: Duration = Duration::from_secs(STALE_AFTER.as_secs() + 5);
/// How often the wait looks again.
const MODE_GUARD_POLL: Duration = Duration::from_secs(1);

/// The instance whose mode stops this process from starting.
struct ModeBlocker {
    instance: uuid::Uuid,
    hostname: String,
    mode: ClusterMode,
}

/// The `single` epoch (D2, D3): the clock in unix milliseconds, or one past the highest epoch
/// recorded in the log's fencing state, whichever is greater. `recorded` is read once.
async fn single_epoch<E>(
    now_ms: u64,
    recorded: impl std::future::Future<Output = Result<u64, E>>,
) -> Result<u64, E> {
    Ok(now_ms.max(recorded.await?.saturating_add(1)))
}

/// Registers this process through `attempt` (which, under a lock, finds a blocker or writes the
/// instance row), retrying every `poll` for up to `wait` so that a crashed instance's row going
/// stale does not make a restart fail. `Ok(false)` when `shutdown` fired while waiting.
async fn admit_mode<F, Fut>(
    ours: ClusterMode,
    mut attempt: F,
    wait: Duration,
    poll: Duration,
    shutdown: &CancellationToken,
) -> Result<bool, RunError>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<Option<ModeBlocker>, InstanceError>>,
{
    let deadline = tokio::time::Instant::now() + wait;
    loop {
        let Some(blocker) = attempt().await? else {
            return Ok(true);
        };
        if tokio::time::Instant::now() >= deadline {
            return Err(RunError::ClusterModeConflict {
                ours,
                theirs: blocker.mode,
                instance: blocker.instance,
                hostname: blocker.hostname,
            });
        }
        tracing::warn!(
            %ours,
            instance = %blocker.instance,
            hostname = %blocker.hostname,
            theirs = %blocker.mode,
            "an instance in the other cluster mode is running; waiting for it to stop",
        );
        tokio::select! {
            () = shutdown.cancelled() => return Ok(false),
            () = tokio::time::sleep(poll) => {}
        }
    }
}

fn unix_millis() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()
        .and_then(|d| u64::try_from(d.as_millis()).ok())
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{DiscardConfig, ExhaustedConfig, OnFailureConfig};
    use crate::registry::default_sink_registry;

    type Tasks = JoinSet<(String, Result<(), RunError>)>;

    fn boom(msg: &str) -> RunError {
        RunError::Config(msg.to_owned())
    }

    async fn finish(
        tasks: Tasks,
        stop: CancellationToken,
        shutdown: CancellationToken,
    ) -> Result<(), RunError> {
        finish_masked(tasks, stop, shutdown, &Interpolated::default()).await
    }

    async fn finish_masked(
        tasks: Tasks,
        stop: CancellationToken,
        shutdown: CancellationToken,
        interpolated: &Interpolated,
    ) -> Result<(), RunError> {
        tokio::time::timeout(
            Duration::from_secs(2),
            supervise(tasks, stop, shutdown, interpolated),
        )
        .await
        .expect("supervise returns")
    }

    /// A task's error that echoes an interpolated value (a source DSN with its password) is
    /// logged and returned with the `${NAME}` reference instead.
    #[tokio::test]
    async fn task_error_never_quotes_an_interpolated_value() {
        let config = Config::parse_with_env(
            "
system_db: postgres://sys
sources:
  - { id: main, kind: postgres, connection: 'postgres://u:${PW}@src/app', publication: pub }
",
            |name| (name == "PW").then(|| "tok-SECRET-123".to_owned()),
        )
        .unwrap();
        let mut tasks = Tasks::new();
        tasks.spawn(async {
            (
                "reader:main".to_owned(),
                Err(boom(
                    "cannot connect to postgres://u:tok-SECRET-123@src/app",
                )),
            )
        });
        let err = finish_masked(
            tasks,
            CancellationToken::new(),
            CancellationToken::new(),
            &config.interpolated,
        )
        .await
        .unwrap_err()
        .to_string();
        assert!(!err.contains("SECRET"), "{err}");
        assert_eq!(err, "cannot connect to postgres://u:${PW}@src/app");
    }

    #[test]
    fn worker_config_from_pipeline() {
        let pipeline = PipelineConfig {
            id: "hook".into(),
            source: "orders_db".into(),
            sink: crate::config::SinkConfig {
                kind: "stdout".into(),
                config: serde_json::Value::Null,
                delivery: DeliveryGuarantee::AtMostOnce,
            },
            on_failure: OnFailureConfig {
                exhausted: ExhaustedConfig::Skip,
                discard: DiscardConfig::Old,
                ..OnFailureConfig::default()
            },
            backlog: Default::default(),
            initial_snapshot: false,
            tables: Default::default(),
            ops: None,
            filter: None,
            columns: Vec::new(),
            route: Default::default(),
            enrich: Vec::new(),
            functions: Vec::new(),
            on_transform_error: Default::default(),
            python: None,
            replay: Default::default(),
            written: None,
            interpolated: Default::default(),
        };
        let transform = Arc::new(Transform::identity());
        let config = worker_config(&pipeline, Arc::clone(&transform), 3, 7);
        assert_eq!(config.pipeline, "hook");
        assert_eq!(config.source, Some(SourceId::from("orders_db")));
        assert_eq!(config.group, ConsumerGroup("hook".into()));
        let walle_worker::Assignment::Static { partitions, lease } = &config.assignment else {
            panic!(
                "single mode builds a static assignment: {:?}",
                config.assignment
            );
        };
        assert_eq!(lease.epoch, 7);
        assert_eq!(partitions, &vec![0, 1, 2]);
        assert_eq!(config.delivery, DeliveryGuarantee::AtMostOnce);
        assert_eq!(config.failure, FailurePolicy::from(&pipeline.on_failure));
        assert_eq!(config.failure.exhausted, walle_worker::Exhausted::Skip);
        assert_eq!(config.failure.discard, walle_worker::Discard::Old);
        assert!(Arc::ptr_eq(&config.transform, &transform));
    }

    #[tokio::test]
    async fn single_epoch_exceeds_recorded_epochs() {
        let ok = |recorded: u64| async move { Ok::<u64, ()>(recorded) };
        // The clock wins when it is ahead of everything recorded.
        assert_eq!(single_epoch(1_000, ok(5)).await, Ok(1_000));
        assert_eq!(single_epoch(1_000, ok(0)).await, Ok(1_000));
        // A recorded epoch at or past the clock (a distributed run, a clock set back) wins.
        assert_eq!(single_epoch(1_000, ok(1_000)).await, Ok(1_001));
        assert_eq!(single_epoch(1_000, ok(9_999)).await, Ok(10_000));
        assert_eq!(single_epoch(1_000, ok(u64::MAX)).await, Ok(u64::MAX));
        // The query's error is the caller's.
        assert_eq!(
            single_epoch(1, async { Err::<u64, _>("down") }).await,
            Err("down")
        );
    }

    fn blocker() -> ModeBlocker {
        ModeBlocker {
            instance: uuid::Uuid::from_u128(7),
            hostname: "other".into(),
            mode: ClusterMode::Single,
        }
    }

    #[tokio::test(start_paused = true)]
    async fn mode_guard_retries_until_the_blocker_is_gone() {
        let calls = std::sync::atomic::AtomicUsize::new(0);
        let admitted = admit_mode(
            ClusterMode::Distributed,
            || async {
                let n = calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                Ok::<_, InstanceError>((n < 3).then(blocker))
            },
            Duration::from_secs(35),
            Duration::from_secs(1),
            &CancellationToken::new(),
        )
        .await
        .unwrap();
        assert!(admitted);
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 4);
    }

    #[tokio::test(start_paused = true)]
    async fn mode_guard_fails_naming_the_blocker_after_the_wait() {
        let started = tokio::time::Instant::now();
        let err = admit_mode(
            ClusterMode::Distributed,
            || async { Ok::<_, InstanceError>(Some(blocker())) },
            Duration::from_secs(35),
            Duration::from_secs(1),
            &CancellationToken::new(),
        )
        .await
        .unwrap_err();
        assert!(started.elapsed() >= Duration::from_secs(35));
        let message = err.to_string();
        assert!(
            message.contains("distributed") && message.contains("single"),
            "{message}"
        );
        assert!(message.contains("other"), "{message}");
        assert!(message.contains("single to distributed"), "{message}");
        assert!(matches!(
            err,
            RunError::ClusterModeConflict {
                ours: ClusterMode::Distributed,
                theirs: ClusterMode::Single,
                ..
            }
        ));
    }

    #[tokio::test(start_paused = true)]
    async fn mode_guard_stops_waiting_on_shutdown() {
        let shutdown = CancellationToken::new();
        shutdown.cancel();
        let admitted = admit_mode(
            ClusterMode::Single,
            || async { Ok::<_, InstanceError>(Some(blocker())) },
            Duration::from_secs(35),
            Duration::from_secs(1),
            &shutdown,
        )
        .await
        .unwrap();
        assert!(!admitted);
    }

    #[tokio::test]
    async fn pool_error_names_its_purpose() {
        let mut config = Config::parse_with_env(
            "system_db: postgres://sys\npipelines: []\nsources: []\n",
            |_| None,
        )
        .unwrap();
        config.system_db = "not a url".into();
        for purpose in ["api", "pipeline controls"] {
            let error = lazy_pool(&config, 1, purpose).unwrap_err();
            assert!(
                matches!(error, RunError::SystemDbPool { purpose: p, .. } if p == purpose),
                "{error}"
            );
            assert!(
                error
                    .to_string()
                    .starts_with(&format!("system DB pool for the {purpose}: ")),
                "{error}"
            );
        }
    }

    /// Two pipelines on one source, each with an enrichment named `customer`: one enricher for
    /// the process, specs on one DSN (so one pool), names scoped by pipeline, and each pipeline's
    /// lookups reach its own enrichment.
    #[tokio::test]
    async fn enricher_shared_per_process() {
        let yaml = "
system_db: postgres://sys
sources:
  - { id: main, kind: postgres, connection: 'postgres://r@src:5432/app', publication: pub }
pipelines:
  - id: orders
    source: main
    sink: { kind: stdout }
    enrich:
      - { name: customer, tables: [public.orders], query: \"SELECT 1 AS id\", key: id, join_on: after.c }
  - id: invoices
    source: main
    sink: { kind: stdout }
    enrich:
      - { name: customer, tables: [public.invoices], query: \"SELECT 2 AS id\", key: id, join_on: after.c, max_connections: 2 }
      - { name: plan, tables: [public.invoices], query: \"SELECT 3 AS id\", key: id, join_on: after.p, dsn: 'postgres://r@replica:5432/app' }
";
        let config = Config::parse_with_env(yaml, |_| None).unwrap();
        let slots = enrich_slots(&config);
        let shown: Vec<(String, String, &str)> = slots
            .iter()
            .map(|s| (s.path(), s.spec.name.clone(), s.spec.dsn.as_str()))
            .collect();
        assert_eq!(
            shown,
            [
                (
                    "pipelines[0].enrich[0]".to_owned(),
                    "orders/customer".to_owned(),
                    "postgres://r@src:5432/app"
                ),
                (
                    "pipelines[1].enrich[0]".to_owned(),
                    "invoices/customer".to_owned(),
                    "postgres://r@src:5432/app"
                ),
                (
                    "pipelines[1].enrich[1]".to_owned(),
                    "invoices/plan".to_owned(),
                    "postgres://r@replica:5432/app"
                ),
            ]
        );
        let dsns: BTreeSet<&str> = slots.iter().map(|s| s.spec.dsn.as_str()).collect();
        assert_eq!(dsns.len(), 2, "two pools: the source and the replica");
        assert_eq!(slots[1].spec.max_connections, 2);

        let inner = Arc::new(Recording::default());
        let orders = PipelineEnricher::of(&config.pipelines[0], Arc::clone(&inner) as _);
        let invoices = PipelineEnricher::of(&config.pipelines[1], Arc::clone(&inner) as _);
        orders.lookup("customer", &[]).await.unwrap();
        invoices.lookup("customer", &[]).await.unwrap();
        invoices.lookup("plan", &[]).await.unwrap();
        assert_eq!(
            *inner.0.lock().unwrap(),
            ["orders/customer", "invoices/customer", "invoices/plan"]
        );
    }

    /// Records the names it is asked to look up.
    #[derive(Default)]
    struct Recording(std::sync::Mutex<Vec<String>>);

    #[async_trait::async_trait]
    impl Enricher for Recording {
        async fn lookup(
            &self,
            name: &str,
            _: &[String],
        ) -> Result<HashMap<String, serde_json::Value>, EnrichError> {
            self.0.lock().unwrap().push(name.to_owned());
            Ok(HashMap::new())
        }
    }

    /// Answers each `prepare_each` with the next of `rounds`, then with the last one.
    struct ScriptedPrepare(std::sync::Mutex<Vec<Prepared>>);

    #[async_trait::async_trait]
    impl PrepareEnrichments for ScriptedPrepare {
        async fn prepare_each(&self, _: Duration) -> Prepared {
            let mut rounds = self.0.lock().unwrap();
            if rounds.len() > 1 {
                rounds.remove(0)
            } else {
                rounds[0].clone()
            }
        }
    }

    const ENRICHED: &str = "
system_db: postgres://sys
sources:
  - { id: main, kind: postgres, connection: 'postgres://r@src:5432/app', publication: pub }
pipelines:
  - id: p1
    source: main
    sink: { kind: stdout }
    enrich:
      - { name: plan, tables: [public.orders], query: \"SELECT 1 AS id\", key: id, join_on: after.p }
      - { name: customer, tables: [public.orders], query: \"SELECT id FROM c WHERE id = ANY($1::int8[]) AND t = '${TENANT}'\", key: id, join_on: after.c }
";

    fn enriched_config() -> Config {
        Config::parse_with_env(ENRICHED, |name| {
            (name == "TENANT").then(|| "tenant_word".to_owned())
        })
        .unwrap()
    }

    fn unreachable(name: &str) -> (String, Result<(), EnrichStartError>) {
        (
            name.to_owned(),
            Err(EnrichStartError::Unreachable {
                enrichment: name.to_owned(),
                message: "Connection refused".into(),
            }),
        )
    }

    /// An invalid enrichment query stops the start, naming `pipelines[i].enrich[j]`, and the
    /// error quotes no interpolated value.
    #[tokio::test]
    async fn invalid_enrich_query_stops_startup() {
        let config = enriched_config();
        let slots = enrich_slots(&config);
        let prepare = Arc::new(ScriptedPrepare(std::sync::Mutex::new(vec![vec![
            ("p1/plan".to_owned(), Ok(())),
            (
                "p1/customer".to_owned(),
                Err(EnrichStartError::Invalid {
                    enrichment: "p1/customer".into(),
                    message: "syntax error at or near \"tenant_word\"".into(),
                }),
            ),
        ]])));
        let capture = walle_telemetry::testing::MetricsCapture::new();
        let Err(err) = start_enrichment(
            &config,
            &slots,
            prepare,
            &Readiness::new(),
            WorkerMetrics::new(&capture.meter()),
            &CancellationToken::new(),
        )
        .await
        else {
            panic!("an invalid query must stop the start");
        };
        let err = err.to_string();
        assert!(
            err.starts_with("pipeline p1: pipelines[0].enrich[1] (customer): invalid query: "),
            "{err}"
        );
        assert!(!err.contains("tenant_word"), "{err}");
        assert!(err.contains("${TENANT}"), "{err}");
    }

    /// An unreachable enrichment database does not stop the start: the enrichment is not ready
    /// (in `/readyz` and `walle.enrich.ready`) until a background retry prepares it.
    #[tokio::test(start_paused = true)]
    async fn unreachable_enrich_db_starts_and_reports_not_ready() {
        let config = enriched_config();
        let slots = enrich_slots(&config);
        let prepare = Arc::new(ScriptedPrepare(std::sync::Mutex::new(vec![
            vec![("p1/plan".to_owned(), Ok(())), unreachable("p1/customer")],
            vec![("p1/plan".to_owned(), Ok(())), unreachable("p1/customer")],
            vec![
                ("p1/plan".to_owned(), Ok(())),
                ("p1/customer".to_owned(), Ok(())),
            ],
        ])));
        let capture = walle_telemetry::testing::MetricsCapture::new();
        let readiness = Readiness::new();
        let retry = start_enrichment(
            &config,
            &slots,
            Arc::clone(&prepare) as _,
            &readiness,
            WorkerMetrics::new(&capture.meter()),
            &CancellationToken::new(),
        )
        .await
        .unwrap()
        .expect("an unprepared enrichment is retried");
        readiness.set_started();
        let report = readiness.report();
        assert!(!report.ready);
        let component = |name: &str| {
            report
                .components
                .iter()
                .find(|c| c.name == name)
                .map(|c| c.ready)
        };
        assert_eq!(component("enrich:p1/customer"), Some(false));
        assert_eq!(component("enrich:p1/plan"), Some(true));
        let gauge = |snapshot: &walle_telemetry::testing::Snapshot, name: &str| {
            snapshot.gauge(
                "walle.enrich.ready",
                &[("pipeline", "p1"), ("enrichment", name)],
            )
        };
        let snapshot = capture.collect().await;
        assert_eq!(gauge(&snapshot, "customer"), Some(0.0));
        assert_eq!(gauge(&snapshot, "plan"), Some(1.0));

        // The retry prepares it (the second retry succeeds), then ends.
        let stop = CancellationToken::new();
        tokio::time::timeout(Duration::from_secs(60), retry.run(stop))
            .await
            .expect("the retry ends once every query is prepared");
        assert!(readiness.report().ready);
        let snapshot = capture.collect().await;
        assert_eq!(gauge(&snapshot, "customer"), Some(1.0));
        assert!(prepare.0.lock().unwrap().len() == 1, "all rounds used");
    }

    /// Never answers.
    struct SilentPrepare;

    #[async_trait::async_trait]
    impl PrepareEnrichments for SilentPrepare {
        async fn prepare_each(&self, _: Duration) -> Prepared {
            std::future::pending().await
        }
    }

    /// Answers every lookup with a query error that quotes `${TENANT}`'s value.
    struct QuotingEnricher;

    #[async_trait::async_trait]
    impl Enricher for QuotingEnricher {
        async fn lookup(
            &self,
            _: &str,
            _: &[String],
        ) -> Result<HashMap<String, serde_json::Value>, EnrichError> {
            Err(EnrichError {
                kind: walle_core::EnrichErrorKind::Query,
                message: "syntax error at or near \"tenant_word\"".into(),
            })
        }
    }

    /// R12: a prepare that never returns holds the start for at most the limit (then every
    /// enrichment is unreachable and retried), and not at all once shutdown has fired.
    #[tokio::test(start_paused = true)]
    async fn silent_enrich_db_does_not_hold_the_start() {
        let config = enriched_config();
        let slots = enrich_slots(&config);
        let capture = walle_telemetry::testing::MetricsCapture::new();
        let readiness = Readiness::new();
        let started = tokio::time::Instant::now();
        let retry = start_enrichment(
            &config,
            &slots,
            Arc::new(SilentPrepare),
            &readiness,
            WorkerMetrics::new(&capture.meter()),
            &CancellationToken::new(),
        )
        .await
        .unwrap()
        .expect("unprepared enrichments are retried");
        assert!(
            started.elapsed() <= ENRICH_START_LIMIT + Duration::from_millis(100),
            "{:?}",
            started.elapsed()
        );
        readiness.set_started();
        assert!(!readiness.report().ready);
        // The retry's attempt never returns either: the stop still ends it at once.
        let stop = CancellationToken::new();
        let task = tokio::spawn(retry.run(stop.clone()));
        tokio::time::sleep(Duration::from_secs(5)).await;
        assert!(!task.is_finished());
        let stopping = tokio::time::Instant::now();
        stop.cancel();
        task.await.unwrap();
        assert_eq!(stopping.elapsed(), Duration::ZERO);

        // Shutdown fired: no wait at all.
        let shutdown = CancellationToken::new();
        shutdown.cancel();
        let started = tokio::time::Instant::now();
        start_enrichment(
            &config,
            &slots,
            Arc::new(SilentPrepare),
            &Readiness::new(),
            WorkerMetrics::new(&capture.meter()),
            &shutdown,
        )
        .await
        .unwrap();
        assert_eq!(started.elapsed(), Duration::ZERO);
    }

    /// A start cut short by shutdown leaves every enrichment unprepared, but logs no
    /// "cannot reach" WARN: the database was never asked. Without shutdown it does WARN.
    #[tokio::test(start_paused = true)]
    async fn shutdown_during_the_start_logs_no_unreachable_warn() {
        let config = enriched_config();
        let slots = enrich_slots(&config);
        let capture = walle_telemetry::testing::MetricsCapture::new();
        let start = async |shutdown: &CancellationToken| {
            let logs = walle_testkit::logs::Capture::start();
            let retry = start_enrichment(
                &config,
                &slots,
                Arc::new(SilentPrepare),
                &Readiness::new(),
                WorkerMetrics::new(&capture.meter()),
                shutdown,
            )
            .await
            .unwrap();
            assert!(retry.is_some(), "unprepared enrichments are retried");
            logs.text()
        };

        let shutdown = CancellationToken::new();
        shutdown.cancel();
        let logged = start(&shutdown).await;
        assert!(
            !logged.contains("cannot reach the enrichment database"),
            "{logged}"
        );

        let logged = start(&CancellationToken::new()).await;
        assert_eq!(
            logged
                .matches("cannot reach the enrichment database")
                .count(),
            2,
            "{logged}"
        );
    }

    /// A lookup error quoting a token of a value interpolated into the query never reaches the
    /// worker (so neither `last_error` nor its WARN).
    #[tokio::test]
    async fn lookup_errors_never_quote_an_interpolated_value() {
        let config = enriched_config();
        let enricher = PipelineEnricher::of(&config.pipelines[0], Arc::new(QuotingEnricher));
        let err = enricher.lookup("customer", &[]).await.unwrap_err();
        assert!(!err.message.contains("tenant_word"), "{}", err.message);
        assert!(err.message.contains("${TENANT}"), "{}", err.message);
        assert_eq!(err.kind, walle_core::EnrichErrorKind::Query);
    }

    /// The retry stops with the process.
    #[tokio::test(start_paused = true)]
    async fn enrich_retry_stops_on_stop() {
        let config = enriched_config();
        let slots = enrich_slots(&config);
        let prepare = Arc::new(ScriptedPrepare(std::sync::Mutex::new(vec![vec![
            unreachable("p1/plan"),
            unreachable("p1/customer"),
        ]])));
        let capture = walle_telemetry::testing::MetricsCapture::new();
        let retry = start_enrichment(
            &config,
            &slots,
            prepare,
            &Readiness::new(),
            WorkerMetrics::new(&capture.meter()),
            &CancellationToken::new(),
        )
        .await
        .unwrap()
        .expect("retried");
        let stop = CancellationToken::new();
        let task = tokio::spawn(retry.run(stop.clone()));
        tokio::time::sleep(Duration::from_secs(120)).await;
        assert!(!task.is_finished());
        stop.cancel();
        task.await.unwrap();
    }

    #[test]
    fn transform_compiles_for_the_worker() {
        let registry = default_sink_registry();
        let mut p = pipeline(
            "stdout",
            serde_json::Value::Null,
            DeliveryGuarantee::AtLeastOnce,
        );
        assert!(build_transform(&registry, &p).unwrap().is_identity());
        p.filter = Some("op != 'delete'".into());
        assert!(!build_transform(&registry, &p).unwrap().is_identity());
        p.filter = Some("op ==".into());
        let err = build_transform(&registry, &p).unwrap_err().to_string();
        assert!(err.starts_with("pipeline p1: filter: `op ==`"), "{err}");
    }

    #[test]
    fn route_reading_rows_is_detected() {
        let registry = default_sink_registry();
        let mut p = pipeline(
            "webhook",
            serde_json::json!({ "url": "http://x" }),
            DeliveryGuarantee::AtLeastOnce,
        );
        p.route.insert("path".into(), "'/' + table".into());
        assert!(
            !build_transform(&registry, &p)
                .unwrap()
                .route_may_split_keys()
        );
        p.route
            .insert("path".into(), "'/' + string(after.region)".into());
        assert!(
            build_transform(&registry, &p)
                .unwrap()
                .route_may_split_keys()
        );
        p.route.insert("path".into(), "'/' + op".into());
        assert!(
            build_transform(&registry, &p)
                .unwrap()
                .route_may_split_keys()
        );
        p.route.insert("path".into(), "'/' + string(key.id)".into());
        assert!(
            !build_transform(&registry, &p)
                .unwrap()
                .route_may_split_keys()
        );
    }

    /// The log text `build_transform` emits for `p`.
    fn warnings_of(p: &PipelineConfig) -> String {
        walle_testkit::logs::capture(|| {
            build_transform(&default_sink_registry(), p).unwrap();
        })
    }

    #[test]
    fn rekey_warns() {
        let mut p = pipeline(
            "kafka",
            serde_json::json!({ "brokers": "localhost:9092", "topic": "cdc" }),
            DeliveryGuarantee::AtLeastOnce,
        );
        assert!(!warnings_of(&p).contains("re-keys records"));
        p.route
            .insert("key".into(), "string(after.customer_id)".into());
        let out = warnings_of(&p);
        assert_eq!(out.matches("re-keys records").count(), 1, "{out}");
        assert!(
            out.contains("order across source keys that share a new key is not guaranteed"),
            "{out}"
        );
        // It warns even when the expression reads only `key` (T3).
        p.route.insert("key".into(), "string(key.id)".into());
        let out = warnings_of(&p);
        assert_eq!(out.matches("re-keys records").count(), 1, "{out}");
        assert!(!out.contains("route depends on row values"), "{out}");
    }

    fn pipeline(
        kind: &str,
        config: serde_json::Value,
        delivery: DeliveryGuarantee,
    ) -> PipelineConfig {
        PipelineConfig {
            id: "p1".into(),
            source: "main".into(),
            sink: crate::config::SinkConfig {
                kind: kind.into(),
                config,
                delivery,
            },
            on_failure: OnFailureConfig::default(),
            backlog: Default::default(),
            initial_snapshot: false,
            tables: Default::default(),
            ops: None,
            filter: None,
            columns: Vec::new(),
            route: Default::default(),
            enrich: Vec::new(),
            functions: Vec::new(),
            on_transform_error: Default::default(),
            python: None,
            replay: Default::default(),
            written: None,
            interpolated: Default::default(),
        }
    }

    #[test]
    fn plain_pipelines_get_a_plain_sink() {
        let registry = default_sink_registry();
        for delivery in [
            DeliveryGuarantee::AtMostOnce,
            DeliveryGuarantee::AtLeastOnce,
        ] {
            let built = build_sink(
                &registry,
                &pipeline("stdout", serde_json::Value::Null, delivery),
            );
            assert!(
                matches!(built, Ok(PipelineSink::Plain(_, true))),
                "{delivery}: stdout reports per-message outcomes"
            );
        }
    }

    #[test]
    #[cfg(feature = "kafka")]
    fn exactly_once_pipeline_gets_a_transactional_sink() {
        let registry = default_sink_registry();
        let config = serde_json::json!({ "brokers": "127.0.0.1:1", "topic": "t" });
        let built = build_sink(
            &registry,
            &pipeline("kafka", config.clone(), DeliveryGuarantee::ExactlyOnce),
        );
        match built {
            Ok(PipelineSink::Transactional(sink)) => assert_eq!(sink.kind(), "kafka"),
            Ok(PipelineSink::Plain(..)) => panic!("exactly_once got a plain sink"),
            Err(e) => panic!("{e}"),
        }
        let built = build_sink(
            &registry,
            &pipeline("kafka", config, DeliveryGuarantee::AtLeastOnce),
        );
        assert!(matches!(built, Ok(PipelineSink::Plain(_, true))));
    }

    /// A sink that does not build on a value interpolated into its config: the error shows the
    /// `${NAME}` reference, never the value (a webhook URL often carries a token).
    #[test]
    fn build_error_never_quotes_an_interpolated_value() {
        let yaml = "
system_db: postgres://sys
sources:
  - { id: main, kind: postgres, connection: postgres://src, publication: pub }
pipelines:
  - id: p1
    source: main
    sink: { kind: webhook, config: { url: \"http://[bad${TOKEN}\" } }
";
        let config = Config::parse_with_env(yaml, |name| {
            (name == "TOKEN").then(|| "tok-SECRET-123".to_owned())
        })
        .unwrap();
        let Err(err) = build_sink(&default_sink_registry(), &config.pipelines[0]) else {
            panic!("expected a build error");
        };
        let err = err.to_string();
        assert!(!err.contains("SECRET"), "{err}");
        assert!(err.contains("${TOKEN}"), "{err}");
    }

    #[test]
    fn exactly_once_build_error_names_the_pipeline() {
        let registry = default_sink_registry();
        let built = build_sink(
            &registry,
            &pipeline(
                "stdout",
                serde_json::Value::Null,
                DeliveryGuarantee::ExactlyOnce,
            ),
        );
        match built {
            Err(e @ RunError::Sink { .. }) => assert_eq!(
                e.to_string(),
                "pipeline p1: cannot build sink: sink stdout does not support exactly_once"
            ),
            Err(e) => panic!("unexpected error {e}"),
            Ok(_) => panic!("stdout built for exactly_once"),
        }
    }

    #[test]
    fn initial_snapshots_from_source_and_pipelines() {
        let config = Config::parse_with_env(
            "
system_db: postgres://sys
sources:
  - { id: a, kind: postgres, connection: postgres://x, publication: pub, initial_snapshot: true }
  - { id: b, kind: postgres, connection: postgres://x, publication: pub }
pipelines:
  - { id: pa, source: a, sink: { kind: stdout } }
  - { id: pb1, source: b, initial_snapshot: true, sink: { kind: stdout } }
  - { id: pb2, source: b, sink: { kind: stdout } }
",
            |_| None,
        )
        .unwrap();
        assert_eq!(
            initial_snapshots(&config, "a"),
            vec![InitialSnapshot {
                key: "source".into(),
                pipelines: None
            }]
        );
        assert_eq!(
            initial_snapshots(&config, "b"),
            vec![InitialSnapshot {
                key: "pipeline:pb1".into(),
                pipelines: Some(vec!["pb1".into()])
            }]
        );
    }

    #[tokio::test]
    async fn failing_task_cancels_siblings_and_is_returned() {
        let shutdown = CancellationToken::new();
        let stop = shutdown.child_token();
        let mut tasks = Tasks::new();
        let sibling_stop = stop.clone();
        let (seen_tx, seen_rx) = tokio::sync::oneshot::channel();
        tasks.spawn(async move {
            sibling_stop.cancelled().await;
            let _ = seen_tx.send(());
            ("sibling".to_owned(), Ok(()))
        });
        tasks.spawn(async { ("bad".to_owned(), Err(boom("boom"))) });

        let result = finish(tasks, stop.clone(), shutdown.clone()).await;
        assert!(matches!(result, Err(RunError::Config(m)) if m == "boom"));
        assert!(stop.is_cancelled());
        assert!(!shutdown.is_cancelled());
        seen_rx.await.expect("sibling observed cancellation");
    }

    #[tokio::test]
    async fn shutdown_returns_ok() {
        let shutdown = CancellationToken::new();
        let stop = shutdown.child_token();
        let mut tasks = Tasks::new();
        for name in ["a", "b"] {
            let stop = stop.clone();
            tasks.spawn(async move {
                stop.cancelled().await;
                (name.to_owned(), Ok(()))
            });
        }
        shutdown.cancel();
        finish(tasks, stop, shutdown).await.unwrap();
    }

    #[tokio::test]
    async fn first_error_wins() {
        let shutdown = CancellationToken::new();
        let stop = shutdown.child_token();
        let mut tasks = Tasks::new();
        tasks.spawn(async { ("first".to_owned(), Err(boom("first"))) });
        let second_stop = stop.clone();
        tasks.spawn(async move {
            second_stop.cancelled().await;
            ("second".to_owned(), Err(boom("second")))
        });
        let result = finish(tasks, stop, shutdown).await;
        assert!(matches!(result, Err(RunError::Config(m)) if m == "first"));
    }

    #[tokio::test]
    #[ignore = "needs Docker"]
    async fn run_with_api_role_only_serves_me() {
        let pg = walle_testkit::pg::PgContainer::start().await;
        pg.create_db("sys").await;
        let config = Config::parse_with_env(
            &format!(
                "system_db: \"{}\"
api: {{ listen: \"127.0.0.1:0\" }}
log: {{ partitions: 2 }}
sources:
  - {{ id: s, kind: postgres, connection: 'postgres://r@127.0.0.1:1/app', publication: p }}
pipelines:
  - {{ id: p1, source: s, sink: {{ kind: webhook, config: {{ url: 'http://127.0.0.1:1/' }} }} }}
",
                pg.url("sys")
            ),
            |_| None,
        )
        .unwrap();
        let bound = walle_api::server::bind(config.api.as_ref().unwrap().listen)
            .await
            .unwrap();
        let url = format!("http://{}/api/v1/me", bound.addr());
        let telemetry = Telemetry::start(None).await.unwrap();
        let shutdown = CancellationToken::new();
        let readiness = Readiness::new();
        let running = {
            let (shutdown, readiness) = (shutdown.clone(), readiness.clone());
            tokio::spawn(async move {
                let roles = BTreeSet::from([Role::Api]);
                run(config, roles, Some(bound), shutdown, &telemetry, &readiness).await
            })
        };
        // The listener is bound already; it serves once the system DB is prepared.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
        let response = loop {
            match reqwest::get(&url).await {
                Ok(response) => break response,
                Err(_) if tokio::time::Instant::now() < deadline => {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
                Err(e) => panic!("api never answered: {e}"),
            }
        };
        assert_eq!(response.status(), 200);
        assert!(response.text().await.unwrap().contains("subject"));
        assert!(readiness.report().ready);

        // The api-only process heartbeats too, and lists itself with its own digest.
        let instances_url = url.replace("/me", "/instances");
        let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
        let listed = loop {
            let listed: serde_json::Value = reqwest::get(&instances_url)
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            if listed.as_array().is_some_and(|a| !a.is_empty()) {
                break listed;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "no heartbeat: {listed}"
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        };
        assert_eq!(listed.as_array().unwrap().len(), 1, "{listed}");
        assert_eq!(listed[0]["roles"], serde_json::json!(["api"]), "{listed}");
        assert_eq!(listed[0]["config_matches"], true, "{listed}");
        assert_eq!(listed[0]["stale"], false, "{listed}");

        // Status comes from the system DB alone: the source is never connected to.
        let pipeline: serde_json::Value = reqwest::get(url.replace("/me", "/pipelines/p1"))
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(pipeline["state"], "stopped", "{pipeline}");
        assert_eq!(pipeline["lag"]["changes"], 0, "{pipeline}");
        assert_eq!(
            pipeline["lag"]["partitions"].as_array().map(Vec::len),
            Some(2),
            "{pipeline}"
        );
        assert_eq!(pipeline["parked"]["dead"]["messages"], 0, "{pipeline}");
        let source = reqwest::get(url.replace("/me", "/sources/s"))
            .await
            .unwrap();
        assert_eq!(source.status(), 200);

        shutdown.cancel();
        tokio::time::timeout(Duration::from_secs(10), running)
            .await
            .expect("run stops")
            .unwrap()
            .unwrap();
        assert!(reqwest::get(&url).await.is_err(), "the listener is closed");
        let mut conn = <sqlx::PgConnection as sqlx::Connection>::connect(&pg.url("sys"))
            .await
            .unwrap();
        let rows: i64 = sqlx::query_scalar("SELECT count(*) FROM walle.instances")
            .fetch_one(&mut conn)
            .await
            .unwrap();
        assert_eq!(rows, 0, "a clean stop removes the row");
    }

    /// Nothing to read, deliver or serve (`api` role, no `api` section) still heartbeats.
    #[tokio::test]
    #[ignore = "needs Docker"]
    async fn run_without_readers_workers_or_api_heartbeats() {
        let pg = walle_testkit::pg::PgContainer::start().await;
        pg.create_db("sys").await;
        let config =
            Config::parse_with_env(&format!("system_db: \"{}\"\n", pg.url("sys")), |_| None)
                .unwrap();
        let telemetry = Telemetry::start(None).await.unwrap();
        let shutdown = CancellationToken::new();
        let readiness = Readiness::new();
        let running = {
            let (shutdown, readiness) = (shutdown.clone(), readiness.clone());
            tokio::spawn(async move {
                let roles = BTreeSet::from([Role::Api]);
                run(config, roles, None, shutdown, &telemetry, &readiness).await
            })
        };
        let mut conn = <sqlx::PgConnection as sqlx::Connection>::connect(&pg.url("sys"))
            .await
            .unwrap();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
        let roles: Vec<String> = loop {
            // The table appears once `run` has migrated the system DB.
            let roles: Result<Option<Vec<String>>, _> =
                sqlx::query_scalar("SELECT roles FROM walle.instances")
                    .fetch_optional(&mut conn)
                    .await;
            if let Ok(Some(roles)) = roles {
                break roles;
            }
            assert!(!running.is_finished(), "run exited early");
            assert!(tokio::time::Instant::now() < deadline, "no heartbeat");
            tokio::time::sleep(Duration::from_millis(100)).await;
        };
        assert_eq!(roles, ["api"]);
        assert!(readiness.report().ready);
        shutdown.cancel();
        tokio::time::timeout(Duration::from_secs(10), running)
            .await
            .expect("run stops")
            .unwrap()
            .unwrap();
        let rows: i64 = sqlx::query_scalar("SELECT count(*) FROM walle.instances")
            .fetch_one(&mut conn)
            .await
            .unwrap();
        assert_eq!(rows, 0, "a clean stop removes the row");
    }

    #[tokio::test]
    async fn janitor_ending_early_fails_the_run() {
        // A panic.
        let shutdown = CancellationToken::new();
        let stop = shutdown.child_token();
        let mut tasks = Tasks::new();
        tasks.spawn(supervised_janitor(tokio::spawn(async {
            panic!("janitor bug");
        })));
        let sibling = stop.clone();
        tasks.spawn(async move {
            sibling.cancelled().await;
            ("reader:main".to_owned(), Ok(()))
        });
        let result = finish(tasks, stop.clone(), shutdown).await;
        match result {
            Err(e @ RunError::Panicked { .. }) => assert_eq!(e.to_string(), "log janitor panicked"),
            other => panic!("expected Panicked, got {other:?}"),
        }
        assert!(stop.is_cancelled(), "the readers stop");

        // A return before shutdown.
        let shutdown = CancellationToken::new();
        let stop = shutdown.child_token();
        let mut tasks = Tasks::new();
        tasks.spawn(supervised_janitor(tokio::spawn(async {})));
        let result = finish(tasks, stop, shutdown).await;
        match result {
            Err(e @ RunError::Exited { .. }) => {
                assert_eq!(e.to_string(), "log janitor exited unexpectedly");
            }
            other => panic!("expected Exited, got {other:?}"),
        }

        // A return after shutdown is a clean stop.
        let shutdown = CancellationToken::new();
        let stop = shutdown.child_token();
        let mut tasks = Tasks::new();
        let janitor_stop = stop.clone();
        tasks.spawn(supervised_janitor(tokio::spawn(async move {
            janitor_stop.cancelled().await;
        })));
        shutdown.cancel();
        finish(tasks, stop, shutdown).await.unwrap();
    }

    #[tokio::test]
    async fn unrequested_clean_exit_is_an_error_naming_the_task() {
        let shutdown = CancellationToken::new();
        let stop = shutdown.child_token();
        let mut tasks = Tasks::new();
        tasks.spawn(async { ("reader:main".to_owned(), Ok(())) });
        let result = finish(tasks, stop.clone(), shutdown).await;
        match result {
            Err(e @ RunError::Exited { .. }) => assert!(e.to_string().contains("reader:main")),
            other => panic!("expected Exited, got {other:?}"),
        }
        assert!(stop.is_cancelled());
    }

    fn distributed_config() -> Config {
        Config::parse_with_env(
            "
system_db: postgres://sys
log: { partitions: 3 }
sources:
  - { id: main, kind: postgres, connection: 'postgres://src/app', publication: pub }
  - { id: other, kind: postgres, connection: 'postgres://src/b', publication: pub, takeover_terminate: false }
pipelines:
  - { id: orders, source: main, sink: { kind: stdout } }
  - { id: audit, source: other, sink: { kind: stdout } }
cluster: { mode: distributed, lease_ttl: 20s, renew_interval: 5s, safety_margin: 3s }
shutdown_timeout: 30s
",
            |_| None,
        )
        .unwrap()
    }

    /// `takeover_terminate` sets the terminate policy and the matching busy limit together,
    /// both from `lease_ttl`; without it neither is set.
    #[test]
    fn takeover_policy_and_busy_limit_come_from_one_place() {
        let config = distributed_config();
        let ttl = Duration::from_secs(20);
        assert_eq!(
            ReaderTakeover::of(&config.sources[0], ttl),
            ReaderTakeover {
                policy: Some(TakeoverPolicy {
                    terminate_after: ttl
                }),
                busy_limit: busy_limit(Some(ttl)),
            }
        );
        assert_eq!(busy_limit(Some(ttl)), Duration::from_secs(100));
        assert_eq!(
            ReaderTakeover::of(&config.sources[1], ttl),
            ReaderTakeover {
                policy: None,
                busy_limit: busy_limit(None),
            }
        );
    }

    #[test]
    fn scopes_follow_roles_sources_and_pipelines() {
        let config = distributed_config();
        let scopes = cluster_scopes(&config, true, true);
        let names: Vec<&str> = scopes.iter().map(|s| s.scope.as_str()).collect();
        assert_eq!(
            names,
            ["readers", "workers:orders", "workers:audit", "replays"]
        );
        assert_eq!(scopes[3].items, target_items(&config));
        assert_eq!(scopes[3].kind, ScopeKind::Replays);
        assert_eq!(scopes[0].items, ["main", "other"]);
        assert_eq!(scopes[0].kind, ScopeKind::Readers);
        assert_eq!(scopes[1].items, ["0", "1", "2"]);
        assert_eq!(
            scopes[1].kind,
            ScopeKind::Partitions {
                pipeline: "orders".into()
            }
        );
        // Each pipeline's digest is its own; the readers' covers the sources.
        assert_ne!(scopes[1].digest, scopes[2].digest);
        assert_eq!(scopes[0].digest, crate::describe::readers_digest(&config));
        let names = |r, w| -> Vec<String> {
            cluster_scopes(&config, r, w)
                .into_iter()
                .map(|s| s.scope)
                .collect()
        };
        assert_eq!(names(true, false), ["readers"]);
        assert_eq!(
            names(false, true),
            ["workers:orders", "workers:audit", "replays"]
        );
        assert!(names(false, false).is_empty());
    }

    #[test]
    fn coordinator_settings_from_the_cluster_block() {
        let settings = cluster_settings(&distributed_config());
        assert_eq!(
            settings,
            ClusterSettings {
                lease_ttl: Duration::from_secs(20),
                renew_interval: Duration::from_secs(5),
                safety_margin: Duration::from_secs(3),
                shutdown_timeout: Duration::from_secs(24),
            }
        );
    }

    #[test]
    fn coordinator_errors_are_logged_rate_limited() {
        let mut log = CoordinatorLog::default();
        let t0 = tokio::time::Instant::now();
        let failing = |n| CoordinatorStatus {
            renew_failures: n,
            last_error: Some("lease store: connection refused".into()),
            ..CoordinatorStatus::default()
        };
        assert_eq!(log.lines(&CoordinatorStatus::default(), t0), vec![]);
        let lines = log.lines(&failing(1), t0);
        assert!(
            matches!(&lines[..], [CoordinatorLine::Warn(m)] if m.contains("1 failures") && m.contains("connection refused")),
            "{lines:?}"
        );
        assert_eq!(log.lines(&failing(5), t0 + Duration::from_secs(30)), vec![]);
        assert_eq!(
            log.lines(&failing(9), t0 + Duration::from_secs(60)).len(),
            1
        );
        let recovered = CoordinatorStatus {
            last_error: Some("lease store: connection refused".into()),
            ..CoordinatorStatus::default()
        };
        assert_eq!(
            log.lines(&recovered, t0 + Duration::from_secs(61)),
            vec![CoordinatorLine::Info(
                "cluster lease renewals recovered".into()
            )]
        );
        let lost = CoordinatorStatus {
            relinquished: 1,
            last_relinquish: Some(("partition:orders:1".into(), "the lease was lost".into())),
            ..recovered.clone()
        };
        let lines = log.lines(&lost, t0 + Duration::from_secs(62));
        assert!(
            matches!(&lines[..], [CoordinatorLine::Warn(m)] if m.contains("partition:orders:1") && m.contains("the lease was lost")),
            "{lines:?}"
        );
        assert_eq!(log.lines(&lost, t0 + Duration::from_secs(63)), vec![]);
    }

    /// `walle.reader.leader` is 1 on a leader (halted or not) and 0 on a standby, and
    /// `walle.cluster.partition.halted` counts a pipeline's halted partitions.
    #[tokio::test]
    async fn cluster_states_feed_leader_and_halted_gauges() {
        let capture = walle_telemetry::testing::MetricsCapture::new();
        let metrics = ClusterMetrics::new(&capture.meter());
        let readers = vec![
            (
                "leading".to_owned(),
                watch::channel(ReaderState::Leading { epoch: 3 }).1,
            ),
            ("standby".to_owned(), watch::channel(ReaderState::Standby).1),
            (
                "halted".to_owned(),
                watch::channel(ReaderState::Halted {
                    epoch: 3,
                    error: "boom".into(),
                })
                .1,
            ),
        ];
        let status = |halted: Option<&str>| PartitionStatus {
            epoch: 1,
            halted: halted.map(str::to_owned),
        };
        let partitions = vec![(
            "orders".to_owned(),
            watch::channel(BTreeMap::from([
                (0, status(None)),
                (1, status(Some("sink"))),
                (2, status(Some("sink"))),
            ]))
            .1,
        )];
        sample_states(&metrics, &readers, &partitions);
        let snapshot = capture.collect().await;
        let leader = |s: &str| snapshot.gauge("walle.reader.leader", &[("source", s)]);
        assert_eq!(leader("leading"), Some(1.0));
        assert_eq!(leader("halted"), Some(1.0));
        assert_eq!(leader("standby"), Some(0.0));
        assert_eq!(
            snapshot.gauge("walle.cluster.partition.halted", &[("pipeline", "orders")]),
            Some(2.0)
        );
    }

    /// A cluster whose coordinator is replaced by `join` (the real one is stopped).
    fn fake_cluster(join: JoinHandle<()>) -> Cluster {
        let (handle, real) = Coordinator::spawn(
            Arc::new(walle_testkit::MemoryLeases::new()),
            MemberId(uuid::Uuid::from_u128(1)),
            ClusterSettings::default(),
            Vec::new(),
            CancellationToken::new(),
        )
        .unwrap();
        real.abort();
        Cluster {
            handle,
            join: AbortOnDropHandle::new(join),
            settings: ClusterSettings::default(),
        }
    }

    #[tokio::test]
    async fn coordinator_panic_during_the_drain_is_reported() {
        let stop = CancellationToken::new();
        let drain = stop.clone();
        let cluster = fake_cluster(tokio::spawn(async move {
            drain.cancelled().await;
            // After `stop` was seen: the panic happens in the drain.
            tokio::time::sleep(Duration::from_millis(50)).await;
            panic!("the drain panicked");
        }));
        let janitor = CancellationToken::new();
        let task = tokio::spawn(supervised_cluster(cluster, stop.clone(), janitor.clone()));
        stop.cancel();
        let (name, result) = task.await.unwrap();
        assert_eq!(name, COORDINATOR);
        assert!(
            matches!(result, Err(RunError::Panicked { ref task }) if task == COORDINATOR),
            "{result:?}"
        );
        assert!(janitor.is_cancelled(), "the janitor stops anyway");
    }

    #[tokio::test]
    async fn coordinator_exiting_before_stop_fails_the_run() {
        let janitor = CancellationToken::new();
        let (_, result) = supervised_cluster(
            fake_cluster(tokio::spawn(async {})),
            CancellationToken::new(),
            janitor.clone(),
        )
        .await;
        assert!(matches!(result, Err(RunError::Exited { .. })), "{result:?}");
        assert!(janitor.is_cancelled());
    }

    /// Dropping the supervising future aborts the coordinator.
    #[tokio::test]
    async fn dropping_the_cluster_task_aborts_the_coordinator() {
        let (alive_tx, mut alive) = tokio::sync::mpsc::channel::<()>(1);
        let cluster = fake_cluster(tokio::spawn(async move {
            let _alive = alive_tx;
            std::future::pending::<()>().await;
        }));
        let task = tokio::spawn(supervised_cluster(
            cluster,
            CancellationToken::new(),
            CancellationToken::new(),
        ));
        tokio::task::yield_now().await;
        task.abort();
        let _ = task.await;
        // The coordinator task was aborted: its sender is gone.
        tokio::time::timeout(Duration::from_secs(2), alive.recv())
            .await
            .expect("the coordinator stops");
    }

    /// A `walle run` on a SQLite system DB in `dir`, with no sources or pipelines (no Docker),
    /// listening for the API on a free loopback port.
    fn sqlite_run_config(dir: &std::path::Path) -> Config {
        let yaml = format!(
            "system_db: \"sqlite://{}\"\nlog: {{ partitions: 2 }}\napi: {{ listen: \"127.0.0.1:0\" }}\n\
             sources: []\npipelines: []\n",
            dir.join("walle.db").display()
        );
        Config::parse_with_env(&yaml, |_| None).unwrap()
    }

    /// S6: the data-file lock is taken before the file is touched (before `migrate::prepare`),
    /// so a second process never creates or migrates it.
    #[tokio::test]
    async fn sqlite_run_refuses_a_held_lock_before_touching_the_file() {
        let dir = tempfile::tempdir().unwrap();
        let config = sqlite_run_config(dir.path());
        let url = walle_log_sqlite::SqliteUrl::parse(&config.system_db).unwrap();
        let held = walle_log_sqlite::DataFileLock::acquire(&url).unwrap();
        let telemetry = Telemetry::start(None).await.unwrap();
        let roles = BTreeSet::from([Role::Reader, Role::Worker]);
        let error = run(
            config,
            roles,
            None,
            CancellationToken::new(),
            &telemetry,
            &Readiness::new(),
        )
        .await
        .unwrap_err()
        .to_string();
        let db = url.path.display();
        assert_eq!(
            error,
            format!("another walle process is running on {db} (lock {db}.lock)")
        );
        assert!(!url.path.exists(), "the refused run created the file");
        drop(held);
    }

    /// The bytes of `path` and whether its `-wal` and `-shm` files exist.
    fn sqlite_on_disk(path: &std::path::Path) -> (Vec<u8>, bool, bool) {
        let with = |suffix: &str| {
            let mut p = path.as_os_str().to_owned();
            p.push(suffix);
            std::path::PathBuf::from(p).exists()
        };
        (std::fs::read(path).unwrap(), with("-wal"), with("-shm"))
    }

    /// `run` with every role on `config`, to its error.
    async fn run_error(config: Config) -> String {
        let telemetry = Telemetry::start(None).await.unwrap();
        let roles = BTreeSet::from([Role::Reader, Role::Worker, Role::Api]);
        let error = run(
            config,
            roles,
            None,
            CancellationToken::new(),
            &telemetry,
            &Readiness::new(),
        )
        .await
        .expect_err("the run is refused")
        .to_string();
        telemetry.shutdown().await;
        error
    }

    /// Review Focus 5 end to end: another application's SQLite file as `system_db` (auto
    /// migrations) is refused with the `Foreign` message, and left as it was: still a
    /// rollback-journal database, no `-wal` or `-shm`, the same bytes.
    #[tokio::test]
    async fn sqlite_run_refuses_a_foreign_file_and_writes_nothing() {
        use sqlx::Connection as _;
        let dir = tempfile::tempdir().unwrap();
        let config = sqlite_run_config(dir.path());
        let url = walle_log_sqlite::SqliteUrl::parse(&config.system_db).unwrap();
        let mut conn = sqlx::SqliteConnection::connect_with(
            &sqlx::sqlite::SqliteConnectOptions::new()
                .filename(&url.path)
                .create_if_missing(true),
        )
        .await
        .unwrap();
        sqlx::query("CREATE TABLE notes (body TEXT); INSERT INTO notes VALUES ('keep me')")
            .execute(&mut conn)
            .await
            .unwrap();
        conn.close().await.unwrap();
        let before = sqlite_on_disk(&url.path);
        assert!(
            !before.1 && !before.2,
            "a rollback-journal file has no -wal or -shm"
        );

        let error = run_error(config).await;
        assert!(
            error.contains(&format!(
                "{} is not a walle system DB: it holds tables but no walle migrations; point \
                 system_db at a new file (or the right one)",
                url.path.display()
            )),
            "{error}"
        );
        assert_eq!(sqlite_on_disk(&url.path), before, "the file changed");
        let mut conn = sqlx::SqliteConnection::connect_with(
            &sqlx::sqlite::SqliteConnectOptions::new()
                .filename(&url.path)
                .read_only(true),
        )
        .await
        .unwrap();
        let mode: String = sqlx::query_scalar("PRAGMA journal_mode")
            .fetch_one(&mut conn)
            .await
            .unwrap();
        assert_eq!(mode, "delete");
        conn.close().await.unwrap();
    }

    /// Review Focus 5 end to end: a `system_db` file that is not SQLite at all is refused with
    /// the hint, and left as it was.
    #[tokio::test]
    async fn sqlite_run_refuses_a_non_sqlite_file_and_writes_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let config = sqlite_run_config(dir.path());
        let url = walle_log_sqlite::SqliteUrl::parse(&config.system_db).unwrap();
        std::fs::write(
            &url.path,
            b"these bytes are not a SQLite database\n".repeat(200),
        )
        .unwrap();
        let before = sqlite_on_disk(&url.path);

        let error = run_error(config).await;
        assert!(
            error.contains(&format!(
                "{} is not a SQLite database (or it is damaged); point system_db at a new file \
                 (or the right one)",
                url.path.display()
            )),
            "{error}"
        );
        assert_eq!(sqlite_on_disk(&url.path), before, "the file changed");
    }

    /// Every role runs on the SQLite file: the run creates and migrates it, registers through
    /// the cluster-mode guard, serves the API and heartbeats; it holds the data-file lock until
    /// it returns, and a clean stop removes its instance row.
    #[tokio::test]
    #[expect(
        clippy::await_holding_lock,
        reason = "a test-only guard on a current-thread runtime; only a sync spawn waits on it"
    )]
    async fn sqlite_run_holds_the_lock_until_it_returns() {
        // From before the run takes the lock until after the re-acquire below: no child process
        // holds a copy of the run's lock descriptor (crate::test_spawn).
        let reacquiring = crate::test_spawn::reacquiring();
        let dir = tempfile::tempdir().unwrap();
        let config = sqlite_run_config(dir.path());
        let url = walle_log_sqlite::SqliteUrl::parse(&config.system_db).unwrap();
        let bound = walle_api::server::bind(config.api.as_ref().unwrap().listen)
            .await
            .unwrap();
        let instances_url = format!("http://{}/api/v1/instances", bound.addr());
        let telemetry = Telemetry::start(None).await.unwrap();
        let shutdown = CancellationToken::new();
        let readiness = Readiness::new();
        let running = {
            let (config, shutdown, readiness) =
                (config.clone(), shutdown.clone(), readiness.clone());
            tokio::spawn(async move {
                let roles = BTreeSet::from([Role::Reader, Role::Worker, Role::Api]);
                run(config, roles, Some(bound), shutdown, &telemetry, &readiness).await
            })
        };
        let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
        let listed = loop {
            assert!(
                !running.is_finished(),
                "run returned early: {:?}",
                running.await
            );
            if !readiness.report().starting
                && let Ok(response) = reqwest::get(&instances_url).await
            {
                let listed: serde_json::Value = response.json().await.unwrap();
                if listed.as_array().is_some_and(|a| !a.is_empty()) {
                    break listed;
                }
            }
            assert!(tokio::time::Instant::now() < deadline, "no heartbeat");
            tokio::time::sleep(Duration::from_millis(100)).await;
        };
        assert_eq!(listed.as_array().unwrap().len(), 1, "{listed}");
        assert_eq!(
            listed[0]["roles"],
            serde_json::json!(["api", "reader", "worker"]),
            "{listed}"
        );
        assert!(url.path.is_file());
        let error = walle_log_sqlite::DataFileLock::acquire(&url)
            .unwrap_err()
            .to_string();
        assert!(
            error.contains("another walle process is running on"),
            "{error}"
        );

        shutdown.cancel();
        tokio::time::timeout(Duration::from_secs(10), running)
            .await
            .expect("run stops")
            .unwrap()
            .unwrap();
        let _lock = walle_log_sqlite::DataFileLock::acquire(&url).expect("released on return");
        drop(reacquiring);
        let system = crate::system::SystemDb::connect(&config, crate::system::Purpose::Cli)
            .await
            .unwrap();
        let instances = system
            .instances(crate::system::PoolRole::Api)
            .await
            .unwrap()
            .list()
            .await
            .unwrap();
        assert!(
            instances.instances.is_empty(),
            "a clean stop removes the row"
        );
        system.close().await;
    }

    /// A no-op meter for the dev loops' gauges.
    fn noop_meter() -> opentelemetry::metrics::Meter {
        use opentelemetry::metrics::MeterProvider as _;
        opentelemetry::metrics::noop::NoopMeterProvider::new().meter("walle")
    }

    /// Two pipelines on SQLite (no Docker), the first enriched; the source and the enrichment
    /// database are never reached.
    fn devloop_config(dir: &std::path::Path) -> Config {
        let yaml = format!(
            "system_db: \"sqlite://{}\"
log: {{ partitions: 2 }}
api: {{ listen: \"127.0.0.1:0\" }}
sources:
  - {{ id: s, kind: postgres, connection: 'postgres://r@127.0.0.1:1/app', publication: p }}
pipelines:
  - id: p1
    source: s
    sink: {{ kind: stdout }}
    enrich:
      - {{ name: customer, tables: [public.orders], query: \"SELECT 1 AS id\", key: id, join_on: after.c }}
  - {{ id: p2, source: s, sink: {{ kind: webhook, config: {{ url: 'http://127.0.0.1:1/' }} }} }}
",
            dir.join("walle.db").display()
        );
        Config::parse_with_env(&yaml, |_| None).unwrap()
    }

    /// D5: the API role builds a dev loop for every configured pipeline, enriched or not, and
    /// loads Python only when this process has no workers' steps to share. A running api-only
    /// process serves the dry run and the export of each (the log holds nothing: no samples and
    /// the hint), and 404 for a pipeline it does not have.
    #[tokio::test]
    async fn api_role_builds_devloop_for_each_pipeline() {
        let dir = tempfile::tempdir().unwrap();
        let config = devloop_config(dir.path());
        let catalog = crate::describe::catalog(&config).unwrap();
        let meter = noop_meter();
        let loads = std::sync::atomic::AtomicUsize::new(0);
        let built = api_devloops(
            &config,
            &catalog,
            None,
            || async {
                loads.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                PythonLoads::new()
            },
            &meter,
        )
        .await
        .built;
        assert_eq!(built.keys().collect::<Vec<_>>(), ["p1", "p2"]);
        assert_eq!(loads.load(std::sync::atomic::Ordering::SeqCst), 1);
        // With the workers' steps, nothing is loaded.
        let shared = api_devloops(
            &config,
            &catalog,
            Some(&PythonSteps::new()),
            || async { panic!("a process with workers loads no second step") },
            &meter,
        )
        .await
        .built;
        assert_eq!(shared.keys().collect::<Vec<_>>(), ["p1", "p2"]);
        // Ruling P15: a pipeline whose functions fail to load gets no dev loop, and the reason;
        // the others get theirs.
        let failed = api_devloops(
            &config,
            &catalog,
            None,
            || async { PythonLoads::from([("p1".to_owned(), Err("cannot load".to_owned()))]) },
            &meter,
        )
        .await;
        assert_eq!(failed.built.keys().collect::<Vec<_>>(), ["p2"]);
        assert_eq!(
            failed.unavailable,
            BTreeMap::from([("p1".to_owned(), "cannot load".to_owned())])
        );

        // End to end, in a running api-only process.
        let bound = walle_api::server::bind(config.api.as_ref().unwrap().listen)
            .await
            .unwrap();
        let base = format!("http://{}/api/v1/pipelines", bound.addr());
        let telemetry = Telemetry::start(None).await.unwrap();
        let shutdown = CancellationToken::new();
        let readiness = Readiness::new();
        let running = {
            let (shutdown, readiness) = (shutdown.clone(), readiness.clone());
            tokio::spawn(async move {
                let roles = BTreeSet::from([Role::Api]);
                run(config, roles, Some(bound), shutdown, &telemetry, &readiness).await
            })
        };
        let client = reqwest::Client::new();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
        while readiness.report().starting {
            assert!(!running.is_finished(), "run returned early");
            assert!(tokio::time::Instant::now() < deadline, "never started");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        for pipeline in ["p1", "p2"] {
            let response = client
                .post(format!("{base}/{pipeline}/dry-run"))
                .json(&serde_json::json!({ "limit": 5, "wait_ms": 0 }))
                .send()
                .await
                .unwrap();
            assert_eq!(response.status(), 200, "{pipeline}");
            let body: serde_json::Value = response.json().await.unwrap();
            assert_eq!(body["samples"], serde_json::json!([]), "{body}");
            assert!(body["hint"].is_string(), "{body}");
            let response = client
                .get(format!("{base}/{pipeline}/samples?wait_ms=0"))
                .send()
                .await
                .unwrap();
            assert_eq!(response.status(), 200, "{pipeline}");
            assert_eq!(response.text().await.unwrap(), "");
        }
        let missing = client
            .post(format!("{base}/nope/dry-run"))
            .json(&serde_json::json!({ "wait_ms": 0 }))
            .send()
            .await
            .unwrap();
        assert_eq!(missing.status(), 404);
        shutdown.cancel();
        tokio::time::timeout(Duration::from_secs(10), running)
            .await
            .expect("run stops")
            .unwrap()
            .unwrap();
    }

    /// Ruling P10: the dev loop's enricher, as `walle run` builds it, is lazy and capped at two
    /// connections per enrichment database whatever the pipeline's `max_connections`. Against a
    /// server that accepts connections and never answers, four dry-run lookups open exactly two.
    ///
    /// That dry runs never take the workers' connections holds by construction: `api_devloops`
    /// and `fill_devloops` take no enricher, and [`devloop_enricher`] always builds a new
    /// `PgEnricher`, with pools of its own. Against a real Postgres, walle-source-postgres's
    /// `capped_enricher_never_takes_live_connections` shows a live lookup completing while the
    /// dry runs hold both of theirs.
    #[tokio::test]
    async fn devloop_enricher_is_lazy_and_capped() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let accepted = Arc::new(AtomicUsize::new(0));
        let server = {
            let accepted = Arc::clone(&accepted);
            AbortOnDropHandle::new(tokio::spawn(async move {
                let mut held = Vec::new();
                while let Ok((socket, _)) = listener.accept().await {
                    accepted.fetch_add(1, Ordering::SeqCst);
                    held.push(socket);
                }
            }))
        };
        let yaml = format!(
            "
system_db: postgres://sys
sources:
  - {{ id: main, kind: postgres, connection: 'postgres://r@src:5432/app', publication: pub }}
pipelines:
  - id: orders
    source: main
    sink: {{ kind: stdout }}
    enrich:
      - {{ name: customer, tables: [public.orders], query: \"SELECT 1 AS id\", key: id, join_on: after.c, dsn: 'postgres://u@127.0.0.1:{port}/app', max_connections: 8, timeout: 30s }}
"
        );
        let config = Config::parse_with_env(&yaml, |_| None).unwrap();
        let pipeline = &config.pipelines[0];
        let wait_for = |n: usize| {
            let accepted = Arc::clone(&accepted);
            async move {
                let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
                while accepted.load(Ordering::SeqCst) < n {
                    assert!(tokio::time::Instant::now() < deadline, "{n} connections");
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            }
        };

        let devloop = PipelineEnricher::of(pipeline, devloop_enricher(&config).unwrap());
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(accepted.load(Ordering::SeqCst), 0, "lazy: no lookup yet");
        let dry_runs: Vec<_> = (0..4)
            .map(|i| {
                let devloop = Arc::clone(&devloop);
                AbortOnDropHandle::new(tokio::spawn(async move {
                    let _ = devloop.lookup("customer", &[i.to_string()]).await;
                }))
            })
            .collect();
        wait_for(2).await;
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(accepted.load(Ordering::SeqCst), 2, "capped at two");

        drop(dry_runs);
        drop(server);
    }

    /// Blocks a fake call until opened.
    #[derive(Default)]
    struct Gate {
        open: std::sync::Mutex<bool>,
        changed: std::sync::Condvar,
    }

    impl Gate {
        fn wait(&self) {
            let mut open = self.open.lock().unwrap();
            while !*open {
                open = self.changed.wait(open).unwrap();
            }
        }

        fn open(&self) {
            *self.open.lock().unwrap() = true;
            self.changed.notify_all();
        }
    }

    /// D5 in a process running workers and the API: the dev loop shares the worker's step (the
    /// same `Arc`), but a dry run's hung call counts against the dev loop's own stuck budget,
    /// never the worker's.
    #[tokio::test]
    async fn combined_process_shares_pystep_not_stuck() {
        let dir = tempfile::tempdir().unwrap();
        let config = devloop_config(dir.path());
        let catalog = crate::describe::catalog(&config).unwrap();
        let gate = Arc::new(Gate::default());
        let step: Arc<dyn PythonStep> = Arc::new(walle_testkit::FakePython::new().function(
            "slow",
            Duration::from_millis(50),
            {
                let gate = Arc::clone(&gate);
                move |c| {
                    gate.wait();
                    Ok(vec![walle_testkit::python_out(c.clone())])
                }
            },
        ));
        let pipeline = &config.pipelines[1];
        let steps = PythonSteps::from([(pipeline.id.clone(), Arc::clone(&step))]);

        // The worker as `run_on` wires it.
        let mut worker_config =
            worker_config(pipeline, Arc::clone(&catalog.pipelines[1].transform), 2, 1);
        worker_config.python = steps.get(&pipeline.id).cloned();
        worker_config.python_max_stuck_calls = config.python.max_stuck_calls;
        let worker = Worker::new(
            Arc::new(walle_testkit::MemoryLog::new(2)),
            Arc::new(walle_testkit::MemoryParking::new()),
            Arc::new(walle_testkit::MemorySchemaRegistry::new()),
            Arc::new(walle_testkit::RecordingSink::new()),
            worker_config,
        );
        let status = worker.python_status();

        let devloops = api_devloops(
            &config,
            &catalog,
            Some(&steps),
            || async { panic!("the worker's steps are shared") },
            &noop_meter(),
        )
        .await
        .built;
        let chain = devloops[&pipeline.id].chain();
        assert!(!chain.busy_stuck());
        let registry = Arc::new(walle_testkit::MemorySchemaRegistry::new());
        registry
            .register(walle_core::schema::NewSchema {
                source_id: SourceId::from("s"),
                namespace: "public".into(),
                table: "t".into(),
                columns: vec![walle_core::schema::Column {
                    name: "id".into(),
                    type_name: "int8".into(),
                    nullable: false,
                    key_ordinal: Some(1),
                    source: serde_json::json!({}),
                }],
                first_position: walle_core::Position::postgres(1, 0),
            })
            .await
            .unwrap();
        let mut changes = vec![walle_testkit::change("s", 1, 1)];
        walle_worker::SchemaCache::new(registry as _)
            .resolve(&mut changes)
            .await
            .unwrap();
        let trials = chain.try_changes(changes).await;
        assert_eq!(trials.len(), 1);
        assert!(
            matches!(
                &trials[0].outcome,
                walle_worker::chain::TrialOutcome::WouldRetry(reason)
                    if reason == "python function slow timed out after 50ms"
            ),
            "{:?}",
            trials[0].outcome
        );
        assert!(chain.busy_stuck(), "the dev loop's budget of 1 is used");
        assert_eq!(status.stuck_calls(), 0, "the worker's is untouched");
        assert_eq!(status.degraded_reason(), None);
        // The other pipeline's dev loop has a budget of its own too.
        assert!(!devloops["p1"].chain().busy_stuck());

        gate.open();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while chain.busy_stuck() {
            assert!(tokio::time::Instant::now() < deadline, "the call returns");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    /// D5 in an api-only process: the API role loads the pipeline's functions itself, on its
    /// own schema registry, and its dry runs call them. Ruling P15: a pipeline whose functions
    /// fail to load gets no dev loop and the reason, and the others still load. I1 (D11): the
    /// load records none of the pipelines' `walle.transform.*` series on the process's meter.
    #[cfg(feature = "python")]
    #[tokio::test]
    async fn api_only_process_loads_python_for_devloop() {
        use walle_core::schema::{Column, NewSchema};
        let repo = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../..");
        let venv = crate::python::venv().unwrap_or_else(|_| repo.join("python/walle-sdk/.venv"));
        let mut config = Config::load(&repo.join("examples/walle-python.yaml")).unwrap();
        // The in-process pipeline alone (the example's second runs in a process pool).
        config.pipelines.truncate(1);
        config.pipelines[0].functions[0].path = repo.join("examples/functions/orders.py");
        config.sources[0].connection = "postgres://u@127.0.0.1:1/app".into();
        let mut broken = config.pipelines[0].clone();
        broken.id = "broken".into();
        broken.functions[0].path = repo.join("examples/functions/missing.py");
        config.pipelines.push(broken);
        let catalog = crate::describe::catalog(&config).unwrap();
        let registry = Arc::new(walle_testkit::MemorySchemaRegistry::new());
        let col = |name: &str, type_name: &str, key: Option<u16>| Column {
            name: name.into(),
            type_name: type_name.into(),
            nullable: key.is_none(),
            key_ordinal: key,
            source: serde_json::json!({}),
        };
        registry
            .register(NewSchema {
                source_id: SourceId::from("main"),
                namespace: "public".into(),
                table: "orders".into(),
                columns: vec![
                    col("id", "int8", Some(1)),
                    col("total", "numeric", None),
                    col("note", "text", None),
                ],
                first_position: walle_core::Position::postgres(1, 0),
            })
            .await
            .unwrap();
        let capture = walle_telemetry::testing::MetricsCapture::new();
        let devloops = api_devloops(
            &config,
            &catalog,
            None,
            || crate::python::load_for_dry_runs_with(&config, registry.as_ref(), venv),
            &capture.meter(),
        )
        .await;
        let reason = &devloops.unavailable["broken"];
        assert!(
            reason.starts_with("pipelines[1].functions[0] (tag_order): "),
            "{reason}"
        );
        assert_eq!(
            devloops.built.keys().collect::<Vec<_>>(),
            ["orders-to-stdout"]
        );
        let devloops = devloops.built;
        let mut change = walle_testkit::change("main", 2, 7);
        change.table = "orders".into();
        change.after = Some(walle_core::Row(vec![
            walle_core::Value::Int(7),
            walle_core::Value::Null,
            walle_core::Value::Text("n".into()),
        ]));
        let mut changes = vec![change];
        walle_worker::SchemaCache::new(Arc::clone(&registry) as _)
            .resolve(&mut changes)
            .await
            .unwrap();
        let trials = devloops["orders-to-stdout"]
            .chain()
            .try_changes(changes)
            .await;
        let walle_worker::chain::TrialOutcome::Delivered(outputs) = &trials[0].outcome else {
            panic!("{:?}", trials[0].outcome);
        };
        let shown = format!("{outputs:?}");
        assert!(shown.contains("Text(\"insert\")"), "tag_order ran: {shown}");
        let snapshot = capture.collect().await;
        let p = [("pipeline", "orders-to-stdout")];
        assert_eq!(
            snapshot.gauge("walle.transform.typecheck.failed", &p),
            None,
            "the workers' series"
        );
        assert_eq!(
            snapshot.histogram_count("walle.transform.duration", &p),
            None
        );
    }

    /// Minor 5, the `run_on` decision: a worker plus api process shares the workers' steps (the
    /// same `Arc`, no load); a reader plus api process, without workers, loads its own.
    #[tokio::test]
    async fn api_shares_workers_python_only_with_workers() {
        let dir = tempfile::tempdir().unwrap();
        let config = devloop_config(dir.path());
        let catalog = crate::describe::catalog(&config).unwrap();
        let meter = noop_meter();
        let step: Arc<dyn PythonStep> = Arc::new(walle_testkit::FakePython::new());
        let steps = PythonSteps::from([("p2".to_owned(), Arc::clone(&step))]);

        let combined = BTreeSet::from([Role::Worker, Role::Api]);
        let shared = api_devloops(
            &config,
            &catalog,
            workers_python(&combined, &steps),
            || async { panic!("a process with workers loads no second step") },
            &meter,
        )
        .await
        .built;
        assert_eq!(
            Arc::strong_count(&step),
            3,
            "the dev loop holds the same step"
        );
        drop(shared);

        let loaded: Arc<dyn PythonStep> = Arc::new(walle_testkit::FakePython::new());
        let loads = std::sync::atomic::AtomicUsize::new(0);
        let readers = BTreeSet::from([Role::Reader, Role::Api]);
        let own = api_devloops(
            &config,
            &catalog,
            workers_python(&readers, &steps),
            || async {
                loads.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                PythonLoads::from([("p2".to_owned(), Ok(Arc::clone(&loaded)))])
            },
            &meter,
        )
        .await
        .built;
        assert_eq!(loads.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert_eq!(Arc::strong_count(&step), 2, "the workers' step is not used");
        assert_eq!(Arc::strong_count(&loaded), 2, "the dev loop holds its own");
        drop(own);
    }

    /// W11: in a process with workers and the API, a pool pipeline's dry runs get a step of
    /// their own (a lazy pool), never the workers' live one; an in-process pipeline's dry runs
    /// still share the workers' step (D5).
    #[cfg(feature = "python")]
    #[tokio::test]
    async fn dry_run_pool_is_separate() {
        let dir = tempfile::tempdir().unwrap();
        let mut config = devloop_config(dir.path());
        let function = |id: &str| crate::config::FunctionConfig {
            path: dir.path().join(format!("{id}.py")),
            function: "f".into(),
            timeout: Duration::from_secs(1),
            undeclared: None,
            specials: Default::default(),
        };
        config.pipelines[0].functions = vec![function("p1")];
        config.pipelines[1].functions = vec![function("p2")];
        config.pipelines[1].python = Some(crate::config::PipelinePythonConfig {
            runtime: crate::config::PythonRuntime::ProcessPool,
            pool: None,
        });
        let catalog = crate::describe::catalog(&config).unwrap();
        let meter = noop_meter();
        let in_process: Arc<dyn PythonStep> = Arc::new(walle_testkit::FakePython::new());
        let live: Arc<dyn PythonStep> = Arc::new(walle_testkit::FakePython::new());
        let steps = PythonSteps::from([
            ("p1".to_owned(), Arc::clone(&in_process)),
            ("p2".to_owned(), Arc::clone(&live)),
        ]);
        let own: Arc<dyn PythonStep> = Arc::new(walle_testkit::FakePython::new());
        let combined = BTreeSet::from([Role::Worker, Role::Api]);
        let built = api_devloops(
            &config,
            &catalog,
            workers_python(&combined, &steps),
            || async { PythonLoads::from([("p2".to_owned(), Ok(Arc::clone(&own)))]) },
            &meter,
        )
        .await
        .built;
        assert_eq!(built.len(), 2);
        assert_eq!(Arc::strong_count(&live), 2, "the live pool is not shared");
        assert_eq!(Arc::strong_count(&own), 2, "the dev loop holds its own");
        assert_eq!(Arc::strong_count(&in_process), 3, "shared as before");
    }

    /// Ruling P11 and P12: an api-only process opens no dev-loop connection at start, so an
    /// invalid enrichment query shows at the first dry run, as `failed` at stage `enrich`
    /// (`walle check --connect` reports it before). No Docker: a key holding a NUL character
    /// is invalid before any connection.
    #[tokio::test]
    async fn invalid_enrichment_fails_the_dry_run_at_enrich() {
        let yaml = "
system_db: postgres://sys
sources:
  - { id: main, kind: postgres, connection: 'postgres://r@127.0.0.1:1/app', publication: pub }
pipelines:
  - id: p1
    source: main
    sink: { kind: stdout }
    enrich:
      - { name: customer, tables: [public.orders], query: \"SELECT 1 AS id\", key: \"i\\0d\", join_on: after.c }
";
        let config = Config::parse_with_env(yaml, |_| None).unwrap();
        let catalog = crate::describe::catalog(&config).unwrap();
        let devloops = api_devloops(
            &config,
            &catalog,
            None,
            || async { PythonLoads::new() },
            &noop_meter(),
        )
        .await
        .built;
        let registry = Arc::new(walle_testkit::MemorySchemaRegistry::new());
        let column = |name: &str, key: Option<u16>| walle_core::schema::Column {
            name: name.into(),
            type_name: "int8".into(),
            nullable: key.is_none(),
            key_ordinal: key,
            source: serde_json::json!({}),
        };
        registry
            .register(walle_core::schema::NewSchema {
                source_id: SourceId::from("main"),
                namespace: "public".into(),
                table: "orders".into(),
                columns: vec![column("id", Some(1)), column("c", None)],
                first_position: walle_core::Position::postgres(1, 0),
            })
            .await
            .unwrap();
        let mut change = walle_testkit::change("main", 2, 1);
        change.table = "orders".into();
        change.after = Some(walle_core::Row(vec![
            walle_core::Value::Int(1),
            walle_core::Value::Int(5),
        ]));
        let mut changes = vec![change];
        walle_worker::SchemaCache::new(registry as _)
            .resolve(&mut changes)
            .await
            .unwrap();
        let trials = devloops["p1"].chain().try_changes(changes).await;
        match &trials[0].outcome {
            walle_worker::chain::TrialOutcome::Failed(error) => {
                assert_eq!(error.stage, walle_transform::Stage::Enrich);
                assert!(
                    error.message.contains("key holds a NUL character"),
                    "{}",
                    error.message
                );
            }
            other => panic!("expected failed at enrich, got {other:?}"),
        }
    }
}
