//! Single-process run: readers, log and workers wired from a `Config`.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use clap::ValueEnum as _;

use sqlx::postgres::{PgPool, PgPoolOptions};
use tokio::sync::watch;
use tokio::task::{JoinHandle, JoinSet};
use tokio_util::sync::CancellationToken;
use walle_api::server::{ApiBound, ApiServer};
use walle_api::state::{ApiState, InstanceInfo, Stores};
use walle_core::SourceId;
use walle_core::audit::AuditError;
use walle_core::backfill::{BackfillError, BackfillStore};
use walle_core::control::{ControlError, PauseGate};
use walle_core::emit::{AppendGate, Emitter, LogEmitter};
use walle_core::health::Readiness;
use walle_core::instances::{InstanceError, InstanceRegistry};
use walle_core::log::{ConsumerGroup, ConsumerLease, LogError, LogStore, WriterLease};
use walle_core::migrations::MigrationError;
use walle_core::parking::{ParkError, ParkingStore};
use walle_core::retention::LogRetention;
use walle_core::schema::{SchemaError, SchemaRegistry};
use walle_core::sink::{DeliveryGuarantee, Sink, SinkError, SinkRegistry, TransactionalSink};
use walle_core::source::{Source, SourceError};
use walle_log_sql::{
    ControlWatcher, PgAudit, PgBackfills, PgControls, PgInstances, PgLog, PgLogPools, PgParking,
    PgSchemaRegistry, PgSessions,
};
use walle_source_postgres::{
    InitialSnapshot, MemoryBackpressure, PostgresSource, PostgresSourceConfig, SlotStatsHandle,
};
use walle_telemetry::{LogMetrics, MeteredLog, SourceMetrics, Telemetry, WorkerMetrics};
use walle_transform::Transform;
use walle_worker::{FailurePolicy, Worker, WorkerConfig, WorkerError};

use crate::cli::Role;
use crate::config::{Config, Interpolated, PipelineConfig};
use crate::janitor::{JanitorReport, JanitorSettings};
use crate::registry::sink_registry;
use crate::sampler::{self, SamplerContext, SlotSamplerContext, SlotTarget};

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
    #[error("{0}")]
    Config(String),
    #[error("{0}")]
    Migrations(MigrationError),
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
/// Once the system DB is prepared, the process writes its heartbeat to `walle.instances` (with
/// its readiness, `telemetry`'s counter totals, its readers' slot stats and the pause state its
/// workers observe) until it stops, whatever its roles.
///
/// Workers pause while their pipeline is paused in `walle.pipeline_controls` (D19): one
/// [`ControlWatcher`] per process, polling every [`CONTROL_POLL`] besides its `LISTEN`, gives
/// each worker its pipeline's gate.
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
    /// The gate every reader's emitter holds its appends at. A test keeps the sender of
    /// [`AppendGate::channel`] to block and release the log writes; the janitor then still runs
    /// but never publishes to it. Without it, the readers wait at the janitor's block state.
    pub append_gate: Option<AppendGate>,
    /// Wraps the log store every reader appends through and every worker reads through (after
    /// walle's own metering), e.g. to time each operation exactly. The janitor and the workers'
    /// skip records use the unwrapped store.
    pub log_layer: Option<LogLayer>,
}

/// A [`RunHooks::log_layer`]: given the process's log store, returns the one to use instead.
#[derive(Clone)]
pub struct LogLayer(pub Arc<WrapLog>);

/// The function of a [`LogLayer`].
pub type WrapLog = dyn Fn(Arc<dyn LogStore>) -> Arc<dyn LogStore> + Send + Sync;

impl std::fmt::Debug for LogLayer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("LogLayer")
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
    let run_readers = roles.contains(&Role::Reader);
    let run_workers = roles.contains(&Role::Worker);
    // The catalog is built before touching the network, so bad config fails fast; the rest of
    // the API state needs the system DB.
    let api_catalog = match api {
        Some(_) => Some(crate::describe::catalog(&config).map_err(RunError::Config)?),
        None => None,
    };

    // Build every sink and transform before touching the network, so bad config fails fast.
    let registry = sink_registry(&telemetry.meter());
    let mut sinks: Vec<(&PipelineConfig, PipelineSink, Arc<Transform>)> = Vec::new();
    if run_workers {
        for pipeline in &config.pipelines {
            let transform = build_transform(&registry, pipeline)?;
            sinks.push((pipeline, build_sink(&registry, pipeline)?, transform));
        }
    }

    let role_names: Vec<String> = roles
        .iter()
        .filter_map(|role| role.to_possible_value())
        .map(|value| value.get_name().to_owned())
        .collect();
    let instance = crate::heartbeat::instance(&config, uuid::Uuid::now_v7(), role_names)
        .map_err(RunError::Config)?;

    // Refuse a system DB this binary must not run on, and apply or verify its migrations.
    crate::migrate::prepare(&config).await?;
    let api_state = match api_catalog {
        Some(catalog) => Some(api_state(&config, &instance, telemetry, catalog).await?),
        None => None,
    };
    // The API lists instances on its own pool; without it, the heartbeat gets one connection.
    let instances: Arc<dyn InstanceRegistry> = match &api_state {
        Some((state, _)) => Arc::clone(&state.instances),
        None => Arc::new(PgInstances::from_pool(lazy_pool(&config, 1, "heartbeat")?).await?),
    };
    let slots = SlotStatsHandle::new();
    let heartbeat = |paused: crate::heartbeat::PausedReader,
                     janitor: Option<watch::Receiver<JanitorReport>>,
                     stop: CancellationToken| {
        crate::heartbeat::spawn(
            Arc::clone(&instances),
            instance.clone(),
            readiness.clone(),
            telemetry.totals_reader(),
            slots.clone(),
            paused,
            janitor,
            crate::heartbeat::INTERVAL,
            stop,
        )
    };

    // No readers or workers: serve the API, if it runs, and heartbeat until `shutdown`.
    if !run_readers && !run_workers {
        let server = api
            .zip(api_state)
            .map(|(bound, state)| serve_api(&config, bound, state, shutdown.clone()));
        let heartbeat = heartbeat(None, None, shutdown.clone());
        readiness.set_started();
        shutdown.cancelled().await;
        let _ = heartbeat.await;
        stop_api(server).await;
        return Ok(());
    }

    // Readers and workers get pools of their own, sized from the config. Lazy pools open
    // connections on first use, so a process running one role never opens the other's.
    let partitions = config.log.partitions;
    let reader_pool = lazy_pool(
        &config,
        config.system_db_pool.reader_size(partitions),
        "readers",
    )?;
    let worker_pool = lazy_pool(
        &config,
        config.system_db_pool.worker_size(partitions),
        "workers",
    )?;
    let pg_log = PgLog::with_pools(
        &config.system_db,
        partitions,
        PgLogPools {
            append: reader_pool.clone(),
            read: worker_pool.clone(),
        },
    )
    .await?;
    let parking: Option<Arc<dyn ParkingStore>> = if run_workers {
        Some(Arc::new(PgParking::from_pool(worker_pool.clone()).await?))
    } else {
        None
    };
    // Readers register schemas on the append pool; workers resolve them on the worker pool.
    let reader_schemas: Option<Arc<dyn SchemaRegistry>> = if run_readers {
        Some(Arc::new(
            PgSchemaRegistry::from_pool(reader_pool.clone()).await?,
        ))
    } else {
        None
    };
    // Every reader runs its source's backfills; their state lives in the same system DB.
    let backfills: Option<Arc<dyn BackfillStore>> = if run_readers {
        Some(Arc::new(PgBackfills::from_pool(reader_pool).await?))
    } else {
        None
    };
    let worker_schemas: Option<Arc<dyn SchemaRegistry>> = if run_workers {
        Some(Arc::new(PgSchemaRegistry::from_pool(worker_pool).await?))
    } else {
        None
    };
    let meter = telemetry.meter();
    let log_metrics = LogMetrics::new(&meter);
    let source_metrics = SourceMetrics::new(&meter);
    let worker_metrics = WorkerMetrics::new(&meter);
    let pg_log = Arc::new(pg_log.with_observer(Arc::new(log_metrics.clone())));
    let log: Arc<dyn LogStore> = Arc::new(MeteredLog::new(pg_log.clone(), log_metrics.clone()));
    let log = match &hooks.log_layer {
        Some(layer) => (layer.0)(log),
        None => log,
    };
    let epoch = unix_millis();
    let stop = shutdown.child_token();
    // Watched only where workers run; the API reads and writes the rows on its own pool.
    let controls: Option<ControlWatcher> = if run_workers {
        let pipelines: Vec<String> = config.pipelines.iter().map(|p| p.id.clone()).collect();
        let store = PgControls::from_pool(lazy_pool(&config, 1, "pipeline controls")?).await?;
        Some(store.watch(&pipelines, CONTROL_POLL, stop.clone()).await?)
    } else {
        None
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
    let retention: Arc<dyn LogRetention> = pg_log.clone();
    let (janitor, janitor_report) = crate::janitor::spawn(
        pg_log,
        JanitorSettings::from_config(&config, Arc::clone(&instances), sources),
        crate::janitor::limits(&config),
        block_tx,
        log_metrics.clone(),
        stop.clone(),
    );
    tasks.spawn(supervised_janitor(janitor));

    if let (Some(schemas), Some(backfills)) = (&reader_schemas, &backfills) {
        for source in &config.sources {
            let id = source.id.clone();
            let emitter: Arc<dyn Emitter> = Arc::new(
                LogEmitter::new(
                    Arc::clone(&log),
                    WriterLease {
                        writer: format!("reader:{id}"),
                        epoch,
                    },
                )
                .with_gate(append_gate.clone()),
            );
            let reader = PostgresSource::new(
                PostgresSourceConfig {
                    source_id: SourceId(id.clone()),
                    connection_url: source.connection.clone(),
                    publication: source.publication.clone(),
                    system_db_url: config.system_db.clone(),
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
            .with_initial_snapshots(initial_snapshots(&config, &source.id))
            .with_readiness(readiness.register(format!("reader:{id}")));
            slot_targets.push(SlotTarget {
                source: id.clone(),
                slot: reader.slot_name(),
                connection_url: source.connection.clone(),
            });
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
    if let (Some(parking), Some(schemas)) = (parking, &worker_schemas) {
        for (pipeline, sink, transform) in sinks {
            let pipeline_id = pipeline.id.clone();
            let config = worker_config(pipeline, transform, log.partitions(), epoch);
            let (log, parking, schemas) =
                (Arc::clone(&log), Arc::clone(&parking), Arc::clone(schemas));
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
            sampled_pipelines.push(pipeline_id.clone());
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

    let api_server = api
        .zip(api_state)
        .map(|(bound, state)| serve_api(&config, bound, state, stop.clone()));

    // Every reader and worker flag is registered: probes may now report on them.
    readiness.set_started();

    // The samplers and the heartbeat are best effort: they are not supervised, and stop with
    // the rest. The slot sampler runs whether or not telemetry is configured: the heartbeat
    // reports its samples (D15).
    let paused = controls.as_ref().map(|c| c.subscribe());
    let mut background: Vec<JoinHandle<()>> =
        vec![heartbeat(paused, Some(janitor_report), stop.clone())];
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
                log: Arc::clone(&log),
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

/// A lazy pool of at most `size` connections to the system DB, for `purpose` (named in its
/// error).
fn lazy_pool(config: &Config, size: u32, purpose: &'static str) -> Result<PgPool, RunError> {
    PgPoolOptions::new()
        .max_connections(size)
        .connect_lazy(&config.system_db)
        .map_err(|source| RunError::SystemDbPool { purpose, source })
}

/// Longest the API listener's stop waits for in-flight requests: the server's own bound, so plain
/// HTTP and TLS stop within the same time.
const API_STOP_TIMEOUT: Duration = walle_api::server::STOP_TIMEOUT;

/// What the API serves: `catalog` (the redacted one of `config`) and this process, `instance`.
/// Its audit log, the instance registry, the log (read for lag), the parking store and, with
/// `api.session`, the browser sessions (`walle.sessions`) are in the system DB, on a lazy pool of
/// `system_db_pool.api` connections (default `log.partitions + 4`: one tail reader per
/// partition, besides the heartbeat, the sampler and audit writes).
///
/// The session store is returned too, for [`serve_api`]'s deletion task.
async fn api_state(
    config: &Config,
    instance: &walle_core::instances::Instance,
    telemetry: &Telemetry,
    catalog: walle_api::catalog::Catalog,
) -> Result<(ApiState, Option<PgSessions>), RunError> {
    let size = config.system_db_pool.api_size(config.log.partitions);
    let pool = lazy_pool(config, size, "api")?;
    let api = config.api.clone().unwrap_or_default();
    // The table comes from migration 0014; the store's own `migrate()` is never called.
    let sessions = api.session.as_ref().map(|_| PgSessions::new(pool.clone()));
    let pg_log = Arc::new(
        PgLog::with_pools(
            &config.system_db,
            config.log.partitions,
            PgLogPools {
                append: pool.clone(),
                read: pool.clone(),
            },
        )
        .await?,
    );
    let stores = Stores {
        audit: Arc::new(PgAudit::from_pool(pool.clone()).await?),
        instances: Arc::new(PgInstances::from_pool(pool.clone()).await?),
        retention: pg_log.clone(),
        log: pg_log,
        backfills: Arc::new(PgBackfills::from_pool(pool.clone()).await?),
        controls: Arc::new(PgControls::from_pool(pool.clone()).await?),
        schemas: Arc::new(PgSchemaRegistry::from_pool(pool.clone()).await?),
        parking: Arc::new(PgParking::from_pool(pool).await?),
        sessions: sessions
            .clone()
            .map(|store| Arc::new(store) as Arc<dyn tower_sessions::SessionStore>),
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
    (state, sessions): (ApiState, Option<PgSessions>),
    stop: CancellationToken,
) -> ApiRunning {
    tracing::info!(addr = %bound.addr(), "api listener up");
    let retention = config.api.clone().unwrap_or_default().audit.retention;
    let pruner = walle_api::audit::spawn_pruner(state.audit.clone(), retention, stop.clone());
    let sessions = sessions.map(|store| {
        walle_api::session::spawn_deletion(
            store,
            walle_api::session::DELETE_EXPIRED_EVERY,
            stop.clone(),
        )
    });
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
fn worker_config(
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
            on_transform_error: Default::default(),
            written: None,
            interpolated: Default::default(),
        };
        let transform = Arc::new(Transform::identity());
        let config = worker_config(&pipeline, Arc::clone(&transform), 3, 7);
        assert_eq!(config.pipeline, "hook");
        assert_eq!(config.source, Some(SourceId::from("orders_db")));
        assert_eq!(config.group, ConsumerGroup("hook".into()));
        assert_eq!(config.lease.epoch, 7);
        assert_eq!(config.partitions, vec![0, 1, 2]);
        assert_eq!(config.delivery, DeliveryGuarantee::AtMostOnce);
        assert_eq!(config.failure, FailurePolicy::from(&pipeline.on_failure));
        assert_eq!(config.failure.exhausted, walle_worker::Exhausted::Skip);
        assert_eq!(config.failure.discard, walle_worker::Discard::Old);
        assert!(Arc::ptr_eq(&config.transform, &transform));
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
            on_transform_error: Default::default(),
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
}
