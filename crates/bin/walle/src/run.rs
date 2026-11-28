//! Single-process run: readers, log and workers wired from a `Config`.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use sqlx::postgres::PgPoolOptions;
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;
use walle_core::SourceId;
use walle_core::backfill::{BackfillError, BackfillStore};
use walle_core::emit::{Emitter, LogEmitter};
use walle_core::health::Readiness;
use walle_core::log::{ConsumerGroup, ConsumerLease, LogError, LogStore, WriterLease};
use walle_core::migrations::MigrationError;
use walle_core::parking::{ParkError, ParkingStore};
use walle_core::schema::{SchemaError, SchemaRegistry};
use walle_core::sink::{DeliveryGuarantee, Sink, SinkError, SinkRegistry, TransactionalSink};
use walle_core::source::{Source, SourceError};
use walle_log_sql::{PgBackfills, PgLog, PgLogPools, PgParking, PgSchemaRegistry};
use walle_source_postgres::{
    InitialSnapshot, MemoryBackpressure, PostgresSource, PostgresSourceConfig,
};
use walle_telemetry::{LogMetrics, MeteredLog, SourceMetrics, Telemetry, WorkerMetrics};
use walle_transform::Transform;
use walle_worker::{FailurePolicy, Worker, WorkerConfig, WorkerError};

use crate::cli::Role;
use crate::config::{Config, PipelineConfig};
use crate::registry::default_sink_registry;
use crate::sampler::{self, SamplerContext, SlotTarget};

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
    #[error("{0}")]
    Config(String),
    #[error("{0}")]
    Migrations(MigrationError),
}

/// Run the requested `roles` until `shutdown` fires, or until a source or worker fails (the rest
/// is then stopped and that error returned).
///
/// Each pipeline receives the changes of its own source only, through its own transform (table and
/// op selection, filter, route, columns).
///
/// `telemetry` supplies the meter every component records into; the gauge sampler runs when the
/// config has a `telemetry` section. The caller shuts `telemetry` down after this returns.
///
/// Every reader (`reader:<source id>`) and worker (`worker:<pipeline id>`) is registered in
/// `readiness` before it starts, and reports into it.
pub async fn run(
    config: Config,
    roles: BTreeSet<Role>,
    shutdown: CancellationToken,
    telemetry: &Telemetry,
    readiness: &Readiness,
) -> Result<(), RunError> {
    for role in &roles {
        if !matches!(role, Role::Reader | Role::Worker) {
            tracing::warn!(?role, "role not implemented yet");
        }
    }
    let run_readers = roles.contains(&Role::Reader);
    let run_workers = roles.contains(&Role::Worker);
    if !run_readers && !run_workers {
        readiness.set_started();
        shutdown.cancelled().await;
        return Ok(());
    }

    // Build every sink and transform before touching the network, so bad config fails fast.
    let registry = default_sink_registry();
    let mut sinks: Vec<(&PipelineConfig, PipelineSink, Arc<Transform>)> = Vec::new();
    if run_workers {
        for pipeline in &config.pipelines {
            let transform = build_transform(&registry, pipeline)?;
            sinks.push((pipeline, build_sink(&registry, pipeline)?, transform));
        }
    }

    // Refuse a system DB this binary must not run on, and apply or verify its migrations.
    crate::migrate::prepare(&config).await?;

    // Readers and workers get pools of their own, sized from the config. Lazy pools open
    // connections on first use, so a process running one role never opens the other's.
    let partitions = config.log.partitions;
    let reader_pool = PgPoolOptions::new()
        .max_connections(config.system_db_pool.reader_size(partitions))
        .connect_lazy(&config.system_db)
        .map_err(|e| RunError::Log(LogError::Backend(Box::new(e))))?;
    let worker_pool = PgPoolOptions::new()
        .max_connections(config.system_db_pool.worker_size(partitions))
        .connect_lazy(&config.system_db)
        .map_err(|e| RunError::Log(LogError::Backend(Box::new(e))))?;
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
    let pg_log = pg_log.with_observer(Arc::new(log_metrics.clone()));
    let log: Arc<dyn LogStore> = Arc::new(MeteredLog::new(Arc::new(pg_log), log_metrics.clone()));
    let epoch = unix_millis();
    let stop = shutdown.child_token();
    let mut tasks: JoinSet<(String, Result<(), RunError>)> = JoinSet::new();
    let mut slot_targets = Vec::new();

    if let (Some(schemas), Some(backfills)) = (&reader_schemas, &backfills) {
        for source in &config.sources {
            let id = source.id.clone();
            let emitter: Arc<dyn Emitter> = Arc::new(LogEmitter::new(
                Arc::clone(&log),
                WriterLease {
                    writer: format!("reader:{id}"),
                    epoch,
                },
            ));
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
            .with_readiness(readiness.register(format!("worker:{pipeline_id}")));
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

    // Every reader and worker flag is registered: probes may now report on them.
    readiness.set_started();

    // The sampler is best effort: it is not supervised, and stops with the rest.
    let sampler = config.telemetry.is_some().then(|| {
        tokio::spawn(sampler::run(
            SamplerContext {
                log: Arc::clone(&log),
                pipelines: sampled_pipelines,
                parking: sampled_parking,
                sources: slot_targets,
                log_metrics,
                worker_metrics,
                source_metrics,
            },
            telemetry.sample_interval(),
            stop.clone(),
        ))
    });
    let result = supervise(tasks, stop.clone(), shutdown).await;
    stop.cancel();
    if let Some(sampler) = sampler {
        let _ = sampler.await;
    }
    result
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
    let transform = pipeline
        .compile_transform(registry)
        .map_err(|e| RunError::Config(format!("pipeline {}: {e}", pipeline.id)))?;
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
    let error = |source| RunError::Sink {
        pipeline: pipeline.id.clone(),
        source,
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

/// Wait for all `tasks`. The first failure cancels `stop` (so the others wind down) and is the
/// error returned. A task that returns `Ok` while `shutdown` has not fired exited without being
/// asked to, which is also a failure.
async fn supervise(
    mut tasks: JoinSet<(String, Result<(), RunError>)>,
    stop: CancellationToken,
    shutdown: CancellationToken,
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
    use std::time::Duration;

    type Tasks = JoinSet<(String, Result<(), RunError>)>;

    fn boom(msg: &str) -> RunError {
        RunError::Config(msg.to_owned())
    }

    async fn finish(
        tasks: Tasks,
        stop: CancellationToken,
        shutdown: CancellationToken,
    ) -> Result<(), RunError> {
        tokio::time::timeout(Duration::from_secs(2), supervise(tasks, stop, shutdown))
            .await
            .expect("supervise returns")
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
            initial_snapshot: false,
            tables: Default::default(),
            ops: None,
            filter: None,
            columns: Vec::new(),
            route: Default::default(),
            on_transform_error: Default::default(),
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
            initial_snapshot: false,
            tables: Default::default(),
            ops: None,
            filter: None,
            columns: Vec::new(),
            route: Default::default(),
            on_transform_error: Default::default(),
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
