//! What a replay delivers with: its pipeline as the config has it now, with everything that holds
//! state or connections built for the replay alone.

use std::collections::BTreeMap;
use std::sync::Arc;

use async_trait::async_trait;
use futures::future::BoxFuture;
use walle_core::Enricher;
use walle_core::control::PauseGate;
use walle_core::log::LogStore;
use walle_core::replay::Replay;
use walle_core::schema::SchemaRegistry;
use walle_core::sink::{DeliveryGuarantee, SinkRegistry};
use walle_source_postgres::{EnrichSpec, PgEnricher};
use walle_worker::{BuildTransactional, ReplayContext, ReplayResult, WorkerConfig, run_replay};

use super::{Deliver, RunRequest, SetupError};
use crate::check::{scrub_leaves, string_leaves};
use crate::config::{Config, PipelineConfig};
use crate::registry::default_sink_registry;
use crate::run::{
    PipelineEnricher, PipelineSink, build_sink, build_transform, enrich_slots, worker_config,
};

/// The pipelines of this process, as [`Deliver`].
pub(crate) struct PipelineReplays {
    config: Arc<Config>,
    /// Each source's view of the log, without the live workers' metrics.
    logs: BTreeMap<String, Arc<dyn LogStore>>,
    schemas: Arc<dyn SchemaRegistry>,
    /// Each pipeline's pause.
    pauses: BTreeMap<String, PauseGate>,
    /// Its sinks record no request metrics: those are live delivery's.
    registry: Arc<SinkRegistry>,
}

impl PipelineReplays {
    pub fn new(
        config: Arc<Config>,
        logs: BTreeMap<String, Arc<dyn LogStore>>,
        schemas: Arc<dyn SchemaRegistry>,
        pauses: BTreeMap<String, PauseGate>,
    ) -> Self {
        Self {
            config,
            logs,
            schemas,
            pauses,
            registry: Arc::new(default_sink_registry()),
        }
    }

    /// `replay`'s pipeline with the replay's target as its sink, or why the config has none.
    fn targeted(&self, replay: &Replay) -> Result<PipelineConfig, String> {
        let id = &replay.pipeline;
        let pipeline = (self.config.pipelines.iter())
            .find(|p| p.id == *id)
            .ok_or_else(|| format!("the config has no pipeline {id} any more"))?;
        // Its ranges are offsets of the other source's log.
        if pipeline.source != replay.namespace.0 {
            return Err(format!(
                "pipeline {id} reads source {} now, and the replay is of source {}",
                pipeline.source, replay.namespace.0
            ));
        }
        let target = replay.target.as_deref();
        pipeline.for_replay(target).map_err(|_| {
            // A member that has it would run the replay instead (see the runner's module docs).
            format!(
                "no running instance has replay target {} of pipeline {id} in its config \
                 (pipelines[].replay.targets)",
                target.unwrap_or_default()
            )
        })
    }

    /// `pipeline`'s enrichments on connections of the replay's own, no more per database than it
    /// has partitions at work. They connect at the first lookup; a database that is away is a
    /// failed lookup, which the replay retries.
    fn enricher(&self, pipeline: &PipelineConfig) -> Option<Arc<dyn Enricher>> {
        let slots = enrich_slots(&self.config);
        let own =
            (slots.into_iter()).filter(|s| self.config.pipelines[s.pipeline].id == pipeline.id);
        let specs: Vec<EnrichSpec> = own.map(|s| s.spec).collect();
        if specs.is_empty() {
            return None;
        }
        let enricher = PgEnricher::capped(specs, self.config.log.replay.parallelism);
        Some(PipelineEnricher::of(pipeline, Arc::new(enricher)))
    }

    /// `pipeline`'s functions in a step of the replay's own.
    #[cfg(feature = "python")]
    async fn functions(
        &self,
        pipeline: &PipelineConfig,
        config: &mut WorkerConfig,
    ) -> Result<(), SetupError> {
        use crate::python::ReplayLoadError;
        use opentelemetry::metrics::MeterProvider as _;
        if pipeline.functions.is_empty() {
            return Ok(());
        }
        let meter = opentelemetry::metrics::noop::NoopMeterProvider::new().meter("walle");
        let load =
            crate::python::load_for_replay(&self.config, &*self.schemas, &meter, &pipeline.id);
        config.python = load.await.map_err(|error| match error {
            ReplayLoadError::Away(why) => SetupError::Retry(why),
            ReplayLoadError::Failed(why) => SetupError::Refused(why),
        })?;
        config.python_max_stuck_calls = self.config.python.max_stuck_calls;
        config.route_fields = (self.registry.route_fields(&pipeline.sink.kind)).unwrap_or(&[]);
        Ok(())
    }

    /// Without the feature a config with functions is refused at the start.
    #[cfg(not(feature = "python"))]
    #[allow(clippy::unused_async)]
    async fn functions(&self, _: &PipelineConfig, _: &mut WorkerConfig) -> Result<(), SetupError> {
        Ok(())
    }

    /// How to build the target's `exactly_once` sink for the replay's own scope. A sink's message
    /// can quote its config, and the message is stored.
    fn transactional(&self, pipeline: &PipelineConfig) -> BuildTransactional {
        let registry = Arc::clone(&self.registry);
        let (sink, interpolated) = (pipeline.sink.clone(), Arc::clone(&pipeline.interpolated));
        Arc::new(move |scope| {
            registry
                .build_transactional(&sink.kind, scope, sink.config.clone())
                .map_err(|mut error| {
                    error.message = interpolated.mask(error.message);
                    error.message = without_config(error.message, &sink.config);
                    error
                })
        })
    }
}

/// `message` without the strings of a sink's `config`.
fn without_config(message: String, config: &serde_json::Value) -> String {
    let mut leaves = Vec::new();
    string_leaves(config, &mut leaves);
    scrub_leaves(message, &leaves)
}

#[async_trait]
impl Deliver for PipelineReplays {
    fn has_target(&self, replay: &Replay) -> bool {
        self.targeted(replay).is_ok()
    }

    async fn prepare(
        &self,
        request: RunRequest,
    ) -> Result<BoxFuture<'static, ReplayResult>, SetupError> {
        let RunRequest {
            replay,
            lease,
            guard,
            first_run,
            stop,
            on_progress,
            on_failure,
            on_loss,
            on_waiting,
            remaining,
        } = request;
        let pipeline = self.targeted(&replay).map_err(SetupError::Refused)?;
        let refused = |error: crate::run::RunError| {
            SetupError::Refused(without_config(error.to_string(), &pipeline.sink.config))
        };
        let log = Arc::clone(&self.logs[&pipeline.source]);
        let schemas = Arc::clone(&self.schemas);
        let transform = build_transform(&self.registry, &pipeline).map_err(refused)?;
        let mut config = worker_config(&pipeline, transform, log.partitions(), lease.epoch);
        config.enricher = self.enricher(&pipeline);
        self.functions(&pipeline, &mut config).await?;
        let python = config.python.clone();
        let mut ctx = if config.delivery == DeliveryGuarantee::ExactlyOnce {
            let build = self.transactional(&pipeline);
            ReplayContext::exactly_once(log, schemas, build, config, lease)
        } else {
            match build_sink(&self.registry, &pipeline).map_err(refused)? {
                PipelineSink::Plain(sink, per_message_outcome) => {
                    config.per_message_outcome = per_message_outcome;
                    ReplayContext::new(log, schemas, sink, config, lease)
                }
                PipelineSink::Transactional(_) => unreachable!("only for exactly_once"),
            }
        };
        ctx = ctx
            .with_parallelism(self.config.log.replay.parallelism as usize)
            .with_progress(on_progress)
            .with_on_failure(on_failure)
            .with_on_loss(on_loss)
            .with_on_waiting(on_waiting)
            .with_remaining(remaining);
        if let Some(guard) = guard {
            ctx = ctx.with_guard(guard);
        }
        if let Some(python) = python {
            ctx = ctx.with_python(python);
        }
        if let Some(pause) = self.pauses.get(&pipeline.id) {
            ctx = ctx.with_pause(pause.clone());
        }
        if first_run {
            ctx = ctx.first_run();
        }
        Ok(Box::pin(
            async move { run_replay(&replay, ctx, stop).await },
        ))
    }
}
