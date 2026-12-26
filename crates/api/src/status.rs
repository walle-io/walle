//! Source and pipeline status (D14, D15): log lag, readiness, parked usage and throughput rates.
//!
//! Everything comes from the system DB: the log, the parking store and the instance registry.
//! Readiness, slot stats and observed pause states are read from the registry, and requested
//! pauses from the pipeline controls, on each request; rates come from heartbeat totals the
//! sampler ([`StatusService::spawn_sampler`]) collects every 5 s.
//! Staleness is judged on the registry's clock, as `GET /api/v1/instances` judges it.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::task::JoinHandle;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;
use walle_core::SourceId;
use walle_core::backfill::{BackfillStore, ThrottleMode};
use walle_core::cluster::ClusterView;
use walle_core::control::{ControlStore, PipelineControl};
use walle_core::emit::BlockMap;
use walle_core::instances::{InstanceListing, InstanceRegistry, Totals};
use walle_core::log::{ConsumerGroup, LogStore};
use walle_core::parking::{ParkedUsage, ParkingStore};
use walle_core::retention::{
    BacklogDiscard, BacklogLimits, Discard, LogRetention, LogUsage, evaluate_backlogs,
};

use crate::catalog::{Catalog, PipelineEntry, SourceEntry};
use crate::cluster::{self, ClusterSource};
use crate::dto::{
    BackfillThrottleState, BackfillThrottleView, Backlog, BacklogState, BacklogView,
    ClusterViewBody, ComponentState, DiscardView, LogLag, LogStatus, ManagedBy, ObservedPause,
    ParkedSummary, PartitionLag, PauseView, PipelineRates, PipelineState, PipelineStatus,
    ReplayTargetView, SinkView, SlotStats, SourceRates, SourceStatus, TablesView, Usage,
    pause_growth_warning,
};
use crate::error::ApiError;
use crate::ops::log::{limits_view, live, live_block_map, source_blocked};
use crate::routes::audit::rfc3339;
use crate::routes::instances::is_stale;

/// How long a pipeline's log lag is served from the cache (D15).
pub const LAG_CACHE: Duration = Duration::from_secs(2);
/// How often the sampler reads the heartbeats.
pub const SAMPLE_EVERY: Duration = Duration::from_secs(5);
/// The window rates are computed over.
pub const RATE_WINDOW: Duration = Duration::from_secs(60);
/// How often a failing backfill throttle read is logged.
pub const THROTTLE_WARN_EVERY: Duration = Duration::from_secs(60);
/// Samples kept per instance: one window of 5 s samples, both ends included.
pub const SAMPLES_KEPT: usize = 13;

/// Builds the status of the configured sources and pipelines.
pub struct StatusService {
    /// Each configured source's view of the log: a pipeline's lag reads its source's.
    logs: BTreeMap<SourceId, Arc<dyn LogStore>>,
    retention: Arc<dyn LogRetention>,
    parking: Arc<dyn ParkingStore>,
    instances: Arc<dyn InstanceRegistry>,
    controls: Arc<dyn ControlStore>,
    catalog: Arc<Catalog>,
    /// The member and lease tables; `None` in `single` mode.
    cluster: Option<Arc<dyn ClusterSource>>,
    /// Where each source's backfill throttle is recorded; `None` shows none.
    backfills: Option<Arc<dyn BackfillStore>>,
    /// When a failed throttle read was last logged; rate-limits the WARN.
    throttle_warned: Mutex<Option<Instant>>,
    lag_cache: Mutex<HashMap<String, (Instant, LogLag)>>,
    /// The log's usage as last read, shared by every pipeline's backlog, with the live block
    /// state it was read under.
    usage_cache: Mutex<Option<(Instant, BlockMap, LogUsage)>>,
    /// Each pipeline's backlog as last built, with the live block state it was built under.
    backlog_cache: Mutex<HashMap<String, (Instant, BlockMap, BacklogView)>>,
    samples: Mutex<Samples>,
}

/// The heartbeat totals the sampler collected.
#[derive(Default)]
struct Samples {
    /// The registry's clock at the last sample; `None` before the first.
    now: Option<i64>,
    /// Each listed instance's samples, oldest first, never empty.
    by_instance: HashMap<Uuid, VecDeque<Sample>>,
}

struct Sample {
    /// The heartbeat's `last_seen`.
    at: i64,
    totals: Totals,
}

fn micros(d: Duration) -> i64 {
    i64::try_from(d.as_micros()).unwrap_or(i64::MAX)
}

/// Logs a system DB error and answers `503`: the error chain may hold a URL.
fn unavailable(what: &'static str) -> impl FnOnce(&dyn std::fmt::Display) -> ApiError {
    move |error| {
        tracing::error!(%error, "cannot read the {what}");
        ApiError::Unavailable(format!("the {what} is unavailable"))
    }
}

impl StatusService {
    pub fn new(
        logs: BTreeMap<SourceId, Arc<dyn LogStore>>,
        retention: Arc<dyn LogRetention>,
        parking: Arc<dyn ParkingStore>,
        instances: Arc<dyn InstanceRegistry>,
        controls: Arc<dyn ControlStore>,
        catalog: Arc<Catalog>,
    ) -> Self {
        Self {
            logs,
            retention,
            parking,
            instances,
            controls,
            catalog,
            cluster: None,
            backfills: None,
            throttle_warned: Mutex::default(),
            lag_cache: Mutex::default(),
            usage_cache: Mutex::default(),
            backlog_cache: Mutex::default(),
            samples: Mutex::default(),
        }
    }

    /// Serves the cluster view (D11) from `cluster`: a `distributed` process.
    #[must_use]
    pub fn with_cluster(mut self, cluster: Option<Arc<dyn ClusterSource>>) -> Self {
        self.cluster = cluster;
        self
    }

    /// Reads each source's backfill throttle ([`SourceStatus::backfill_throttle`]) from
    /// `backfills`.
    #[must_use]
    pub fn with_backfills(mut self, backfills: Arc<dyn BackfillStore>) -> Self {
        self.backfills = Some(backfills);
        self
    }

    /// `source`'s backfill throttle as the reader leader last recorded it.
    ///
    /// The field is informational: a failed read (a system DB not yet migrated to the throttle
    /// table during a rollout, say) shows no throttle and logs a WARN at most every
    /// [`THROTTLE_WARN_EVERY`], rather than failing the whole source status.
    async fn backfill_throttle(&self, source: &str) -> Option<BackfillThrottleView> {
        let store = self.backfills.as_ref()?;
        let t = match store.throttle(&SourceId::from(source)).await {
            Ok(throttle) => throttle?,
            Err(error) => {
                let mut warned = self
                    .throttle_warned
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                let now = Instant::now();
                if warned.is_none_or(|last| now.duration_since(last) >= THROTTLE_WARN_EVERY) {
                    *warned = Some(now);
                    tracing::warn!(
                        source,
                        %error,
                        "reading the backfill throttle failed; the source status shows none"
                    );
                }
                return None;
            }
        };
        Some(BackfillThrottleView {
            state: match t.state {
                ThrottleMode::Running => BackfillThrottleState::Running,
                ThrottleMode::Throttled => BackfillThrottleState::Throttled,
                ThrottleMode::Paused => BackfillThrottleState::Paused,
            },
            reasons: t.reasons,
            limit: t.limit,
            max: t.max,
            updated_at: rfc3339(t.updated_at),
        })
    }

    /// The member and lease tables as of now; `None` in `single` mode.
    async fn cluster_view(&self) -> Result<Option<ClusterView>, ApiError> {
        match &self.cluster {
            Some(cluster) => cluster
                .view()
                .await
                .map(Some)
                .map_err(|e| unavailable("cluster tables")(&e)),
            None => Ok(None),
        }
    }

    /// `GET /api/v1/cluster`: empty in `single` mode.
    pub async fn cluster(&self) -> Result<ClusterViewBody, ApiError> {
        let Some(view) = self.cluster_view().await? else {
            return Ok(cluster::single_body());
        };
        let listing = self.listing().await?;
        Ok(cluster::body("distributed", &view, &listing))
    }

    /// Reads the heartbeats at once and then every [`SAMPLE_EVERY`], until `shutdown` fires
    /// (also mid-read). A failed read is logged when reads start failing, and retried.
    pub fn spawn_sampler(self: Arc<Self>, shutdown: CancellationToken) -> JoinHandle<()> {
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(SAMPLE_EVERY);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            let mut failing = false;
            loop {
                tokio::select! {
                    () = shutdown.cancelled() => return,
                    _ = ticker.tick() => {}
                }
                let listed = tokio::select! {
                    () = shutdown.cancelled() => return,
                    listed = self.instances.list() => listed,
                };
                match listed {
                    Ok(listing) => {
                        if std::mem::take(&mut failing) {
                            tracing::info!("the instance registry is readable again");
                        }
                        self.observe(&listing);
                    }
                    Err(error) if !failing => {
                        failing = true;
                        tracing::warn!(%error, "cannot sample the instance registry for rates");
                    }
                    Err(_) => {}
                }
            }
        })
    }

    /// Records one heartbeat listing: a sample per instance whose heartbeat is new, at most
    /// [`SAMPLES_KEPT`] each. An instance no longer listed (stopped or pruned) is forgotten.
    fn observe(&self, listing: &InstanceListing) {
        let mut samples = self.samples.lock().unwrap_or_else(|e| e.into_inner());
        samples.now = Some(listing.now);
        samples
            .by_instance
            .retain(|id, _| listing.instances.iter().any(|i| i.id == *id));
        for i in &listing.instances {
            let kept = samples.by_instance.entry(i.id).or_default();
            if kept.back().is_some_and(|last| last.at >= i.last_seen) {
                continue;
            }
            if kept.len() == SAMPLES_KEPT {
                kept.pop_front();
            }
            kept.push_back(Sample {
                at: i.last_seen,
                totals: i.report.totals.clone(),
            });
        }
    }

    /// The per-second rate of the total `value` picks: per non-stale instance, the difference
    /// between its first and last sample in the last [`RATE_WINDOW`] over the time between them,
    /// summed. `None` before the first sample, or while an instance has fewer than two.
    fn rate(&self, value: impl Fn(&Totals) -> u64) -> Option<f64> {
        let samples = self.samples.lock().unwrap_or_else(|e| e.into_inner());
        let now = samples.now?;
        let since = now.saturating_sub(micros(RATE_WINDOW));
        let mut sum = 0.0;
        for kept in samples.by_instance.values() {
            if kept.back().is_none_or(|last| is_stale(now, last.at)) {
                continue;
            }
            let mut window = kept.iter().filter(|s| s.at >= since);
            let first = window.next()?;
            let last = window.next_back()?;
            // Samples of one instance have strictly increasing `at`, so the time is never 0.
            let per_sec = value(&last.totals).saturating_sub(value(&first.totals)) as f64
                / ((last.at - first.at) as f64 / 1e6);
            sum += per_sec;
        }
        Some(sum)
    }

    fn pipeline_rates(&self, id: &str) -> PipelineRates {
        let of = |pick: fn(&walle_core::instances::PipelineTotals) -> u64| {
            self.rate(|t| t.pipelines.get(id).map_or(0, pick))
        };
        PipelineRates {
            delivered_per_sec: of(|p| p.delivered),
            failed_per_sec: of(|p| p.failed),
            filtered_per_sec: of(|p| p.filtered),
            parked_per_sec: of(|p| p.parked),
        }
    }

    fn source_rates(&self, id: &str) -> SourceRates {
        SourceRates {
            changes_per_sec: self.rate(|t| t.sources.get(id).copied().unwrap_or(0)),
        }
    }

    /// `Σ_p end(p) − committed(p)` for the pipeline's consumer group, read through its source's
    /// view of the log, cached for [`LAG_CACHE`]; `404` when the pipeline is not configured.
    async fn lag(&self, pipeline: &str) -> Result<LogLag, ApiError> {
        {
            let cache = self.lag_cache.lock().unwrap_or_else(|e| e.into_inner());
            if let Some((at, lag)) = cache.get(pipeline)
                && at.elapsed() < LAG_CACHE
            {
                return Ok(lag.clone());
            }
        }
        let source = &self.pipeline_entry(pipeline)?.description.source;
        let log = self
            .logs
            .get(&SourceId::from(source.as_str()))
            .ok_or_else(|| {
                tracing::error!(%source, "the api has no view of this source's log namespace");
                ApiError::Unavailable("the log is unavailable".into())
            })?;
        let group = ConsumerGroup(pipeline.to_owned());
        let mut partitions = Vec::new();
        for partition in 0..log.partitions() {
            let end = log.end(partition).await;
            let end = end.map_err(|e| unavailable("log")(&e))?.0;
            let committed = log.committed(&group, partition).await;
            let committed = committed
                .map_err(|e| unavailable("log")(&e))?
                .map_or(0, |offset| offset.0);
            partitions.push(PartitionLag {
                partition,
                end,
                committed,
            });
        }
        let lag = LogLag {
            changes: partitions
                .iter()
                .map(|p| p.end.saturating_sub(p.committed))
                .sum(),
            partitions,
        };
        self.lag_cache
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(pipeline.to_owned(), (Instant::now(), lag.clone()));
        Ok(lag)
    }

    /// What the log holds, cached for [`LAG_CACHE`] while the live block state stays `blocks`.
    ///
    /// A block is reported from the heartbeats, which a janitor publishes after it read the log
    /// over a limit. Usage cached before a block changed would show the block with the backlog
    /// before it (a group holding its source while under its limits), so a changed block state
    /// reads the log again: the usage served is never older than the block it is shown with.
    async fn usage(&self, blocks: &BlockMap) -> Result<LogUsage, ApiError> {
        {
            let cache = self.usage_cache.lock().unwrap_or_else(|e| e.into_inner());
            if let Some((at, read_under, usage)) = cache.as_ref()
                && at.elapsed() < LAG_CACHE
                && read_under == blocks
            {
                return Ok(usage.clone());
            }
        }
        let usage = self
            .retention
            .usage()
            .await
            .map_err(|e| unavailable("log")(&e))?;
        *self.usage_cache.lock().unwrap_or_else(|e| e.into_inner()) =
            Some((Instant::now(), blocks.clone(), usage.clone()));
        Ok(usage)
    }

    /// The backlog of `entry` against its limits, cached for [`LAG_CACHE`] while the live block
    /// state stays `blocks` (as [`Self::usage`] is).
    async fn backlog(
        &self,
        entry: &PipelineEntry,
        blocks: &BlockMap,
    ) -> Result<BacklogView, ApiError> {
        let id = &entry.description.id;
        {
            let cache = self.backlog_cache.lock().unwrap_or_else(|e| e.into_inner());
            if let Some((at, built_under, view)) = cache.get(id)
                && at.elapsed() < LAG_CACHE
                && built_under == blocks
            {
                return Ok(view.clone());
            }
        }
        let usage = self.usage(blocks).await?;
        // The partitions too: the namespace part of a backlog with a shared remainder is
        // measured on its namespace's partition (decision N7).
        let own = LogUsage {
            now: usage.now,
            partitions: usage.partitions,
            groups: usage
                .groups
                .into_iter()
                .filter(|g| g.group == *id)
                .collect(),
        };
        let limits = entry.limits;
        let shared_changes = own.groups.iter().map(|g| g.shared_entries).sum();
        let state = evaluate_backlogs(&own, &|_| limits, &|_| None)
            .into_iter()
            .next();
        let discarded = self
            .retention
            .discarded_entries(id)
            .await
            .map_err(|e| unavailable("log")(&e))?;
        let mut view = empty_backlog(&limits);
        view.discarded = discarded;
        view.shared_changes = shared_changes;
        if let Some(state) = state {
            view.changes = state.entries;
            view.bytes = state.bytes;
            view.oldest_age_secs = state.age.map(|age| age.as_secs_f64());
            // `block` holds the source only on the namespace part (decision N7).
            view.state = match limits.discard {
                BacklogDiscard::Block if state.blocks() => BacklogState::Blocking,
                BacklogDiscard::Old if !state.over.is_empty() => BacklogState::Discarding,
                _ => BacklogState::Ok,
            };
        }
        self.backlog_cache
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(id.clone(), (Instant::now(), blocks.clone(), view.clone()));
        Ok(view)
    }

    /// `GET /api/v1/log`: what the log holds, who holds it back and what is orphaned.
    pub async fn log_status(&self) -> Result<LogStatus, ApiError> {
        // The block state first: the usage is then read (or cached) under it.
        let listing = self.listing().await?;
        let usage = self.usage(&live_block_map(&listing)).await?;
        let physical_bytes = self
            .retention
            .physical_bytes()
            .await
            .map_err(|e| unavailable("log")(&e))?;
        let orphans = self
            .retention
            .orphans()
            .await
            .map_err(|e| unavailable("log")(&e))?;
        let configured = self
            .catalog
            .pipelines
            .iter()
            .map(|p| p.description.id.clone())
            .collect();
        let keep = self.catalog.log.keep;
        let holds = crate::ops::log::replay_holds(self.retention.as_ref(), &usage, keep)
            .await
            .map_err(|e| unavailable("log")(&e))?;
        Ok(crate::ops::log::log_status(
            &usage,
            &holds,
            physical_bytes,
            orphans,
            &listing,
            &self.catalog.log,
            &configured,
        ))
    }

    /// `pipeline`'s discards after `after`, oldest first; `404` when it is not configured.
    pub async fn discards(
        &self,
        pipeline: &str,
        after: Option<i64>,
        limit: u32,
    ) -> Result<Vec<DiscardView>, ApiError> {
        self.pipeline_entry(pipeline)?;
        let rows = self
            .retention
            .discards(pipeline, after, limit)
            .await
            .map_err(|e| unavailable("log")(&e))?;
        Ok(rows.into_iter().map(discard_view).collect())
    }

    async fn listing(&self) -> Result<InstanceListing, ApiError> {
        self.instances
            .list()
            .await
            .map_err(|e| unavailable("instance registry")(&e))
    }

    /// Every pipeline, in config order.
    pub async fn pipelines(&self) -> Result<Vec<PipelineStatus>, ApiError> {
        let listing = self.listing().await?;
        let view = self.cluster_view().await?;
        let mut statuses = Vec::with_capacity(self.catalog.pipelines.len());
        for entry in &self.catalog.pipelines {
            statuses.push(self.pipeline_status(entry, &listing, view.as_ref()).await?);
        }
        Ok(statuses)
    }

    /// The pipeline `id`; `404` when it is not configured.
    pub async fn pipeline(&self, id: &str) -> Result<PipelineStatus, ApiError> {
        let entry = self.pipeline_entry(id)?;
        let listing = self.listing().await?;
        let view = self.cluster_view().await?;
        self.pipeline_status(entry, &listing, view.as_ref()).await
    }

    /// The pause state of the pipeline `id`, with `control` as its stored control row (what the
    /// caller just wrote); `404` when it is not configured.
    pub async fn pause(&self, id: &str, control: &PipelineControl) -> Result<PauseView, ApiError> {
        let entry = self.pipeline_entry(id)?;
        let listing = self.listing().await?;
        let mut view = self.pause_view(entry, &listing, Some(control));
        view.backlog.changes = self.lag(id).await?.changes;
        Ok(view)
    }

    /// The catalog entry of the pipeline `id`; `404` when it is not configured.
    pub(crate) fn pipeline_entry(&self, id: &str) -> Result<&PipelineEntry, ApiError> {
        self.catalog
            .pipelines
            .iter()
            .find(|p| p.description.id == id)
            .ok_or_else(|| ApiError::NotFound {
                kind: "pipeline",
                id: id.to_owned(),
            })
    }

    async fn control(&self, id: &str) -> Result<Option<PipelineControl>, ApiError> {
        self.controls
            .get(id)
            .await
            .map_err(|e| unavailable("pipeline controls")(&e))
    }

    /// Every source, in config order.
    pub async fn sources(&self) -> Result<Vec<SourceStatus>, ApiError> {
        let listing = self.listing().await?;
        let view = self.cluster_view().await?;
        let mut sources = Vec::with_capacity(self.catalog.sources.len());
        for entry in &self.catalog.sources {
            let throttle = self.backfill_throttle(&entry.description.id).await;
            sources.push(self.source_from(entry, &listing, view.as_ref(), throttle));
        }
        Ok(sources)
    }

    /// The source `id`; `404` when it is not configured.
    pub async fn source(&self, id: &str) -> Result<SourceStatus, ApiError> {
        let entry = self
            .catalog
            .sources
            .iter()
            .find(|s| s.description.id == id)
            .ok_or_else(|| ApiError::NotFound {
                kind: "source",
                id: id.to_owned(),
            })?;
        let listing = self.listing().await?;
        let view = self.cluster_view().await?;
        let throttle = self.backfill_throttle(id).await;
        Ok(self.source_from(entry, &listing, view.as_ref(), throttle))
    }

    async fn pipeline_status(
        &self,
        entry: &PipelineEntry,
        listing: &InstanceListing,
        view: Option<&ClusterView>,
    ) -> Result<PipelineStatus, ApiError> {
        let id = &entry.description.id;
        let control = self.control(id).await?;
        let mut status = self.pipeline_from(entry, listing, control.as_ref());
        status.lag = self.lag(id).await?;
        status.assignment = view.map(|view| {
            let partitions = u32::try_from(status.lag.partitions.len()).unwrap_or(u32::MAX);
            cluster::assignment(id, partitions, view, listing)
        });
        status.backlog = self.backlog(entry, &live_block_map(listing)).await?;
        status.paused.backlog.changes = status.lag.changes;
        let stats = self
            .parking
            .stats(id)
            .await
            .map_err(|e| unavailable("parking store")(&e))?;
        status.parked = ParkedSummary {
            retrying: usage(stats.retrying),
            dead: usage(stats.dead),
        };
        Ok(status)
    }

    /// The pipeline from the catalog, `listing`, its `control` row and the rates, with no lag
    /// or parked usage.
    fn pipeline_from(
        &self,
        entry: &PipelineEntry,
        listing: &InstanceListing,
        control: Option<&PipelineControl>,
    ) -> PipelineStatus {
        let d = &entry.description;
        let component = format!("worker:{}", d.id);
        let workers = components(listing, &component);
        let paused = self.pause_view(entry, listing, control);
        // Paused once every instance running a worker of the pipeline reports it paused.
        let all_observed = || {
            live(listing)
                .filter(|i| {
                    i.report
                        .readiness
                        .components
                        .iter()
                        .any(|c| c.name == component)
                })
                .all(|i| i.report.paused.get(&d.id) == Some(&true))
        };
        let state = if workers.is_empty() {
            PipelineState::Stopped
        } else if paused.requested && all_observed() {
            PipelineState::Paused
        } else if workers.iter().any(|w| !w.ready || !w.degraded.is_empty()) {
            PipelineState::Degraded
        } else {
            PipelineState::Running
        };
        let mut degraded_reasons: Vec<String> = Vec::new();
        for reason in workers.iter().flat_map(|w| &w.degraded) {
            if !degraded_reasons.contains(reason) {
                degraded_reasons.push(reason.clone());
            }
        }
        PipelineStatus {
            id: d.id.clone(),
            managed_by: ManagedBy::Yaml,
            source: d.source.clone(),
            sink: SinkView {
                kind: d.sink_kind.clone(),
                delivery: d.delivery.clone(),
            },
            replay_targets: entry
                .replay_targets
                .iter()
                .map(|(name, to)| ReplayTargetView {
                    name: name.clone(),
                    kind: to.kind.clone(),
                    delivery: to.delivery.clone(),
                    routed_by: to.routed_by.clone(),
                })
                .collect(),
            tables: TablesView {
                include: d.tables_include.clone(),
                exclude: d.tables_exclude.clone(),
            },
            ops: d.ops.clone(),
            filter: d.filter.clone(),
            route: d.route.clone(),
            columns: d.columns.clone(),
            on_failure: d.on_failure.clone(),
            state,
            workers,
            degraded_reasons,
            lag: LogLag {
                changes: 0,
                partitions: Vec::new(),
            },
            backlog: empty_backlog(&entry.limits),
            parked: ParkedSummary {
                retrying: usage(ParkedUsage::default()),
                dead: usage(ParkedUsage::default()),
            },
            rates: self.pipeline_rates(&d.id),
            paused,
            assignment: None,
        }
    }

    /// The pause state from `control` and `listing`, with a backlog of 0 changes (the caller
    /// fills in the lag).
    fn pause_view(
        &self,
        entry: &PipelineEntry,
        listing: &InstanceListing,
        control: Option<&PipelineControl>,
    ) -> PauseView {
        let d = &entry.description;
        let observed = live(listing)
            .filter_map(|i| {
                i.report.paused.get(&d.id).map(|&paused| ObservedPause {
                    instance: i.id,
                    hostname: i.hostname.clone(),
                    paused,
                })
            })
            .collect();
        let requested = control.is_some_and(|c| c.paused);
        PauseView {
            requested,
            reason: control.and_then(|c| c.reason.clone()),
            changed_by: control.map(|c| c.changed_by.clone()),
            changed_at: control.map(|c| rfc3339(c.changed_at)),
            observed,
            backlog: Backlog {
                changes: 0,
                ingest_per_sec: self.source_rates(&d.source).changes_per_sec,
            },
            warnings: match requested {
                true => vec![pause_growth_warning(&entry.limits)],
                false => Vec::new(),
            },
        }
    }

    fn source_from(
        &self,
        entry: &SourceEntry,
        listing: &InstanceListing,
        view: Option<&ClusterView>,
        backfill_throttle: Option<BackfillThrottleView>,
    ) -> SourceStatus {
        let d = &entry.description;
        let (leader, standbys) = match view {
            Some(view) => {
                let (leader, standbys) = cluster::leader_and_standbys(&d.id, view, listing);
                (leader, Some(standbys))
            }
            None => (None, None),
        };
        let slot_stats = live(listing)
            .filter_map(|i| {
                let slot = i.report.slots.iter().find(|s| s.source == d.id)?;
                Some((i.last_seen, i.id, slot))
            })
            .max_by_key(|(last_seen, _, _)| *last_seen)
            .map(|(_, instance, slot)| SlotStats {
                instance,
                lag_bytes: slot.lag_bytes,
                wal_status: slot.wal_status.clone(),
                active: slot.active,
            });
        SourceStatus {
            id: d.id.clone(),
            managed_by: ManagedBy::Yaml,
            publication: d.publication.clone(),
            slot: d.slot.clone(),
            connection: d.connection.clone(),
            initial_snapshot: d.initial_snapshot,
            readers: components(listing, &format!("reader:{}", d.id)),
            slot_stats,
            leader,
            standbys,
            rates: self.source_rates(&d.id),
            // Its own entry only (decision N7): another source's block leaves it reading.
            blocked: source_blocked(listing, &d.id),
            backfill_throttle,
        }
    }
}

fn empty_backlog(limits: &BacklogLimits) -> BacklogView {
    BacklogView {
        changes: 0,
        bytes: 0,
        oldest_age_secs: None,
        limits: limits_view(limits),
        state: BacklogState::Ok,
        discarded: 0,
        shared_changes: 0,
    }
}

fn discard_view((seq, d): (i64, Discard)) -> DiscardView {
    DiscardView {
        seq,
        partition: d.partition,
        from: d.from.0,
        to: d.to.0,
        entries: d.entries,
        kind: d.kind.as_str().to_owned(),
        reason: d.reason.as_str().to_owned(),
        at: rfc3339(d.at),
    }
}

/// Every non-stale instance's component called `name`.
fn components(listing: &InstanceListing, name: &str) -> Vec<ComponentState> {
    live(listing)
        .flat_map(|i| {
            i.report
                .readiness
                .components
                .iter()
                .filter(|c| c.name == name)
                .map(|c| ComponentState {
                    instance: i.id,
                    hostname: i.hostname.clone(),
                    ready: c.ready,
                    degraded: c.degraded.clone(),
                })
        })
        .collect()
}

fn usage(u: ParkedUsage) -> Usage {
    Usage {
        messages: u.messages,
        bytes: u.bytes,
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::Arc;
    use std::time::Duration;

    use walle_core::health::ComponentStatus;
    use walle_core::instances::{Instance, InstanceListing, PipelineTotals, SlotReport};
    use walle_core::log::{ConsumerGroup, ConsumerLease, LogStore, Offset, WriterLease};
    use walle_testkit::instances_conformance::instance;
    use walle_testkit::{MemoryControls, MemoryInstances, MemoryLog, MemoryParking};

    use super::*;
    use crate::catalog::{
        Catalog, PipelineDescription, PipelineEntry, SourceDescription, SourceEntry,
    };
    use crate::dto::PipelineState;

    /// Micros of the registry clock in these tests: far from this host's clock.
    const T0: i64 = 1_800_000_000_000_000;
    const SEC: i64 = 1_000_000;

    fn catalog() -> Catalog {
        let source = SourceEntry {
            description: SourceDescription {
                id: "main".into(),
                connection: "postgres://r@src:5432/app".into(),
                publication: "walle_pub".into(),
                slot: "walle_apply_main".into(),
                initial_snapshot: false,
                published_tables: None,
                namespace: None,
            },
        };
        let pipeline = PipelineEntry {
            description: PipelineDescription {
                id: "orders".into(),
                source: "main".into(),
                sink_kind: "webhook".into(),
                delivery: "at_least_once".into(),
                tables_include: Some(vec!["public.orders".into()]),
                tables_exclude: Vec::new(),
                ops: vec!["insert".into()],
                filter: None,
                route: BTreeMap::new(),
                columns: Vec::new(),
                enrich: Vec::new(),
                functions: Vec::new(),
                on_failure: "retry".into(),
                backlog: "max_bytes 10.0 GiB (default)".into(),
                on_transform_error: "dead".into(),
                initial_snapshot: false,
                selected_tables: None,
            },
            exhausted_skip: false,
            replay_targets: Default::default(),
            limits: walle_core::retention::BacklogLimits::default(),
            transform: Arc::new(walle_transform::Transform::identity()),
        };
        Catalog::new(vec![source], vec![pipeline], b"{}")
    }

    struct Fixture {
        log: Arc<MemoryLog>,
        instances: Arc<MemoryInstances>,
        controls: Arc<MemoryControls>,
        status: StatusService,
    }

    fn fixture(partitions: u32) -> Fixture {
        let log = Arc::new(MemoryLog::new(partitions));
        let instances = Arc::new(MemoryInstances::new());
        let controls = Arc::new(MemoryControls::new());
        let status = StatusService::new(
            crate::state::Stores::log_of("main", log.clone()),
            log.clone(),
            Arc::new(MemoryParking::new()),
            instances.clone(),
            controls.clone(),
            Arc::new(catalog()),
        );
        Fixture {
            log,
            instances,
            controls,
            status,
        }
    }

    async fn append(log: &MemoryLog, partition: u32, changes: u64) {
        let lease = WriterLease {
            writer: format!("reader:{partition}"),
            epoch: 1,
        };
        let batch = (0..changes)
            .map(|n| walle_testkit::change("main", n + 1, i64::try_from(n).unwrap()))
            .collect();
        log.append(&lease, partition, batch).await.unwrap();
    }

    async fn commit(log: &MemoryLog, partition: u32, next: u64) {
        let lease = ConsumerLease {
            member: "m".into(),
            epoch: 1,
        };
        log.commit(
            &ConsumerGroup("orders".into()),
            &lease,
            partition,
            Offset(next),
        )
        .await
        .unwrap();
    }

    /// An instance at `last_seen` whose only component is `worker:orders` (`ready`), whose
    /// `orders` pipeline delivered `delivered` changes, and that reports no pause state.
    fn worker(id: u128, last_seen: i64, delivered: u64, ready: bool) -> Instance {
        let mut i = instance(id);
        i.last_seen = last_seen;
        i.report.paused = BTreeMap::new();
        i.report.readiness.components = vec![ComponentStatus {
            name: "worker:orders".into(),
            ready,
            role_state: None,
            degraded: Vec::new(),
        }];
        i.report.totals.sources = BTreeMap::from([("main".into(), delivered * 2)]);
        i.report.totals.pipelines = BTreeMap::from([(
            "orders".into(),
            PipelineTotals {
                delivered,
                ..PipelineTotals::default()
            },
        )]);
        i
    }

    fn listing(now: i64, instances: Vec<Instance>) -> InstanceListing {
        InstanceListing { now, instances }
    }

    #[tokio::test]
    async fn lag_is_end_minus_committed_per_partition() {
        let f = fixture(4);
        for (partition, changes) in [(0, 5), (1, 3), (2, 7), (3, 0)] {
            append(&f.log, partition, changes).await;
        }
        commit(&f.log, 0, 2).await;
        commit(&f.log, 2, 7).await;
        let lag = f.status.lag("orders").await.unwrap();
        // Partition 0: 5 - 2; partition 1, never committed: 3 - 0; the rest: 0.
        assert_eq!(lag.changes, 6, "{lag:?}");
        let rows: Vec<(u32, u64, u64)> = lag
            .partitions
            .iter()
            .map(|p| (p.partition, p.end, p.committed))
            .collect();
        assert_eq!(rows, [(0, 5, 2), (1, 3, 0), (2, 7, 7), (3, 0, 0)]);
    }

    /// Each pipeline's lag reads its own source's view of the log (plan 12c): the same group
    /// name in another namespace, and another source's appends, do not count.
    #[tokio::test]
    async fn lag_reads_each_pipelines_own_namespace() {
        use walle_core::log::LogNamespaces as _;
        let log = Arc::new(MemoryLog::new(1));
        let base = catalog();
        let source = |id: &str| SourceEntry {
            description: SourceDescription {
                id: id.into(),
                ..base.sources[0].description.clone()
            },
        };
        let pipeline = |id: &str, source: &str| PipelineEntry {
            description: PipelineDescription {
                id: id.into(),
                source: source.into(),
                ..base.pipelines[0].description.clone()
            },
            exhausted_skip: false,
            replay_targets: Default::default(),
            limits: BacklogLimits::default(),
            transform: Arc::clone(&base.pipelines[0].transform),
        };
        let catalog = Catalog::new(
            vec![source("main"), source("billing")],
            vec![pipeline("orders", "main"), pipeline("bills", "billing")],
            b"{}",
        );
        let mut logs = BTreeMap::new();
        for source in ["main", "billing"] {
            let id = SourceId::from(source);
            logs.insert(id.clone(), log.open(&id).await.unwrap());
        }
        for (source, n) in [("main", 5), ("billing", 3)] {
            let lease = WriterLease {
                writer: format!("reader:{source}"),
                epoch: 1,
            };
            let changes = (1..=n)
                .map(|lsn| walle_testkit::change(source, lsn, 1))
                .collect();
            logs[&SourceId::from(source)]
                .append(&lease, 0, changes)
                .await
                .unwrap();
        }
        let status = StatusService::new(
            logs,
            log.clone(),
            Arc::new(MemoryParking::new()),
            Arc::new(MemoryInstances::new()),
            Arc::new(MemoryControls::new()),
            Arc::new(catalog),
        );
        assert_eq!(status.lag("orders").await.unwrap().changes, 5);
        assert_eq!(status.lag("bills").await.unwrap().changes, 3);
        assert!(matches!(
            status.lag("nope").await,
            Err(ApiError::NotFound { .. })
        ));
    }

    #[tokio::test(start_paused = true)]
    async fn lag_is_cached_for_two_seconds() {
        let f = fixture(1);
        append(&f.log, 0, 4).await;
        assert_eq!(f.status.lag("orders").await.unwrap().changes, 4);
        commit(&f.log, 0, 3).await;
        tokio::time::advance(Duration::from_millis(1_999)).await;
        assert_eq!(f.status.lag("orders").await.unwrap().changes, 4, "cached");
        tokio::time::advance(Duration::from_millis(1)).await;
        assert_eq!(f.status.lag("orders").await.unwrap().changes, 1, "expired");
    }

    #[tokio::test]
    async fn rates_from_two_heartbeats() {
        let f = fixture(1);
        f.status
            .observe(&listing(T0, vec![worker(1, T0, 100, true)]));
        f.status.observe(&listing(
            T0 + 30 * SEC,
            vec![worker(1, T0 + 30 * SEC, 400, true)],
        ));
        let rates = f.status.pipeline_rates("orders");
        assert_eq!(rates.delivered_per_sec, Some(10.0));
        assert_eq!(rates.failed_per_sec, Some(0.0));
        assert_eq!(f.status.source_rates("main").changes_per_sec, Some(20.0));
    }

    #[tokio::test]
    async fn rates_use_the_last_60_seconds_and_13_samples() {
        let f = fixture(1);
        // 0/s for the first 40 s, then 10/s: only the last 60 s count.
        for n in 0..=20 {
            let at = T0 + n * 5 * SEC;
            let delivered = u64::try_from((n - 8).max(0) * 50).unwrap();
            f.status
                .observe(&listing(at, vec![worker(1, at, delivered, true)]));
        }
        let rates = f.status.pipeline_rates("orders");
        assert_eq!(rates.delivered_per_sec, Some(10.0));
        let kept = f.status.samples.lock().unwrap().by_instance[&instance(1).id].len();
        assert_eq!(kept, 13);
    }

    #[tokio::test]
    async fn rates_sum_instances_and_survive_restart() {
        let f = fixture(1);
        let (a, b, c) = (1, 2, 3);
        f.status.observe(&listing(
            T0,
            vec![worker(a, T0, 100, true), worker(b, T0, 0, true)],
        ));
        let t = T0 + 30 * SEC;
        f.status.observe(&listing(
            t,
            vec![worker(a, t, 400, true), worker(b, t, 150, true)],
        ));
        assert_eq!(
            f.status.pipeline_rates("orders").delivered_per_sec,
            Some(15.0)
        );

        // A stops and is removed; C starts from 0.
        let t = T0 + 35 * SEC;
        f.status.observe(&listing(
            t,
            vec![worker(b, t, 175, true), worker(c, t, 0, true)],
        ));
        assert_eq!(
            f.status.pipeline_rates("orders").delivered_per_sec,
            None,
            "C has one sample"
        );
        let t = T0 + 40 * SEC;
        f.status.observe(&listing(
            t,
            vec![worker(b, t, 200, true), worker(c, t, 50, true)],
        ));
        // B: 200 over 40 s; C: 50 over 5 s. A's samples are gone, so nothing goes negative.
        assert_eq!(
            f.status.pipeline_rates("orders").delivered_per_sec,
            Some(15.0)
        );
    }

    #[tokio::test]
    async fn rates_null_with_one_sample() {
        let f = fixture(1);
        let rates = f.status.pipeline_rates("orders");
        assert_eq!(rates.delivered_per_sec, None, "never sampled");
        f.status
            .observe(&listing(T0, vec![worker(1, T0, 100, true)]));
        // The same heartbeat read twice is one sample.
        f.status
            .observe(&listing(T0 + 5 * SEC, vec![worker(1, T0, 100, true)]));
        let rates = f.status.pipeline_rates("orders");
        assert_eq!(rates.delivered_per_sec, None);
        assert_eq!(rates.parked_per_sec, None);
        assert_eq!(f.status.source_rates("main").changes_per_sec, None);
    }

    #[tokio::test]
    async fn sampler_samples_and_stops_on_shutdown() {
        let f = fixture(1);
        f.instances.heartbeat(&worker(1, 0, 0, true)).await.unwrap();
        let status = Arc::new(f.status);
        let shutdown = CancellationToken::new();
        let sampler = Arc::clone(&status).spawn_sampler(shutdown.clone());
        tokio::time::timeout(Duration::from_secs(5), async {
            while status.samples.lock().unwrap().by_instance.is_empty() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the first sample is taken at once");
        shutdown.cancel();
        tokio::time::timeout(Duration::from_secs(1), sampler)
            .await
            .expect("the sampler stops on shutdown")
            .unwrap();
    }

    /// A ready worker that reports degraded reasons (a stuck Python call, a function failing
    /// its type check) makes the pipeline degraded; its reasons are listed per worker and once
    /// over the pipeline, and clear with the next heartbeat without them.
    #[tokio::test]
    async fn state_degraded_when_a_worker_reports_degraded_reasons() {
        const STUCK: &str = "python function f is stuck (call abandoned after 1s)";
        const TYPES: &str = "function f: type check failed: 9:15: error[invalid-typed-dict-key] x";
        let f = fixture(1);
        let degraded = |id, reasons: &[&str]| {
            let mut i = worker(id, 0, 0, true);
            i.report.readiness.components[0].degraded =
                reasons.iter().map(|r| (*r).to_owned()).collect();
            i
        };
        f.instances
            .heartbeat(&degraded(1, &[STUCK, TYPES]))
            .await
            .unwrap();
        f.instances.heartbeat(&degraded(2, &[TYPES])).await.unwrap();
        let status = f.status.pipeline("orders").await.unwrap();
        assert_eq!(status.state, PipelineState::Degraded);
        assert_eq!(status.degraded_reasons, [STUCK, TYPES]);
        assert_eq!(status.workers[0].degraded, [STUCK, TYPES]);
        assert_eq!(status.workers[1].degraded, [TYPES]);
        assert!(status.workers.iter().all(|w| w.ready));
        let json = serde_json::to_value(&status).unwrap();
        assert_eq!(json["degraded_reasons"], serde_json::json!([STUCK, TYPES]));

        f.instances.heartbeat(&degraded(1, &[])).await.unwrap();
        f.instances.heartbeat(&degraded(2, &[])).await.unwrap();
        let status = f.status.pipeline("orders").await.unwrap();
        assert_eq!(status.state, PipelineState::Running);
        assert!(status.degraded_reasons.is_empty());
    }

    #[tokio::test]
    async fn state_degraded_when_a_worker_not_ready() {
        let f = fixture(1);
        f.instances.heartbeat(&worker(1, 0, 0, true)).await.unwrap();
        f.instances
            .heartbeat(&worker(2, 0, 0, false))
            .await
            .unwrap();
        let status = f.status.pipeline("orders").await.unwrap();
        assert_eq!(status.state, PipelineState::Degraded);
        let ready: Vec<bool> = status.workers.iter().map(|w| w.ready).collect();
        assert_eq!(ready, [true, false]);
        assert_eq!(status.workers[1].hostname, "host-2");

        f.instances.remove(instance(2).id).await.unwrap();
        let status = f.status.pipeline("orders").await.unwrap();
        assert_eq!(status.state, PipelineState::Running);
    }

    #[tokio::test]
    async fn state_stopped_without_live_workers() {
        let f = fixture(1);
        let status = f.status.pipeline("orders").await.unwrap();
        assert_eq!(status.state, PipelineState::Stopped);
        assert!(status.workers.is_empty());

        // A reader-only instance runs no worker of this pipeline.
        let mut reader = instance(1);
        reader.report.readiness.components = vec![ComponentStatus {
            name: "reader:main".into(),
            ready: true,
            role_state: None,
            degraded: Vec::new(),
        }];
        f.instances.heartbeat(&reader).await.unwrap();
        let status = f.status.pipeline("orders").await.unwrap();
        assert_eq!(status.state, PipelineState::Stopped);
        let source = f.status.source("main").await.unwrap();
        assert_eq!(source.readers.len(), 1);
        assert!(source.readers[0].ready);
    }

    #[tokio::test]
    async fn stale_instances_are_ignored() {
        let f = fixture(1);
        let now = T0 + 60 * SEC;
        let mut stale = worker(1, now - 30 * SEC - 1, 0, true);
        stale.report.slots = vec![SlotReport {
            source: "main".into(),
            slot: "walle_apply_main".into(),
            lag_bytes: Some(1),
            wal_status: Some("lost".into()),
            active: false,
        }];
        stale.report.paused = BTreeMap::from([("orders".into(), true)]);
        let mut fresh = worker(2, now - 30 * SEC, 0, true);
        fresh.report.slots = vec![SlotReport {
            lag_bytes: Some(2),
            wal_status: Some("reserved".into()),
            active: true,
            ..stale.report.slots[0].clone()
        }];
        fresh.report.paused = BTreeMap::from([("orders".into(), false)]);
        let mut older = worker(3, now - 20 * SEC, 0, true);
        older.report.slots = Vec::new();
        let mut freshest = worker(4, now - 10 * SEC, 0, true);
        freshest.report.slots = vec![SlotReport {
            lag_bytes: Some(4),
            ..fresh.report.slots[0].clone()
        }];
        let listed = listing(now, vec![stale, fresh, older, freshest]);

        let status = f
            .status
            .pipeline_from(&f.status.catalog.pipelines[0], &listed, None);
        let workers: Vec<String> = status.workers.iter().map(|w| w.hostname.clone()).collect();
        assert_eq!(workers, ["host-2", "host-3", "host-4"]);
        assert!(!status.paused.requested);
        assert_eq!(status.paused.observed.len(), 1);
        assert_eq!(status.paused.observed[0].hostname, "host-2");
        assert!(!status.paused.observed[0].paused);

        let source = f
            .status
            .source_from(&f.status.catalog.sources[0], &listed, None, None);
        assert_eq!(source.readers.len(), 0, "no reader components");
        let slot = source.slot_stats.unwrap();
        assert_eq!(slot.lag_bytes, Some(4), "the freshest non-stale sample");
        assert_eq!(slot.instance, instance(4).id);

        // Only the stale instance: stopped, no slot.
        let only_stale = listing(now, vec![worker(1, now - 31 * SEC, 0, true)]);
        let status = f
            .status
            .pipeline_from(&f.status.catalog.pipelines[0], &only_stale, None);
        assert_eq!(status.state, PipelineState::Stopped);
        let source = f
            .status
            .source_from(&f.status.catalog.sources[0], &only_stale, None, None);
        assert!(source.slot_stats.is_none());

        // A stale instance's samples do not count toward rates, nor make them null.
        f.status.observe(&listing(T0, vec![worker(1, T0, 0, true)]));
        let t = T0 + 30 * SEC;
        f.status.observe(&listing(
            t,
            vec![worker(1, T0, 0, true), worker(2, t - 25 * SEC, 0, true)],
        ));
        f.status.observe(&listing(
            T0 + 40 * SEC,
            vec![worker(1, T0, 0, true), worker(2, T0 + 40 * SEC, 350, true)],
        ));
        assert_eq!(
            f.status.pipeline_rates("orders").delivered_per_sec,
            Some(10.0)
        );
    }

    /// `worker(..)` reporting `paused` for `orders` (`None`: no pause state, an older binary).
    fn pausable(id: u128, paused: Option<bool>) -> Instance {
        let mut i = worker(id, 0, 0, true);
        i.report.paused = paused
            .map(|p| BTreeMap::from([("orders".into(), p)]))
            .unwrap_or_default();
        i
    }

    #[tokio::test]
    async fn state_paused_once_every_worker_observes() {
        use walle_core::control::ControlStore as _;
        let f = fixture(1);
        f.instances
            .heartbeat(&pausable(1, Some(true)))
            .await
            .unwrap();
        f.instances
            .heartbeat(&pausable(2, Some(false)))
            .await
            .unwrap();
        // Every worker paused but nobody asked: still running.
        f.instances
            .heartbeat(&pausable(2, Some(true)))
            .await
            .unwrap();
        let status = f.status.pipeline("orders").await.unwrap();
        assert_eq!(status.state, PipelineState::Running);
        assert!(!status.paused.requested);

        f.controls
            .set_paused("orders", true, Some("deploy"), "alice")
            .await
            .unwrap();
        let status = f.status.pipeline("orders").await.unwrap();
        assert_eq!(status.state, PipelineState::Paused);
        assert!(status.paused.requested);
        assert_eq!(status.paused.reason.as_deref(), Some("deploy"));
        assert_eq!(status.paused.changed_by.as_deref(), Some("alice"));
        assert!(status.paused.changed_at.is_some());
        assert_eq!(status.paused.observed.len(), 2);

        // One worker has not observed it yet: the state it had.
        f.instances
            .heartbeat(&pausable(2, Some(false)))
            .await
            .unwrap();
        let status = f.status.pipeline("orders").await.unwrap();
        assert_eq!(status.state, PipelineState::Running);
        let mut not_ready = pausable(2, Some(false));
        not_ready.report.readiness.components[0].ready = false;
        f.instances.heartbeat(&not_ready).await.unwrap();
        let status = f.status.pipeline("orders").await.unwrap();
        assert_eq!(status.state, PipelineState::Degraded);
        // A worker that reports no pause state never observes one.
        f.instances.heartbeat(&pausable(2, None)).await.unwrap();
        let status = f.status.pipeline("orders").await.unwrap();
        assert_eq!(status.state, PipelineState::Running);
        assert_eq!(status.paused.observed.len(), 1);

        // No worker at all: stopped, whatever was asked.
        f.instances.remove(instance(1).id).await.unwrap();
        f.instances.remove(instance(2).id).await.unwrap();
        let status = f.status.pipeline("orders").await.unwrap();
        assert_eq!(status.state, PipelineState::Stopped);
        assert!(status.paused.requested);
    }

    #[tokio::test]
    async fn pause_view_reports_backlog_and_growth_warning() {
        use walle_core::control::ControlStore as _;
        let f = fixture(2);
        append(&f.log, 0, 4).await;
        append(&f.log, 1, 3).await;
        commit(&f.log, 0, 1).await;
        // The source reads 20 changes/s: `worker` reports twice its deliveries as source reads.
        f.status
            .observe(&listing(T0, vec![worker(1, T0, 100, true)]));
        f.status.observe(&listing(
            T0 + 30 * SEC,
            vec![worker(1, T0 + 30 * SEC, 400, true)],
        ));

        let resumed = f.status.pipeline("orders").await.unwrap();
        assert!(resumed.paused.warnings.is_empty(), "not paused, no warning");
        assert_eq!(resumed.paused.backlog.changes, 6);
        assert_eq!(resumed.paused.changed_by, None, "never set");

        let control = f
            .controls
            .set_paused("orders", true, None, "alice")
            .await
            .unwrap();
        let view = f.status.pause("orders", &control).await.unwrap();
        assert!(view.requested);
        assert_eq!(view.backlog.changes, 6, "the log lag");
        assert_eq!(view.backlog.ingest_per_sec, Some(20.0));
        assert_eq!(
            view.warnings,
            [pause_growth_warning(&BacklogLimits::default())],
            "built from the pipeline's limits"
        );
        let status = f.status.pipeline("orders").await.unwrap();
        assert_eq!(status.paused.warnings, view.warnings);
        assert_eq!(status.paused.backlog.ingest_per_sec, Some(20.0));

        assert!(matches!(
            f.status.pause("nope", &control).await,
            Err(ApiError::NotFound { .. })
        ));
    }

    /// Delegates to a [`MemoryBackfills`](walle_testkit::MemoryBackfills) except `throttle`,
    /// which fails (a system DB without the throttle table, say).
    struct ThrottleFails(walle_testkit::MemoryBackfills);

    #[async_trait::async_trait]
    impl BackfillStore for ThrottleFails {
        async fn create(
            &self,
            new: walle_core::backfill::NewBackfill,
        ) -> Result<walle_core::backfill::Backfill, walle_core::backfill::BackfillError> {
            self.0.create(new).await
        }
        async fn create_initial(
            &self,
            source: &SourceId,
            initial: &str,
            pipelines: Option<Vec<String>>,
            tables: Vec<(String, String)>,
        ) -> Result<Vec<walle_core::backfill::Backfill>, walle_core::backfill::BackfillError>
        {
            self.0
                .create_initial(source, initial, pipelines, tables)
                .await
        }
        async fn get(
            &self,
            id: &str,
        ) -> Result<Option<walle_core::backfill::Backfill>, walle_core::backfill::BackfillError>
        {
            self.0.get(id).await
        }
        async fn list(
            &self,
            source: Option<&SourceId>,
            states: &[walle_core::backfill::BackfillState],
        ) -> Result<Vec<walle_core::backfill::Backfill>, walle_core::backfill::BackfillError>
        {
            self.0.list(source, states).await
        }
        async fn start(
            &self,
            id: &str,
            estimated_rows: Option<u64>,
            plan: walle_core::backfill::StartPlan,
            fence: Option<&WriterLease>,
        ) -> Result<walle_core::backfill::Backfill, walle_core::backfill::BackfillError> {
            self.0.start(id, estimated_rows, plan, fence).await
        }
        async fn chunk_done(
            &self,
            id: &str,
            range: u32,
            done: walle_core::backfill::ChunkDone,
            fence: Option<&WriterLease>,
        ) -> Result<walle_core::backfill::Backfill, walle_core::backfill::BackfillError> {
            self.0.chunk_done(id, range, done, fence).await
        }
        async fn record_key(
            &self,
            id: &str,
            key_source: walle_core::backfill::KeySource,
            key_columns: Vec<String>,
            fence: Option<&WriterLease>,
        ) -> Result<walle_core::backfill::Backfill, walle_core::backfill::BackfillError> {
            self.0.record_key(id, key_source, key_columns, fence).await
        }
        async fn note_error(
            &self,
            id: &str,
            error: &str,
            fence: Option<&WriterLease>,
        ) -> Result<walle_core::backfill::Backfill, walle_core::backfill::BackfillError> {
            self.0.note_error(id, error, fence).await
        }
        async fn fail(
            &self,
            id: &str,
            error: &str,
            fence: Option<&WriterLease>,
        ) -> Result<walle_core::backfill::Backfill, walle_core::backfill::BackfillError> {
            self.0.fail(id, error, fence).await
        }
        async fn cancel(
            &self,
            id: &str,
        ) -> Result<walle_core::backfill::Backfill, walle_core::backfill::BackfillError> {
            self.0.cancel(id).await
        }
        async fn record_throttle(
            &self,
            source: &SourceId,
            view: &walle_core::backfill::ThrottleView,
            fence: Option<&WriterLease>,
        ) -> Result<(), walle_core::backfill::BackfillError> {
            self.0.record_throttle(source, view, fence).await
        }
        async fn throttle(
            &self,
            _source: &SourceId,
        ) -> Result<Option<walle_core::backfill::ThrottleView>, walle_core::backfill::BackfillError>
        {
            Err(walle_core::backfill::BackfillError::Backend(
                "relation \"walle.backfill_throttle\" does not exist".into(),
            ))
        }
    }

    #[tokio::test]
    async fn a_failed_throttle_read_shows_no_throttle_instead_of_failing() {
        let f = fixture(1);
        let status = f.status.with_backfills(Arc::new(ThrottleFails(
            walle_testkit::MemoryBackfills::new(),
        )));

        let sources = status.sources().await.expect("the listing still answers");
        assert_eq!(sources.len(), 1);
        assert_eq!(sources[0].backfill_throttle, None);
        let source = status
            .source("main")
            .await
            .expect("the source still answers");
        assert_eq!(source.backfill_throttle, None);
    }
}
