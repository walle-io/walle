//! The log janitor (D1, D2, D4, D7, D9, D12): one task per process with the `reader` or `worker`
//! role. Every `log.retention.interval` it measures the log, publishes the block state to this
//! process's readers, raises the floors of `discard: old` pipelines over a limit, trims what no
//! consumer group needs, vacuums after trims, and judges and forgets orphaned groups.
//!
//! The `VACUUM` runs in a task of its own, at most one at a time per janitor, so a long one never
//! holds up the usage reads, the block state, trims or floor raises; it is aborted with the
//! janitor.
//!
//! Every instance runs one; the store's try-locks decide who trims a partition, raises a group's
//! floors or vacuums in a tick (D2). Usage reads run everywhere, so every janitor reports the
//! same gauges.
//!
//! **Orphans never block** (D4, execution ruling): a group in no running instance's config is
//! left out of the block state whatever its backlog. It still holds retention until it is
//! forgotten, and is reported, warned about and measured like any group.
//!
//! **`block` per source** (decision N7): a group over a `discard: block` limit holds only its
//! own source's reader, judged on the namespace part of its backlog (the shared remainder never
//! blocks). The block state is a [`BlockMap`] of the sources held.
//!
//! **Unconsumed namespaces** (decision N8): a namespace no group reads is measured from its log
//! start against the default `log.backlog`. Under `block` its source's reader waits at the
//! limit; under `discard: old` the janitor trims it from the front to the limit and records a
//! discard with an empty pipeline and the namespace.
//!
//! **Replays.** A replay's group (`<pipeline>~<replay id>`) holds the log like any, but never
//! blocks a source, gets no floor and is never an orphan (`walle_core::retention`, "Replay
//! groups"). Instead a replay that alone holds more than `log.replay.max_backlog` fails, which
//! releases what it held. A replay ends with its pipeline: forgetting an orphaned one fails its
//! open replays, and a pipeline of which only replays are left in the log is an orphan too.
//!
//! **Fail closed.** A failing store logs a WARN (at most once a minute) and ends the tick: the
//! last block state stays published, so a blocked reader stays blocked while usage cannot be
//! read. The janitor owns the block state's sender for the life of the process; `run` treats
//! its task ending early as a failure, because a dropped sender opens the gate.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;
use std::time::Duration;

use opentelemetry::KeyValue;
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use walle_core::SourceId;
use walle_core::cluster::ClusterMode;
use walle_core::emit::{BlockMap, Blocked};
use walle_core::instances::{InstanceRegistry, LogSummary, is_stale};
use walle_core::log::{LogError, Offset, SHARED_NAMESPACE};
use walle_core::replay::{ReplayError, ReplayFailure, ReplayId, ReplayStore, forget_pipeline};
use walle_core::retention::{
    BacklogDiscard, BacklogLimits, BacklogState, Discard, ForgetBy, LimitKind, LogRetention,
    LogUsage, ReplayHold, ReplayLimits, UnconsumedBound, block_map, evaluate_backlogs,
    evaluate_unconsumed, held_by_pipeline, held_by_replay, is_replay_group, plan_discards,
    unconsumed_usage,
};
use walle_telemetry::LogMetrics;

use crate::config::Config;

/// Minimum time between two warnings about a failing store.
const ERROR_WARN_EVERY: Duration = Duration::from_secs(60);
/// Minimum time between two deletions of the leases of ended replays. A leftover row costs a little
/// at every renewal and nothing else.
const CLEAR_LEASES_EVERY: Duration = Duration::from_secs(60);
/// How often a block is logged again while it lasts.
const BLOCK_WARN_EVERY: Duration = Duration::from_secs(60);
/// How often each orphaned group is logged again (D4).
const ORPHAN_WARN_EVERY: Duration = Duration::from_secs(600);

/// The limits of a consumer group's backlog, by group id ([`Config::backlog_limits`]). The
/// empty id, which no pipeline has, gives the default `log.backlog` that unconsumed namespaces
/// are held to (decision N8).
pub type Limits = Arc<dyn Fn(&str) -> BacklogLimits + Send + Sync>;

/// How a janitor runs.
#[derive(Clone)]
pub struct JanitorSettings {
    /// The tick (`log.retention.interval`).
    pub interval: Duration,
    /// Delivered entries are kept at least this long (`log.retention.keep`).
    pub keep: Duration,
    /// Batches trimmed per partition per tick, and batches listed per partition for a floor
    /// raise (`log.retention.batch`).
    pub batch: u32,
    /// How often to vacuum after trims (`log.retention.vacuum_every`).
    pub vacuum_every: Duration,
    /// Forget an orphaned group after this; `None`: never (`log.orphan_grace`).
    pub orphan_grace: Option<Duration>,
    /// The pipeline ids of this process's config.
    pub configured: BTreeSet<String>,
    /// The source of each pipeline of this process's config ([`Config::pipeline_sources`]): the
    /// source a block of its group holds. Any other group holds the namespace its rows record.
    pub pipeline_sources: BTreeMap<String, SourceId>,
    /// The sources whose readers a block stops in this process (named in its WARN).
    pub sources: Vec<String>,
    /// Where the other instances report their configs' pipelines (D4).
    pub registry: Arc<dyn InstanceRegistry>,
    /// The replays of the log.
    pub replays: Arc<dyn ReplayStore>,
    /// What one replay alone may hold (`log.replay.max_backlog`).
    pub replay_limits: ReplayLimits,
    /// `cluster.mode: distributed`: replays run under leases, and one whose runner died leaves its
    /// lease's row behind.
    pub replay_leases: bool,
}

impl JanitorSettings {
    /// The settings of `config`'s `log` section; `sources` are the readers this process runs.
    pub fn from_config(
        config: &Config,
        registry: Arc<dyn InstanceRegistry>,
        replays: Arc<dyn ReplayStore>,
        sources: Vec<String>,
    ) -> Self {
        let retention = &config.log.retention;
        Self {
            interval: retention.interval,
            keep: retention.keep,
            batch: retention.batch,
            vacuum_every: retention.vacuum_every,
            orphan_grace: config.log.orphan_grace,
            configured: config.pipelines.iter().map(|p| p.id.clone()).collect(),
            pipeline_sources: config.pipeline_sources(),
            sources,
            registry,
            replays,
            replay_limits: config.log.replay.limits(),
            replay_leases: config.cluster_mode() == ClusterMode::Distributed,
        }
    }
}

/// `config`'s backlog limits, by group: each pipeline's own, `log.backlog` for any other group.
pub fn limits(config: &Config) -> Limits {
    let default = config.backlog_limits_default();
    let pipelines: HashMap<String, BacklogLimits> = config
        .pipelines
        .iter()
        .map(|p| (p.id.clone(), config.backlog_limits(&p.id)))
        .collect();
    Arc::new(move |group| pipelines.get(group).copied().unwrap_or(default))
}

/// What the janitor measured in its last tick that read the log.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct JanitorReport {
    /// `None` until the first successful read.
    pub usage: Option<LogUsage>,
    /// Every consumer group against its limits, by group.
    pub backlogs: Vec<BacklogState>,
    /// Every unconsumed namespace (decision N8) against `log.backlog`, as a pseudo-state with
    /// an empty group, by namespace.
    pub unconsumed: Vec<BacklogState>,
    /// The sources `discard: block` holds, with why (decision N7): every source, not only the
    /// ones this process reads.
    pub block: BlockMap,
    /// `block` merged: the groups over a `discard: block` limit and the limits reached, if any.
    pub blocked: Option<Blocked>,
    /// The orphaned groups (D4), by name. On a tick where they cannot be judged (the registry
    /// fails or lists no live instance), the last judged ones still in the log.
    pub orphans: Vec<String>,
}

impl JanitorReport {
    /// The whole log, for the heartbeat; `None` before the first read.
    pub fn log_summary(&self) -> Option<LogSummary> {
        let usage = self.usage.as_ref()?;
        let oldest = usage.partitions.iter().filter_map(|p| p.oldest).min();
        Some(LogSummary {
            bytes: usage.partitions.iter().map(|p| p.bytes).sum(),
            entries: usage
                .partitions
                .iter()
                .map(|p| p.end.0.saturating_sub(p.start.0))
                .sum(),
            oldest_age_secs: oldest.map(|at| age(usage.now, at).as_secs()),
        })
    }
}

/// Start a janitor on `log`, until `shutdown` fires. With `block_tx` (reader processes), the
/// block state of the sources in `settings.sources` is published to it each tick (decision
/// N7): a source maps to why it is held. The returned receiver holds the last report.
pub fn spawn(
    log: Arc<dyn LogRetention>,
    settings: JanitorSettings,
    limits: Limits,
    block_tx: Option<watch::Sender<BlockMap>>,
    metrics: LogMetrics,
    shutdown: CancellationToken,
) -> (JoinHandle<()>, watch::Receiver<JanitorReport>) {
    let (report_tx, report_rx) = watch::channel(JanitorReport::default());
    let task = tokio::spawn(async move {
        let mut janitor = Janitor {
            log,
            settings,
            limits,
            block_tx,
            metrics,
            report: JanitorReport::default(),
            holding: BTreeSet::new(),
            block_warned: None,
            unplaced_warned: None,
            discard_warned: HashMap::new(),
            unconsumed_warned: HashMap::new(),
            orphan_warned: HashMap::new(),
            judged: BTreeMap::new(),
            judged_once: false,
            trimmed_since_vacuum: false,
            last_vacuum: None,
            vacuuming: None,
            error_warned: None,
            replays_warned: None,
            leases_cleared: None,
            forget_warned: HashMap::new(),
        };
        let mut ticker = tokio::time::interval(janitor.settings.interval);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                biased;
                () = shutdown.cancelled() => break,
                _ = ticker.tick() => {}
            }
            tokio::select! {
                biased;
                () = shutdown.cancelled() => break,
                () = janitor.tick() => {}
            }
            report_tx.send_replace(janitor.report.clone());
        }
    });
    (task, report_rx)
}

/// The age of a batch appended at `at`, by a clock reading `now` (never negative).
fn age(now: i64, at: i64) -> Duration {
    Duration::from_micros(now.saturating_sub(at).max(0).unsigned_abs())
}

struct Janitor {
    log: Arc<dyn LogRetention>,
    settings: JanitorSettings,
    limits: Limits,
    block_tx: Option<watch::Sender<BlockMap>>,
    metrics: LogMetrics,
    report: JanitorReport,
    /// The `(group, source)` pairs that held a source in the last tick (the group empty for
    /// an unconsumed namespace).
    holding: BTreeSet<(String, SourceId)>,
    /// When the current block was last logged.
    block_warned: Option<Instant>,
    /// When a block with no known source was last logged.
    unplaced_warned: Option<Instant>,
    /// When each group whose batches could not be listed for `discard: old` was last logged.
    discard_warned: HashMap<String, Instant>,
    /// The same for each unconsumed namespace, by namespace.
    unconsumed_warned: HashMap<String, Instant>,
    /// When each orphan was last logged.
    orphan_warned: HashMap<String, Instant>,
    /// The orphans of the last tick that judged them, with when each was first seen.
    judged: BTreeMap<String, i64>,
    /// Whether this janitor has judged orphans yet. Until it has, a group not in its own config
    /// never blocks: on the first start after an upgrade, groups of removed pipelines would
    /// otherwise block before the first heartbeat lands.
    judged_once: bool,
    trimmed_since_vacuum: bool,
    /// When the last vacuum ended.
    last_vacuum: Option<Instant>,
    /// The vacuum in flight, and when it started.
    vacuuming: Option<(JoinHandle<Result<bool, LogError>>, Instant)>,
    error_warned: Option<Instant>,
    /// When a failure to read or release what replays hold was last logged.
    replays_warned: Option<Instant>,
    /// When the leases of ended replays were last cleared.
    leases_cleared: Option<Instant>,
    /// When each orphan that could not be forgotten was last logged.
    forget_warned: HashMap<String, Instant>,
}

impl Drop for Janitor {
    /// The vacuum in flight stops with the janitor.
    fn drop(&mut self) {
        if let Some((task, _)) = &self.vacuuming {
            task.abort();
        }
    }
}

impl Janitor {
    /// One tick. A store error ends it with the last report (and block state) kept.
    async fn tick(&mut self) {
        if let Err(error) = self.try_tick().await {
            self.warn_error(&error);
        }
    }

    /// Log a store error, at most every [`ERROR_WARN_EVERY`].
    fn warn_error(&mut self, error: &LogError) {
        if self
            .error_warned
            .is_none_or(|last| last.elapsed() >= ERROR_WARN_EVERY)
        {
            tracing::warn!(
                %error,
                "log janitor: cannot read, trim or vacuum the log; the last block state is kept"
            );
            self.error_warned = Some(Instant::now());
        }
    }

    async fn try_tick(&mut self) -> Result<(), LogError> {
        let mut usage = self.log.usage().await?;
        let orphans = self.orphans(&mut usage).await?;
        let sources = &self.settings.pipeline_sources;
        let backlogs =
            evaluate_backlogs(&usage, &*self.limits, &|group| sources.get(group).cloned());
        let unconsumed = evaluate_unconsumed(&usage, &(self.limits)(""));
        self.warn_orphans(&usage, &orphans, &backlogs);
        let orphans: BTreeSet<String> = orphans.into_keys().collect();
        // Groups that never block: the orphans, or before they are first judged, every group
        // not in this config.
        let exempt: BTreeSet<String> = if self.judged_once {
            orphans.clone()
        } else {
            usage
                .groups
                .iter()
                .filter(|g| !self.settings.configured.contains(&g.group))
                .map(|g| g.group.clone())
                .collect()
        };
        let states: Vec<BacklogState> = backlogs.iter().chain(&unconsumed).cloned().collect();
        let mut block = block_map(&states, &exempt);
        if let Some(unplaced) = unplaced(&states, &exempt) {
            self.warn_unplaced(&unplaced);
            for source in &self.settings.sources {
                let held = block
                    .entry(SourceId::from(source.as_str()))
                    .or_insert_with(|| Blocked {
                        pipelines: Vec::new(),
                        reasons: Vec::new(),
                    });
                *held = Blocked::merge([&*held, &unplaced]).unwrap_or_else(|| unplaced.clone());
            }
        }
        self.publish_block(&block, &states, &orphans);
        let holds = self.replay_holds(&usage).await;
        self.metrics.retention.publish(
            &usage,
            &backlogs,
            &block,
            orphans.len(),
            &held_by_pipeline(&holds),
        );
        self.report = JanitorReport {
            usage: Some(usage.clone()),
            backlogs: backlogs.clone(),
            unconsumed: unconsumed.clone(),
            blocked: Blocked::merge(block.values()),
            block,
            orphans: orphans.into_iter().collect(),
        };
        self.end_replays(&usage, &holds).await;
        self.discard_old(&usage, &backlogs).await?;
        let bounds = self.unconsumed_bounds(&usage, &unconsumed).await?;
        self.trim(&usage, &bounds).await?;
        self.vacuum().await;
        Ok(())
    }

    /// What each replay alone holds, read only while there is a replay's group. When it cannot be
    /// read this tick reports nothing of it and holds no replay to its limit.
    async fn replay_holds(&mut self, usage: &LogUsage) -> Vec<ReplayHold> {
        if !usage.has_replay_groups() {
            return Vec::new();
        }
        match self.log.replay_holds(self.settings.keep).await {
            Ok(holds) => holds,
            Err(error) => {
                self.warn_replays(&error);
                Vec::new()
            }
        }
    }

    /// Fail every replay that alone holds more than `log.replay.max_backlog`, which releases what
    /// it holds, and delete the group rows a late commit wrote back for a replay that ended
    /// ([`ReplayStore::release_ended`] decides which: a row in `usage` may be of a replay that was
    /// created or ended since, so nothing is deleted on its account). The next tick trims. A
    /// failing store is logged and does not hold up the rest of the tick.
    ///
    /// The lease of a replay that ended after its runner died is deleted here too, at most every
    /// [`CLEAR_LEASES_EVERY`], and whether or not the log has a replay's group: such a replay has
    /// none any more.
    async fn end_replays(&mut self, usage: &LogUsage, holds: &[ReplayHold]) {
        let due = |at: Instant| at.elapsed() >= CLEAR_LEASES_EVERY;
        if self.settings.replay_leases && self.leases_cleared.is_none_or(due) {
            self.leases_cleared = Some(Instant::now());
            if let Err(error) = self.settings.replays.clear_ended_leases().await {
                self.warn_replays(&error);
            }
        }
        if !usage.has_replay_groups() {
            return;
        }
        for (group, held) in held_by_replay(holds) {
            let Some((pipeline, id)) = is_replay_group(group) else {
                continue;
            };
            let Some(limit) = self.settings.replay_limits.exceeded(held) else {
                continue;
            };
            let failure = ReplayFailure::HoldExceeded { limit };
            let id = ReplayId(id.to_owned());
            match self.settings.replays.fail(&id, failure).await {
                Ok(_) => tracing::warn!(
                    pipeline,
                    replay = %id,
                    entries = held.entries,
                    bytes = held.bytes,
                    limit = limit.as_str(),
                    "failed replay {id}: it alone held more of the log than \
                     log.replay.max_backlog allows; what it held is released"
                ),
                // It ended since it was measured, or only a late row is left of it.
                Err(ReplayError::Finished(_) | ReplayError::NotFound(_)) => {}
                Err(error) => self.warn_replays(&error),
            }
        }
        match self.settings.replays.release_ended().await {
            Ok(groups) if groups.is_empty() => {}
            Ok(groups) => tracing::info!(
                groups = %groups.join(", "),
                "released the log held by consumer rows of replays that had ended"
            ),
            Err(error) => self.warn_replays(&error),
        }
    }

    /// Log, at most every [`ERROR_WARN_EVERY`], that the replays' holds could not be read or
    /// released.
    fn warn_replays(&mut self, error: &dyn std::error::Error) {
        if self
            .replays_warned
            .is_some_and(|last| last.elapsed() < ERROR_WARN_EVERY)
        {
            return;
        }
        tracing::warn!(
            error = %error,
            "log janitor: cannot read or release what replays hold; log.replay.max_backlog is \
             not applied until it can"
        );
        self.replays_warned = Some(Instant::now());
    }

    /// Log, at most every [`BLOCK_WARN_EVERY`], groups over a `discard: block` limit whose
    /// source is unknown; they hold every reader of this process (fail closed).
    fn warn_unplaced(&mut self, unplaced: &Blocked) {
        if self
            .unplaced_warned
            .is_some_and(|last| last.elapsed() < BLOCK_WARN_EVERY)
        {
            return;
        }
        tracing::warn!(
            pipelines = %unplaced.pipelines.join(", "),
            sources_stopped = %self.settings.sources.join(", "),
            "consumer groups over a discard: block limit read no known source (no pipeline \
             of this config, and no namespace recorded yet): every reader of this process waits"
        );
        self.unplaced_warned = Some(Instant::now());
    }

    /// Judge, mark and forget orphaned groups (D4). Forgotten groups are removed from `usage`;
    /// the ones still orphaned are returned with when each was first seen. When the registry
    /// cannot be read or lists no live instance, nothing is judged or forgotten, and the last
    /// judged orphans still in the log are returned.
    ///
    /// A replay's group is in no config and never an orphan; what another version recorded of one
    /// is forgotten. It stands for its pipeline instead: a pipeline no instance has is orphaned
    /// while its own group or an open replay's is in the log, and its replays fail when it is
    /// forgotten, or they would hold the log with nothing left to run them.
    ///
    /// A pipeline that cannot be forgotten stays an orphan, and the tick goes on.
    async fn orphans(&mut self, usage: &mut LogUsage) -> Result<BTreeMap<String, i64>, LogError> {
        let unjudged = |judged: &BTreeMap<String, i64>, usage: &LogUsage| {
            judged
                .iter()
                .filter(|(group, _)| usage.groups.iter().any(|g| pipeline_of(&g.group) == *group))
                .map(|(group, seen)| (group.clone(), *seen))
                .collect()
        };
        let listing = match self.settings.registry.list().await {
            Ok(listing) => listing,
            Err(error) => {
                tracing::debug!(%error, "log janitor: orphans are not judged");
                return Ok(unjudged(&self.judged, usage));
            }
        };
        let fresh: Vec<_> = listing
            .instances
            .iter()
            .filter(|i| !is_stale(listing.now, i.last_seen))
            .collect();
        if fresh.is_empty() {
            tracing::debug!("log janitor: no instance is registered; orphans are not judged");
            return Ok(unjudged(&self.judged, usage));
        }
        let mut known = self.settings.configured.clone();
        for instance in fresh {
            known.extend(instance.report.pipelines.iter().cloned());
        }
        let orphaned: BTreeSet<String> = usage
            .groups
            .iter()
            .map(|g| pipeline_of(&g.group))
            .filter(|pipeline| !known.contains(*pipeline))
            .map(str::to_owned)
            .collect();
        // A forget deletes the record of an orphan. One that is out of the log without it (its
        // last replay ended) would keep its record: clear the ones judged before, by this janitor
        // or, on its first judgement, by any.
        let mut recorded: Vec<String> = self.judged.keys().cloned().collect();
        if !self.judged_once {
            recorded.extend(
                self.log
                    .orphans()
                    .await?
                    .into_iter()
                    .map(|(group, _)| group),
            );
        }
        known.extend(recorded.into_iter().filter(|g| !orphaned.contains(g)));
        let replays = usage.groups.iter().map(|g| &g.group);
        known.extend(replays.filter(|g| is_replay_group(g).is_some()).cloned());
        let marked = self.log.mark_orphans(&orphaned, &known).await?;
        let mut still = BTreeMap::new();
        for (group, first_seen) in marked {
            let orphaned_for = age(usage.now, first_seen);
            if let Some(grace) = self.settings.orphan_grace
                && orphaned_for >= grace
            {
                let (entries, bytes) = held(usage, &group);
                let forgotten = forget_pipeline(
                    self.log.as_ref(),
                    self.settings.replays.as_ref(),
                    &group,
                    ForgetBy::Grace,
                )
                .await;
                let forgotten = match forgotten {
                    Ok(forgotten) => forgotten,
                    Err(error) => {
                        self.warn_not_forgotten(&group, &error);
                        still.insert(group, first_seen);
                        continue;
                    }
                };
                let partitions = forgotten.partitions;
                usage.groups.retain(|g| pipeline_of(&g.group) != group);
                self.orphan_warned.remove(&group);
                self.forget_warned.remove(&group);
                if !forgotten.replays.is_empty() {
                    let ids: Vec<&str> = forgotten.replays.iter().map(|id| id.0.as_str()).collect();
                    tracing::warn!(
                        pipeline = %group,
                        orphaned_for = %humantime::format_duration(whole_secs(orphaned_for)),
                        failed_replays = %ids.join(", "),
                        "failed the open replays of an orphaned pipeline after log.orphan_grace; \
                         what they held is released"
                    );
                }
                // 0: another janitor forgot it first, or only its replays were left.
                if partitions == 0 {
                    continue;
                }
                tracing::warn!(
                    pipeline = %group,
                    orphaned_for = %humantime::format_duration(whole_secs(orphaned_for)),
                    partitions,
                    entries,
                    bytes,
                    "forgot an orphaned consumer group after log.orphan_grace; its entries no \
                     longer hold retention"
                );
                self.metrics.retention.orphans_forgotten.add(1, &[]);
                continue;
            }
            still.insert(group, first_seen);
        }
        self.forget_warned
            .retain(|group, _| still.contains_key(group));
        self.judged.clone_from(&still);
        self.judged_once = true;
        Ok(still)
    }

    /// Log, at most every [`ERROR_WARN_EVERY`] per pipeline, that orphan `group` could not be
    /// forgotten.
    fn warn_not_forgotten(&mut self, group: &str, error: &ReplayError) {
        if self
            .forget_warned
            .get(group)
            .is_some_and(|last| last.elapsed() < ERROR_WARN_EVERY)
        {
            return;
        }
        tracing::warn!(
            pipeline = %group,
            %error,
            "log janitor: cannot forget the orphaned pipeline or fail its replays; they hold \
             retention until it can"
        );
        self.forget_warned.insert(group.to_owned(), Instant::now());
    }

    /// Log each orphan at most every [`ORPHAN_WARN_EVERY`]: what it holds, when it is
    /// forgotten, and, when it is over a limit, that it does not block and the log grows.
    fn warn_orphans(
        &mut self,
        usage: &LogUsage,
        orphans: &BTreeMap<String, i64>,
        backlogs: &[BacklogState],
    ) {
        for (group, first_seen) in orphans {
            if self
                .orphan_warned
                .get(group)
                .is_some_and(|last| last.elapsed() < ORPHAN_WARN_EVERY)
            {
                continue;
            }
            let orphaned_for = age(usage.now, *first_seen);
            let (entries, bytes) = held(usage, group);
            let forgotten_in = match self.settings.orphan_grace {
                Some(grace) => {
                    humantime::format_duration(whole_secs(grace.saturating_sub(orphaned_for)))
                        .to_string()
                }
                None => "never (log.orphan_grace is null)".to_owned(),
            };
            let over = backlogs
                .iter()
                .find(|s| s.group == *group)
                .map(|state| orphan_over_note(state, &(self.limits)(group)))
                .unwrap_or_default();
            self.orphan_warned.insert(group.clone(), Instant::now());
            if !usage.groups.iter().any(|g| g.group == *group) {
                tracing::warn!(
                    pipeline = %group,
                    orphaned_for = %humantime::format_duration(whole_secs(orphaned_for)),
                    forgotten_in,
                    "pipeline {group} is orphaned: no running instance's config has it, and only \
                     its replays are left, which nothing can run and which hold retention; run \
                     `walle log forget-group {group}` to fail them now"
                );
                continue;
            }
            tracing::warn!(
                pipeline = %group,
                orphaned_for = %humantime::format_duration(whole_secs(orphaned_for)),
                entries,
                bytes = %bytesize::ByteSize::b(bytes),
                forgotten_in,
                "consumer group is orphaned: no running instance's config has pipeline \
                 {group}, and it holds retention; run `walle log forget-group {group}` to \
                 forget it now{over}"
            );
        }
        self.orphan_warned
            .retain(|group, _| orphans.contains_key(group));
    }

    /// Publish the block state of this process's sources to its readers, and log when a source
    /// starts or stops being held and every [`BLOCK_WARN_EVERY`] while any is, naming it.
    fn publish_block(
        &mut self,
        block: &BlockMap,
        states: &[BacklogState],
        orphans: &BTreeSet<String>,
    ) {
        if let Some(tx) = &self.block_tx {
            let map: BlockMap = block
                .iter()
                .filter(|(source, _)| self.settings.sources.contains(&source.0))
                .map(|(source, b)| (source.clone(), b.clone()))
                .collect();
            tx.send_if_modified(|current| {
                let changed = *current != map;
                if changed {
                    *current = map;
                }
                changed
            });
        }
        let now: BTreeSet<(String, SourceId)> = block
            .iter()
            .flat_map(|(source, b)| {
                let groups: Vec<String> = if b.pipelines.is_empty() {
                    vec![String::new()]
                } else {
                    b.pipelines.clone()
                };
                groups.into_iter().map(|g| (g, source.clone()))
            })
            .collect();
        let repeat = self
            .block_warned
            .is_none_or(|last| last.elapsed() >= BLOCK_WARN_EVERY);
        let mut warned = false;
        for (group, source) in &now {
            let starts = !self.holding.contains(&(group.clone(), source.clone()));
            if !starts && !repeat {
                continue;
            }
            let Some(state) = states
                .iter()
                .find(|s| s.group == *group && s.source.as_ref() == Some(source))
            else {
                continue;
            };
            let reached = reached_block(state, &(self.limits)(group));
            match (group.is_empty(), starts) {
                (true, true) => tracing::warn!(
                    source = %source,
                    reached,
                    "source {source}'s namespace has no pipeline reading it and reached \
                     log.backlog's discard: block limit: its reader waits until a pipeline \
                     reads it"
                ),
                (true, false) => tracing::warn!(
                    source = %source,
                    reached,
                    "source {source}'s namespace still has no pipeline reading it and is over \
                     log.backlog's discard: block limit: its reader waits"
                ),
                (false, true) => tracing::warn!(
                    pipeline = %group,
                    source = %source,
                    reached,
                    "pipeline's backlog reached a discard: block limit: source {source}'s \
                     reader waits until it is under its limits"
                ),
                (false, false) => tracing::warn!(
                    pipeline = %group,
                    source = %source,
                    reached,
                    "pipeline's backlog still over a discard: block limit: source {source}'s \
                     reader waits"
                ),
            }
            warned = true;
        }
        for (group, source) in self.holding.difference(&now) {
            if group.is_empty() {
                tracing::warn!(
                    source = %source,
                    "source {source}'s namespace is no longer held: a pipeline reads it, or it \
                     is under log.backlog's limits"
                );
            } else if orphans.contains(group) {
                tracing::warn!(
                    pipeline = %group,
                    source = %source,
                    "pipeline is orphaned (in no running instance's config): it no longer holds \
                     source {source}'s reader, and holds retention until it is forgotten"
                );
            } else {
                tracing::warn!(
                    pipeline = %group,
                    source = %source,
                    "pipeline's backlog is under its discard: block limits again: source \
                     {source}'s reader resumes"
                );
            }
        }
        if now.is_empty() {
            self.block_warned = None;
        } else if warned {
            self.block_warned = Some(Instant::now());
        }
        self.holding = now;
    }

    /// Raise the floors of every `discard: old` group over a limit (D9).
    async fn discard_old(
        &mut self,
        usage: &LogUsage,
        backlogs: &[BacklogState],
    ) -> Result<(), LogError> {
        for state in backlogs
            .iter()
            .filter(|s| s.discard == BacklogDiscard::Old && !s.over.is_empty())
        {
            let limits = (self.limits)(&state.group);
            let mut oldest = BTreeMap::new();
            for g in usage
                .groups
                .iter()
                .filter(|g| g.group == state.group && g.entries > 0)
            {
                let from = g.committed.max(g.floor.unwrap_or(Offset(0)));
                // The group's stream: its namespace's, or the shared partition's while its row
                // has no namespace (as usage measured it).
                let namespace = g.namespace.as_deref().unwrap_or(SHARED_NAMESPACE);
                match self
                    .log
                    .oldest_batches(namespace, g.partition, from, self.settings.batch)
                    .await
                {
                    Ok(batches) => {
                        oldest.insert(g.partition, batches);
                    }
                    // One group's row (an unknown namespace, say) does not stop the others'.
                    Err(error) => {
                        self.warn_discard_skipped(&state.group, namespace, &error);
                        oldest.clear();
                        break;
                    }
                }
            }
            if oldest.is_empty() {
                continue;
            }
            self.discard_warned.remove(&state.group);
            let raises = plan_discards(state, &limits, usage, &oldest);
            if raises.is_empty() {
                continue;
            }
            // `None`: another instance raises this group's floors in this tick.
            let Some(records) = self.log.raise_floors(&state.group, &raises).await? else {
                continue;
            };
            for d in records {
                tracing::warn!(
                    pipeline = %d.pipeline,
                    partition = d.partition,
                    from = d.from.0,
                    to = d.to.0,
                    entries = d.entries,
                    reason = d.reason.as_str(),
                    "discard: old raised the pipeline's floor: its entries below it will not be \
                     delivered"
                );
                self.metrics.retention.floor_raised.add(
                    d.entries,
                    &[
                        KeyValue::new("pipeline", d.pipeline.clone()),
                        KeyValue::new("reason", d.reason.as_str()),
                    ],
                );
            }
        }
        Ok(())
    }

    /// Log, at most every [`ERROR_WARN_EVERY`] per group, that `group`'s batches could not be
    /// listed, so `discard: old` skips it this tick.
    fn warn_discard_skipped(&mut self, group: &str, namespace: &str, error: &LogError) {
        if self
            .discard_warned
            .get(group)
            .is_some_and(|last| last.elapsed() < ERROR_WARN_EVERY)
        {
            return;
        }
        tracing::warn!(
            pipeline = %group,
            namespace,
            %error,
            "discard: old cannot list the pipeline's oldest batches; its floors are not raised \
             this tick, the other pipelines' are"
        );
        self.discard_warned.insert(group.to_owned(), Instant::now());
    }

    /// Log, at most every [`ERROR_WARN_EVERY`] per namespace, that `source`'s unconsumed
    /// namespace's batches could not be listed, so it is not trimmed this tick.
    fn warn_unconsumed_skipped(&mut self, source: &SourceId, error: &LogError) {
        if self
            .unconsumed_warned
            .get(&source.0)
            .is_some_and(|last| last.elapsed() < ERROR_WARN_EVERY)
        {
            return;
        }
        tracing::warn!(
            source = %source,
            %error,
            "discard: old cannot list the oldest batches of source {source}'s namespace, which \
             no pipeline reads; it is not trimmed this tick, the rest of the log is"
        );
        self.unconsumed_warned
            .insert(source.0.clone(), Instant::now());
    }

    /// Where to trim each partition of an unconsumed namespace under `discard: old` (decision
    /// N8), by physical partition: the end of its oldest batches that bring the namespace under
    /// `log.backlog`, with the limit reached.
    async fn unconsumed_bounds(
        &mut self,
        usage: &LogUsage,
        unconsumed: &[BacklogState],
    ) -> Result<BTreeMap<u32, UnconsumedBound>, LogError> {
        let limits = (self.limits)("");
        let mut bounds = BTreeMap::new();
        for state in unconsumed
            .iter()
            .filter(|s| s.discard == BacklogDiscard::Old && !s.over.is_empty())
        {
            let Some(source) = &state.source else {
                continue;
            };
            let pseudo = unconsumed_usage(usage, &source.0);
            let mut oldest = BTreeMap::new();
            let mut listed = true;
            for g in pseudo.groups.iter().filter(|g| g.entries > 0) {
                match self
                    .log
                    .oldest_batches(&source.0, g.partition, g.committed, self.settings.batch)
                    .await
                {
                    Ok(batches) => {
                        oldest.insert(g.partition, batches);
                    }
                    // One namespace does not stall every partition's trims.
                    Err(error) => {
                        self.warn_unconsumed_skipped(source, &error);
                        listed = false;
                        break;
                    }
                }
            }
            if !listed {
                continue;
            }
            self.unconsumed_warned.remove(&source.0);
            for raise in plan_discards(state, &limits, &pseudo, &oldest) {
                if let Some(p) = pseudo
                    .partitions
                    .iter()
                    .find(|p| p.partition == raise.partition)
                {
                    bounds.insert(
                        p.physical,
                        UnconsumedBound {
                            to: raise.to,
                            reason: raise.reason,
                        },
                    );
                }
            }
        }
        Ok(bounds)
    }

    /// Trim every physical partition some batch of which every group reading it is past, and
    /// each unconsumed namespace's partition to its bound in `unconsumed` (the store records
    /// what such a trim gave up in the same transaction; this logs it).
    async fn trim(
        &mut self,
        usage: &LogUsage,
        unconsumed: &BTreeMap<u32, UnconsumedBound>,
    ) -> Result<(), LogError> {
        for p in &usage.partitions {
            // A partition with no group keeps everything; one whose groups all need its start
            // has nothing to trim. The groups that read it (decision N6): every group of the
            // logical partition for the shared range, else the namespace's own groups and the
            // groups with no namespace yet. The trim reads them again under its lock.
            let needed = usage
                .groups
                .iter()
                .filter(|g| {
                    g.partition == p.partition
                        && (p.namespace == SHARED_NAMESPACE
                            || g.namespace.as_ref().is_none_or(|ns| *ns == p.namespace))
                })
                .map(|g| g.committed.max(g.floor.unwrap_or(Offset(0))))
                .min();
            // A partition no group reads is trimmed only to its unconsumed namespace's bound
            // (decision N8).
            let bound = match (needed, unconsumed.get(&p.physical)) {
                (Some(needed), _) if needed > p.start => None,
                (None, Some(&bound)) if bound.to > p.start => Some(bound),
                _ => continue,
            };
            let started = Instant::now();
            let trimmed = self
                .log
                .trim(p.physical, self.settings.keep, self.settings.batch, bound)
                .await?;
            let Some(trimmed) = trimmed else {
                continue;
            };
            if let Some(discard) = &trimmed.discard {
                log_unconsumed(discard);
            }
            self.metrics
                .retention
                .trim_duration
                .record(started.elapsed().as_secs_f64(), &[]);
            if trimmed.batches > 0 {
                self.trimmed_since_vacuum = true;
                self.metrics
                    .retention
                    .trimmed_entries
                    .add(trimmed.entries, &[]);
                self.metrics.retention.trimmed_bytes.add(trimmed.bytes, &[]);
            }
        }
        Ok(())
    }

    /// Collect the vacuum in flight once it has ended, and start one when anything was trimmed
    /// since the last one and `vacuum_every` has passed; never more than one at a time.
    async fn vacuum(&mut self) {
        if let Some((task, started)) = self.vacuuming.take_if(|(task, _)| task.is_finished()) {
            self.last_vacuum = Some(Instant::now());
            // Finished, so this does not wait.
            match task.await {
                // Another instance was vacuuming: what was trimmed is vacuumed next time.
                Ok(Ok(false)) => self.trimmed_since_vacuum = true,
                Ok(Ok(true)) => self
                    .metrics
                    .retention
                    .vacuum_duration
                    .record(started.elapsed().as_secs_f64(), &[]),
                Ok(Err(error)) => {
                    self.trimmed_since_vacuum = true;
                    self.warn_error(&error);
                }
                // A panic ends the janitor, which fails the run (fail closed); a cancellation only
                // comes from `Drop`.
                Err(error) if error.is_panic() => std::panic::resume_unwind(error.into_panic()),
                Err(_) => self.trimmed_since_vacuum = true,
            }
        }
        if self.vacuuming.is_some()
            || !self.trimmed_since_vacuum
            || self
                .last_vacuum
                .is_some_and(|last| last.elapsed() < self.settings.vacuum_every)
        {
            return;
        }
        self.trimmed_since_vacuum = false;
        let log = Arc::clone(&self.log);
        self.vacuuming = Some((
            tokio::spawn(async move { log.vacuum().await }),
            Instant::now(),
        ));
    }
}

/// The groups over a `discard: block` limit whose source is unknown (decision N7), with every
/// limit they reached; exempt groups (orphans) aside. `None` when there are none. They cannot
/// hold their own source alone, so the janitor holds every reader of its process (fail closed).
fn unplaced(states: &[BacklogState], exempt: &BTreeSet<String>) -> Option<Blocked> {
    let over: Vec<&BacklogState> = states
        .iter()
        .filter(|s| s.blocks() && s.source.is_none() && !exempt.contains(&s.group))
        .collect();
    if over.is_empty() {
        return None;
    }
    let reasons: BTreeSet<LimitKind> = over
        .iter()
        .flat_map(|s| s.block_over.iter().copied())
        .collect();
    Some(Blocked {
        pipelines: over.iter().map(|s| s.group.clone()).collect(),
        reasons: reasons.into_iter().collect(),
    })
}

/// Each limit the namespace part of `state` reached (what `block` is judged on), with its value.
fn reached_block(state: &BacklogState, limits: &BacklogLimits) -> String {
    reached(
        &BacklogState {
            entries: state.block_entries,
            bytes: state.block_bytes,
            age: state.block_age,
            over: state.block_over.clone(),
            ..state.clone()
        },
        limits,
    )
}

/// Each limit `state` reached, with its value: `max_bytes 10.0 GiB (backlog 10.2 GiB)`.
fn reached(state: &BacklogState, limits: &BacklogLimits) -> String {
    state
        .over
        .iter()
        .map(|kind| {
            let (limit, value) = match kind {
                LimitKind::Bytes => (
                    limits
                        .max_bytes
                        .map(|b| bytesize::ByteSize::b(b).to_string()),
                    bytesize::ByteSize::b(state.bytes).to_string(),
                ),
                LimitKind::Messages => (
                    limits.max_messages.map(|m| m.to_string()),
                    state.entries.to_string(),
                ),
                LimitKind::Age => (
                    limits
                        .max_age
                        .map(|a| humantime::format_duration(a).to_string()),
                    state.age.map_or_else(String::new, |a| {
                        humantime::format_duration(whole_secs(a)).to_string()
                    }),
                ),
            };
            format!(
                "{} {} (backlog {value})",
                kind.as_str(),
                limit.unwrap_or_default()
            )
        })
        .collect::<Vec<_>>()
        .join(", ")
}

/// What an orphan's WARN adds when it is over a limit: that it does not block, and the log grows.
fn orphan_over_note(state: &BacklogState, limits: &BacklogLimits) -> String {
    if state.over.is_empty() {
        return String::new();
    }
    format!(
        "; it is over its backlog limits ({}) but an orphaned group never blocks a reader: the \
         log grows until it is forgotten",
        reached(state, limits)
    )
}

/// The pipeline whose group `group` is, or whose replay's.
fn pipeline_of(group: &str) -> &str {
    is_replay_group(group).map_or(group, |(pipeline, _)| pipeline)
}

/// The entries and bytes `group` holds over the partitions.
fn held(usage: &LogUsage, group: &str) -> (u64, u64) {
    usage
        .groups
        .iter()
        .filter(|g| g.group == group)
        .fold((0, 0), |(e, b), g| (e + g.entries, b + g.bytes))
}

/// `d` rounded down to whole seconds, for logs.
fn whole_secs(d: Duration) -> Duration {
    Duration::from_secs(d.as_secs())
}

/// Log what a trim of an unconsumed namespace's partition gave up (decision N8); the store
/// recorded `discard` with the trim.
fn log_unconsumed(discard: &Discard) {
    let source = discard.namespace.as_deref().unwrap_or_default();
    tracing::warn!(
        source,
        partition = discard.partition,
        from = discard.from.0,
        to = discard.to.0,
        entries = discard.entries,
        reason = discard.reason.as_str(),
        "discard: old trimmed source {source}'s namespace, which no pipeline reads, to \
         log.backlog's limits: a pipeline added later starts after these entries"
    );
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::time::{SystemTime, UNIX_EPOCH};

    use async_trait::async_trait;
    use uuid::Uuid;
    use walle_core::Change;
    use walle_core::emit::AppendGate;
    use walle_core::health::Readiness;
    use walle_core::instances::{Instance, InstanceError, InstanceListing, InstanceReport, Totals};
    use walle_core::log::{ConsumerGroup, ConsumerLease, LogStore, WriterLease};
    use walle_core::replay::{ReplayFailure, ReplayState};
    use walle_core::retention::{
        BatchSpan, Discard, DiscardKind, FloorRaise, ReplayHold, Trimmed, UnconsumedBound,
    };
    use walle_telemetry::testing::MetricsCapture;
    use walle_testkit::{MemoryLog, MemoryReplays};

    use super::*;

    const TICK: Duration = Duration::from_millis(50);
    const WAIT: Duration = Duration::from_secs(10);

    fn now_micros() -> i64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| i64::try_from(d.as_micros()).unwrap_or(i64::MAX))
    }

    /// A `MemoryLog` whose usage reads can be made to fail, recording trims and orphan marks.
    struct Probe {
        inner: Arc<MemoryLog>,
        fail_usage: AtomicBool,
        trims: Mutex<Vec<Trimmed>>,
        marks: AtomicUsize,
        /// `replay_holds` calls.
        holds: AtomicUsize,
        /// Each vacuum panics.
        vacuum_panics: AtomicBool,
        /// Each vacuum sleeps this long first.
        vacuum_sleep: Mutex<Duration>,
        /// Vacuums started, and running now.
        vacuums: AtomicUsize,
        vacuuming: Arc<AtomicUsize>,
        /// `oldest_batches` of this namespace fails, as for a namespace the store does not know.
        fail_oldest: Mutex<Option<String>>,
    }

    impl Probe {
        fn new(log: Arc<MemoryLog>) -> Arc<Self> {
            Arc::new(Self {
                inner: log,
                fail_usage: AtomicBool::new(false),
                trims: Mutex::new(Vec::new()),
                marks: AtomicUsize::new(0),
                holds: AtomicUsize::new(0),
                vacuum_panics: AtomicBool::new(false),
                vacuum_sleep: Mutex::new(Duration::ZERO),
                vacuums: AtomicUsize::new(0),
                vacuuming: Arc::new(AtomicUsize::new(0)),
                fail_oldest: Mutex::new(None),
            })
        }

        fn trimmed(&self) -> Vec<Trimmed> {
            self.trims
                .lock()
                .unwrap()
                .iter()
                .filter(|t| t.batches > 0)
                .cloned()
                .collect()
        }
    }

    #[async_trait]
    impl LogRetention for Probe {
        async fn replay_holds(&self, keep: Duration) -> Result<Vec<ReplayHold>, LogError> {
            self.holds.fetch_add(1, Ordering::SeqCst);
            self.inner.replay_holds(keep).await
        }

        async fn usage(&self) -> Result<LogUsage, LogError> {
            if self.fail_usage.load(Ordering::SeqCst) {
                return Err(LogError::Backend("system DB unavailable".into()));
            }
            self.inner.usage().await
        }

        async fn trim(
            &self,
            physical: u32,
            keep: Duration,
            max_batches: u32,
            unconsumed: Option<UnconsumedBound>,
        ) -> Result<Option<Trimmed>, LogError> {
            let trimmed = self
                .inner
                .trim(physical, keep, max_batches, unconsumed)
                .await?;
            if let Some(t) = &trimmed {
                self.trims.lock().unwrap().push(t.clone());
            }
            Ok(trimmed)
        }

        async fn oldest_batches(
            &self,
            namespace: &str,
            partition: u32,
            from: Offset,
            limit: u32,
        ) -> Result<Vec<BatchSpan>, LogError> {
            if self.fail_oldest.lock().unwrap().as_deref() == Some(namespace) {
                return Err(LogError::Backend(
                    format!("unknown namespace {namespace:?}").into(),
                ));
            }
            self.inner
                .oldest_batches(namespace, partition, from, limit)
                .await
        }

        async fn raise_floors(
            &self,
            group: &str,
            raises: &[FloorRaise],
        ) -> Result<Option<Vec<Discard>>, LogError> {
            self.inner.raise_floors(group, raises).await
        }

        async fn record_skip(
            &self,
            discard: &Discard,
            fence: Option<&walle_core::parking::OwnerFence>,
        ) -> Result<(), LogError> {
            self.inner.record_skip(discard, fence).await
        }

        async fn discards(
            &self,
            pipeline: &str,
            after_seq: Option<i64>,
            limit: u32,
        ) -> Result<Vec<(i64, Discard)>, LogError> {
            self.inner.discards(pipeline, after_seq, limit).await
        }

        async fn forget_group(&self, group: &str, by: ForgetBy) -> Result<u32, LogError> {
            self.inner.forget_group(group, by).await
        }

        async fn mark_orphans(
            &self,
            orphans: &BTreeSet<String>,
            configured: &BTreeSet<String>,
        ) -> Result<Vec<(String, i64)>, LogError> {
            self.marks.fetch_add(1, Ordering::SeqCst);
            self.inner.mark_orphans(orphans, configured).await
        }

        async fn vacuum(&self) -> Result<bool, LogError> {
            /// Counts a running vacuum until it ends or is dropped (aborted).
            struct Running(Arc<AtomicUsize>);
            impl Drop for Running {
                fn drop(&mut self) {
                    self.0.fetch_sub(1, Ordering::SeqCst);
                }
            }
            self.vacuums.fetch_add(1, Ordering::SeqCst);
            self.vacuuming.fetch_add(1, Ordering::SeqCst);
            let _running = Running(self.vacuuming.clone());
            assert!(
                !self.vacuum_panics.load(Ordering::SeqCst),
                "vacuum panics (test)"
            );
            let sleep = *self.vacuum_sleep.lock().unwrap();
            tokio::time::sleep(sleep).await;
            self.inner.vacuum().await
        }

        async fn orphans(&self) -> Result<Vec<(String, i64)>, LogError> {
            self.inner.orphans().await
        }

        async fn discarded_entries(&self, pipeline: &str) -> Result<u64, LogError> {
            self.inner.discarded_entries(pipeline).await
        }

        async fn physical_bytes(&self) -> Result<u64, LogError> {
            self.inner.physical_bytes().await
        }
    }

    /// A registry listing fixed instances, or failing.
    #[derive(Default)]
    struct Fixed {
        instances: Mutex<Vec<Instance>>,
        fail: AtomicBool,
    }

    impl Fixed {
        /// One fresh instance with `pipelines` in its config.
        fn with(pipelines: &[&str]) -> Arc<Self> {
            let fixed = Self::default();
            fixed.add(pipelines, now_micros());
            Arc::new(fixed)
        }

        /// Drop every instance.
        fn clear(&self) {
            self.instances.lock().unwrap().clear();
        }

        fn add(&self, pipelines: &[&str], last_seen: i64) {
            let mut instances = self.instances.lock().unwrap();
            let id = Uuid::from_u128(instances.len() as u128 + 1);
            instances.push(Instance {
                id,
                hostname: "host".into(),
                version: "0".into(),
                roles: vec!["worker".into()],
                started_at: 0,
                last_seen,
                config_digest: String::new(),
                report: InstanceReport {
                    readiness: Readiness::new().report(),
                    totals: Totals::default(),
                    slots: Vec::new(),
                    paused: BTreeMap::new(),
                    pipelines: pipelines.iter().map(|p| (*p).to_owned()).collect(),
                    blocked: None,
                    log: None,
                    cluster: None,
                },
            });
        }
    }

    #[async_trait]
    impl InstanceRegistry for Fixed {
        async fn heartbeat(&self, _: &Instance) -> Result<(), InstanceError> {
            Ok(())
        }

        async fn remove(&self, _: Uuid) -> Result<(), InstanceError> {
            Ok(())
        }

        async fn list(&self) -> Result<InstanceListing, InstanceError> {
            if self.fail.load(Ordering::SeqCst) {
                return Err(InstanceError::Backend("registry down".into()));
            }
            // Fresh instances stay fresh: their `last_seen` follows the clock.
            let now = now_micros();
            let instances = self
                .instances
                .lock()
                .unwrap()
                .iter()
                .cloned()
                .map(|mut i| {
                    if i.last_seen > now - 5_000_000 {
                        i.last_seen = now;
                    }
                    i
                })
                .collect();
            Ok(InstanceListing { now, instances })
        }

        async fn prune(&self, _: Duration) -> Result<u64, InstanceError> {
            Ok(0)
        }
    }

    fn settings(configured: &[&str], registry: Arc<dyn InstanceRegistry>) -> JanitorSettings {
        JanitorSettings {
            interval: TICK,
            keep: Duration::ZERO,
            batch: 5000,
            vacuum_every: Duration::from_secs(1),
            orphan_grace: None,
            configured: configured.iter().map(|p| (*p).to_owned()).collect(),
            pipeline_sources: BTreeMap::new(),
            // The rows of `MemoryLog` used as a `LogStore` record its default namespace.
            sources: vec![MemoryLog::DEFAULT_NAMESPACE.into()],
            registry,
            replays: Arc::new(MemoryReplays::new(Arc::new(MemoryLog::new(1)))),
            replay_limits: ReplayLimits::default(),
            replay_leases: false,
        }
    }

    fn no_limits() -> Limits {
        Arc::new(|_| BacklogLimits::default())
    }

    /// `group` is limited to `max_messages` with `discard`; every other group has no limit.
    fn limit(group: &'static str, max_messages: u64, discard: BacklogDiscard) -> Limits {
        Arc::new(move |g| {
            if g == group {
                BacklogLimits {
                    max_messages: Some(max_messages),
                    discard,
                    ..BacklogLimits::default()
                }
            } else {
                BacklogLimits::default()
            }
        })
    }

    struct Running {
        task: JoinHandle<()>,
        report: watch::Receiver<JanitorReport>,
        /// The readers' (unscoped) gate.
        blocked: AppendGate,
        shutdown: CancellationToken,
        capture: MetricsCapture,
    }

    impl Running {
        async fn stop(self) {
            self.shutdown.cancel();
            tokio::time::timeout(WAIT, self.task)
                .await
                .expect("janitor stops")
                .expect("janitor task");
        }

        /// Wait for a report that satisfies `done`, and return it.
        async fn until(
            &mut self,
            what: &str,
            done: impl Fn(&JanitorReport) -> bool,
        ) -> JanitorReport {
            let deadline = tokio::time::Instant::now() + WAIT;
            loop {
                {
                    let report = self.report.borrow_and_update();
                    if done(&report) {
                        return report.clone();
                    }
                }
                assert!(!self.task.is_finished(), "the janitor stopped");
                let left = deadline.saturating_duration_since(tokio::time::Instant::now());
                assert!(
                    tokio::time::timeout(left, self.report.changed())
                        .await
                        .is_ok(),
                    "timed out waiting for {what}: {:?}",
                    self.report.borrow()
                );
            }
        }

        /// Let `ticks` more ticks run.
        async fn ticks(&mut self, ticks: usize) -> JanitorReport {
            for _ in 0..ticks {
                tokio::time::timeout(WAIT, self.report.changed())
                    .await
                    .expect("a tick")
                    .expect("janitor running");
            }
            self.report.borrow().clone()
        }
    }

    fn start(log: Arc<dyn LogRetention>, settings: JanitorSettings, limits: Limits) -> Running {
        let (block_tx, blocked) = AppendGate::channel();
        let capture = MetricsCapture::new();
        let shutdown = CancellationToken::new();
        let (task, report) = spawn(
            log,
            settings,
            limits,
            Some(block_tx),
            LogMetrics::new(&capture.meter()),
            shutdown.clone(),
        );
        Running {
            task,
            report,
            blocked,
            shutdown,
            capture,
        }
    }

    fn writer() -> WriterLease {
        WriterLease {
            writer: "reader:main".into(),
            epoch: 1,
        }
    }

    fn lease() -> ConsumerLease {
        ConsumerLease {
            member: "m".into(),
            epoch: 1,
        }
    }

    /// Append `count` batches of `size` changes to `partition`.
    async fn fill(log: &MemoryLog, partition: u32, count: u64, size: u64) {
        let start = log.end(partition).await.unwrap().0;
        for b in 0..count {
            let first = (start + b * size) * 10 + u64::from(partition) * 1_000_000_000;
            let changes: Vec<Change> = (0..size)
                .map(|i| walle_testkit::change("main", first + i, (first + i) as i64))
                .collect();
            log.append(&writer(), partition, changes).await.unwrap();
        }
    }

    async fn commit(log: &MemoryLog, group: &str, partition: u32, at: u64) {
        let g = ConsumerGroup(group.into());
        log.join(&g, &lease(), partition).await.unwrap();
        log.commit(&g, &lease(), partition, Offset(at))
            .await
            .unwrap();
    }

    /// The log start of the default namespace's `partition`, as the report measured it.
    fn start_of(report: &JanitorReport, partition: u32) -> Option<Offset> {
        report.usage.as_ref().and_then(|u| {
            u.partitions
                .iter()
                .find(|p| p.namespace == MemoryLog::DEFAULT_NAMESPACE && p.partition == partition)
                .map(|p| p.start)
        })
    }

    #[tokio::test]
    async fn janitor_trims_what_every_group_passed() {
        let log = Arc::new(MemoryLog::new(2));
        fill(&log, 0, 3, 10).await;
        fill(&log, 1, 2, 5).await;
        commit(&log, "a", 0, 30).await;
        commit(&log, "b", 0, 10).await;
        commit(&log, "a", 1, 10).await;
        let mut running = start(
            log.clone(),
            settings(&["a", "b"], Fixed::with(&["a", "b"])),
            no_limits(),
        );
        let report = running
            .until("both partitions trimmed", |r| {
                start_of(r, 1) == Some(Offset(10))
            })
            .await;
        assert_eq!(
            start_of(&report, 0),
            Some(Offset(10)),
            "b still needs 10..30"
        );
        let report = running.ticks(3).await;
        assert_eq!(start_of(&report, 0), Some(Offset(10)));
        assert_eq!(report.blocked, None);
        let read = log.read(0, Offset(10), 100).await.unwrap();
        assert_eq!(read.len(), 20, "everything b needs is kept");
        let snap = running.capture.collect().await;
        assert_eq!(snap.counter("walle.log.trimmed.entries", &[]), Some(20.0));
        assert!(
            snap.histogram_count("walle.log.trim.duration", &[])
                .unwrap()
                >= 2
        );
        // By namespace and logical partition (N12), not by physical number.
        assert_eq!(
            snap.gauge(
                "walle.log.entries",
                &[
                    ("namespace", MemoryLog::DEFAULT_NAMESPACE),
                    ("partition", "0")
                ]
            ),
            Some(20.0)
        );
        assert_eq!(
            snap.gauge(
                "walle.log.entries",
                &[("namespace", "shared"), ("partition", "0")]
            ),
            Some(0.0)
        );
        assert_eq!(
            snap.gauge("walle.backlog.changes", &[("pipeline", "b")]),
            Some(20.0)
        );
        running.stop().await;
    }

    #[tokio::test]
    async fn janitor_blocks_and_unblocks() {
        let log = Arc::new(MemoryLog::new(1));
        fill(&log, 0, 2, 10).await;
        commit(&log, "g", 0, 0).await;
        let mut running = start(
            log.clone(),
            settings(&["g"], Fixed::with(&["g"])),
            limit("g", 15, BacklogDiscard::Block),
        );
        let report = running.until("blocked", |r| r.blocked.is_some()).await;
        let blocked = Blocked {
            pipelines: vec!["g".into()],
            reasons: vec![LimitKind::Messages],
        };
        assert_eq!(report.blocked, Some(blocked.clone()));
        // The group's source (the namespace its rows record) maps to the block (N7).
        assert_eq!(
            running.blocked.blocked_map(),
            BlockMap::from([(
                SourceId::from(MemoryLog::DEFAULT_NAMESPACE),
                blocked.clone()
            )])
        );
        assert_eq!(report.block, running.blocked.blocked_map());
        assert_eq!(running.blocked.blocked(), Some(blocked));
        let snap = running.capture.collect().await;
        assert_eq!(
            snap.gauge("walle.backlog.blocked", &[("pipeline", "g")]),
            Some(1.0)
        );
        let source = [("source", MemoryLog::DEFAULT_NAMESPACE)];
        assert_eq!(snap.gauge("walle.log.blocked", &source), Some(1.0));
        assert_eq!(
            snap.gauge("walle.backlog.shared.changes", &[("pipeline", "g")]),
            Some(0.0),
            "no shared remainder on a fresh log"
        );

        commit(&log, "g", 0, 20).await;
        running.until("unblocked", |r| r.blocked.is_none()).await;
        assert_eq!(running.blocked.blocked(), None);
        let snap = running.capture.collect().await;
        assert_eq!(
            snap.gauge("walle.backlog.blocked", &[("pipeline", "g")]),
            Some(0.0)
        );
        assert_eq!(snap.gauge("walle.log.blocked", &source), Some(0.0));
        running.stop().await;
    }

    #[tokio::test]
    async fn janitor_raises_floors_for_discard_old() {
        let log = Arc::new(MemoryLog::new(1));
        fill(&log, 0, 3, 10).await;
        commit(&log, "g", 0, 0).await;
        let mut running = start(
            log.clone(),
            settings(&["g"], Fixed::with(&["g"])),
            limit("g", 15, BacklogDiscard::Old),
        );
        // 30 entries, limit 15: the two oldest batches go, leaving 10.
        let report = running
            .until("the floor's range trimmed", |r| {
                start_of(r, 0) == Some(Offset(20))
            })
            .await;
        assert_eq!(report.blocked, None, "discard: old never blocks");
        running.ticks(3).await;
        let discards: Vec<Discard> = log
            .discards("g", None, 10)
            .await
            .unwrap()
            .into_iter()
            .map(|(_, d)| d)
            .collect();
        assert_eq!(discards.len(), 1, "{discards:?}");
        let d = &discards[0];
        assert_eq!(
            (d.partition, d.from, d.to, d.entries),
            (0, Offset(0), Offset(20), 20)
        );
        assert_eq!(
            (d.kind, d.reason),
            (DiscardKind::FloorRaised, LimitKind::Messages)
        );
        assert_eq!(running.blocked.blocked(), None);
        let snap = running.capture.collect().await;
        assert_eq!(
            snap.counter(
                "walle.log.floor.raised",
                &[("pipeline", "g"), ("reason", "max_messages")]
            ),
            Some(20.0)
        );
        running.stop().await;
    }

    #[tokio::test]
    async fn janitor_keeps_block_state_on_usage_error() {
        let log = Arc::new(MemoryLog::new(1));
        fill(&log, 0, 2, 10).await;
        commit(&log, "g", 0, 0).await;
        let probe = Probe::new(log.clone());
        let mut running = start(
            probe.clone(),
            settings(&["g"], Fixed::with(&["g"])),
            limit("g", 15, BacklogDiscard::Block),
        );
        running.until("blocked", |r| r.blocked.is_some()).await;
        probe.fail_usage.store(true, Ordering::SeqCst);
        commit(&log, "g", 0, 20).await;
        let report = running.ticks(5).await;
        assert!(report.blocked.is_some(), "fails closed: {report:?}");
        assert!(
            running.blocked.blocked().is_some(),
            "the readers stay blocked"
        );
        probe.fail_usage.store(false, Ordering::SeqCst);
        running.until("unblocked", |r| r.blocked.is_none()).await;
        assert_eq!(running.blocked.blocked(), None);
        running.stop().await;
    }

    /// `live` is configured and has delivered everything; `gone` (no longer configured) has not
    /// read anything of two batches of 10 in partition 0.
    async fn with_orphan() -> Arc<MemoryLog> {
        let log = Arc::new(MemoryLog::new(1));
        fill(&log, 0, 2, 10).await;
        commit(&log, "live", 0, 20).await;
        commit(&log, "gone", 0, 0).await;
        log
    }

    /// An orphan over a `discard: block` limit holds retention and is reported, but never
    /// blocks a reader (D4, execution ruling); its WARN says so.
    #[tokio::test]
    async fn orphan_group_holds_retention_and_is_reported() {
        let log = with_orphan().await;
        // The default limits of every group: a byte is too many.
        let limits: Limits = Arc::new(|_| BacklogLimits {
            max_bytes: Some(1),
            ..BacklogLimits::default()
        });
        let mut running = start(
            log.clone(),
            settings(&["live"], Fixed::with(&["live"])),
            limits,
        );
        let report = running
            .until("the orphan reported", |r| !r.orphans.is_empty())
            .await;
        assert_eq!(report.orphans, ["gone"]);
        assert_eq!(report.blocked, None, "an orphan never blocks");
        let gone = report.backlogs.iter().find(|s| s.group == "gone").unwrap();
        assert_eq!(
            gone.over,
            [LimitKind::Bytes],
            "still measured against its limits"
        );
        let report = running.ticks(3).await;
        assert_eq!(report.blocked, None);
        assert_eq!(running.blocked.blocked(), None, "the readers never wait");
        assert_eq!(
            start_of(&report, 0),
            Some(Offset(0)),
            "the orphan holds retention"
        );
        let snap = running.capture.collect().await;
        assert_eq!(snap.gauge("walle.log.orphans", &[]), Some(1.0));
        running.stop().await;
        // Its WARN says it is over a limit but does not block.
        let limits = BacklogLimits {
            max_bytes: Some(1),
            ..BacklogLimits::default()
        };
        let note = orphan_over_note(gone, &limits);
        assert!(
            note.contains("max_bytes 1 B")
                && note.contains("never blocks a reader: the log grows until it is forgotten"),
            "{note}"
        );
        let under = BacklogState {
            over: Vec::new(),
            ..gone.clone()
        };
        assert_eq!(orphan_over_note(&under, &limits), "");
    }

    /// A group that blocks while another instance has it, and is then judged orphaned once that
    /// instance is gone, stops blocking.
    #[tokio::test]
    async fn blocking_group_stops_blocking_once_orphaned() {
        let log = with_orphan().await;
        let limits: Limits = Arc::new(|_| BacklogLimits {
            max_bytes: Some(1),
            ..BacklogLimits::default()
        });
        let registry = Fixed::with(&["live"]);
        registry.add(&["gone"], now_micros());
        let mut running = start(log.clone(), settings(&["live"], registry.clone()), limits);
        let report = running.until("blocked", |r| r.blocked.is_some()).await;
        assert_eq!(report.blocked.unwrap().pipelines, ["gone"]);
        registry.clear();
        registry.add(&["live"], now_micros());
        let report = running
            .until("judged and unblocked", |r| {
                !r.orphans.is_empty() && r.blocked.is_none()
            })
            .await;
        assert_eq!(report.orphans, ["gone"]);
        assert_eq!(running.blocked.blocked(), None);
        running.stop().await;
    }

    /// Before this janitor has judged orphans once (no heartbeat listed yet, as on the first
    /// start after an upgrade), a group not in its config never blocks; a configured one does.
    #[tokio::test]
    async fn unconfigured_group_does_not_block_before_orphans_are_judged() {
        let log = Arc::new(MemoryLog::new(1));
        fill(&log, 0, 2, 10).await;
        commit(&log, "live", 0, 0).await;
        commit(&log, "gone", 0, 0).await;
        let limits: Limits = Arc::new(|_| BacklogLimits {
            max_bytes: Some(1),
            ..BacklogLimits::default()
        });
        let registry = Arc::new(Fixed::default());
        let mut running = start(log.clone(), settings(&["live"], registry), limits);
        let report = running.until("blocked", |r| r.blocked.is_some()).await;
        assert!(report.orphans.is_empty(), "not judged: {report:?}");
        assert_eq!(report.blocked.as_ref().unwrap().pipelines, ["live"]);
        let report = running.ticks(5).await;
        assert_eq!(report.blocked.as_ref().unwrap().pipelines, ["live"]);
        assert_eq!(
            running.blocked.blocked().map(|b| b.pipelines),
            Some(vec!["live".to_owned()])
        );
        running.stop().await;
    }

    /// A panic in the vacuum task ends the janitor with that panic, so the run fails (fail
    /// closed), as when the vacuum ran inline.
    #[tokio::test]
    async fn vacuum_panic_ends_the_janitor() {
        let log = Arc::new(MemoryLog::new(1));
        fill(&log, 0, 2, 10).await;
        commit(&log, "g", 0, 20).await;
        let probe = Probe::new(log.clone());
        probe.vacuum_panics.store(true, Ordering::SeqCst);
        let running = start(
            probe.clone(),
            JanitorSettings {
                vacuum_every: Duration::from_millis(1),
                ..settings(&["g"], Fixed::with(&["g"]))
            },
            no_limits(),
        );
        let ended = tokio::time::timeout(WAIT, running.task)
            .await
            .expect("the janitor ends");
        let error = ended.expect_err("the janitor panicked");
        assert!(error.is_panic(), "{error}");
        let message = error.into_panic();
        let message = message
            .downcast_ref::<String>()
            .map(String::as_str)
            .or_else(|| message.downcast_ref::<&str>().copied())
            .unwrap_or_default();
        assert!(message.contains("vacuum panics (test)"), "{message}");
    }

    #[tokio::test]
    async fn orphan_is_forgotten_after_grace() {
        let log = with_orphan().await;
        let started = std::time::Instant::now();
        let mut running = start(
            log.clone(),
            JanitorSettings {
                orphan_grace: Some(Duration::from_secs(2)),
                ..settings(&["live"], Fixed::with(&["live"]))
            },
            no_limits(),
        );
        let report = running
            .until("retention past the orphan", |r| {
                start_of(r, 0) == Some(Offset(20))
            })
            .await;
        assert!(
            started.elapsed() >= Duration::from_millis(1900),
            "forgotten before its grace: {:?}",
            started.elapsed()
        );
        assert!(report.orphans.is_empty(), "{report:?}");
        let audit = log.audit_rows().await;
        assert_eq!(audit.len(), 1, "{audit:?}");
        assert_eq!(audit[0].resource, "pipeline:gone");
        assert_eq!(
            (audit[0].actor.as_str(), audit[0].actor_kind.as_str()),
            ("walle", "system")
        );
        assert_eq!(
            log.committed(&ConsumerGroup("gone".into()), 0)
                .await
                .unwrap(),
            None
        );
        let snap = running.capture.collect().await;
        assert_eq!(snap.counter("walle.log.orphans.forgotten", &[]), Some(1.0));
        running.ticks(3).await;
        assert_eq!(log.audit_rows().await.len(), 1);
        running.stop().await;
    }

    #[tokio::test]
    async fn orphan_grace_survives_restart() {
        let log = with_orphan().await;
        let grace = JanitorSettings {
            orphan_grace: Some(Duration::from_secs(2)),
            ..settings(&["live"], Fixed::with(&["live"]))
        };
        let mut first = start(log.clone(), grace.clone(), no_limits());
        first
            .until("the orphan marked", |r| !r.orphans.is_empty())
            .await;
        first.stop().await;
        tokio::time::sleep(Duration::from_millis(1500)).await;

        let restarted = std::time::Instant::now();
        let mut second = start(log.clone(), grace, no_limits());
        second
            .until("the orphan forgotten", |r| {
                r.usage.is_some() && r.orphans.is_empty()
            })
            .await;
        assert_eq!(log.audit_rows().await.len(), 1);
        assert!(
            restarted.elapsed() < Duration::from_millis(1400),
            "the grace restarted with the janitor: forgotten after {:?}",
            restarted.elapsed()
        );
        second.stop().await;
    }

    #[tokio::test]
    async fn readded_pipeline_within_grace_resumes() {
        let log = with_orphan().await;
        let registry = Fixed::with(&["live"]);
        let grace = Some(Duration::from_secs(2));
        let mut first = start(
            log.clone(),
            JanitorSettings {
                orphan_grace: grace,
                ..settings(&["live"], registry.clone())
            },
            no_limits(),
        );
        first
            .until("the orphan marked", |r| !r.orphans.is_empty())
            .await;
        first.stop().await;

        // The pipeline is back in the config.
        let mut second = start(
            log.clone(),
            JanitorSettings {
                orphan_grace: grace,
                ..settings(&["live", "gone"], registry)
            },
            no_limits(),
        );
        let report = second.until("a report", |r| r.usage.is_some()).await;
        assert!(report.orphans.is_empty(), "{report:?}");
        tokio::time::sleep(Duration::from_millis(2500)).await;
        let report = second.ticks(1).await;
        assert!(report.orphans.is_empty(), "{report:?}");
        second.stop().await;
        assert!(log.audit_rows().await.is_empty(), "never forgotten");
        assert_eq!(
            log.committed(&ConsumerGroup("gone".into()), 0)
                .await
                .unwrap(),
            Some(Offset(0)),
            "its committed offset is unchanged"
        );
        // Its orphan record went: marking it again starts a new grace.
        let before = now_micros();
        let marked = log
            .mark_orphans(&BTreeSet::from(["gone".to_owned()]), &BTreeSet::new())
            .await
            .unwrap();
        assert_eq!(marked.len(), 1);
        assert!(
            marked[0].1 >= before,
            "the old first_seen was kept: {marked:?}"
        );
    }

    #[tokio::test]
    async fn pipeline_on_another_instance_is_not_orphaned() {
        let log = with_orphan().await;
        commit(&log, "elsewhere", 0, 0).await;
        let registry = Fixed::with(&["live"]);
        registry.add(&["elsewhere"], now_micros());
        // A stale instance's config does not count.
        registry.add(&["gone"], now_micros() - 60_000_000);
        let mut running = start(log.clone(), settings(&["live"], registry), no_limits());
        let report = running
            .until("orphans judged", |r| !r.orphans.is_empty())
            .await;
        assert_eq!(report.orphans, ["gone"]);
        running.stop().await;
    }

    #[tokio::test]
    async fn no_orphans_judged_without_registry() {
        let log = with_orphan().await;
        let probe = Probe::new(log.clone());
        let failing = Fixed::with(&["live"]);
        failing.fail.store(true, Ordering::SeqCst);
        let empty = Arc::new(Fixed::default());
        // Only a stale instance: as good as none.
        let stale = Arc::new(Fixed::default());
        stale.add(&["live"], now_micros() - 60_000_000);
        for registry in [failing as Arc<dyn InstanceRegistry>, empty, stale] {
            let mut running = start(
                probe.clone(),
                JanitorSettings {
                    orphan_grace: Some(Duration::ZERO),
                    ..settings(&["live"], registry)
                },
                no_limits(),
            );
            let report = running.ticks(5).await;
            assert!(report.usage.is_some());
            assert!(report.orphans.is_empty(), "{report:?}");
            running.stop().await;
        }
        assert_eq!(probe.marks.load(Ordering::SeqCst), 0);
        assert!(log.audit_rows().await.is_empty());
        assert_eq!(
            log.committed(&ConsumerGroup("gone".into()), 0)
                .await
                .unwrap(),
            Some(Offset(0))
        );
    }

    /// Once judged, orphans stay reported (and counted in the gauge) on ticks where they cannot
    /// be judged, and are not forgotten on those ticks.
    #[tokio::test]
    async fn unjudged_ticks_keep_the_last_judged_orphans() {
        let log = with_orphan().await;
        let probe = Probe::new(log.clone());
        let registry = Fixed::with(&["live"]);
        let mut running = start(
            probe.clone(),
            settings(&["live"], registry.clone()),
            no_limits(),
        );
        running
            .until("the orphan judged", |r| r.orphans == ["gone"])
            .await;
        let marks = probe.marks.load(Ordering::SeqCst);
        registry.fail.store(true, Ordering::SeqCst);
        let report = running.ticks(5).await;
        assert_eq!(probe.marks.load(Ordering::SeqCst), marks, "not judged");
        assert_eq!(report.orphans, ["gone"], "{report:?}");
        let snap = running.capture.collect().await;
        assert_eq!(snap.gauge("walle.log.orphans", &[]), Some(1.0));
        // Forgotten meanwhile by hand: no longer reported, though still not judged.
        log.forget_group(
            "gone",
            ForgetBy::Cli {
                actor: "alice".into(),
            },
        )
        .await
        .unwrap();
        let report = running.ticks(3).await;
        assert!(report.orphans.is_empty(), "{report:?}");
        running.stop().await;
    }

    /// A slow `VACUUM` runs in its own task: ticks, usage reads and trims go on meanwhile, at
    /// most one vacuum is in flight, and stopping the janitor aborts it.
    #[tokio::test]
    async fn slow_vacuum_does_not_stop_ticks() {
        let log = Arc::new(MemoryLog::new(1));
        fill(&log, 0, 4, 10).await;
        commit(&log, "g", 0, 10).await;
        let probe = Probe::new(log.clone());
        *probe.vacuum_sleep.lock().unwrap() = Duration::from_secs(600);
        let mut running = start(
            probe.clone(),
            JanitorSettings {
                vacuum_every: Duration::from_millis(1),
                ..settings(&["g"], Fixed::with(&["g"]))
            },
            no_limits(),
        );
        running
            .until("the first trim", |r| start_of(r, 0) == Some(Offset(10)))
            .await;
        // The vacuum after that trim is now sleeping.
        let deadline = tokio::time::Instant::now() + WAIT;
        while probe.vacuuming.load(Ordering::SeqCst) == 0 {
            assert!(tokio::time::Instant::now() < deadline, "no vacuum started");
            tokio::time::sleep(TICK).await;
        }
        // Ticks go on, and so do trims.
        running.ticks(5).await;
        commit(&log, "g", 0, 30).await;
        running
            .until("a trim while vacuuming", |r| {
                start_of(r, 0) == Some(Offset(30))
            })
            .await;
        running.ticks(5).await;
        assert_eq!(
            probe.vacuums.load(Ordering::SeqCst),
            1,
            "one vacuum in flight"
        );
        let stopping = std::time::Instant::now();
        running.stop().await;
        assert!(
            stopping.elapsed() < Duration::from_secs(5),
            "stop waited for the vacuum"
        );
        tokio::time::sleep(TICK).await;
        assert_eq!(
            probe.vacuuming.load(Ordering::SeqCst),
            0,
            "the vacuum was aborted with the janitor"
        );
    }

    #[tokio::test]
    async fn first_trim_of_a_large_log_is_batched() {
        let log = Arc::new(MemoryLog::new(1));
        fill(&log, 0, 20_000, 1).await;
        commit(&log, "g", 0, 20_000).await;
        let probe = Probe::new(log.clone());
        let mut running = start(
            probe.clone(),
            settings(&["g"], Fixed::with(&["g"])),
            no_limits(),
        );
        running
            .until("the log trimmed", |r| {
                start_of(r, 0) == Some(Offset(20_000))
            })
            .await;
        running.stop().await;
        let trims: Vec<u64> = probe.trimmed().iter().map(|t| t.batches).collect();
        assert_eq!(trims, [5000; 4]);
    }

    #[test]
    fn log_summary_sums_partitions() {
        use walle_core::retention::PartitionUsage;
        let part = |partition, start, end, bytes, oldest| PartitionUsage {
            namespace: "main".into(),
            partition,
            physical: partition + 2,
            start: Offset(start),
            end: Offset(end),
            bytes,
            oldest,
        };
        let report = JanitorReport {
            usage: Some(LogUsage {
                now: 100_000_000,
                partitions: vec![
                    part(0, 5, 15, 100, Some(40_000_000)),
                    part(1, 3, 3, 0, None),
                ],
                groups: Vec::new(),
            }),
            ..JanitorReport::default()
        };
        assert_eq!(
            report.log_summary(),
            Some(LogSummary {
                bytes: 100,
                entries: 10,
                oldest_age_secs: Some(60),
            })
        );
        assert_eq!(JanitorReport::default().log_summary(), None);
    }

    /// Append `count` batches of `size` changes of `source` to `view`'s `partition`.
    async fn fill_view(view: &dyn LogStore, source: &str, partition: u32, count: u64, size: u64) {
        let start = view.end(partition).await.unwrap().0;
        let writer = WriterLease {
            writer: format!("reader:{source}"),
            epoch: 1,
        };
        for b in 0..count {
            let first = (start + b * size) * 10 + u64::from(partition) * 1_000_000_000;
            let changes: Vec<Change> = (0..size)
                .map(|i| walle_testkit::change(source, first + i, (first + i) as i64))
                .collect();
            view.append(&writer, partition, changes).await.unwrap();
        }
    }

    async fn commit_view(view: &dyn LogStore, group: &str, partition: u32, at: u64) {
        let g = ConsumerGroup(group.into());
        view.join(&g, &lease(), partition).await.unwrap();
        view.commit(&g, &lease(), partition, Offset(at))
            .await
            .unwrap();
    }

    /// N7: `pa` (source a) over its `block` limit holds a's gate only; b's stays open, and the
    /// WARN state follows a.
    #[tokio::test]
    async fn block_holds_only_the_groups_source() {
        use walle_core::log::LogNamespaces;
        let log = Arc::new(MemoryLog::new(1));
        let a = log.open(&SourceId::from("a")).await.unwrap();
        let b = log.open(&SourceId::from("b")).await.unwrap();
        fill_view(&*a, "a", 0, 2, 10).await;
        fill_view(&*b, "b", 0, 2, 10).await;
        commit_view(&*a, "pa", 0, 0).await;
        commit_view(&*b, "pb", 0, 0).await;
        let mut running = start(
            log.clone(),
            JanitorSettings {
                pipeline_sources: BTreeMap::from([
                    ("pa".to_owned(), SourceId::from("a")),
                    ("pb".to_owned(), SourceId::from("b")),
                ]),
                sources: vec!["a".into(), "b".into()],
                ..settings(&["pa", "pb"], Fixed::with(&["pa", "pb"]))
            },
            limit("pa", 15, BacklogDiscard::Block),
        );
        let report = running.until("blocked", |r| r.blocked.is_some()).await;
        let blocked = Blocked {
            pipelines: vec!["pa".into()],
            reasons: vec![LimitKind::Messages],
        };
        assert_eq!(
            report.block,
            BlockMap::from([(SourceId::from("a"), blocked.clone())])
        );
        assert_eq!(
            running.blocked.for_source(&SourceId::from("a")).blocked(),
            Some(blocked)
        );
        assert_eq!(
            running.blocked.for_source(&SourceId::from("b")).blocked(),
            None,
            "b's reader keeps appending"
        );
        commit_view(&*a, "pa", 0, 20).await;
        running.until("unblocked", |r| r.block.is_empty()).await;
        assert_eq!(running.blocked.blocked(), None);
        running.stop().await;
    }

    /// N8 under `discard: old`: a namespace no group reads is trimmed from the front to the
    /// default `log.backlog`, and the discard is recorded with an empty pipeline and the
    /// namespace; under `block` its source is held, and only it.
    #[tokio::test]
    async fn unconsumed_namespace_is_bounded_by_the_default_limits() {
        use walle_core::log::LogNamespaces;
        let log = Arc::new(MemoryLog::new(1));
        let a = log.open(&SourceId::from("a")).await.unwrap();
        let c = log.open(&SourceId::from("c")).await.unwrap();
        fill_view(&*a, "a", 0, 1, 10).await;
        commit_view(&*a, "pa", 0, 10).await;
        fill_view(&*c, "c", 0, 4, 10).await;
        let default = |discard| -> Limits {
            Arc::new(move |group| {
                if group == "pa" {
                    BacklogLimits::default()
                } else {
                    BacklogLimits {
                        max_messages: Some(25),
                        discard,
                        ..BacklogLimits::default()
                    }
                }
            })
        };
        let settings = || JanitorSettings {
            pipeline_sources: BTreeMap::from([("pa".to_owned(), SourceId::from("a"))]),
            sources: vec!["a".into(), "c".into()],
            ..settings(&["pa"], Fixed::with(&["pa"]))
        };
        let c_start = |r: &JanitorReport| {
            r.usage.as_ref().and_then(|u| {
                u.partitions
                    .iter()
                    .find(|p| p.namespace == "c")
                    .map(|p| p.start)
            })
        };

        let mut running = start(log.clone(), settings(), default(BacklogDiscard::Old));
        // 40 entries, limit 25: the two oldest batches go, leaving 20.
        let report = running
            .until("c trimmed", |r| c_start(r) == Some(Offset(20)))
            .await;
        assert_eq!(report.block, BlockMap::new(), "discard: old never blocks");
        running.ticks(3).await;
        let discards: Vec<Discard> = log
            .discards("", None, 10)
            .await
            .unwrap()
            .into_iter()
            .map(|(_, d)| d)
            .collect();
        assert_eq!(discards.len(), 1, "{discards:?}");
        let d = &discards[0];
        assert_eq!(
            (d.namespace.as_deref(), d.partition, d.from, d.to, d.entries),
            (Some("c"), 0, Offset(0), Offset(20), 20)
        );
        assert_eq!(
            (d.kind, d.reason),
            (DiscardKind::FloorRaised, LimitKind::Messages)
        );
        running.stop().await;

        let mut running = start(log.clone(), settings(), default(BacklogDiscard::Block));
        fill_view(&*c, "c", 0, 1, 10).await;
        let report = running.until("c held", |r| r.blocked.is_some()).await;
        assert_eq!(
            report.block,
            BlockMap::from([(
                SourceId::from("c"),
                Blocked {
                    pipelines: Vec::new(),
                    reasons: vec![LimitKind::Messages],
                }
            )])
        );
        assert_eq!(report.unconsumed.len(), 1);
        assert_eq!(report.unconsumed[0].source, Some(SourceId::from("c")));
        assert!(
            running
                .blocked
                .for_source(&SourceId::from("a"))
                .blocked()
                .is_none(),
            "a's reader is not held"
        );
        // A pipeline reading c releases it.
        commit_view(&*c, "pc", 0, 30).await;
        running.until("c released", |r| r.block.is_empty()).await;
        running.stop().await;
    }

    /// A group whose oldest batches cannot be listed (an unknown namespace in its row) is
    /// skipped; the other groups' floors are still raised and the partitions trimmed.
    #[tokio::test]
    async fn discard_old_skips_a_group_it_cannot_list() {
        use walle_core::log::LogNamespaces;
        let log = Arc::new(MemoryLog::new(1));
        let a = log.open(&SourceId::from("a")).await.unwrap();
        let bad = log.open(&SourceId::from("bad")).await.unwrap();
        fill_view(&*a, "a", 0, 3, 10).await;
        fill_view(&*bad, "bad", 0, 3, 10).await;
        commit_view(&*a, "good", 0, 0).await;
        commit_view(&*bad, "broken", 0, 0).await;
        let probe = Probe::new(log.clone());
        *probe.fail_oldest.lock().unwrap() = Some("bad".into());
        let limits: Limits = Arc::new(|_| BacklogLimits {
            max_messages: Some(15),
            discard: BacklogDiscard::Old,
            ..BacklogLimits::default()
        });
        let mut running = start(
            probe.clone(),
            settings(&["good", "broken"], Fixed::with(&["good", "broken"])),
            limits,
        );
        running
            .until("a trimmed", |r| {
                r.usage.as_ref().is_some_and(|u| {
                    u.partitions
                        .iter()
                        .any(|p| p.namespace == "a" && p.start == Offset(20))
                })
            })
            .await;
        running.ticks(2).await;
        assert_eq!(log.discards("good", None, 10).await.unwrap().len(), 1);
        assert!(log.discards("broken", None, 10).await.unwrap().is_empty());
        running.stop().await;
    }

    #[test]
    fn a_block_with_no_known_source_is_unplaced() {
        let state = |group: &str, source: Option<&str>, over: bool| BacklogState {
            group: group.into(),
            kind: walle_core::retention::GroupKind::of(group),
            source: source.map(SourceId::from),
            entries: 1,
            bytes: 1,
            age: None,
            over: Vec::new(),
            block_entries: 1,
            block_bytes: 1,
            block_age: None,
            block_over: if over {
                vec![LimitKind::Messages]
            } else {
                Vec::new()
            },
            discard: BacklogDiscard::Block,
        };
        let states = [
            state("placed", Some("a"), true),
            state("unknown", None, true),
            state("under", None, false),
            state("orphan", None, true),
        ];
        let exempt = BTreeSet::from(["orphan".to_owned()]);
        assert_eq!(
            unplaced(&states, &exempt),
            Some(Blocked {
                pipelines: vec!["unknown".into()],
                reasons: vec![LimitKind::Messages],
            })
        );
        assert_eq!(unplaced(&states[..1], &exempt), None);
    }

    /// An unconsumed namespace whose batches cannot be listed is skipped; another unconsumed
    /// namespace and the groups' partitions are still trimmed.
    #[tokio::test]
    async fn unconsumed_trim_skips_a_namespace_it_cannot_list() {
        use walle_core::log::LogNamespaces;
        let log = Arc::new(MemoryLog::new(1));
        let a = log.open(&SourceId::from("a")).await.unwrap();
        let bad = log.open(&SourceId::from("bad")).await.unwrap();
        let c = log.open(&SourceId::from("c")).await.unwrap();
        fill_view(&*a, "a", 0, 2, 10).await;
        commit_view(&*a, "pa", 0, 20).await;
        fill_view(&*bad, "bad", 0, 4, 10).await;
        fill_view(&*c, "c", 0, 4, 10).await;
        let probe = Probe::new(log.clone());
        *probe.fail_oldest.lock().unwrap() = Some("bad".into());
        let limits: Limits = Arc::new(|group| {
            if group == "pa" {
                BacklogLimits::default()
            } else {
                BacklogLimits {
                    max_messages: Some(25),
                    discard: BacklogDiscard::Old,
                    ..BacklogLimits::default()
                }
            }
        });
        let mut running = start(
            probe.clone(),
            JanitorSettings {
                pipeline_sources: BTreeMap::from([("pa".to_owned(), SourceId::from("a"))]),
                ..settings(&["pa"], Fixed::with(&["pa"]))
            },
            limits,
        );
        let start_of_ns = |r: &JanitorReport, ns: &str| {
            r.usage.as_ref().and_then(|u| {
                u.partitions
                    .iter()
                    .find(|p| p.namespace == ns)
                    .map(|p| p.start)
            })
        };
        running
            .until("c and a trimmed", |r| {
                start_of_ns(r, "c") == Some(Offset(20)) && start_of_ns(r, "a") == Some(Offset(20))
            })
            .await;
        let report = running.ticks(2).await;
        assert_eq!(
            start_of_ns(&report, "bad"),
            Some(Offset(0)),
            "bad is skipped"
        );
        running.stop().await;
    }

    /// A replay of `pipeline` over `[from, to)` of partition 0 of `log`'s default namespace.
    async fn replay(
        store: &MemoryReplays,
        pipeline: &str,
        from: u64,
        to: u64,
    ) -> walle_core::replay::Replay {
        use walle_core::replay::{ReplayRange, ReplaySpec, Selection};
        let spec = ReplaySpec {
            pipeline: pipeline.into(),
            target: None,
            selection: Selection::Offsets,
            ranges: vec![ReplayRange {
                partition: 0,
                from: Offset(from),
                to: Offset(to),
                cursor: None,
            }],
            tables: Vec::new(),
            keys: Vec::new(),
            rate: None,
            from_log_start: false,
        };
        let source = SourceId::from(MemoryLog::DEFAULT_NAMESPACE);
        store.create(&source, spec, None).await.unwrap()
    }

    /// Partition 0 holds four batches of 10, `live` (configured) is past them all, and a replay
    /// of it holds `[10, 40)`.
    async fn with_replay() -> (
        Arc<MemoryLog>,
        Arc<MemoryReplays>,
        walle_core::replay::Replay,
    ) {
        let log = Arc::new(MemoryLog::new(1));
        fill(&log, 0, 4, 10).await;
        commit(&log, "live", 0, 40).await;
        let store = Arc::new(MemoryReplays::new(log.clone()));
        let held = replay(&store, "live", 10, 40).await;
        (log, store, held)
    }

    fn with(store: &Arc<MemoryReplays>, replay_limits: ReplayLimits) -> JanitorSettings {
        JanitorSettings {
            replays: store.clone(),
            replay_limits,
            ..settings(&["live"], Fixed::with(&["live"]))
        }
    }

    fn at_most(entries: u64) -> ReplayLimits {
        ReplayLimits {
            max_messages: Some(entries),
            max_bytes: None,
        }
    }

    async fn state(store: &MemoryReplays, r: &walle_core::replay::Replay) -> ReplayState {
        store.get(&r.id).await.unwrap().unwrap().state
    }

    /// The strictest limits there are, for every group.
    fn strictest(discard: BacklogDiscard) -> Limits {
        Arc::new(move |_| BacklogLimits {
            max_messages: Some(1),
            max_bytes: Some(1),
            max_age: Some(Duration::from_nanos(1)),
            discard,
        })
    }

    /// A trim stops at the replay's cursor and follows it; what only the replay holds is
    /// reported by its pipeline.
    #[tokio::test]
    async fn replay_group_holds_retention() {
        let (log, store, held) = with_replay().await;
        let mut running = start(log.clone(), with(&store, at_most(30)), no_limits());
        running
            .until("trimmed to the cursor", |r| {
                start_of(r, 0) == Some(Offset(10))
            })
            .await;
        let report = running.ticks(3).await;
        assert_eq!(start_of(&report, 0), Some(Offset(10)));
        let snap = running.capture.collect().await;
        let live = [("pipeline", "live")];
        let gauge = |name| snap.gauge(name, &live);
        assert_eq!(gauge("walle.log.replay.held.changes"), Some(30.0));
        assert!(gauge("walle.log.replay.held.bytes") > Some(0.0));
        let named = [("pipeline", held.group().0.clone())];
        let named: Vec<_> = named.iter().map(|(k, v)| (*k, v.as_str())).collect();
        assert_eq!(snap.gauge("walle.backlog.changes", &named), None);
        assert_eq!(state(&store, &held).await, ReplayState::Pending);

        log.commit(&held.group(), &lease(), 0, Offset(20))
            .await
            .unwrap();
        running
            .until("trimmed to the new cursor", |r| {
                start_of(r, 0) == Some(Offset(20))
            })
            .await;
        // It ends: nothing holds the log, and the series are gone.
        store.cancel(&held.id).await.unwrap();
        running
            .until("trimmed whole", |r| start_of(r, 0) == Some(Offset(40)))
            .await;
        running.ticks(1).await;
        let snap = running.capture.collect().await;
        assert_eq!(snap.gauge("walle.log.replay.held.bytes", &live), None);
        running.stop().await;
    }

    /// Over every `discard: block` limit, before and after orphans are judged, a replay's group
    /// holds no source.
    #[tokio::test]
    async fn replay_group_never_blocks() {
        let (log, store, held) = with_replay().await;
        let registry = Arc::new(Fixed::default());
        let settings = JanitorSettings {
            registry: registry.clone(),
            ..with(&store, ReplayLimits::default())
        };
        let mut running = start(log, settings, strictest(BacklogDiscard::Block));
        running.until("measured", |r| r.usage.is_some()).await;
        running.ticks(3).await;
        registry.add(&["live"], now_micros());
        for _ in 0..5 {
            let report = running.ticks(1).await;
            assert_eq!(report.block, BlockMap::new());
            assert_eq!(report.blocked, None);
        }
        assert_eq!(running.blocked.blocked(), None);
        assert_eq!(state(&store, &held).await, ReplayState::Pending);
        running.stop().await;
    }

    /// A replay's group is in no instance's config, and never an orphan: not marked, not
    /// forgotten after the grace, not counted.
    #[tokio::test]
    async fn replay_group_is_never_orphaned() {
        let (log, store, held) = with_replay().await;
        // As a walle that knows no replays would have marked it.
        let marked = [held.group().0].into();
        log.mark_orphans(&marked, &BTreeSet::new()).await.unwrap();
        let settings = JanitorSettings {
            orphan_grace: Some(Duration::ZERO),
            ..with(&store, ReplayLimits::default())
        };
        let mut running = start(log.clone(), settings, no_limits());
        running.until("measured", |r| r.usage.is_some()).await;
        let report = running.ticks(5).await;
        assert!(report.orphans.is_empty(), "{:?}", report.orphans);
        assert_eq!(start_of(&report, 0), Some(Offset(10)));
        assert_eq!(log.orphans().await.unwrap(), []);
        assert!(log.audit_rows().await.is_empty(), "never forgotten");
        assert_eq!(state(&store, &held).await, ReplayState::Pending);
        let snap = running.capture.collect().await;
        assert_eq!(snap.gauge("walle.log.orphans", &[]), Some(0.0));
        running.stop().await;
    }

    #[tokio::test]
    async fn janitor_fails_replay_over_max_backlog_and_releases() {
        let (log, store, held) = with_replay().await;
        let small = replay(&store, "live", 30, 40).await;
        // `held` alone holds 30 entries, `small` 10.
        let mut running = start(log.clone(), with(&store, at_most(29)), no_limits());
        running
            .until("released", |r| start_of(r, 0) == Some(Offset(30)))
            .await;
        let failed = store.get(&held.id).await.unwrap().unwrap();
        assert_eq!(failed.state, ReplayState::Failed);
        assert_eq!(
            failed.failure,
            Some(ReplayFailure::HoldExceeded {
                limit: LimitKind::Messages
            })
        );
        assert_eq!(failed.ranges[0].cursor, Some(Offset(10)));
        assert_eq!(log.committed(&held.group(), 0).await.unwrap(), None);
        running.ticks(3).await;
        assert_eq!(state(&store, &small).await, ReplayState::Pending);
        running.stop().await;
    }

    /// The limit is on what a replay alone holds (P16): entries `log.retention.keep` retains
    /// anyway do not count, and those a slow pipeline still needs do not either.
    #[tokio::test]
    async fn replay_over_entries_others_hold_is_not_failed() {
        let (log, store, held) = with_replay().await;
        let keep = JanitorSettings {
            keep: Duration::from_secs(3600),
            ..with(&store, at_most(1))
        };
        let mut running = start(log.clone(), keep, no_limits());
        running.until("measured", |r| r.usage.is_some()).await;
        running.ticks(3).await;
        assert_eq!(state(&store, &held).await, ReplayState::Pending);
        running.stop().await;

        commit(&log, "slow", 0, 0).await;
        let mut running = start(log.clone(), with(&store, at_most(1)), no_limits());
        running.until("measured", |r| r.usage.is_some()).await;
        running.ticks(3).await;
        assert_eq!(state(&store, &held).await, ReplayState::Pending);
        let snap = running.capture.collect().await;
        assert_eq!(
            snap.gauge("walle.log.replay.held.changes", &[("pipeline", "live")]),
            Some(0.0)
        );
        // Once it catches up, only the replay is left.
        log.commit(&ConsumerGroup("slow".into()), &lease(), 0, Offset(40))
            .await
            .unwrap();
        running
            .until("failed and released", |r| {
                start_of(r, 0) == Some(Offset(40))
            })
            .await;
        assert_eq!(state(&store, &held).await, ReplayState::Failed);
        running.stop().await;
    }

    /// The row an old runner's late commit wrote back after its replay ended is deleted, an open
    /// replay's is not.
    #[tokio::test]
    async fn janitor_releases_terminal_replay_groups() {
        let (log, store, held) = with_replay().await;
        store.cancel(&held.id).await.unwrap();
        log.commit(&held.group(), &lease(), 0, Offset(10))
            .await
            .unwrap();
        let open = replay(&store, "live", 30, 40).await;
        let settings = with(&store, ReplayLimits::default());
        let mut running = start(log.clone(), settings, no_limits());
        running
            .until("trimmed to the open replay", |r| {
                start_of(r, 0) == Some(Offset(30))
            })
            .await;
        assert_eq!(log.committed(&held.group(), 0).await.unwrap(), None);
        assert_eq!(state(&store, &open).await, ReplayState::Pending);
        let report = running.ticks(2).await;
        assert_eq!(start_of(&report, 0), Some(Offset(30)));
        running.stop().await;
    }

    /// Under `discard: old` limits everything is over, a replay's group gets no floor and loses
    /// nothing, while its pipeline's group does (P17).
    #[tokio::test]
    async fn discard_old_never_floors_a_replay() {
        let (log, store, held) = with_replay().await;
        commit(&log, "lagging", 0, 0).await;
        let settings = with(&store, ReplayLimits::default());
        let mut running = start(log.clone(), settings, strictest(BacklogDiscard::Old));
        running
            .until("trimmed to the replay", |r| {
                start_of(r, 0) == Some(Offset(10))
            })
            .await;
        let report = running.ticks(3).await;
        assert_eq!(start_of(&report, 0), Some(Offset(10)));
        assert!(
            log.floor(&ConsumerGroup("lagging".into()), 0)
                .await
                .unwrap()
                .is_some()
        );
        assert_eq!(log.floor(&held.group(), 0).await.unwrap(), None);
        let group = held.group().0;
        assert_eq!(log.discards(&group, None, 10).await.unwrap(), []);
        running.stop().await;
    }

    /// A namespace whose only reader is a replay is not trimmed to `log.backlog` (P17); once the
    /// replay ends it is.
    #[tokio::test]
    async fn unconsumed_namespace_is_not_trimmed_under_a_replay() {
        let log = Arc::new(MemoryLog::new(1));
        fill(&log, 0, 4, 10).await;
        let store = Arc::new(MemoryReplays::new(log.clone()));
        let held = replay(&store, "live", 0, 40).await;
        let settings = with(&store, ReplayLimits::default());
        let mut running = start(log.clone(), settings, strictest(BacklogDiscard::Old));
        running.until("measured", |r| r.usage.is_some()).await;
        let report = running.ticks(3).await;
        assert_eq!(report.unconsumed, []);
        assert_eq!(start_of(&report, 0), Some(Offset(0)));
        assert_eq!(log.discards("", None, 10).await.unwrap(), []);
        store.cancel(&held.id).await.unwrap();
        running
            .until("trimmed to log.backlog", |r| {
                start_of(r, 0) == Some(Offset(40))
            })
            .await;
        running.stop().await;
    }

    /// When the janitor forgets a removed pipeline, its replays fail with it (P15).
    #[tokio::test]
    async fn forgetting_an_orphan_fails_its_replays() {
        let (log, store, live) = with_replay().await;
        commit(&log, "gone", 0, 0).await;
        let gone = replay(&store, "gone", 0, 40).await;
        let settings = JanitorSettings {
            orphan_grace: Some(Duration::ZERO),
            ..with(&store, ReplayLimits::default())
        };
        let mut running = start(log.clone(), settings, no_limits());
        running
            .until("trimmed to the live replay", |r| {
                start_of(r, 0) == Some(Offset(10))
            })
            .await;
        let failed = store.get(&gone.id).await.unwrap().unwrap();
        let Some(ReplayFailure::Fatal(reason)) = failed.failure else {
            panic!("{failed:?}")
        };
        assert!(reason.contains("pipeline gone was removed"), "{reason}");
        assert_eq!(state(&store, &live).await, ReplayState::Pending);
        running.stop().await;
    }

    /// What replays hold is not read while there are none.
    #[tokio::test]
    async fn holds_are_read_only_with_a_replay() {
        let (log, store, held) = with_replay().await;
        store.cancel(&held.id).await.unwrap();
        let probe = Probe::new(log.clone());
        let settings = with(&store, at_most(1));
        let mut running = start(probe.clone(), settings, no_limits());
        running.until("measured", |r| r.usage.is_some()).await;
        running.ticks(2).await;
        assert_eq!(probe.holds.load(Ordering::SeqCst), 0);
        // The one entry batch it holds is needed by nobody else, and within the limit.
        fill(&log, 0, 1, 1).await;
        replay(&store, "live", 40, 41).await;
        running.ticks(3).await;
        assert!(probe.holds.load(Ordering::SeqCst) > 0);
        running.stop().await;
    }

    /// A replay store whose `list` fails while `broken`, and that counts how often the leases of
    /// ended replays were cleared.
    struct Unlistable {
        inner: Arc<MemoryReplays>,
        broken: AtomicBool,
        cleared: AtomicUsize,
    }

    #[async_trait]
    impl ReplayStore for Unlistable {
        async fn create(
            &self,
            namespace: &SourceId,
            spec: walle_core::replay::ReplaySpec,
            created_by: Option<&str>,
        ) -> Result<walle_core::replay::Replay, ReplayError> {
            self.inner.create(namespace, spec, created_by).await
        }

        async fn get(
            &self,
            id: &ReplayId,
        ) -> Result<Option<walle_core::replay::Replay>, ReplayError> {
            self.inner.get(id).await
        }

        async fn list(
            &self,
            pipeline: Option<&str>,
            states: &[ReplayState],
        ) -> Result<Vec<walle_core::replay::Replay>, ReplayError> {
            if self.broken.load(Ordering::SeqCst) {
                return Err(ReplayError::Backend("a row does not decode".into()));
            }
            self.inner.list(pipeline, states).await
        }

        async fn claim_running(
            &self,
            id: &ReplayId,
            epoch: u64,
            max_running: u32,
        ) -> Result<walle_core::replay::Replay, ReplayError> {
            self.inner.claim_running(id, epoch, max_running).await
        }

        async fn progress(
            &self,
            id: &ReplayId,
            epoch: u64,
            counted: walle_core::replay::ReplayCounters,
            last: bool,
        ) -> Result<(), ReplayError> {
            self.inner.progress(id, epoch, counted, last).await
        }

        async fn set_waiting(
            &self,
            id: &ReplayId,
            epoch: u64,
            waiting: Option<&walle_core::replay::Waiting>,
        ) -> Result<(), ReplayError> {
            self.inner.set_waiting(id, epoch, waiting).await
        }

        async fn record_losses(
            &self,
            id: &ReplayId,
            epoch: u64,
            report: &walle_core::replay::LossReport,
        ) -> Result<(), ReplayError> {
            self.inner.record_losses(id, epoch, report).await
        }

        async fn finish(
            &self,
            id: &ReplayId,
            epoch: u64,
            state: ReplayState,
            failure: Option<ReplayFailure>,
        ) -> Result<walle_core::replay::Replay, ReplayError> {
            self.inner.finish(id, epoch, state, failure).await
        }

        async fn fail(
            &self,
            id: &ReplayId,
            failure: ReplayFailure,
        ) -> Result<walle_core::replay::Replay, ReplayError> {
            self.inner.fail(id, failure).await
        }

        async fn cancel(&self, id: &ReplayId) -> Result<walle_core::replay::Replay, ReplayError> {
            self.inner.cancel(id).await
        }

        async fn release_ended(&self) -> Result<Vec<String>, ReplayError> {
            self.inner.release_ended().await
        }

        async fn clear_ended_leases(&self) -> Result<(), ReplayError> {
            self.cleared.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    }

    /// The lease of a replay whose runner died is cleared after the replay has ended, when none of
    /// its rows are in the log any more: once a minute, and only where there are leases.
    #[tokio::test]
    async fn leases_of_ended_replays_are_cleared_without_a_group_in_the_log() {
        for replay_leases in [true, false] {
            let cleared = leases_cleared(replay_leases).await;
            assert_eq!(cleared, usize::from(replay_leases));
        }
    }

    /// How often the leases of ended replays were cleared within a few ticks.
    async fn leases_cleared(replay_leases: bool) -> usize {
        let log = Arc::new(MemoryLog::new(1));
        fill(&log, 0, 2, 10).await;
        commit(&log, "live", 0, 10).await;
        let store = Arc::new(Unlistable {
            inner: Arc::new(MemoryReplays::new(log.clone())),
            broken: AtomicBool::new(false),
            cleared: AtomicUsize::new(0),
        });
        let settings = JanitorSettings {
            replays: store.clone(),
            replay_leases,
            ..settings(&["live"], Fixed::with(&["live"]))
        };
        let limits: Limits = Arc::new(|_| BacklogLimits::default());
        let mut running = start(log, settings, limits);
        running.ticks(4).await;
        running.stop().await;
        store.cleared.load(Ordering::SeqCst)
    }

    /// An orphan that cannot be forgotten stays one, and the tick goes on: the block state is
    /// published, floors are raised and the other partitions trimmed. It is forgotten once it can
    /// be.
    #[tokio::test]
    async fn an_orphan_that_cannot_be_forgotten_does_not_stop_the_tick() {
        let log = Arc::new(MemoryLog::new(2));
        for p in 0..2 {
            fill(&log, p, 2, 10).await;
        }
        commit(&log, "gone", 0, 0).await;
        commit(&log, "live", 1, 10).await;
        commit(&log, "old", 0, 0).await;
        let store = Arc::new(Unlistable {
            inner: Arc::new(MemoryReplays::new(log.clone())),
            broken: AtomicBool::new(true),
            cleared: AtomicUsize::new(0),
        });
        let configured = ["live", "old"];
        let settings = JanitorSettings {
            orphan_grace: Some(Duration::ZERO),
            replays: store.clone(),
            ..settings(&configured, Fixed::with(&configured))
        };
        let limits: Limits = Arc::new(|group| BacklogLimits {
            max_messages: Some(1),
            discard: match group {
                "live" => BacklogDiscard::Block,
                _ => BacklogDiscard::Old,
            },
            ..BacklogLimits::default()
        });
        let mut running = start(log.clone(), settings, limits);
        let report = running
            .until("partition 1 trimmed", |r| {
                start_of(r, 1) == Some(Offset(10))
            })
            .await;
        assert_eq!(report.orphans, ["gone"]);
        assert_eq!(report.blocked.as_ref().unwrap().pipelines, ["live"]);
        assert_eq!(running.blocked.blocked().unwrap().pipelines, ["live"]);
        assert!(
            log.floor(&ConsumerGroup("old".into()), 0)
                .await
                .unwrap()
                .is_some()
        );
        assert_eq!(start_of(&report, 0), Some(Offset(0)), "still held");
        store.broken.store(false, Ordering::SeqCst);
        running
            .until("forgotten", |r| {
                r.orphans.is_empty() && start_of(r, 0) == Some(Offset(20))
            })
            .await;
        running.stop().await;
    }

    /// An open replay of a pipeline that nothing runs and that has no group of its own (it never
    /// joined, or was forgotten before the replay was created) is that pipeline's orphan: failed
    /// after the grace, not before.
    #[tokio::test]
    async fn a_replay_of_an_unknown_pipeline_ends_after_the_grace() {
        let (log, store, live) = with_replay().await;
        let gone = replay(&store, "gone", 0, 40).await;
        let settings = JanitorSettings {
            orphan_grace: Some(Duration::from_secs(1)),
            ..with(&store, ReplayLimits::default())
        };
        let started = std::time::Instant::now();
        let mut running = start(log.clone(), settings, no_limits());
        let report = running.until("the orphan", |r| !r.orphans.is_empty()).await;
        assert_eq!(report.orphans, ["gone"], "by its pipeline's name");
        assert_eq!(state(&store, &gone).await, ReplayState::Pending);
        running
            .until("trimmed to the live replay", |r| {
                start_of(r, 0) == Some(Offset(10))
            })
            .await;
        assert!(started.elapsed() >= Duration::from_millis(900));
        assert_eq!(state(&store, &gone).await, ReplayState::Failed);
        assert_eq!(state(&store, &live).await, ReplayState::Pending);
        let report = running.ticks(2).await;
        assert_eq!(report.orphans, [""; 0]);
        assert_eq!(log.orphans().await.unwrap(), []);
        running.stop().await;
    }

    /// Nothing is judged without a live instance, and a pipeline that some instance has is no
    /// orphan because it has not joined or committed yet.
    #[tokio::test]
    async fn a_replay_of_a_configured_or_unjudged_pipeline_is_kept() {
        let (log, store, _) = with_replay().await;
        let new = replay(&store, "new", 0, 40).await;
        let elsewhere = replay(&store, "elsewhere", 0, 40).await;
        let registry = Arc::new(Fixed::default());
        let settings = JanitorSettings {
            orphan_grace: Some(Duration::ZERO),
            configured: ["live".to_owned(), "new".to_owned()].into(),
            registry: registry.clone(),
            ..with(&store, ReplayLimits::default())
        };
        let mut running = start(log.clone(), settings, no_limits());
        running.until("measured", |r| r.usage.is_some()).await;
        let report = running.ticks(3).await;
        assert_eq!(report.orphans, [""; 0], "no live instance");
        registry.add(&["elsewhere"], now_micros());
        registry.fail.store(true, Ordering::SeqCst);
        running.ticks(3).await;
        registry.fail.store(false, Ordering::SeqCst);
        let report = running.ticks(3).await;
        assert_eq!(report.orphans, [""; 0]);
        for replay in [&new, &elsewhere] {
            assert_eq!(state(&store, replay).await, ReplayState::Pending);
        }
        running.stop().await;
    }

    /// The orphan record of a pipeline that only a replay was left of goes with the replay, also
    /// when another janitor made it: it would list the pipeline as orphaned for ever.
    #[tokio::test]
    async fn an_orphan_record_goes_with_its_last_replay() {
        let (log, store, live) = with_replay().await;
        store.cancel(&live.id).await.unwrap();
        for restarted in [false, true] {
            // At the end of the log: nothing else holds it, so the rest is trimmed.
            let gone = replay(&store, "gone", 40, 40).await;
            let settings = with(&store, ReplayLimits::default());
            let mut running = start(log.clone(), settings.clone(), no_limits());
            running.until("the orphan", |r| r.orphans == ["gone"]).await;
            if restarted {
                running.stop().await;
                store.cancel(&gone.id).await.unwrap();
                running = start(log.clone(), settings, no_limits());
                running.until("measured", |r| r.usage.is_some()).await;
            } else {
                store.cancel(&gone.id).await.unwrap();
                running.until("ended", |r| r.orphans.is_empty()).await;
            }
            running.ticks(2).await;
            assert_eq!(log.orphans().await.unwrap(), [], "restarted: {restarted}");
            running.stop().await;
        }
    }
}
