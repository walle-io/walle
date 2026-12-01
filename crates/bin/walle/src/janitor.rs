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
use walle_core::emit::Blocked;
use walle_core::instances::{InstanceRegistry, LogSummary, is_stale};
use walle_core::log::{LogError, Offset};
use walle_core::retention::{
    BacklogDiscard, BacklogLimits, BacklogState, ForgetBy, LimitKind, LogRetention, LogUsage,
    evaluate_backlogs, plan_discards,
};
use walle_telemetry::LogMetrics;

use crate::config::Config;

/// Minimum time between two warnings about a failing store.
const ERROR_WARN_EVERY: Duration = Duration::from_secs(60);
/// How often a block is logged again while it lasts.
const BLOCK_WARN_EVERY: Duration = Duration::from_secs(60);
/// How often each orphaned group is logged again (D4).
const ORPHAN_WARN_EVERY: Duration = Duration::from_secs(600);

/// The limits of a consumer group's backlog, by group id ([`Config::backlog_limits`]).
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
    /// The sources whose readers a block stops in this process (named in its WARN).
    pub sources: Vec<String>,
    /// Where the other instances report their configs' pipelines (D4).
    pub registry: Arc<dyn InstanceRegistry>,
}

impl JanitorSettings {
    /// The settings of `config`'s `log` section; `sources` are the readers this process runs.
    pub fn from_config(
        config: &Config,
        registry: Arc<dyn InstanceRegistry>,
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
            sources,
            registry,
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
    /// The groups over a `discard: block` limit, if any.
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
/// block state is published to it each tick. The returned receiver holds the last report.
pub fn spawn(
    log: Arc<dyn LogRetention>,
    settings: JanitorSettings,
    limits: Limits,
    block_tx: Option<watch::Sender<Option<Blocked>>>,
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
            block_warned: None,
            orphan_warned: HashMap::new(),
            judged: BTreeMap::new(),
            judged_once: false,
            trimmed_since_vacuum: false,
            last_vacuum: None,
            vacuuming: None,
            error_warned: None,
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
    block_tx: Option<watch::Sender<Option<Blocked>>>,
    metrics: LogMetrics,
    report: JanitorReport,
    /// When the current block was last logged.
    block_warned: Option<Instant>,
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
        let backlogs = evaluate_backlogs(&usage, &*self.limits);
        self.warn_orphans(&usage, &orphans, &backlogs);
        let orphans: BTreeSet<String> = orphans.into_keys().collect();
        let blocked = if self.judged_once {
            blocked_by(&backlogs, &orphans)
        } else {
            let unconfigured: BTreeSet<String> = usage
                .groups
                .iter()
                .filter(|g| !self.settings.configured.contains(&g.group))
                .map(|g| g.group.clone())
                .collect();
            blocked_by(&backlogs, &unconfigured)
        };
        self.publish_block(blocked.as_ref(), &backlogs, &orphans);
        self.metrics
            .retention
            .publish(&usage, &backlogs, orphans.len());
        self.report = JanitorReport {
            usage: Some(usage.clone()),
            backlogs: backlogs.clone(),
            blocked,
            orphans: orphans.into_iter().collect(),
        };
        self.discard_old(&usage, &backlogs).await?;
        self.trim(&usage).await?;
        self.vacuum().await;
        Ok(())
    }

    /// Judge, mark and forget orphaned groups (D4). Forgotten groups are removed from `usage`;
    /// the ones still orphaned are returned with when each was first seen. When the registry
    /// cannot be read or lists no live instance, nothing is judged or forgotten, and the last
    /// judged orphans still in the log are returned.
    async fn orphans(&mut self, usage: &mut LogUsage) -> Result<BTreeMap<String, i64>, LogError> {
        let unjudged = |judged: &BTreeMap<String, i64>, usage: &LogUsage| {
            judged
                .iter()
                .filter(|(group, _)| usage.groups.iter().any(|g| g.group == **group))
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
            .filter(|g| !known.contains(&g.group))
            .map(|g| g.group.clone())
            .collect();
        let marked = self.log.mark_orphans(&orphaned, &known).await?;
        let mut still = BTreeMap::new();
        for (group, first_seen) in marked {
            let orphaned_for = age(usage.now, first_seen);
            if let Some(grace) = self.settings.orphan_grace
                && orphaned_for >= grace
            {
                let (entries, bytes) = held(usage, &group);
                let partitions = self.log.forget_group(&group, ForgetBy::Grace).await?;
                usage.groups.retain(|g| g.group != group);
                self.orphan_warned.remove(&group);
                // 0: another janitor forgot it first.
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
        self.judged.clone_from(&still);
        self.judged_once = true;
        Ok(still)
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
            self.orphan_warned.insert(group.clone(), Instant::now());
        }
        self.orphan_warned
            .retain(|group, _| orphans.contains_key(group));
    }

    /// Publish `blocked` to the readers, and log when a pipeline starts or stops blocking and
    /// every [`BLOCK_WARN_EVERY`] while any does.
    fn publish_block(
        &mut self,
        blocked: Option<&Blocked>,
        backlogs: &[BacklogState],
        orphans: &BTreeSet<String>,
    ) {
        if let Some(tx) = &self.block_tx {
            tx.send_if_modified(|current| {
                let changed = current.as_ref() != blocked;
                if changed {
                    *current = blocked.cloned();
                }
                changed
            });
        }
        let before: BTreeSet<&str> = self
            .report
            .blocked
            .iter()
            .flat_map(|b| b.pipelines.iter().map(String::as_str))
            .collect();
        let now: BTreeSet<&str> = blocked
            .iter()
            .flat_map(|b| b.pipelines.iter().map(String::as_str))
            .collect();
        let sources = self.settings.sources.join(", ");
        let mut warned = false;
        for state in backlogs.iter().filter(|s| now.contains(s.group.as_str())) {
            let starts = !before.contains(state.group.as_str());
            let repeat = self
                .block_warned
                .is_none_or(|last| last.elapsed() >= BLOCK_WARN_EVERY);
            if !starts && !repeat {
                continue;
            }
            let limits = (self.limits)(&state.group);
            let reached = reached(state, &limits);
            if starts {
                tracing::warn!(
                    pipeline = %state.group,
                    reached,
                    sources_stopped = %sources,
                    "pipeline's backlog reached a discard: block limit: every reader waits until \
                     it is under its limits"
                );
            } else {
                tracing::warn!(
                    pipeline = %state.group,
                    reached,
                    sources_stopped = %sources,
                    "pipeline's backlog still over a discard: block limit: every reader waits"
                );
            }
            warned = true;
        }
        for stopped in before.difference(&now) {
            if orphans.contains(*stopped) {
                tracing::warn!(
                    pipeline = %stopped,
                    "pipeline is orphaned (in no running instance's config): it no longer blocks \
                     the readers, and holds retention until it is forgotten"
                );
            } else {
                tracing::warn!(
                    pipeline = %stopped,
                    "pipeline's backlog is under its discard: block limits again"
                );
            }
        }
        if blocked.is_none() {
            self.block_warned = None;
        } else if warned {
            self.block_warned = Some(Instant::now());
        }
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
                let batches = self
                    .log
                    .oldest_batches(g.partition, from, self.settings.batch)
                    .await?;
                oldest.insert(g.partition, batches);
            }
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

    /// Trim every partition some batch of which every group is past.
    async fn trim(&mut self, usage: &LogUsage) -> Result<(), LogError> {
        for p in &usage.partitions {
            // A partition with no group keeps everything; one whose groups all need its start
            // has nothing to trim.
            let needed = usage
                .groups
                .iter()
                .filter(|g| g.partition == p.partition)
                .map(|g| g.committed.max(g.floor.unwrap_or(Offset(0))))
                .min();
            if needed.is_none_or(|needed| needed <= p.start) {
                continue;
            }
            let started = Instant::now();
            let trimmed = self
                .log
                .trim(p.partition, self.settings.keep, self.settings.batch)
                .await?;
            let Some(trimmed) = trimmed else {
                continue;
            };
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

/// The groups over a `discard: block` limit, with every limit they reached. Orphaned groups
/// never block (D4, execution ruling).
fn blocked_by(backlogs: &[BacklogState], orphans: &BTreeSet<String>) -> Option<Blocked> {
    let over: Vec<&BacklogState> = backlogs
        .iter()
        .filter(|s| {
            s.discard == BacklogDiscard::Block && !s.over.is_empty() && !orphans.contains(&s.group)
        })
        .collect();
    if over.is_empty() {
        return None;
    }
    let reasons: BTreeSet<LimitKind> = over.iter().flat_map(|s| s.over.iter().copied()).collect();
    Some(Blocked {
        pipelines: over.iter().map(|s| s.group.clone()).collect(),
        reasons: reasons.into_iter().collect(),
    })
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

#[cfg(test)]
mod tests {
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::time::{SystemTime, UNIX_EPOCH};

    use async_trait::async_trait;
    use uuid::Uuid;
    use walle_core::Change;
    use walle_core::health::Readiness;
    use walle_core::instances::{Instance, InstanceError, InstanceListing, InstanceReport, Totals};
    use walle_core::log::{ConsumerGroup, ConsumerLease, LogStore, WriterLease};
    use walle_core::retention::{BatchSpan, Discard, DiscardKind, FloorRaise, Trimmed};
    use walle_telemetry::testing::MetricsCapture;
    use walle_testkit::MemoryLog;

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
        /// Each vacuum panics.
        vacuum_panics: AtomicBool,
        /// Each vacuum sleeps this long first.
        vacuum_sleep: Mutex<Duration>,
        /// Vacuums started, and running now.
        vacuums: AtomicUsize,
        vacuuming: Arc<AtomicUsize>,
    }

    impl Probe {
        fn new(log: Arc<MemoryLog>) -> Arc<Self> {
            Arc::new(Self {
                inner: log,
                fail_usage: AtomicBool::new(false),
                trims: Mutex::new(Vec::new()),
                marks: AtomicUsize::new(0),
                vacuum_panics: AtomicBool::new(false),
                vacuum_sleep: Mutex::new(Duration::ZERO),
                vacuums: AtomicUsize::new(0),
                vacuuming: Arc::new(AtomicUsize::new(0)),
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
        async fn usage(&self) -> Result<LogUsage, LogError> {
            if self.fail_usage.load(Ordering::SeqCst) {
                return Err(LogError::Backend("system DB unavailable".into()));
            }
            self.inner.usage().await
        }

        async fn trim(
            &self,
            partition: u32,
            keep: Duration,
            max_batches: u32,
        ) -> Result<Option<Trimmed>, LogError> {
            let trimmed = self.inner.trim(partition, keep, max_batches).await?;
            if let Some(t) = &trimmed {
                self.trims.lock().unwrap().push(t.clone());
            }
            Ok(trimmed)
        }

        async fn oldest_batches(
            &self,
            partition: u32,
            from: Offset,
            limit: u32,
        ) -> Result<Vec<BatchSpan>, LogError> {
            self.inner.oldest_batches(partition, from, limit).await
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
            sources: vec!["main".into()],
            registry,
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
        blocked: watch::Receiver<Option<Blocked>>,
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
        let (block_tx, blocked) = watch::channel(None);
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

    fn start_of(report: &JanitorReport, partition: u32) -> Option<Offset> {
        report
            .usage
            .as_ref()
            .map(|u| u.partitions[partition as usize].start)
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
        assert_eq!(
            snap.gauge("walle.log.entries", &[("partition", "0")]),
            Some(20.0)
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
        assert_eq!(*running.blocked.borrow(), Some(blocked));
        let snap = running.capture.collect().await;
        assert_eq!(
            snap.gauge("walle.backlog.blocked", &[("pipeline", "g")]),
            Some(1.0)
        );

        commit(&log, "g", 0, 20).await;
        running.until("unblocked", |r| r.blocked.is_none()).await;
        assert_eq!(*running.blocked.borrow(), None);
        let snap = running.capture.collect().await;
        assert_eq!(
            snap.gauge("walle.backlog.blocked", &[("pipeline", "g")]),
            Some(0.0)
        );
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
        assert_eq!(*running.blocked.borrow(), None);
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
            running.blocked.borrow().is_some(),
            "the readers stay blocked"
        );
        probe.fail_usage.store(false, Ordering::SeqCst);
        running.until("unblocked", |r| r.blocked.is_none()).await;
        assert_eq!(*running.blocked.borrow(), None);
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
        assert_eq!(*running.blocked.borrow(), None, "the readers never wait");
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
        assert_eq!(*running.blocked.borrow(), None);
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
        assert_eq!(report.blocked.unwrap().pipelines, ["live"]);
        let report = running.ticks(5).await;
        assert_eq!(report.blocked.unwrap().pipelines, ["live"]);
        assert_eq!(
            running
                .blocked
                .borrow()
                .as_ref()
                .map(|b| b.pipelines.clone()),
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
            partition,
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
}
