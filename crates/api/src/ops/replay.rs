//! Replays of the log: the one operation that validates, resolves, canonicalizes, creates and
//! audits them, shared by `POST /api/v1/pipelines/{pipeline}/replays` and `walle replay`.
//!
//! [`start`] and [`dry_run`] do the work. Who audits them depends on the caller: the API runs
//! them inside [`crate::context::ApiContext::mutate`] with [`audit_params`]; a command line calls
//! [`start_audited`], [`dry_run_audited`] and [`cancel_audited`], which record the same action,
//! resource and parameters. Nothing here connects to a source or a sink: a replay is created
//! Pending, and a runner picks it up.

mod waiting;

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fmt;
use std::net::{IpAddr, Ipv4Addr};
use std::sync::Arc;

use serde_json::{Map, Value as Json, json};
use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;
use walle_core::SourceId;
use walle_core::audit::{AuditResult, AuditStore, NewAuditEvent};
use walle_core::control::ControlStore;
use walle_core::instances::InstanceRegistry;
use walle_core::log::{LogStore, Offset};
use walle_core::replay::{
    FROM_LOG_START_HINT, KeyMatcher, Replay, ReplayError, ReplayId, ReplayRange, ReplayRequest,
    ReplaySpec, ReplayState, ReplayStore, RequestedRange, Waiting, canonical_keys, check_retained,
    resolve,
};
use walle_core::retention::{Held, LogRetention, held_by_replay};
use walle_core::schema::{SchemaRegistry, TableSchema};

use crate::authz::{Action, Resource};
use crate::catalog::{Catalog, PipelineEntry};
use crate::cluster::ClusterSource;
use crate::error::TrimmedPartition;
use crate::ops::backfill::parse_table;
use crate::ops::log::replay_holds;
use crate::routes::audit::rfc3339;

/// The most tables one replay selects.
pub const MAX_TABLES: usize = 100;
/// The most keys one replay selects.
pub const MAX_KEYS: usize = 1000;
/// The most offset ranges a request gives (a partition takes one).
pub const MAX_RANGES: usize = 1024;

/// How many replays' ranges a process looks up at once: finding a time in the log scans its
/// batches.
pub const MAX_CONCURRENT_RESOLVES: usize = 2;

/// What the operations read and write.
#[derive(Clone, Copy)]
pub struct Deps<'a> {
    pub catalog: &'a Catalog,
    /// Each source's view of the log (its namespace).
    pub logs: &'a BTreeMap<SourceId, Arc<dyn LogStore>>,
    pub replays: &'a dyn ReplayStore,
    pub schemas: &'a dyn SchemaRegistry,
    /// For the system DB's clock, which append times are on, and for who can run a replay.
    pub instances: &'a dyn InstanceRegistry,
    /// Which pipelines are paused.
    pub controls: &'a dyn ControlStore,
    /// Who holds the replays' leases; `Some` exactly in distributed mode.
    pub cluster: Option<&'a dyn ClusterSource>,
    pub retention: &'a dyn LogRetention,
    /// The process's turns at resolving ranges, [`MAX_CONCURRENT_RESOLVES`] of them.
    pub resolves: &'a Semaphore,
}

/// A replay to start, as the API's body and the command line give it. Its `Debug` leaves out the
/// `keys` (row data).
#[derive(Clone, Default, PartialEq)]
pub struct StartRequest {
    /// RFC 3339 with an offset.
    pub since: Option<String>,
    /// RFC 3339 with an offset; exclusive. `None` is now.
    pub until: Option<String>,
    pub ranges: Vec<RequestedRange>,
    /// `schema.table`; empty is every table.
    pub tables: Vec<String>,
    /// Key objects of the one table in `tables`; empty is every key.
    pub keys: Vec<Map<String, Json>>,
    /// A `replay.targets` name of the pipeline; `None` is its own sink.
    pub target: Option<String>,
    /// Changes per second; `None` is no limit.
    pub rate: Option<u32>,
    pub from_log_start: bool,
}

impl fmt::Debug for StartRequest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StartRequest")
            .field("since", &self.since)
            .field("until", &self.until)
            .field("ranges", &self.ranges)
            .field("tables", &self.tables)
            .field("keys", &format_args!("<{} redacted>", self.keys.len()))
            .field("target", &self.target)
            .field("rate", &self.rate)
            .field("from_log_start", &self.from_log_start)
            .finish()
    }
}

/// What a dry run found.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Preview {
    /// The ranges a start would hold now.
    pub ranges: Vec<ReplayRange>,
    /// The entries in them: an upper bound of the deliveries, counted before the table, key and
    /// pipeline filters.
    pub max_entries: u64,
    /// The fields of the pipeline's `route` that decide where the changes go instead of the named
    /// target's own address ([`crate::catalog::ReplayTarget::routed_by`]); empty without a target.
    pub routed_by: Vec<String>,
}

impl Preview {
    /// [`routed`].
    pub fn routed(&self) -> Option<String> {
        routed(&self.routed_by)
    }
}

/// What an operator should know about where a replay goes, when `routed_by`, fields of the
/// pipeline's `route`, say it and not the target.
pub fn routed(routed_by: &[String]) -> Option<String> {
    (!routed_by.is_empty()).then(|| {
        format!(
            "the pipeline's route sets {}, which takes the place of the target's own: replayed \
             changes may go to the same place as live ones",
            routed_by.join(", ")
        )
    })
}

/// The field of a [`StartRequest`] that an [`OpError::Invalid`] is about.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Field {
    Since,
    Until,
    Ranges,
    Tables,
    Keys,
    Rate,
}

/// What stands in an audit record for a value that is not what its field takes, such as a table,
/// a time or an id: it may be row data typed into the wrong field.
const INVALID: &str = "<invalid>";

/// Why an operation was refused. Its text never quotes a key.
#[derive(Debug, thiserror::Error)]
pub enum OpError {
    #[error("unknown pipeline {0:?}")]
    UnknownPipeline(String),
    #[error("unknown replay target {0:?}")]
    UnknownTarget(String),
    #[error("replay {0:?} not found")]
    NotFound(String),
    /// The request is not valid (`invalid_replay`).
    #[error("{message}")]
    Invalid {
        /// The field it is about; `None` when it is about more than one.
        field: Option<Field>,
        message: String,
    },
    /// Entries of the selection are gone (`replay_range_trimmed`).
    #[error("{}", trimmed_text(error, *keep_is_zero, FROM_LOG_START_HINT))]
    Trimmed {
        error: ReplayError,
        /// `log.retention.keep` is 0.
        keep_is_zero: bool,
    },
    /// Nothing to replay (`replay_empty`).
    #[error("{0}")]
    Empty(String),
    #[error("replay already {0}")]
    Finished(ReplayState),
    #[error("{0}")]
    Unavailable(&'static str),
}

/// What a trimmed selection means under `log.retention.keep: 0`, as [`OpError::Trimmed`] ends.
pub const KEEP_IS_ZERO: &str = "log.retention.keep is 0, so delivered entries are deleted at once: it \
     must be set before the changes to replay are delivered";

/// `error` with `hint` in place of the core's, and what `keep: 0` means for the operator.
fn trimmed_text(error: &ReplayError, keep_is_zero: bool, hint: &str) -> String {
    let text = error.to_string();
    let text = text.strip_suffix(FROM_LOG_START_HINT).unwrap_or(&text);
    let mut text = format!("{text}{hint}");
    if keep_is_zero {
        text = format!("{text}; {KEEP_IS_ZERO}");
    }
    text
}

fn invalid(field: Field, message: impl Into<String>) -> OpError {
    OpError::Invalid {
        field: Some(field),
        message: message.into(),
    }
}

impl OpError {
    /// The HTTP status the API answers, which the audit record holds.
    pub fn status(&self) -> u16 {
        match self {
            Self::UnknownPipeline(_) | Self::UnknownTarget(_) | Self::NotFound(_) => 404,
            Self::Invalid { .. } => 400,
            Self::Trimmed { .. } | Self::Finished(_) => 409,
            Self::Empty(_) => 422,
            Self::Unavailable(_) => 503,
        }
    }

    /// The text of [`Self::Trimmed`] with `hint` saying how to replay what is left, for a caller
    /// with no `--from-log-start`; the text of every other error as it is.
    pub fn message(&self, hint: &str) -> String {
        match self {
            Self::Trimmed {
                error,
                keep_is_zero,
            } => trimmed_text(error, *keep_is_zero, hint),
            other => other.to_string(),
        }
    }

    /// The text the audit record keeps: it quotes no unknown pipeline or target, and no id
    /// that is no replay id.
    fn audit_detail(&self) -> String {
        match self {
            Self::UnknownPipeline(_) => "unknown pipeline".to_owned(),
            Self::NotFound(id) if !is_replay_id(id) => "replay not found".to_owned(),
            Self::UnknownTarget(_) => "unknown replay target".to_owned(),
            other => other.to_string(),
        }
    }

    /// The trimmed partitions of [`Self::Trimmed`].
    pub fn partitions(&self) -> Vec<TrimmedPartition> {
        let Self::Trimmed { error, .. } = self else {
            return Vec::new();
        };
        match error {
            ReplayError::RangeTrimmed { partitions } => partitions
                .iter()
                .map(|&(partition, from, start)| TrimmedPartition {
                    partition,
                    deleted: true,
                    from: Some(from.0),
                    start: start.0,
                    oldest_append_at: None,
                })
                .collect(),
            ReplayError::TimeTrimmed { since, partitions } => partitions
                .iter()
                .map(|&(partition, oldest)| TrimmedPartition {
                    partition,
                    deleted: oldest.deleted_since(*since),
                    from: None,
                    start: oldest.start.0,
                    oldest_append_at: oldest.append_us.map(rfc3339),
                })
                .collect(),
            _ => Vec::new(),
        }
    }
}

fn unavailable(what: &'static str, error: &dyn fmt::Display) -> OpError {
    tracing::error!(%error, "{what}");
    OpError::Unavailable(what)
}

const STORE: &str = "replay store unavailable";
/// A failed cancel: the store may have committed it and lost the answer.
pub const CANCEL_UNKNOWN: &str = "replay store unavailable: whether the replay was cancelled is \
     unknown; cancelling it again is safe";
const LOG: &str = "log unavailable";
/// A failed create: the store may have committed it and lost the answer, so the outcome of the
/// start is unknown.
pub const START_UNKNOWN: &str = "replay store unavailable: the replay may have been created, so \
     check the list of replays before trying again";

fn refused(deps: Deps<'_>, error: ReplayError) -> OpError {
    match error {
        ReplayError::RangeTrimmed { .. } | ReplayError::TimeTrimmed { .. } => OpError::Trimmed {
            error,
            keep_is_zero: deps.catalog.log.keep.is_zero(),
        },
        ReplayError::Empty { .. } => OpError::Empty(error.to_string()),
        ReplayError::BadSelection(_) => OpError::Invalid {
            field: None,
            message: error.to_string(),
        },
        ReplayError::BadRange { .. } | ReplayError::NoSuchPartition(_) => {
            invalid(Field::Ranges, error.to_string())
        }
        ReplayError::KeyColumns(_) => invalid(Field::Keys, error.to_string()),
        ReplayError::UnknownTarget(target) => OpError::UnknownTarget(target),
        ReplayError::Finished(state) => OpError::Finished(state),
        ReplayError::NotFound(id) => OpError::NotFound(id.0),
        ReplayError::Log(e) => unavailable(LOG, &e),
        other => unavailable(STORE, &other),
    }
}

fn pipeline<'a>(catalog: &'a Catalog, id: &str) -> Result<&'a PipelineEntry, OpError> {
    catalog
        .pipelines
        .iter()
        .find(|p| p.description.id == id)
        .ok_or_else(|| OpError::UnknownPipeline(id.to_owned()))
}

/// What a start would create, checked: the pipeline's source, its spec, and its log.
struct Plan<'a> {
    entry: &'a PipelineEntry,
    source: SourceId,
    spec: ReplaySpec,
    log: &'a dyn LogStore,
}

/// Every check of a start, in this order: the pipeline, the target, the bounds, the selection,
/// the tables, the keys, then the ranges.
async fn plan<'a>(
    deps: Deps<'a>,
    pipeline_id: &str,
    request: &StartRequest,
) -> Result<Plan<'a>, OpError> {
    let entry = pipeline(deps.catalog, pipeline_id)?;
    if let Some(target) = &request.target
        && !entry.replay_targets.contains_key(target)
    {
        return Err(OpError::UnknownTarget(target.clone()));
    }
    for (count, max, what, field) in [
        (request.ranges.len(), MAX_RANGES, "ranges", Field::Ranges),
        (request.tables.len(), MAX_TABLES, "tables", Field::Tables),
        (request.keys.len(), MAX_KEYS, "keys", Field::Keys),
    ] {
        if count > max {
            return Err(invalid(
                field,
                format!("a replay takes at most {max} {what}"),
            ));
        }
    }
    if request.rate == Some(0) {
        return Err(invalid(Field::Rate, "rate must be at least 1"));
    }
    // The stores keep it as a 32-bit integer.
    if request
        .rate
        .is_some_and(|rate| rate > i32::MAX.unsigned_abs())
    {
        return Err(invalid(
            Field::Rate,
            format!("rate must be at most {}", i32::MAX),
        ));
    }
    // Append times are on the system DB's clock, so "now" is too.
    let now = deps
        .instances
        .list()
        .await
        .map_err(|e| unavailable("instance registry unavailable", &e))?
        .now;
    let selection_request = ReplayRequest {
        since: request
            .since
            .as_deref()
            .map(|t| time(Field::Since, "since", t))
            .transpose()?,
        until: request
            .until
            .as_deref()
            .map(|t| time(Field::Until, "until", t))
            .transpose()?,
        ranges: request.ranges.clone(),
        from_log_start: request.from_log_start,
    };
    let selection = selection_request
        .selection(now)
        .map_err(|e| match refused(deps, e) {
            // With a time and no ranges, only the bounds can be wrong: `until` when it is given,
            // else a `since` that is not in the past.
            OpError::Invalid { message, .. } => OpError::Invalid {
                field: match (&request.since, &request.until, request.ranges.is_empty()) {
                    (_, Some(_), true) => Some(Field::Until),
                    (Some(_), None, true) => Some(Field::Since),
                    _ => None,
                },
                message,
            },
            other => other,
        })?;
    let source = SourceId(entry.description.source.clone());
    let schema = check_tables(deps, entry, &source, &request.tables).await?;
    let keys = match request.keys.is_empty() {
        true => Vec::new(),
        false => {
            // The shape first: one table, and the same columns in every key.
            KeyMatcher::new(&request.tables, &request.keys).map_err(|e| refused(deps, e))?;
            let schema = schema.ok_or(OpError::Unavailable("schema registry unavailable"))?;
            canonical_keys(&schema, &request.keys).map_err(|e| refused(deps, e))?
        }
    };
    let log = deps
        .logs
        .get(&source)
        .ok_or(OpError::Unavailable(LOG))?
        .as_ref();
    let turn = deps.resolves.acquire().await;
    let _turn = turn.map_err(|e| unavailable(LOG, &e))?;
    let ranges = resolve(log, &selection_request, now)
        .await
        .map_err(|e| refused(deps, e))?;
    let spec = ReplaySpec {
        pipeline: pipeline_id.to_owned(),
        target: request.target.clone(),
        selection,
        ranges,
        tables: request.tables.clone(),
        keys,
        rate: request.rate,
        from_log_start: request.from_log_start,
    };
    spec.validate().map_err(|e| refused(deps, e))?;
    Ok(Plan {
        entry,
        source,
        spec,
        log,
    })
}

/// `text`, the request's `name`, in unix microseconds.
fn time(field: Field, name: &str, text: &str) -> Result<i64, OpError> {
    chrono::DateTime::parse_from_rfc3339(text)
        .map(|at| at.timestamp_micros())
        .map_err(|_| {
            invalid(
                field,
                format!(
                    "{name}: not an RFC 3339 time with an offset, such as 2026-01-02T03:04:05Z"
                ),
            )
        })
}

/// Each of `tables` is a `schema.table`, given once, that the source has shown a change of and
/// the pipeline selects: a replay of any other would complete having delivered nothing, which
/// must not look like a replay that found nothing. Returns the latest schema of the last one.
async fn check_tables(
    deps: Deps<'_>,
    entry: &PipelineEntry,
    source: &SourceId,
    tables: &[String],
) -> Result<Option<TableSchema>, OpError> {
    if tables.is_empty() {
        return Ok(None);
    }
    let mut parsed = Vec::with_capacity(tables.len());
    let mut seen = HashSet::new();
    for (table, nth) in tables.iter().zip(1..) {
        // What is not a table name is not quoted, here or below.
        let shown = match recordable(table) {
            true => table.clone(),
            false => format!("table {nth} of the list"),
        };
        let name = parse_table(table).map_err(|_| {
            invalid(
                Field::Tables,
                format!("table {nth} of the list is not schema.table"),
            )
        })?;
        if !seen.insert(name) {
            return Err(invalid(
                Field::Tables,
                format!("table {nth} of the list is given more than once"),
            ));
        }
        parsed.push((name, shown));
    }
    let history = deps
        .schemas
        .history(source)
        .await
        .map_err(|e| unavailable("schema registry unavailable", &e))?;
    let mut latest = None;
    for ((namespace, table), shown) in parsed {
        latest = history
            .iter()
            .filter(|s| s.namespace == namespace && s.table == table)
            .max_by_key(|s| (&s.last_position, s.version));
        if latest.is_none() {
            return Err(invalid(
                Field::Tables,
                format!(
                    "source {} has shown no change of {shown} (or its schema history was \
                     forgotten)",
                    source.0
                ),
            ));
        }
        if !entry.transform.selects_table(namespace, table) {
            return Err(invalid(
                Field::Tables,
                format!("pipeline {} does not select {shown}", entry.description.id),
            ));
        }
    }
    Ok(latest.cloned())
}

/// Whether `table` reads as `schema.table`, so that it may be quoted and recorded. A key object
/// typed in its place has braces, whatever dots it holds, and is refused here. This does not catch
/// everything: a bare value with one dot, such as `jane.doe`, reads as a table name.
fn recordable(table: &str) -> bool {
    parse_table(table).is_ok() && !table.contains(['{', '}'])
}

/// A start whose caller went away before anything was created.
const START_ENDED: &str = "the request ended before the replay was created: nothing was started";

/// Create a replay of `pipeline` as `created_by`, holding its ranges. Nothing is created once
/// `ended` is cancelled, which its caller does when nobody waits for the answer any more: looking
/// up the ranges can take long, and by then the caller may have asked again. A create that has
/// begun runs to its end.
pub async fn start(
    deps: Deps<'_>,
    pipeline: &str,
    request: &StartRequest,
    created_by: Option<&str>,
    ended: &CancellationToken,
) -> Result<Replay, OpError> {
    let plan = tokio::select! {
        biased;
        () = ended.cancelled() => return Err(OpError::Unavailable(START_ENDED)),
        plan = plan(deps, pipeline, request) => plan?,
    };
    if ended.is_cancelled() {
        return Err(OpError::Unavailable(START_ENDED));
    }
    deps.replays
        .create(&plan.source, plan.spec, created_by)
        .await
        .map_err(|e| match refused(deps, e) {
            OpError::Unavailable(_) => OpError::Unavailable(START_UNKNOWN),
            refusal => refusal,
        })
}

/// What [`start`] would hold now, or the error it would give. Creates and holds nothing.
pub async fn dry_run(
    deps: Deps<'_>,
    pipeline: &str,
    request: &StartRequest,
) -> Result<Preview, OpError> {
    let plan = plan(deps, pipeline, request).await?;
    check_retained(plan.log, &plan.spec.ranges)
        .await
        .map_err(|e| refused(deps, e))?;
    let ranges = plan.spec.ranges;
    let max_entries = ranges.iter().map(|r| r.to.0.saturating_sub(r.from.0)).sum();
    let target = request.target.as_ref();
    let target = target.and_then(|name| plan.entry.replay_targets.get(name));
    Ok(Preview {
        ranges,
        max_entries,
        routed_by: target.map_or_else(Vec::new, |target| target.routed_by.clone()),
    })
}

/// Replay `id`, also one whose stored keys do not decode.
pub async fn find(replays: &dyn ReplayStore, id: &str) -> Result<Replay, OpError> {
    let found = match replays.get(&ReplayId(id.to_owned())).await {
        Ok(found) => found,
        // `get` refuses undecodable keys; the list has such a replay all the same.
        Err(ReplayError::Backend(_)) => replays
            .list(None, &[])
            .await
            .map_err(|e| unavailable(STORE, &e))?
            .into_iter()
            .find(|r| r.id.0 == id),
        Err(e) => return Err(unavailable(STORE, &e)),
    };
    found.ok_or_else(|| OpError::NotFound(id.to_owned()))
}

/// What a cancel did.
#[derive(Debug, Clone, PartialEq)]
pub enum Cancelled {
    /// This call ended the replay, as it is returned.
    Now(Replay),
    /// It was cancelled already, by an earlier call or one that ran at the same moment: this
    /// call changed nothing.
    Already(Replay),
}

impl Cancelled {
    pub fn replay(&self) -> &Replay {
        match self {
            Self::Now(replay) | Self::Already(replay) => replay,
        }
    }
}

/// Cancel replay `id`. One that completed or failed is [`OpError::Finished`].
pub async fn cancel(deps: Deps<'_>, id: &str) -> Result<Cancelled, OpError> {
    match deps.replays.cancel(&ReplayId(id.to_owned())).await {
        // As the transaction that ended it left it: nothing that can fail is read after it.
        Ok(replay) => Ok(Cancelled::Now(replay)),
        Err(ReplayError::Finished(ReplayState::Cancelled)) => {
            find(deps.replays, id).await.map(Cancelled::Already)
        }
        Err(e) => Err(match refused(deps, e) {
            OpError::Unavailable(_) => OpError::Unavailable(CANCEL_UNKNOWN),
            refusal => refusal,
        }),
    }
}

/// How far a replay is, beyond what its record says.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Progress {
    /// The replay's ranges; a replay that has not ended has its group's committed offsets as
    /// their cursors.
    pub ranges: Vec<ReplayRange>,
    /// The delivery guarantee of its sink by this config; `None` when the config lost it.
    pub delivery: Option<String>,
    /// The fields of the pipeline's `route` that decide where its changes go instead of its
    /// target's own address, by this config; empty without a target.
    pub routed_by: Vec<String>,
    /// Entries from the cursors to the ends of the ranges; `None` when a cursor is not known.
    pub entries_left: Option<u64>,
    /// What it alone keeps from being trimmed; `None` when not read.
    pub held: Option<Held>,
    /// Why it does not move, if that is known; `None` once it has ended.
    pub waiting: Option<Waiting>,
    /// Why numbers are missing; part of the [`warning`].
    pub note: Option<String>,
}

/// What the operator is told of `replay`: [`Replay::warning`] and why numbers are missing.
pub fn warning(replay: &Replay, progress: &Progress) -> Option<String> {
    let told = [replay.warning(), progress.note.clone()];
    let told: Vec<String> = told.into_iter().flatten().collect();
    (!told.is_empty()).then(|| told.join("; "))
}

/// [`Progress`] from the record alone: what a caller shows when [`progress`] cannot be read.
pub fn recorded_progress(catalog: &Catalog, replay: &Replay) -> Progress {
    let entry = pipeline(catalog, &replay.pipeline).ok();
    let target = |name| entry.and_then(|p| p.replay_targets.get(name));
    let delivery = match &replay.target {
        None => entry.map(|p| p.description.delivery.clone()),
        Some(name) => target(name).map(|t| t.delivery.clone()),
    };
    let routed_by = replay.target.as_ref().and_then(target);
    Progress {
        entries_left: Some(entries_left(&replay.ranges)),
        ranges: replay.ranges.clone(),
        delivery,
        routed_by: routed_by.map_or_else(Vec::new, |t| t.routed_by.clone()),
        held: replay.state.is_terminal().then(Held::default),
        // Not what the record says: whether its runner lives is not read here.
        waiting: None,
        note: None,
    }
}

fn entries_left(ranges: &[ReplayRange]) -> u64 {
    let left = |r: &ReplayRange| r.to.0.saturating_sub(r.cursor.unwrap_or(r.from).0);
    ranges.iter().map(left).sum()
}

/// Each of `replays` with its [`Progress`], in their order. One that ended since it was read is
/// returned as it ended.
pub async fn progress(
    deps: Deps<'_>,
    replays: Vec<Replay>,
) -> Result<Vec<(Replay, Progress)>, OpError> {
    if replays.iter().all(|r| r.state.is_terminal()) {
        let recorded = |r: Replay| {
            let progress = recorded_progress(deps.catalog, &r);
            (r, progress)
        };
        return Ok(replays.into_iter().map(recorded).collect());
    }
    // One read has every group's committed offsets.
    let log_error = |e| unavailable(LOG, &e);
    let usage = deps.retention.usage().await.map_err(log_error)?;
    let holds = replay_holds(deps.retention, &usage, deps.catalog.log.keep)
        .await
        .map_err(log_error)?;
    let held = held_by_replay(&holds);
    let committed: HashMap<(&str, u32), Offset> = usage
        .groups
        .iter()
        .map(|g| ((g.group.as_str(), g.partition), g.committed))
        .collect();
    let causes = waiting::Causes::read(deps).await?;
    let mut all = Vec::with_capacity(replays.len());
    for mut replay in replays {
        let group = replay.group();
        let at = |partition| committed.get(&(group.0.as_str(), partition)).copied();
        // An end deletes the group's rows with the record's change, so a missing row usually
        // means that it ended after its record was read.
        if !replay.state.is_terminal() && replay.ranges.iter().any(|r| at(r.partition).is_none()) {
            replay = find(deps.replays, &replay.id.0).await?;
        }
        let mut progress = recorded_progress(deps.catalog, &replay);
        progress.waiting = causes.of(&replay);
        if !replay.state.is_terminal() {
            if deps.logs.contains_key(&replay.namespace) {
                for range in &mut progress.ranges {
                    range.cursor = at(range.partition);
                }
                let known = progress.ranges.iter().all(|r| r.cursor.is_some());
                progress.entries_left = known.then(|| entries_left(&progress.ranges));
                progress.held = Some(held.get(group.0.as_str()).copied().unwrap_or_default());
            } else {
                progress.entries_left = None;
                progress.held = None;
                progress.note = Some(format!(
                    "source {} of this replay is no longer in the config, so how far it is \
                     cannot be told",
                    replay.namespace.0
                ));
            }
        }
        all.push((replay, progress));
    }
    Ok(all)
}

/// Whether `id` has the form of a replay id, `rp-<n>-<random>`: only then may it be quoted and
/// recorded.
pub fn is_replay_id(id: &str) -> bool {
    let number = |text: &str| !text.is_empty() && text.len() <= 20;
    id.strip_prefix("rp-")
        .and_then(|rest| rest.split_once('-'))
        .is_some_and(|(seq, random)| {
            number(seq)
                && seq.bytes().all(|b| b.is_ascii_digit())
                && (1..=8).contains(&random.len())
                && random.bytes().all(|b| b.is_ascii_hexdigit())
        })
}

/// The most characters of an unknown pipeline id, or of an id that is no replay id, that a
/// record's resource keeps.
const MAX_UNKNOWN_NAME: usize = 32;

/// `asked`, which names nothing walle has, as a record's resource holds it. It has to hold it:
/// the resource is what says what a refused or denied call went at, and the parameters and the
/// detail do not quote it. Bounded, as it is whatever the caller sent.
fn asked_for(asked: &str) -> String {
    asked.chars().take(MAX_UNKNOWN_NAME).collect()
}

/// The resource a start of `pipeline_id` is recorded on.
pub fn audit_pipeline(catalog: &Catalog, pipeline_id: &str) -> Resource {
    Resource::Pipeline(match pipeline(catalog, pipeline_id) {
        Ok(_) => pipeline_id.to_owned(),
        Err(_) => asked_for(pipeline_id),
    })
}

/// The resource a cancel of replay `id` is recorded on.
pub fn audit_replay(id: &str) -> Resource {
    Resource::Replay(match is_replay_id(id) {
        true => id.to_owned(),
        false => asked_for(id),
    })
}

/// The parameters of a cancel as the audit log keeps them.
pub fn cancel_params(id: &str) -> Json {
    json!({ "id": if is_replay_id(id) { id } else { INVALID } })
}

/// The parameters of a start or a dry run as the audit log keeps them: what was asked, with how
/// many keys and of which table, never a key. A list over its limit is kept as its count. A table
/// that does not read as `schema.table`, a pipeline or target the config does not have, and a
/// time that is not RFC 3339 are kept as `<invalid>`.
pub fn audit_params(
    catalog: &Catalog,
    pipeline_id: &str,
    request: &StartRequest,
    dry_run: bool,
) -> Json {
    let recorded = |table: &String| match recordable(table) {
        true => table.clone(),
        false => INVALID.to_owned(),
    };
    let time = |text: &String| match chrono::DateTime::parse_from_rfc3339(text) {
        Ok(_) => text.clone(),
        Err(_) => INVALID.to_owned(),
    };
    let known = pipeline(catalog, pipeline_id).is_ok();
    let mut params = json!({ "pipeline": if known { pipeline_id } else { INVALID } });
    if let Some(since) = &request.since {
        params["since"] = json!(time(since));
    }
    if let Some(until) = &request.until {
        params["until"] = json!(time(until));
    }
    if !request.ranges.is_empty() {
        let range = |r: &RequestedRange| {
            let mut range = json!({ "partition": r.partition, "from": r.from.0 });
            if let Some(to) = r.to {
                range["to"] = json!(to.0);
            }
            range
        };
        params["ranges"] = match request.ranges.len() > MAX_RANGES {
            true => json!({ "count": request.ranges.len() }),
            false => request.ranges.iter().map(range).collect(),
        };
    }
    if !request.tables.is_empty() {
        params["tables"] = match request.tables.len() > MAX_TABLES {
            true => json!({ "count": request.tables.len() }),
            false => request.tables.iter().map(recorded).collect(),
        };
    }
    if !request.keys.is_empty() {
        let table = match request.tables.as_slice() {
            [table] => Some(recorded(table)),
            _ => None,
        };
        params["keys"] = json!({ "count": request.keys.len(), "table": table });
    }
    if let Some(target) = &request.target {
        let known = pipeline(catalog, pipeline_id)
            .is_ok_and(|entry| entry.replay_targets.contains_key(target));
        params["target"] = json!(if known { target.as_str() } else { INVALID });
    }
    if let Some(rate) = request.rate {
        params["rate"] = json!(rate);
    }
    if request.from_log_start {
        params["from_log_start"] = json!(true);
    }
    if dry_run {
        params["dry_run"] = json!(true);
    }
    params
}

/// [`start`] as the command-line user `actor`, audited.
pub async fn start_audited(
    deps: Deps<'_>,
    audit: &dyn AuditStore,
    actor: &str,
    pipeline: &str,
    request: &StartRequest,
) -> Result<Replay, OpError> {
    let event = cli_event(
        actor,
        Action::StartReplay,
        audit_pipeline(deps.catalog, pipeline),
        audit_params(deps.catalog, pipeline, request, false),
    );
    audited(
        audit,
        event,
        201,
        // The process that would go away runs the start itself.
        start(
            deps,
            pipeline,
            request,
            Some(actor),
            &CancellationToken::new(),
        ),
    )
    .await
}

/// [`dry_run`] as the command-line user `actor`, audited.
pub async fn dry_run_audited(
    deps: Deps<'_>,
    audit: &dyn AuditStore,
    actor: &str,
    pipeline: &str,
    request: &StartRequest,
) -> Result<Preview, OpError> {
    let event = cli_event(
        actor,
        Action::StartReplay,
        audit_pipeline(deps.catalog, pipeline),
        audit_params(deps.catalog, pipeline, request, true),
    );
    audited(audit, event, 200, dry_run(deps, pipeline, request)).await
}

/// [`cancel`] as the command-line user `actor`, audited. A replay that is cancelled already is
/// returned without a record; one that another call cancels at the same moment leaves a record
/// that says this one did not.
pub async fn cancel_audited(
    deps: Deps<'_>,
    audit: &dyn AuditStore,
    actor: &str,
    id: &str,
) -> Result<Cancelled, OpError> {
    match find(deps.replays, id).await {
        Ok(replay) if replay.state == ReplayState::Cancelled => {
            return Ok(Cancelled::Already(replay));
        }
        // Anything else is the cancel's to report, on record.
        _ => {}
    }
    let event = cli_event(
        actor,
        Action::CancelReplay,
        audit_replay(id),
        cancel_params(id),
    );
    let mut lost = None;
    let op = async {
        match cancel(deps, id).await? {
            Cancelled::Now(replay) => Ok(replay),
            Cancelled::Already(replay) => {
                lost = Some(replay);
                Err(OpError::Finished(ReplayState::Cancelled))
            }
        }
    };
    let outcome = audited(audit, event, 200, op).await;
    match lost {
        Some(replay) => Ok(Cancelled::Already(replay)),
        None => outcome.map(Cancelled::Now),
    }
}

fn cli_event(actor: &str, action: Action, resource: Resource, params: Json) -> NewAuditEvent {
    NewAuditEvent {
        actor: actor.to_owned(),
        actor_kind: "cli".into(),
        action: action.as_str().into(),
        resource: resource.to_string(),
        request_id: uuid::Uuid::now_v7().to_string(),
        source_addr: IpAddr::V4(Ipv4Addr::LOCALHOST),
        params,
    }
}

/// `op` between the two writes of its audit record. It is not run when the first fails.
async fn audited<T>(
    audit: &dyn AuditStore,
    event: NewAuditEvent,
    success: u16,
    op: impl Future<Output = Result<T, OpError>>,
) -> Result<T, OpError> {
    let id = audit
        .begin(event)
        .await
        .map_err(|e| unavailable(crate::audit::UNAVAILABLE, &e))?;
    let outcome = op.await;
    let (result, status, detail) = match &outcome {
        Ok(_) => (AuditResult::Ok, success, None),
        Err(e) => (AuditResult::Error, e.status(), Some(e.audit_detail())),
    };
    if let Err(error) = audit.finish(id, result, status, detail.as_deref()).await {
        tracing::error!(%error, audit_id = id, "cannot record the outcome in the audit log");
    }
    outcome
}

#[cfg(test)]
mod tests {
    use walle_core::audit::{AuditError, AuditEvent, AuditFilter};
    use walle_core::cluster::{LeaseName, LeaseStore as _, MemberId, Membership};
    use walle_core::instances::Instance;
    use walle_core::log::{LogNamespaces as _, WriterLease};
    use walle_core::replay::{REPLAYS_SCOPE, WaitReason};
    use walle_testkit::{
        MemoryAudit, MemoryControls, MemoryInstances, MemoryLeases, MemoryLog, MemoryReplays,
        MemorySchemaRegistry,
    };
    use walle_transform::Transform;

    use super::*;
    use crate::catalog::{PipelineDescription, SourceDescription, SourceEntry};

    fn catalog() -> Catalog {
        let source = SourceDescription {
            id: "main".into(),
            connection: "postgres://db/app".into(),
            publication: "walle".into(),
            slot: "walle".into(),
            initial_snapshot: false,
            published_tables: None,
            namespace: None,
        };
        let description = PipelineDescription {
            id: "orders".into(),
            source: "main".into(),
            sink_kind: "webhook".into(),
            delivery: "at_least_once".into(),
            tables_include: None,
            tables_exclude: Vec::new(),
            ops: Vec::new(),
            filter: None,
            route: BTreeMap::new(),
            columns: Vec::new(),
            enrich: Vec::new(),
            functions: Vec::new(),
            on_failure: String::new(),
            backlog: String::new(),
            on_transform_error: "dead".into(),
            initial_snapshot: false,
            selected_tables: None,
        };
        let pipeline = PipelineEntry {
            description,
            exhausted_skip: false,
            limits: Default::default(),
            transform: Arc::new(Transform::identity()),
            replay_targets: BTreeMap::new(),
        };
        Catalog::new(
            vec![SourceEntry {
                description: source,
            }],
            vec![pipeline],
            b"{}",
        )
    }

    /// A source `main` with one entry, and the stores over its log.
    struct Fixture {
        catalog: Catalog,
        log: Arc<MemoryLog>,
        logs: BTreeMap<SourceId, Arc<dyn LogStore>>,
        replays: MemoryReplays,
        schemas: MemorySchemaRegistry,
        instances: MemoryInstances,
        controls: MemoryControls,
        resolves: Semaphore,
    }

    impl Fixture {
        async fn new() -> Self {
            let log = Arc::new(MemoryLog::new(1));
            let view = log.open(&"main".into()).await.unwrap();
            let lease = WriterLease {
                writer: "reader:main".into(),
                epoch: 1,
            };
            view.append(&lease, 0, vec![walle_testkit::change("main", 1, 1)])
                .await
                .unwrap();
            Self {
                catalog: catalog(),
                logs: BTreeMap::from([("main".into(), view)]),
                replays: MemoryReplays::new(log.clone()),
                schemas: MemorySchemaRegistry::new(),
                instances: MemoryInstances::new(),
                controls: MemoryControls::new(),
                resolves: Semaphore::new(MAX_CONCURRENT_RESOLVES),
                log,
            }
        }

        fn deps(&self) -> Deps<'_> {
            Deps {
                catalog: &self.catalog,
                logs: &self.logs,
                replays: &self.replays,
                schemas: &self.schemas,
                instances: &self.instances,
                controls: &self.controls,
                cluster: None,
                retention: self.log.as_ref(),
                resolves: &self.resolves,
            }
        }
    }

    fn everything() -> StartRequest {
        StartRequest {
            since: Some("2000-01-01T00:00:00Z".into()),
            ..StartRequest::default()
        }
    }

    async fn rows(audit: &MemoryAudit) -> Vec<AuditEvent> {
        let filter = AuditFilter {
            after: None,
            limit: 10,
            actor: None,
            action: None,
        };
        let mut rows = audit.list(filter).await.unwrap();
        rows.reverse();
        rows
    }

    /// The command line's start and cancel leave the records the API's do, as `cli`.
    #[tokio::test]
    async fn the_command_lines_operations_are_audited() {
        let fixture = Fixture::new().await;
        let (deps, audit, request) = (fixture.deps(), MemoryAudit::new(), everything());

        let preview = dry_run_audited(deps, &audit, "alice", "orders", &request)
            .await
            .unwrap();
        assert_eq!(preview.max_entries, 1);
        let replay = start_audited(deps, &audit, "alice", "orders", &request)
            .await
            .unwrap();
        assert_eq!(replay.created_by.as_deref(), Some("alice"));
        for first in [true, false] {
            let cancelled = cancel_audited(deps, &audit, "alice", &replay.id.0)
                .await
                .unwrap();
            assert_eq!(matches!(cancelled, Cancelled::Now(_)), first);
            assert_eq!(cancelled.replay().state, ReplayState::Cancelled);
        }
        let refused = start_audited(deps, &audit, "alice", "ghost", &request).await;
        assert!(
            matches!(refused, Err(OpError::UnknownPipeline(_))),
            "{refused:?}"
        );

        let rows = rows(&audit).await;
        let seen: Vec<_> = rows
            .iter()
            .map(|r| (r.action.as_str(), r.resource.as_str(), r.status))
            .collect();
        let resource = format!("replay:{}", replay.id);
        assert_eq!(
            seen,
            [
                ("replay.start", "pipeline:orders", Some(200)),
                ("replay.start", "pipeline:orders", Some(201)),
                ("replay.cancel", resource.as_str(), Some(200)),
                ("replay.start", "pipeline:ghost", Some(404)),
            ]
        );
        assert!(
            rows.iter()
                .all(|r| r.actor == "alice" && r.actor_kind == "cli")
        );
    }

    /// An audit store whose `begin` lets another caller in, so two cancels both pass the check
    /// for an earlier one.
    struct Yielding(MemoryAudit);

    #[async_trait::async_trait]
    impl AuditStore for Yielding {
        async fn begin(&self, e: NewAuditEvent) -> Result<i64, AuditError> {
            tokio::task::yield_now().await;
            self.0.begin(e).await
        }

        async fn finish(
            &self,
            id: i64,
            result: AuditResult,
            status: u16,
            detail: Option<&str>,
        ) -> Result<(), AuditError> {
            self.0.finish(id, result, status, detail).await
        }

        async fn record_denied(&self, e: NewAuditEvent, detail: &str) -> Result<i64, AuditError> {
            self.0.record_denied(e, detail).await
        }

        async fn list(&self, filter: AuditFilter) -> Result<Vec<AuditEvent>, AuditError> {
            self.0.list(filter).await
        }

        async fn prune(&self, before_us: i64) -> Result<u64, AuditError> {
            self.0.prune(before_us).await
        }
    }

    #[tokio::test]
    async fn a_command_line_that_loses_a_cancel_is_not_recorded_as_having_done_it() {
        let fixture = Fixture::new().await;
        let deps = fixture.deps();
        let replay = start(
            deps,
            "orders",
            &everything(),
            None,
            &CancellationToken::new(),
        )
        .await
        .unwrap();
        let audit = Yielding(MemoryAudit::new());
        let (a, b) = tokio::join!(
            cancel_audited(deps, &audit, "alice", &replay.id.0),
            cancel_audited(deps, &audit, "bob", &replay.id.0)
        );
        let (a, b) = (a.unwrap(), b.unwrap());
        assert_ne!(
            matches!(a, Cancelled::Now(_)),
            matches!(b, Cancelled::Now(_)),
            "{a:?} {b:?}"
        );
        let rows = rows(&audit.0).await;
        let mut outcomes: Vec<_> = rows.iter().map(|r| (r.status, r.result)).collect();
        outcomes.sort_by_key(|o| o.0);
        assert_eq!(
            outcomes,
            [
                (Some(200), AuditResult::Ok),
                (Some(409), AuditResult::Error)
            ]
        );
    }

    /// The cursors come from the one read of the log's usage, not a read per range.
    #[tokio::test]
    async fn progress_takes_the_committed_offsets_from_the_usage() {
        let mut fixture = Fixture::new().await;
        let replay = start(
            fixture.deps(),
            "orders",
            &everything(),
            None,
            &CancellationToken::new(),
        )
        .await
        .unwrap();
        // Views that know nothing of the group.
        let empty = Arc::new(MemoryLog::new(1));
        let view = empty.open(&"main".into()).await.unwrap();
        fixture.logs.insert("main".into(), view);
        let read = progress(fixture.deps(), vec![replay]).await.unwrap();
        assert_eq!(read[0].1.ranges[0].cursor, Some(Offset(0)));
        assert_eq!(read[0].1.entries_left, Some(1));
    }

    #[tokio::test]
    async fn a_replay_of_a_source_the_config_lost_says_so() {
        let mut fixture = Fixture::new().await;
        let replay = start(
            fixture.deps(),
            "orders",
            &everything(),
            None,
            &CancellationToken::new(),
        )
        .await
        .unwrap();
        fixture.logs.clear();
        let read = progress(fixture.deps(), vec![replay]).await.unwrap();
        let progress = &read[0].1;
        assert_eq!(progress.entries_left, None);
        assert_eq!(progress.held, None);
        assert_eq!(progress.ranges[0].cursor, None);
        let note = progress.note.as_deref().unwrap();
        assert!(note.contains("source main"), "{note}");
        assert!(note.contains("no longer in the config"), "{note}");
    }

    /// A live worker of `orders` that started at `started_at`.
    fn worker(started_at: i64) -> Instance {
        let report = serde_json::from_value(json!({
            "readiness": walle_core::health::Readiness::new().report(),
            "totals": walle_core::instances::Totals::default(),
            "slots": [], "paused": {}, "pipelines": ["orders"],
        }));
        Instance {
            id: uuid::Uuid::from_u128(u128::from(started_at.unsigned_abs())),
            hostname: "host".into(),
            version: "0".into(),
            roles: vec!["worker".into()],
            started_at,
            last_seen: 0,
            config_digest: String::new(),
            report: report.unwrap(),
        }
    }

    /// What a run that began to wait at `since` stores.
    fn sink_away(since: i64) -> Waiting {
        Waiting {
            reason: WaitReason::Sink,
            since,
            attempts: Some(2),
            partition: Some(0),
            detail: Some("webhook, retryable, status 503".into()),
        }
    }

    impl Fixture {
        async fn started(&self) -> Replay {
            let started = start(
                self.deps(),
                "orders",
                &everything(),
                None,
                &CancellationToken::new(),
            )
            .await;
            started.unwrap()
        }

        async fn waits(&self, id: &ReplayId, cluster: Option<&dyn ClusterSource>) -> Shown {
            let deps = Deps {
                cluster,
                ..self.deps()
            };
            let replay = find(&self.replays, &id.0).await.unwrap();
            let read = progress(deps, vec![replay]).await.unwrap();
            read[0].1.waiting.as_ref().map(|w| (w.reason, w.since))
        }
    }

    type Shown = Option<(WaitReason, i64)>;

    /// In single mode: nothing while it goes on; the runner's reason while that process lives; the
    /// limit, a missing worker and a pause are read, not stored, and the pause goes first.
    #[tokio::test]
    async fn why_a_replay_waits_in_single_mode() {
        let fixture = Fixture::new().await;
        let (first, second) = (fixture.started().await, fixture.started().await);
        let created = |r: &Replay| r.created_at;
        let waits = async |r: &Replay| fixture.waits(&r.id, None).await;
        let no_instance = Some((WaitReason::NoInstance, created(&first)));
        assert_eq!(waits(&first).await, no_instance);
        // An instance without the worker role, or without the pipeline, does not run it.
        let mut other = worker(1);
        other.roles = vec!["api".into()];
        fixture.instances.heartbeat(&other).await.unwrap();
        let mut other = worker(2);
        other.report.pipelines = vec!["audit".into()];
        fixture.instances.heartbeat(&other).await.unwrap();
        assert_eq!(waits(&first).await, no_instance);

        let old = worker(100);
        fixture.instances.heartbeat(&old).await.unwrap();
        assert_eq!(waits(&first).await, None);
        let claimed = fixture.replays.claim_running(&first.id, 1, 1).await;
        claimed.unwrap();
        assert_eq!(waits(&first).await, None);
        let limit = Some((WaitReason::MaxRunning, created(&second)));
        assert_eq!(waits(&second).await, limit);

        let away = sink_away(200);
        let stored = fixture.replays.set_waiting(&first.id, 1, Some(&away)).await;
        stored.unwrap();
        assert_eq!(waits(&first).await, Some((WaitReason::Sink, 200)));
        // That process died, and another took its place: the reason is not the new one's.
        fixture.instances.remove(old.id).await.unwrap();
        let (reason, _) = waits(&first).await.unwrap();
        assert_eq!(reason, WaitReason::NoInstance);
        fixture.instances.heartbeat(&worker(300)).await.unwrap();
        assert_eq!(waits(&first).await, None);

        let paused = fixture
            .controls
            .set_paused("orders", true, None, "op")
            .await;
        let paused = paused.unwrap();
        for replay in [&first, &second] {
            let since = Some((WaitReason::Paused, paused.changed_at));
            assert_eq!(waits(replay).await, since);
        }
        // Created during the pause, it has waited since then.
        let third = fixture.started().await;
        let (reason, since) = waits(&third).await.unwrap();
        assert_eq!(reason, WaitReason::Paused);
        assert_eq!(since, created(&third).max(paused.changed_at));
        let resumed = fixture
            .controls
            .set_paused("orders", false, None, "op")
            .await;
        resumed.unwrap();
        assert_eq!(waits(&second).await, limit);
        fixture.replays.cancel(&first.id).await.unwrap();
        assert_eq!(waits(&first).await, None);
        assert_eq!(waits(&second).await, None, "it is its turn");
    }

    /// The limit was lowered below what runs: the oldest are resumed, and the others wait for it,
    /// unless a run of theirs, by an instance with the old limit, goes on.
    #[tokio::test]
    async fn a_running_replay_over_a_lowered_limit_waits_for_its_turn() {
        let fixture = Fixture::new().await;
        fixture.instances.heartbeat(&worker(100)).await.unwrap();
        let (first, second) = (fixture.started().await, fixture.started().await);
        let store = &fixture.replays;
        for replay in [&first, &second] {
            store.claim_running(&replay.id, 1, 2).await.unwrap();
        }
        assert_eq!(fixture.waits(&first.id, None).await, None);
        let updated = store.get(&second.id).await.unwrap().unwrap().updated_at;
        let limit = Some((WaitReason::MaxRunning, updated));
        assert_eq!(fixture.waits(&second.id, None).await, limit);

        let leases = MemoryLeases::new();
        let member = MemberId(uuid::Uuid::from_u128(1));
        let ttl = std::time::Duration::from_secs(60);
        let membership = Membership {
            scope: REPLAYS_SCOPE.into(),
            items: vec!["main/orders".into()],
            digest: String::new(),
        };
        let joined = leases.renew(&member, &[], &[membership], ttl).await;
        joined.unwrap();
        assert_eq!(fixture.waits(&second.id, Some(&leases)).await, limit);
        assert_eq!(fixture.waits(&first.id, Some(&leases)).await, None);
        let name = LeaseName::Replay {
            id: second.id.0.clone(),
        };
        let grant = leases.try_acquire(&member, &name, ttl).await.unwrap();
        let epoch = grant.unwrap().epoch;
        store.claim_running(&second.id, epoch, 2).await.unwrap();
        assert_eq!(fixture.waits(&second.id, Some(&leases)).await, None);
    }

    /// In a cluster the lease says whether the run that gave a reason still lives, and the members
    /// say whether any can take the replay.
    #[tokio::test]
    async fn why_a_replay_waits_in_a_cluster() {
        let fixture = Fixture::new().await;
        let leases = MemoryLeases::new();
        let replay = fixture.started().await;
        let waits = async || fixture.waits(&replay.id, Some(&leases)).await;
        // A worker of single mode is none here.
        fixture.instances.heartbeat(&worker(1)).await.unwrap();
        let (reason, since) = waits().await.unwrap();
        assert_eq!((reason, since), (WaitReason::NoInstance, replay.created_at));
        let member = MemberId(uuid::Uuid::from_u128(1));
        let ttl = std::time::Duration::from_secs(60);
        let join = async |item: &str| {
            let membership = Membership {
                scope: REPLAYS_SCOPE.into(),
                items: vec![item.into()],
                digest: String::new(),
            };
            let renewed = leases.renew(&member, &[], &[membership], ttl).await;
            renewed.unwrap();
        };
        join("main/orders~side").await;
        assert_eq!(waits().await.unwrap().0, WaitReason::NoInstance);
        join("main/orders").await;
        assert_eq!(waits().await, None);

        let name = LeaseName::Replay {
            id: replay.id.0.clone(),
        };
        let grant = leases.try_acquire(&member, &name, ttl).await.unwrap();
        let epoch = grant.unwrap().epoch;
        let store = &fixture.replays;
        store.claim_running(&replay.id, epoch, 1).await.unwrap();
        let away = sink_away(200);
        let stored = store.set_waiting(&replay.id, epoch, Some(&away)).await;
        stored.unwrap();
        assert_eq!(waits().await, Some((WaitReason::Sink, 200)));
        // The run is gone, and the next has the lease but has not claimed the replay yet.
        leases.release(&member, &name, epoch).await.unwrap();
        assert_eq!(waits().await, None);
        leases.try_acquire(&member, &name, ttl).await.unwrap();
        assert_eq!(waits().await, None);
    }

    #[test]
    fn a_requests_debug_leaves_out_the_keys() {
        let key = Map::from_iter([("id".to_owned(), json!("secret-row-value"))]);
        let request = StartRequest {
            tables: vec!["public.orders".into()],
            keys: vec![key],
            ..StartRequest::default()
        };
        let shown = format!(
            "{request:?} {}",
            audit_params(&catalog(), "orders", &request, false)
        );
        assert!(!shown.contains("secret-row-value"), "{shown}");
    }
}
