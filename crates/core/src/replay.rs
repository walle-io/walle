//! Change replay: re-delivering a stored range of the log to a pipeline's sink under its own
//! consumer group, without touching live delivery.
//!
//! This module holds the types every layer shares: the id and group names, the stored spec and
//! state, the mark a replayed [`Change`] carries, the failures and errors, the [`KeyMatcher`]
//! that applies a replay's `tables`/`keys` selection, and the [`ReplayStore`] that keeps replays.
//! [`resolve`] turns a time range or offset ranges into the ranges of a spec, and
//! [`canonical_keys`] puts the keys an operator gave into the form the matcher compares.
//!
//! **State machine.** `Pending → Running → Completed | Failed`; `Pending | Running → Cancelled |
//! Failed`. Completed, Cancelled and Failed are terminal: a replay that reached one holds nothing,
//! and no call changes it, except to add what its last run counted, and what a run of it turned out
//! to have lost.
//!
//! **Hold.** While a replay is not terminal, its [`replay_group`] has a consumer row in every
//! partition of its ranges, so retention keeps what it still needs. The rows are written in the
//! transaction that creates the replay and deleted in the one that ends it.
//!
//! **Time.** Every timestamp is `i64` unix microseconds, read by the store when the call is made.

use std::collections::BTreeSet;
use std::fmt;
use std::time::{Duration, UNIX_EPOCH};

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value as Json};
use uuid::{NoContext, Timestamp, Uuid};

use crate::log::{ConsumerGroup, LogError, Offset, OldestRetained};
use crate::retention::{ForgetBy, LimitKind, LogRetention};
use crate::schema::{Column, TableSchema};
use crate::{Change, SourceId, Value};

mod keys;
mod resolve;
mod undelivered;
mod waiting;

pub use keys::canonical_keys;
pub use resolve::{ReplayRequest, RequestedRange, check_retained, resolve};
pub use undelivered::{LossReport, Undelivered};
pub use waiting::{WaitReason, Waiting};

/// Identifier of one replay: `rp-<seq>-<random>`, for example `rp-7-4f2a9c1e`.
///
/// `seq` is the store's running number, which orders replays. The random part makes the id unique
/// across databases: the id names what a replay leaves outside its system DB (its sink position,
/// the idempotency keys and headers of its deliveries), and a DB restored from a backup hands out
/// the same numbers again.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ReplayId(pub String);

impl ReplayId {
    /// The id of a new replay with number `seq`: what every store's `create` uses.
    pub fn generate(seq: u64) -> Self {
        // Without a counter, all that a v7 UUID holds after its time and version is random.
        let uuid = Uuid::new_v7(Timestamp::from_unix(NoContext, 0, 0));
        let [.., a, b, c, d] = *uuid.as_bytes();
        Self::of(seq, u32::from_be_bytes([a, b, c, d]))
    }

    /// The id with number `seq` and this random part.
    pub fn of(seq: u64, random: u32) -> Self {
        Self(format!("rp-{seq}-{random:08x}"))
    }
}

impl fmt::Display for ReplayId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// The consumer group a replay of `pipeline` reads the log under: `"{pipeline}~{id}"`. Distinct
/// from the pipeline's live group, so a replay never moves or fences it.
pub fn replay_group(pipeline: &str, id: &ReplayId) -> ConsumerGroup {
    ConsumerGroup(replay_scope(pipeline, id))
}

/// The sink-position scope of a replay (an `exactly_once` sink's own positions): the same string
/// as [`replay_group`].
pub fn replay_scope(pipeline: &str, id: &ReplayId) -> String {
    format!("{pipeline}~{id}")
}

/// The membership scope of the processes that run replays; its items are [`target_item`]s.
pub const REPLAYS_SCOPE: &str = "replays";

/// What a member that can deliver replays of `pipeline`, which reads `source`, to `target` lists. A
/// source id has no `/` and a pipeline id no `~`.
pub fn target_item(source: &str, pipeline: &str, target: Option<&str>) -> String {
    match target {
        None => format!("{source}/{pipeline}"),
        Some(target) => format!("{source}/{pipeline}~{target}"),
    }
}

/// One partition's range of a replay: `[from, to)`, with `cursor` the next offset to deliver once
/// the replay has started.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReplayRange {
    pub partition: u32,
    pub from: Offset,
    pub to: Offset,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<Offset>,
}

/// How a replay's ranges were chosen. Times are microseconds since the Unix epoch.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Selection {
    Time { since: i64, until: i64 },
    Offsets,
}

/// The member the consumer rows of a new replay's hold record, at epoch 0, until a runner claims
/// them.
pub const HOLD_MEMBER: &str = "create";

/// What a replay was asked to do, with its ranges resolved. Its `Debug` leaves out the `keys`
/// (row data).
#[derive(Clone, PartialEq, Serialize, Deserialize)]
pub struct ReplaySpec {
    pub pipeline: String,
    /// The target (sink) within the pipeline; `None` is the pipeline's only or default target.
    pub target: Option<String>,
    pub selection: Selection,
    pub ranges: Vec<ReplayRange>,
    /// `schema.table` names; empty selects every table.
    pub tables: Vec<String>,
    /// Key objects (every key column of one table), compared on the payload v1 value.
    pub keys: Vec<Map<String, Json>>,
    /// Changes per second, `None` unlimited.
    pub rate: Option<u32>,
    /// Clamp a trimmed `from` to the log start instead of failing.
    pub from_log_start: bool,
}

/// Row data in a `Debug` output: only how many there are.
struct Redacted(usize);

impl fmt::Debug for Redacted {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "<{} redacted>", self.0)
    }
}

impl fmt::Debug for ReplaySpec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ReplaySpec")
            .field("pipeline", &self.pipeline)
            .field("target", &self.target)
            .field("selection", &self.selection)
            .field("ranges", &self.ranges)
            .field("tables", &self.tables)
            .field("keys", &Redacted(self.keys.len()))
            .field("rate", &self.rate)
            .field("from_log_start", &self.from_log_start)
            .finish()
    }
}

impl ReplaySpec {
    /// What a store checks before it reads the log: at least one range
    /// ([`ReplayError::Empty`]), one range per partition with `from <= to`
    /// ([`ReplayError::BadRange`]), and the shape of `tables`/`keys` ([`KeyMatcher::new`]).
    pub fn validate(&self) -> Result<(), ReplayError> {
        KeyMatcher::new(&self.tables, &self.keys)?;
        if self.ranges.is_empty() {
            return Err(ReplayError::Empty {
                oldest_append_us: None,
            });
        }
        let mut seen = BTreeSet::new();
        for range in &self.ranges {
            if !seen.insert(range.partition) || range.from > range.to {
                return Err(ReplayError::BadRange {
                    partition: range.partition,
                });
            }
        }
        Ok(())
    }

    /// The ranges to hold, given each partition's stream `(start, end)`, which the store reads
    /// while no trim can move the starts. A `to` above the end is [`ReplayError::BadRange`]: a
    /// replay never chases live data. A `from` below the start is
    /// [`ReplayError::RangeTrimmed`], naming every such range; with `from_log_start` it is raised
    /// to the start instead, a range trimmed whole is dropped, and nothing left is
    /// [`ReplayError::Empty`]. The ranges returned have no cursor.
    pub fn place(
        &self,
        bounds: impl Fn(u32) -> Result<(Offset, Offset), ReplayError>,
    ) -> Result<Vec<ReplayRange>, ReplayError> {
        let mut placed = Vec::with_capacity(self.ranges.len());
        let mut trimmed = Vec::new();
        for range in &self.ranges {
            let (start, end) = bounds(range.partition)?;
            if range.to > end {
                return Err(ReplayError::BadRange {
                    partition: range.partition,
                });
            }
            let mut from = range.from;
            if from < start {
                if !self.from_log_start {
                    trimmed.push((range.partition, from, start));
                    continue;
                }
                if range.to <= start {
                    continue;
                }
                from = start;
            }
            placed.push(ReplayRange {
                partition: range.partition,
                from,
                to: range.to,
                cursor: None,
            });
        }
        if !trimmed.is_empty() {
            return Err(ReplayError::RangeTrimmed {
                partitions: trimmed,
            });
        }
        if placed.is_empty() {
            return Err(ReplayError::Empty {
                oldest_append_us: None,
            });
        }
        Ok(placed)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReplayState {
    Pending,
    Running,
    Completed,
    Cancelled,
    Failed,
}

impl ReplayState {
    /// Completed, cancelled and failed replays no longer run and hold nothing.
    pub fn is_terminal(self) -> bool {
        matches!(self, Self::Completed | Self::Cancelled | Self::Failed)
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Running => "running",
            Self::Completed => "completed",
            Self::Cancelled => "cancelled",
            Self::Failed => "failed",
        }
    }

    /// The inverse of [`ReplayState::as_str`].
    pub fn parse(text: &str) -> Option<Self> {
        match text {
            "pending" => Some(Self::Pending),
            "running" => Some(Self::Running),
            "completed" => Some(Self::Completed),
            "cancelled" => Some(Self::Cancelled),
            "failed" => Some(Self::Failed),
            _ => None,
        }
    }
}

impl fmt::Display for ReplayState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// What a replay did with the changes it read.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReplayCounters {
    pub delivered: u64,
    /// Dropped by the selection or by the pipeline's current config.
    pub filtered: u64,
    /// Dropped by a transform failure under `on_transform_error: skip`.
    pub skipped: u64,
}

/// On a replayed [`Change`]: which replay re-delivers it and under which lease epoch.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReplayMark {
    pub id: ReplayId,
    pub epoch: u64,
}

/// Why a replay failed (stored as `error`, `error_partition`, `error_offset`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReplayFailure {
    /// The sink rejected the change at this offset (too large, invalid topic) or its transform
    /// failed under `on_transform_error: dead`.
    Rejected {
        partition: u32,
        offset: Offset,
        reason: String,
    },
    /// The held backlog passed `log.replay.max_backlog` limit.
    HoldExceeded {
        limit: LimitKind,
    },
    Fatal(String),
}

/// What a store records for [`ReplayFailure::HoldExceeded`], before the limit's name.
const HOLD_EXCEEDED: &str = "replay_hold_exceeded: ";

impl ReplayFailure {
    /// The stored `(error, error_partition, error_offset)`.
    pub fn to_columns(&self) -> (String, Option<u32>, Option<Offset>) {
        match self {
            Self::Rejected {
                partition,
                offset,
                reason,
            } => (reason.clone(), Some(*partition), Some(*offset)),
            Self::HoldExceeded { limit } => {
                (format!("{HOLD_EXCEEDED}{}", limit.as_str()), None, None)
            }
            Self::Fatal(error) => (error.clone(), None, None),
        }
    }

    /// The inverse of [`ReplayFailure::to_columns`].
    pub fn from_columns(error: String, partition: Option<u32>, offset: Option<Offset>) -> Self {
        if let (Some(partition), Some(offset)) = (partition, offset) {
            return Self::Rejected {
                partition,
                offset,
                reason: error,
            };
        }
        match error.strip_prefix(HOLD_EXCEEDED).and_then(LimitKind::parse) {
            Some(limit) => Self::HoldExceeded { limit },
            None => Self::Fatal(error),
        }
    }
}

/// The `keys` a store recorded for a replay do not decode. It says nothing of the value, which is
/// row data.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("the stored keys do not decode")]
pub struct UndecodableKeys;

/// A replay as its store records it. Its `Debug` leaves out the `keys` (row data).
#[derive(Clone, PartialEq)]
pub struct Replay {
    /// Its number increases per store.
    pub id: ReplayId,
    pub pipeline: String,
    pub target: Option<String>,
    /// The log namespace it reads: the pipeline's source.
    pub namespace: SourceId,
    pub selection: Selection,
    /// `cursor` is the group's committed offset when the replay ended; `None` until then (a
    /// replay that has not ended has it in its group's consumer rows).
    pub ranges: Vec<ReplayRange>,
    pub tables: Vec<String>,
    /// Row data: never log it. An error when the stored value does not decode: such a replay is
    /// still listed and can be cancelled or failed, but not run.
    pub keys: Result<Vec<Map<String, Json>>, UndecodableKeys>,
    pub rate: Option<u32>,
    pub state: ReplayState,
    /// The highest runner epoch recorded; 0 until one claims the replay.
    pub epoch: u64,
    pub counters: ReplayCounters,
    /// Whether the run at `epoch` has told all it counted ([`counts_final`](Self::counts_final)).
    pub counted: bool,
    /// What it committed under `at_most_once` and may not have delivered, by partition and offset;
    /// always empty under the other guarantees.
    pub undelivered: Vec<Undelivered>,
    /// What the run at `epoch` waited for when it last said so; `None` unless Running. Only the
    /// reasons a run knows, and not whether that run still lives.
    pub waiting: Option<Waiting>,
    /// Why it failed.
    pub failure: Option<ReplayFailure>,
    pub created_by: Option<String>,
    pub created_at: i64,
    pub updated_at: i64,
    pub finished_at: Option<i64>,
}

impl fmt::Debug for Replay {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let count = self.keys.as_ref().map(|keys| Redacted(keys.len()));
        let keys: &dyn fmt::Debug = match &count {
            Ok(redacted) => redacted,
            Err(error) => error,
        };
        f.debug_struct("Replay")
            .field("id", &self.id)
            .field("pipeline", &self.pipeline)
            .field("target", &self.target)
            .field("namespace", &self.namespace)
            .field("selection", &self.selection)
            .field("ranges", &self.ranges)
            .field("tables", &self.tables)
            .field("keys", keys)
            .field("rate", &self.rate)
            .field("state", &self.state)
            .field("epoch", &self.epoch)
            .field("counters", &self.counters)
            .field("counted", &self.counted)
            .field("undelivered", &self.undelivered)
            .field("waiting", &self.waiting)
            .field("failure", &self.failure)
            .field("created_by", &self.created_by)
            .field("created_at", &self.created_at)
            .field("updated_at", &self.updated_at)
            .field("finished_at", &self.finished_at)
            .finish()
    }
}

impl Replay {
    /// The consumer group that holds and reads this replay's ranges.
    pub fn group(&self) -> ConsumerGroup {
        replay_group(&self.pipeline, &self.id)
    }

    /// For a store, before it hands out a replay to work with: an error, naming the replay, when
    /// its [`keys`](Self::keys) do not decode.
    pub fn check_keys(&self) -> Result<(), ReplayError> {
        self.keys
            .as_ref()
            .map(|_| ())
            .map_err(|error| ReplayError::Backend(format!("replay {}: {error}", self.id).into()))
    }

    /// For a store, holding the replay's row: whether it may still change, for a runner at
    /// `epoch` (`None`: an unfenced caller). [`ReplayError::Finished`] in a terminal state, then
    /// [`ReplayError::Fenced`] below the recorded epoch.
    pub fn check_open(&self, epoch: Option<u64>) -> Result<(), ReplayError> {
        if self.state.is_terminal() {
            return Err(ReplayError::Finished(self.state));
        }
        match epoch {
            Some(epoch) if epoch < self.epoch => Err(ReplayError::Fenced {
                id: self.id.clone(),
                epoch,
                current: self.epoch,
            }),
            _ => Ok(()),
        }
    }

    /// For a store, holding the replay's row and whatever serialises the claims of its pipeline's
    /// replays, of which `running` others are Running: what
    /// [`claim_running`](ReplayStore::claim_running) refuses.
    pub fn check_claim(
        &self,
        epoch: u64,
        running: u32,
        max_running: u32,
    ) -> Result<(), ReplayError> {
        self.check_open(Some(epoch))?;
        self.check_keys()?;
        if self.state == ReplayState::Pending && running >= max_running {
            return Err(ReplayError::AtLimit {
                id: self.id.clone(),
                pipeline: self.pipeline.clone(),
                running,
            });
        }
        Ok(())
    }

    /// For a store, holding the replay's row: [`check_open`](Self::check_open), then
    /// [`ReplayError::InvalidTransition`] unless the replay is Running (what its runner may
    /// write progress to).
    pub fn check_running(&self, epoch: u64) -> Result<(), ReplayError> {
        self.check_open(Some(epoch))?;
        match self.state {
            ReplayState::Running => Ok(()),
            _ => Err(self.invalid(ReplayState::Running)),
        }
    }

    /// For a store, holding the replay's row: [`check_running`](Self::check_running) for what the
    /// run at `epoch` counted. A replay that was cancelled or failed takes it too, until the run
    /// it had then has told all: that run learns of the end later, and counts what it does until
    /// then. Only that run: an older one's counts are not in the newer one's.
    pub fn check_progress(&self, epoch: u64) -> Result<(), ReplayError> {
        let ended = matches!(self.state, ReplayState::Cancelled | ReplayState::Failed);
        if ended && epoch == self.epoch && !self.counted {
            return Ok(());
        }
        self.check_running(epoch)
    }

    /// Whether [`counters`](Self::counters) are all that will ever be counted: it ended, and its
    /// last run has told all, or it never ran. Until then a replay that was cancelled or failed did
    /// at least what they say; so it stays when that run's process died.
    pub fn counts_final(&self) -> bool {
        self.state.is_terminal()
            && (self.counted || self.epoch == 0 || self.state == ReplayState::Completed)
    }

    /// For a store, after [`check_progress`](Self::check_progress).
    pub fn set_progress(&mut self, epoch: u64, counted: ReplayCounters, last: bool) {
        let now = &mut self.counters;
        now.delivered = now.delivered.max(counted.delivered);
        now.filtered = now.filtered.max(counted.filtered);
        now.skipped = now.skipped.max(counted.skipped);
        self.epoch = epoch;
        self.counted = last;
    }

    /// [`check_running`](Self::check_running) for a runner ending the replay in `to`, which must
    /// be Completed or Failed; then [`ReplayError::BadFinish`] unless `failure` is there exactly
    /// when it failed.
    pub fn check_finish(
        &self,
        epoch: u64,
        to: ReplayState,
        failure: Option<&ReplayFailure>,
    ) -> Result<(), ReplayError> {
        self.check_open(Some(epoch))?;
        let failed = match (self.state, to) {
            (ReplayState::Running, ReplayState::Completed) => false,
            (ReplayState::Running, ReplayState::Failed) => true,
            _ => return Err(self.invalid(to)),
        };
        if failure.is_some() == failed {
            Ok(())
        } else {
            Err(ReplayError::BadFinish {
                id: self.id.clone(),
                to,
            })
        }
    }

    fn invalid(&self, to: ReplayState) -> ReplayError {
        ReplayError::InvalidTransition {
            id: self.id.clone(),
            from: self.state,
            to,
        }
    }

    /// For a store, holding the replay's row: [`undelivered`](Self::undelivered) with what a run at
    /// `epoch` tells. A run that was replaced may tell it late, when a newer one has gone on from
    /// further back and lost some of it: only the newest run knows what is sent again.
    pub fn add_losses(&mut self, epoch: u64, report: &LossReport) {
        if epoch < self.epoch {
            let lost = report.lost.clone();
            let resent = Vec::new();
            LossReport { resent, lost }.apply(&mut self.undelivered);
        } else {
            report.apply(&mut self.undelivered);
        }
    }

    /// How many changes were committed under `at_most_once` and may not have reached the target.
    pub fn undelivered_changes(&self) -> u64 {
        self.undelivered.iter().map(|u| u.changes).sum()
    }

    /// What an operator should be told about a replay that may not have done what was asked: the
    /// API, the CLI and the UI all show this text. Changes that may not have reached the target,
    /// in whatever state the replay is; or, for one with `keys` that completed with nothing
    /// delivered and nothing skipped, that its keys may match no change.
    pub fn warning(&self) -> Option<String> {
        let undelivered = self.undelivered_changes();
        if undelivered > 0 {
            let changes = if undelivered == 1 {
                "change"
            } else {
                "changes"
            };
            let then = match self.state.is_terminal() {
                true => "its next step sends them",
                false => "once the replay has ended, its next step sends them",
            };
            return Some(format!("{undelivered} {changes} {MAY_BE_LOST}: {then}"));
        }
        let keyed = self.keys.as_ref().is_ok_and(|keys| !keys.is_empty());
        let nothing = self.counters.delivered == 0 && self.counters.skipped == 0;
        (self.state == ReplayState::Completed && keyed && nothing)
            .then(|| NOTHING_MATCHED.to_owned())
    }

    /// What is left of an ended replay for a new one to send: of a cancelled or failed one, each
    /// range from the first change that may not have been delivered (without one, from its cursor)
    /// to its end; of a completed one, the ranges of [`undelivered`](Self::undelivered).
    fn rest(&self) -> Vec<(u32, Offset, Offset)> {
        match self.state {
            ReplayState::Pending | ReplayState::Running => Vec::new(),
            ReplayState::Completed => (self.undelivered.iter())
                .map(|u| (u.partition, u.from, u.to))
                .collect(),
            ReplayState::Cancelled | ReplayState::Failed => (self.ranges.iter())
                .filter_map(|range| {
                    let lost = (self.undelivered.iter())
                        .filter(|u| u.partition == range.partition)
                        .map(|u| u.from);
                    let cursor = range.cursor.unwrap_or(range.from);
                    let from = lost.min().map_or(cursor, |lost| lost.min(cursor));
                    (from < range.to).then_some((range.partition, from, range.to))
                })
                .collect(),
        }
    }

    /// What an operator does to have the rest of an ended replay sent, which a new replay does:
    /// the API, the CLI and the UI all show this text. `None` when nothing is left, and until it
    /// has ended.
    pub fn next_step(&self) -> Option<String> {
        let rest = self.rest();
        if rest.is_empty() {
            return None;
        }
        let ranges: Vec<String> = (rest.iter())
            .map(|(partition, from, to)| {
                format!("partition {partition} offsets {}..{}", from.0, to.0)
            })
            .collect();
        let partitions: BTreeSet<u32> = rest.iter().map(|(partition, ..)| *partition).collect();
        let one_each = match partitions.len() < rest.len() {
            true => {
                " A replay takes one range per partition: start one for each range of the same \
                 partition."
            }
            false => "",
        };
        let cause = match self.failure.is_some() || !self.undelivered.is_empty() {
            true => {
                " Fix the cause first: a change that the target refused for good fails the new \
                 replay too."
            }
            false => "",
        };
        Some(format!(
            "to send the rest, start a new replay with the same target, tables, keys and rate of: \
             {}.{one_each}{cause} Changes in these ranges that did arrive are sent twice. Start soon: this \
             replay no longer keeps the entries, and once the log has deleted them they cannot be \
             replayed",
            ranges.join(", ")
        ))
    }

    /// Record the group's committed offsets as the cursors of its ranges. A range with no
    /// committed offset keeps the cursor it has.
    pub fn set_cursors(&mut self, committed: &[(u32, Offset)]) {
        for range in &mut self.ranges {
            if let Some((_, at)) = committed.iter().find(|(p, _)| *p == range.partition) {
                range.cursor = Some(*at);
            }
        }
    }
}

/// What the text of [`ReplayError::RangeTrimmed`] and [`ReplayError::TimeTrimmed`] ends with: a
/// caller whose users have no `--from-log-start` flag replaces it.
pub const FROM_LOG_START_HINT: &str = "pass --from-log-start to replay what is left";

/// [`Replay::warning`] of a replay that lost changes, after how many.
const MAY_BE_LOST: &str =
    "may not have reached the target (at_most_once commits a change before it sends it)";

/// [`Replay::warning`] of a replay whose keys selected nothing.
const NOTHING_MATCHED: &str = "no change was delivered: the keys may not match how the table's \
     values are logged (a key of an enum, domain or extension type must be spelled as Postgres \
     prints it)";

/// Unix microseconds as RFC 3339, or as a number outside the years 1970 to 9999.
struct At(i64);

impl fmt::Display for At {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        const YEAR_10000: u64 = 253_402_300_800_000_000;
        match u64::try_from(self.0) {
            Ok(us) if us < YEAR_10000 => {
                let at = UNIX_EPOCH + Duration::from_micros(us);
                humantime::format_rfc3339_micros(at).fmt(f)
            }
            _ => write!(f, "{} microseconds since the Unix epoch", self.0),
        }
    }
}

fn trimmed_ranges(partitions: &[(u32, Offset, Offset)]) -> String {
    let each = partitions.iter().map(|(partition, from, start)| {
        format!(
            "partition {partition}: offset {} was trimmed; the log starts at {}",
            from.0, start.0
        )
    });
    each.collect::<Vec<_>>().join("; ")
}

/// Whether entries appended at or after `since` are known to be deleted in any of `partitions`.
fn any_deleted(since: i64, partitions: &[(u32, OldestRetained)]) -> bool {
    partitions.iter().any(|(_, o)| o.deleted_since(since))
}

fn trimmed_partitions(since: i64, partitions: &[(u32, OldestRetained)]) -> String {
    let certain = any_deleted(since, partitions);
    let each = partitions.iter().map(|(partition, oldest)| {
        let retained = match oldest.append_us {
            Some(at) => format!("the oldest retained entry was appended at {}", At(at)),
            None => "nothing is retained".to_owned(),
        };
        let possibly = match certain && !oldest.deleted_since(since) {
            true => " (possibly)",
            false => "",
        };
        format!(
            "partition {partition}{possibly}: the log starts at {} and {retained}",
            oldest.start.0
        )
    });
    each.collect::<Vec<_>>().join("; ")
}

fn oldest_entry(append_us: Option<i64>) -> String {
    append_us.map_or_else(String::new, |at| {
        format!("; the oldest retained entry was appended at {}", At(at))
    })
}

#[derive(Debug, thiserror::Error)]
pub enum ReplayError {
    /// A selected `from` is below the partition's log start: `(partition, from, log start)`.
    #[error("{}; {FROM_LOG_START_HINT}", trimmed_ranges(partitions))]
    RangeTrimmed {
        partitions: Vec<(u32, Offset, Offset)>,
    },
    /// Entries of a selected time range were deleted or may be, in each partition named (with
    /// where what it retains begins): [`OldestRetained::deleted_since`] tells which.
    #[error(
        "entries appended since {} {}; {}; {FROM_LOG_START_HINT}",
        At(*since),
        if any_deleted(*since, partitions) { "were deleted" } else { "may already be deleted" },
        trimmed_partitions(*since, partitions)
    )]
    TimeTrimmed {
        since: i64,
        partitions: Vec<(u32, OldestRetained)>,
    },
    /// The request is not exactly one of a time range and offset ranges, or its times are not in
    /// order.
    #[error("bad replay selection: {0}")]
    BadSelection(&'static str),
    /// Nothing to replay; for a time selection, the append time of the oldest retained batch.
    #[error("nothing in the log matches{}", oldest_entry(*oldest_append_us))]
    Empty { oldest_append_us: Option<i64> },
    #[error("partition {0} out of range")]
    NoSuchPartition(u32),
    /// `from` above `to`, `to` past the partition's end, or a partition given twice.
    #[error(
        "bad range for partition {partition}: a partition takes one range, with from <= to <= \
         its end"
    )]
    BadRange { partition: u32 },
    #[error("bad replay keys: {0}")]
    KeyColumns(String),
    #[error("unknown target {0}")]
    UnknownTarget(String),
    #[error("replay already {0}")]
    Finished(ReplayState),
    #[error("replay {0} not found")]
    NotFound(ReplayId),
    #[error("replay {id} cannot go from {from} to {to}")]
    InvalidTransition {
        id: ReplayId,
        from: ReplayState,
        to: ReplayState,
    },
    /// [`ReplayStore::finish`] into Completed with a failure, or into Failed without one. Nothing
    /// was changed.
    #[error("replay {id}: finishing {to} {}", match to {
        ReplayState::Failed => "needs a failure",
        _ => "takes no failure",
    })]
    BadFinish { id: ReplayId, to: ReplayState },
    /// A runner's write was refused: a runner with a newer epoch claimed the replay. Nothing was
    /// changed.
    #[error("replay {id}: epoch {epoch} is fenced by epoch {current}")]
    Fenced {
        id: ReplayId,
        epoch: u64,
        current: u64,
    },
    /// [`ReplayStore::claim_running`] of a Pending replay while as many of its pipeline's as may
    /// run at once are Running. Nothing was changed.
    #[error("replay {id} waits: {running} replay(s) of pipeline {pipeline} are running")]
    AtLimit {
        id: ReplayId,
        pipeline: String,
        running: u32,
    },
    #[error(transparent)]
    Log(#[from] LogError),
    #[error("replay store: {0}")]
    Backend(Box<dyn std::error::Error + Send + Sync>),
}

/// [`ReplayStore::claim_running`] whatever else runs.
pub const NO_LIMIT: u32 = u32::MAX;

/// The durable record of replays (module docs), in the log's own database, so a replay and its
/// hold on the log change together.
///
/// The runner's calls ([`claim_running`](Self::claim_running), [`progress`](Self::progress),
/// [`set_waiting`](Self::set_waiting), [`finish`](Self::finish)) are fenced like a consumer's
/// commits: an epoch below the recorded one is [`ReplayError::Fenced`], and all but `finish` record
/// any other. Every call on an unknown id is [`ReplayError::NotFound`], every change to a replay in
/// a terminal state [`ReplayError::Finished`] ([`record_losses`](Self::record_losses) and a run's
/// last [`progress`](Self::progress) are the exceptions); a refused call changes nothing.
#[async_trait]
pub trait ReplayStore: Send + Sync {
    /// Create a Pending replay with the next number ([`ReplayId::generate`]) that reads `namespace`
    /// (the pipeline's source, which must have a log namespace) and hold its ranges, in one
    /// transaction: a consumer row of its [`replay_group`] at each `from`, at epoch 0 by
    /// [`HOLD_MEMBER`], recording the namespace as a join through its view does.
    ///
    /// The ranges are checked by [`ReplaySpec::validate`] and [`ReplaySpec::place`] against the
    /// log starts, read under locks a trim conflicts with: a racing trim either moved a start
    /// first, and is seen here, or waits and then keeps what the replay holds. On any error
    /// ([`ReplayError::RangeTrimmed`] listing every trimmed range,
    /// [`ReplayError::NoSuchPartition`], ...) nothing is created and nothing held.
    async fn create(
        &self,
        namespace: &SourceId,
        spec: ReplaySpec,
        created_by: Option<&str>,
    ) -> Result<Replay, ReplayError>;

    /// An error for a replay whose stored keys do not decode ([`UndecodableKeys`]);
    /// [`list`](Self::list) returns it.
    async fn get(&self, id: &ReplayId) -> Result<Option<Replay>, ReplayError>;

    /// Replays of `pipeline` (every pipeline when `None`) in one of `states` (any state when
    /// empty), in id order. One whose stored keys do not decode is among them, with the error as
    /// its [`keys`](Replay::keys), so it does not hide the others and can be ended by its id.
    async fn list(
        &self,
        pipeline: Option<&str>,
        states: &[ReplayState],
    ) -> Result<Vec<Replay>, ReplayError>;

    /// Pending → Running by a runner at `epoch`, which fences every older one; a Running replay
    /// stays Running (its new runner takes over). One whose stored keys do not decode is refused
    /// and left as it was: nobody can tell what it selects.
    ///
    /// A Pending replay is refused with [`ReplayError::AtLimit`] while `max_running` other replays
    /// of its pipeline are Running ([`NO_LIMIT`]: never). Claims of one pipeline's replays are
    /// serialised, so of any number that race, on any instances, no more than that start.
    async fn claim_running(
        &self,
        id: &ReplayId,
        epoch: u64,
        max_running: u32,
    ) -> Result<Replay, ReplayError>;

    /// The counters as the run at `epoch` knows them: those
    /// [`claim_running`](Self::claim_running) returned to it, with all it has counted since. A
    /// call repeated because its answer was lost changes nothing, and no counter goes back. `last`:
    /// the run has ended and counts no more.
    ///
    /// While Running; and once after a cancel or a failure, by the run it had then, until that one
    /// has said `last` ([`Replay::check_progress`]).
    async fn progress(
        &self,
        id: &ReplayId,
        epoch: u64,
        counted: ReplayCounters,
        last: bool,
    ) -> Result<(), ReplayError>;

    /// Only while Running: what the replay waits for from now on, `None` when it goes on.
    /// [`claim_running`](Self::claim_running) and every end clear it, so that no reason outlives
    /// the run that gave it.
    async fn set_waiting(
        &self,
        id: &ReplayId,
        epoch: u64,
        waiting: Option<&Waiting>,
    ) -> Result<(), ReplayError>;

    /// Store what a run lost ([`LossReport::apply`]). Unfenced, and the one change a replay in a
    /// terminal state still takes: a run learns of a loss when it is cancelled, when its lease is
    /// gone or after another of its partitions has failed the replay, and what it lost stays lost
    /// whoever has the replay by then. It changes nothing else but `updated_at`.
    /// `epoch` is that of the run that tells: one below the recorded epoch adds what it lost and
    /// takes nothing back ([`Replay::add_losses`]).
    async fn record_losses(
        &self,
        id: &ReplayId,
        epoch: u64,
        report: &LossReport,
    ) -> Result<(), ReplayError>;

    /// Running → `state`: Completed without a `failure` or Failed with one, which is recorded
    /// (any other pair is [`ReplayError::BadFinish`]). Ends the hold: in the same
    /// transaction the group's committed offsets become the ranges' cursors and its consumer rows
    /// are deleted, with any floor and orphan record of the group.
    async fn finish(
        &self,
        id: &ReplayId,
        epoch: u64,
        state: ReplayState,
        failure: Option<ReplayFailure>,
    ) -> Result<Replay, ReplayError>;

    /// Pending | Running → Failed by a caller that is not the runner (the janitor), so unfenced.
    /// Ends the hold as [`finish`](Self::finish) does. Works whether or not the stored keys decode,
    /// as [`cancel`](Self::cancel) does.
    async fn fail(&self, id: &ReplayId, failure: ReplayFailure) -> Result<Replay, ReplayError>;

    /// Pending | Running → Cancelled, unfenced. Ends the hold as [`finish`](Self::finish) does.
    /// Returns the replay as that transaction ended it, so the caller needs no read that could
    /// fail after the change. Of any number of calls that race, on any instances, one is answered
    /// so; the others get [`ReplayError::Finished`] with Cancelled.
    async fn cancel(&self, id: &ReplayId) -> Result<Replay, ReplayError>;

    /// Delete the consumer rows (and any floor and orphan record) of every replay group whose
    /// replay is terminal or does not exist, and return those groups by name. An end deletes them
    /// itself; this is for a row that a commit of an old runner, late, wrote back after it. Rows
    /// that another transaction holds may be left for the next call.
    ///
    /// It never releases a replay that may still run, one being created included. Which groups to
    /// release is decided in the call, in one snapshot of the rows and the replays, never from
    /// what the caller read before:
    /// - `create` commits a replay and its rows together, so a snapshot with the rows has the
    ///   replay, pending. Before that commit the snapshot has neither, and nothing is deleted.
    /// - A replay without a record never had one: records are not deleted and ids not reused.
    /// - No replay leaves a terminal state, so what the snapshot calls ended stays so.
    async fn release_ended(&self) -> Result<Vec<String>, ReplayError>;

    /// Delete the lease rows of replays that have ended and that nobody holds. A runner that hands
    /// its lease back leaves none; this is for one that died. A store without leases, the default,
    /// has nothing to do.
    async fn clear_ended_leases(&self) -> Result<(), ReplayError> {
        Ok(())
    }
}

/// What [`forget_pipeline`] did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Forgotten {
    /// How many committed offsets (partitions) the pipeline's group held.
    pub partitions: u32,
    /// The replays it failed.
    pub replays: Vec<ReplayId>,
}

/// Forget the consumer group of removed pipeline `pipeline` ([`LogRetention::forget_group`]) and
/// fail its open replays, which nothing could run any more: they would only hold the log.
///
/// The replays go first. A crash in between leaves the group, so whoever forgets it next (the
/// janitor, at its next tick) ends the replays that are left.
pub async fn forget_pipeline(
    log: &dyn LogRetention,
    replays: &dyn ReplayStore,
    pipeline: &str,
    by: ForgetBy,
) -> Result<Forgotten, ReplayError> {
    let open = [ReplayState::Pending, ReplayState::Running];
    let mut failed = Vec::new();
    for replay in replays.list(Some(pipeline), &open).await? {
        let reason = format!("pipeline {pipeline} was removed: its consumer group was forgotten");
        match replays.fail(&replay.id, ReplayFailure::Fatal(reason)).await {
            Ok(_) => failed.push(replay.id),
            // It ended by itself since it was listed.
            Err(ReplayError::Finished(_)) => {}
            Err(error) => return Err(error),
        }
    }
    Ok(Forgotten {
        partitions: log.forget_group(pipeline, by).await?,
        replays: failed,
    })
}

/// A replay's `tables`/`keys` selection. Its `Debug` leaves out the `keys` (row data).
#[derive(Clone, PartialEq)]
pub struct KeyMatcher {
    tables: Vec<String>,
    keys: Vec<Map<String, Json>>,
}

impl fmt::Debug for KeyMatcher {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("KeyMatcher")
            .field("tables", &self.tables)
            .field("keys", &Redacted(self.keys.len()))
            .finish()
    }
}

impl KeyMatcher {
    /// Builds the matcher. Only shape errors are rejected here, as [`ReplayError::KeyColumns`]:
    /// keys with other than exactly one table, an empty key object, key objects with different
    /// column sets. The keys must already be in the form of [`canonical_keys`], which also checks
    /// them against the table's schema when the replay is created: a key in another form matches
    /// nothing.
    pub fn new(tables: &[String], keys: &[Map<String, Json>]) -> Result<Self, ReplayError> {
        if let Some(first) = keys.first() {
            if tables.len() != 1 {
                return Err(ReplayError::KeyColumns(
                    "keys need exactly one table".to_owned(),
                ));
            }
            if first.is_empty() {
                return Err(ReplayError::KeyColumns("a key object is empty".to_owned()));
            }
            let columns: BTreeSet<&String> = first.keys().collect();
            if keys
                .iter()
                .any(|k| k.keys().collect::<BTreeSet<_>>() != columns)
            {
                return Err(ReplayError::KeyColumns(
                    "key objects must all name the same columns".to_owned(),
                ));
            }
        }
        Ok(Self {
            tables: tables.to_vec(),
            keys: keys.to_vec(),
        })
    }

    /// Whether `change` is selected: its `namespace.table` is in `tables` (empty: any) and, with
    /// keys, its key columns (named by its schema, positionally without one) are exactly one key
    /// object's columns with equal values. Values compare as payload v1 renders them: a tagged
    /// `{"t","v"}` value as its `v`, a null as `null`, numbers by their JSON text. A change with
    /// another number of key values than key columns (a truncate has none) matches no key.
    pub fn matches(&self, change: &Change) -> bool {
        if !self.tables.is_empty() {
            let name = format!("{}.{}", change.namespace, change.table);
            if !self.tables.contains(&name) {
                return false;
            }
        }
        if self.keys.is_empty() {
            return true;
        }
        let names = key_column_names(change.schema.as_deref(), change.key.0.len());
        // A truncate has no key values and a short key row has fewer than its key columns:
        // neither is any one key's change.
        if change.key.0.len() != names.len() {
            return false;
        }
        // A value that does not serialize matches nothing, not a `null` key.
        let Ok(values) = change
            .key
            .0
            .iter()
            .map(payload_value)
            .collect::<Result<Vec<Json>, _>>()
        else {
            return false;
        };
        self.keys.iter().any(|object| {
            object.len() == names.len()
                && names
                    .iter()
                    .zip(&values)
                    .all(|(name, value)| object.get(name).is_some_and(|want| json_eq(want, value)))
        })
    }
}

/// The key columns of `schema` in key order.
fn key_columns(schema: &TableSchema) -> Vec<&Column> {
    let mut keyed: Vec<&Column> = schema
        .columns
        .iter()
        .filter(|c| c.key_ordinal.is_some())
        .collect();
    keyed.sort_by_key(|c| c.key_ordinal);
    keyed
}

/// Key column names in key order: from the schema, positional (`"1"`, `"2"`, ...) without one.
fn key_column_names(schema: Option<&TableSchema>, len: usize) -> Vec<String> {
    let mut names = crate::payload::key_names(schema);
    // A schema that names fewer key columns than the change has: fall back to positions for the
    // rest, as payload v1 does.
    for i in names.len()..len {
        names.push(crate::payload::positional_name(i));
    }
    names
}

/// A key value as the matcher compares it: what payload v1 writes for it, without the tag, and
/// plain `null` for a null (whose tagged form, `{"t":"null"}`, has no `v`). The one definition of
/// that form, for the keys of changes and for [`canonical_keys`].
fn payload_value(value: &Value) -> Result<Json, serde_json::Error> {
    match value {
        Value::Null => Ok(Json::Null),
        value => serde_json::to_value(value).map(plain),
    }
}

/// `{"t","v"}` as its `v`; anything else unchanged.
fn plain(value: Json) -> Json {
    match value {
        Json::Object(mut map) if map.contains_key("t") && map.contains_key("v") => {
            map.remove("v").unwrap_or(Json::Null)
        }
        other => other,
    }
}

fn json_eq(a: &Json, b: &Json) -> bool {
    match (a, b) {
        (Json::Number(x), Json::Number(y)) => x.to_string() == y.to_string(),
        _ => a == b,
    }
}

#[cfg(test)]
mod tests {
    use crate::log::Deleted;
    use std::sync::Arc;

    use bytes::Bytes;
    use serde_json::json;

    use super::*;
    use crate::{Op, Origin, Position, Row};

    fn change(key: Value, table: &str) -> Change {
        Change {
            replay: None,
            output_index: 0,
            enriched: None,
            source_id: SourceId::from("pg"),
            namespace: "public".into(),
            table: table.into(),
            op: Op::Insert,
            key: Row(vec![key]),
            before: None,
            after: None,
            changed_cols: None,
            schema_version: 1,
            position: Position::from_bytes(Bytes::from_static(b"\x01")),
            txn: None,
            origin: Origin::Stream,
            message: None,
            schema: Some(Arc::new(TableSchema {
                source_id: SourceId::from("pg"),
                namespace: "public".into(),
                table: table.into(),
                version: 1,
                columns: vec![Column {
                    name: "id".into(),
                    type_name: "int8".into(),
                    nullable: false,
                    key_ordinal: Some(1),
                    source: json!({}),
                }],
                first_position: Position::from_bytes(Bytes::from_static(b"\x01")),
                last_position: Position::from_bytes(Bytes::from_static(b"\x01")),
            })),
            trace: None,
            route: None,
        }
    }

    fn obj(v: Json) -> Map<String, Json> {
        v.as_object().unwrap().clone()
    }

    fn tables(names: &[&str]) -> Vec<String> {
        names.iter().map(|s| (*s).to_owned()).collect()
    }

    #[test]
    fn replay_ids() {
        assert_eq!(ReplayId::of(7, 0x4f2a_9c1e).0, "rp-7-4f2a9c1e");
        assert_eq!(ReplayId::of(7, 0xa).0, "rp-7-0000000a");
        // The bound the names built from an id have to fit: SQL's largest number.
        let longest = ReplayId::of(i64::MAX as u64, u32::MAX);
        assert_eq!(longest.0.len(), 31);
        let ids: BTreeSet<ReplayId> = (0..100).map(|_| ReplayId::generate(7)).collect();
        assert_eq!(ids.len(), 100);
        // Every hex digit varies: none of them is a clock's or a version's.
        for at in 5..13 {
            let digits: BTreeSet<u8> = ids.iter().map(|id| id.0.as_bytes()[at]).collect();
            assert!(digits.len() > 4, "digit {at}: {digits:?}");
        }
    }

    #[test]
    fn replay_group_name() {
        let id = ReplayId("rp-7".into());
        assert_eq!(
            replay_group("orders", &id),
            ConsumerGroup("orders~rp-7".into())
        );
        assert_eq!(replay_scope("orders", &id), "orders~rp-7");
        assert_eq!(id.to_string(), "rp-7");
    }

    #[test]
    fn key_matcher_matches_text_and_number_forms() {
        let t = tables(&["public.orders"]);
        let numeric = KeyMatcher::new(&t, &[obj(json!({"id": 42}))]).unwrap();
        assert!(numeric.matches(&change(Value::Int(42), "orders")));
        assert!(!numeric.matches(&change(Value::Int(43), "orders")));
        assert!(!numeric.matches(&change(Value::Text("42".into()), "orders")));
        let text = KeyMatcher::new(&t, &[obj(json!({"id": "42"}))]).unwrap();
        assert!(text.matches(&change(Value::Text("42".into()), "orders")));
        assert!(!text.matches(&change(Value::Int(42), "orders")));
        assert!(!numeric.matches(&change(Value::Int(42), "other")));
    }

    #[test]
    fn key_matcher_tables_only_and_any_of_many_keys() {
        let all = KeyMatcher::new(&[], &[]).unwrap();
        assert!(all.matches(&change(Value::Int(1), "anything")));
        let t = tables(&["public.orders"]);
        let only = KeyMatcher::new(&t, &[]).unwrap();
        assert!(only.matches(&change(Value::Int(9), "orders")));
        assert!(!only.matches(&change(Value::Int(9), "users")));
        let many = KeyMatcher::new(&t, &[obj(json!({"id": 1})), obj(json!({"id": 2}))]).unwrap();
        assert!(many.matches(&change(Value::Int(2), "orders")));
        assert!(!many.matches(&change(Value::Int(3), "orders")));
    }

    #[test]
    fn key_matcher_rejects_shape_errors_and_mismatched_columns_do_not_match() {
        let t = tables(&["public.orders"]);
        assert!(matches!(
            KeyMatcher::new(&t, &[obj(json!({"id": 1})), obj(json!({"other": 1}))]),
            Err(ReplayError::KeyColumns(_))
        ));
        assert!(matches!(
            KeyMatcher::new(&t, &[obj(json!({}))]),
            Err(ReplayError::KeyColumns(_))
        ));
        assert!(matches!(
            KeyMatcher::new(&[], &[obj(json!({"id": 1}))]),
            Err(ReplayError::KeyColumns(_))
        ));
        assert!(matches!(
            KeyMatcher::new(&tables(&["a.b", "a.c"]), &[obj(json!({"id": 1}))]),
            Err(ReplayError::KeyColumns(_))
        ));
        // At match time a key object naming other columns than the change's key never matches.
        let wrong = KeyMatcher::new(&t, &[obj(json!({"order_id": 42}))]).unwrap();
        assert!(!wrong.matches(&change(Value::Int(42), "orders")));
        let extra = KeyMatcher::new(&t, &[obj(json!({"id": 42, "x": 1}))]).unwrap();
        assert!(!extra.matches(&change(Value::Int(42), "orders")));
        // Without a schema the names are positional.
        let mut bare = change(Value::Int(42), "orders");
        bare.schema = None;
        let positional = KeyMatcher::new(&t, &[obj(json!({"1": 42}))]).unwrap();
        assert!(positional.matches(&bare));
    }

    #[test]
    fn shape_errors_quote_nothing_of_the_keys() {
        let t = tables(&["public.orders"]);
        let typed = obj(json!({"SECRET": "SECRET"}));
        let other = obj(json!({"id": "SECRET"}));
        for refused in [
            KeyMatcher::new(&[], std::slice::from_ref(&typed)),
            KeyMatcher::new(&t, &[typed, other]),
            KeyMatcher::new(&t, &[obj(json!({}))]),
        ] {
            let error = refused.unwrap_err();
            assert!(!format!("{error} {error:?}").contains("SECRET"), "{error}");
        }
    }

    #[test]
    fn a_null_key_value_matches_plain_null() {
        let t = tables(&["public.orders"]);
        let null = KeyMatcher::new(&t, &[obj(json!({"id": null}))]).unwrap();
        assert!(null.matches(&change(Value::Null, "orders")));
        assert!(!null.matches(&change(Value::Int(0), "orders")));
        assert!(!null.matches(&change(Value::Text("null".into()), "orders")));
    }

    #[test]
    fn keys_filter_never_matches_a_truncate() {
        let t = tables(&["public.orders"]);
        let mut truncate = change(Value::Int(42), "orders");
        truncate.op = Op::Truncate;
        truncate.key = Row(Vec::new());
        let keyed = KeyMatcher::new(&t, &[obj(json!({"id": 42}))]).unwrap();
        assert!(!keyed.matches(&truncate));
        assert!(KeyMatcher::new(&t, &[]).unwrap().matches(&truncate));
    }

    #[test]
    fn keys_filter_never_matches_a_key_shorter_than_the_key_columns() {
        let t = tables(&["public.orders"]);
        // A composite key with fewer values than key columns matches nothing, not a prefix.
        let mut short = change(Value::Int(42), "orders");
        let mut schema = (**short.schema.as_ref().unwrap()).clone();
        let mut line = schema.columns[0].clone();
        line.name = "line".into();
        line.key_ordinal = Some(2);
        schema.columns.push(line);
        short.schema = Some(Arc::new(schema));
        let composite = KeyMatcher::new(&t, &[obj(json!({"id": 42, "line": 1}))]).unwrap();
        assert!(!composite.matches(&short));
        short.key = Row(vec![Value::Int(42), Value::Int(1)]);
        assert!(composite.matches(&short));
    }

    #[test]
    fn state_terminal_and_names() {
        assert!(!ReplayState::Pending.is_terminal());
        assert!(!ReplayState::Running.is_terminal());
        assert!(ReplayState::Completed.is_terminal());
        assert!(ReplayState::Cancelled.is_terminal());
        assert!(ReplayState::Failed.is_terminal());
        assert_eq!(
            serde_json::to_string(&ReplayState::Running).unwrap(),
            "\"running\""
        );
    }

    fn spec(ranges: &[(u32, u64, u64)], from_log_start: bool) -> ReplaySpec {
        ReplaySpec {
            pipeline: "orders".into(),
            target: None,
            selection: Selection::Offsets,
            ranges: ranges
                .iter()
                .map(|&(partition, from, to)| ReplayRange {
                    partition,
                    from: Offset(from),
                    to: Offset(to),
                    cursor: None,
                })
                .collect(),
            tables: tables(&["public.orders"]),
            keys: vec![obj(json!({"id": "secret-key"}))],
            rate: None,
            from_log_start,
        }
    }

    fn replay() -> Replay {
        let spec = spec(&[(0, 1, 5), (1, 2, 6)], false);
        Replay {
            id: ReplayId("rp-1".into()),
            pipeline: spec.pipeline,
            target: None,
            namespace: SourceId::from("pg"),
            selection: spec.selection,
            ranges: spec.ranges,
            tables: spec.tables,
            keys: Ok(spec.keys),
            rate: None,
            state: ReplayState::Running,
            epoch: 5,
            counters: ReplayCounters::default(),
            counted: false,
            undelivered: vec![],
            waiting: None,
            failure: None,
            created_by: None,
            created_at: 0,
            updated_at: 0,
            finished_at: None,
        }
    }

    /// `keys` are row data: no `Debug` output, which a log line or a panic may print, has them.
    #[test]
    fn debug_output_leaves_out_the_keys() {
        let spec = spec(&[(0, 0, 1)], false);
        let matcher = KeyMatcher::new(&spec.tables, &spec.keys).unwrap();
        for text in [
            format!("{spec:?}"),
            format!("{:?}", replay()),
            format!("{matcher:?}"),
        ] {
            assert!(!text.contains("secret-key"), "{text}");
            assert!(text.contains("keys: <1 redacted>"), "{text}");
        }
    }

    #[test]
    fn validate_refuses_bad_shapes() {
        spec(&[(0, 0, 1), (1, 3, 3)], false).validate().unwrap();
        assert!(matches!(
            spec(&[], false).validate(),
            Err(ReplayError::Empty { .. })
        ));
        assert!(matches!(
            spec(&[(0, 2, 1)], false).validate(),
            Err(ReplayError::BadRange { partition: 0 })
        ));
        assert!(matches!(
            spec(&[(3, 0, 1), (3, 1, 2)], false).validate(),
            Err(ReplayError::BadRange { partition: 3 })
        ));
        let mut keys_without_a_table = spec(&[(0, 0, 1)], false);
        keys_without_a_table.tables.clear();
        assert!(matches!(
            keys_without_a_table.validate(),
            Err(ReplayError::KeyColumns(_))
        ));
    }

    #[test]
    fn place_lists_every_trimmed_range_or_clamps() {
        let bounds = |_: u32| Ok((Offset(4), Offset(10)));
        let ranges = [(0, 0, 6), (1, 4, 10), (2, 3, 4)];
        match spec(&ranges, false).place(bounds) {
            Err(ReplayError::RangeTrimmed { partitions }) => assert_eq!(
                partitions,
                [(0, Offset(0), Offset(4)), (2, Offset(3), Offset(4))]
            ),
            other => panic!("expected RangeTrimmed, got {other:?}"),
        }
        let placed = spec(&ranges, true).place(bounds).unwrap();
        let got: Vec<_> = placed
            .iter()
            .map(|r| (r.partition, r.from.0, r.to.0))
            .collect();
        assert_eq!(got, [(0, 4, 6), (1, 4, 10)]);
        assert!(matches!(
            spec(&[(2, 3, 4)], true).place(bounds),
            Err(ReplayError::Empty { .. })
        ));
        assert!(matches!(
            spec(&[(1, 4, 11)], true).place(bounds),
            Err(ReplayError::BadRange { partition: 1 })
        ));
    }

    #[test]
    fn checks_name_the_reason_in_order() {
        let mut r = replay();
        r.check_finish(5, ReplayState::Completed, None).unwrap();
        let boom = ReplayFailure::Fatal("boom".into());
        r.check_finish(5, ReplayState::Failed, Some(&boom)).unwrap();
        let mismatched = [
            r.check_finish(5, ReplayState::Completed, Some(&boom)),
            r.check_finish(5, ReplayState::Failed, None),
        ]
        .map(|refused| refused.unwrap_err().to_string());
        assert_eq!(
            mismatched,
            [
                "replay rp-1: finishing completed takes no failure",
                "replay rp-1: finishing failed needs a failure"
            ]
        );
        r.check_running(6).unwrap();
        r.check_open(None).unwrap();
        assert!(matches!(
            r.check_open(Some(4)),
            Err(ReplayError::Fenced {
                epoch: 4,
                current: 5,
                ..
            })
        ));
        for to in [
            ReplayState::Pending,
            ReplayState::Running,
            ReplayState::Cancelled,
        ] {
            assert!(matches!(
                r.check_finish(5, to, None),
                Err(ReplayError::InvalidTransition { .. })
            ));
        }
        r.state = ReplayState::Pending;
        r.check_open(Some(5)).unwrap();
        assert!(matches!(
            r.check_running(5),
            Err(ReplayError::InvalidTransition {
                from: ReplayState::Pending,
                ..
            })
        ));
        r.state = ReplayState::Failed;
        assert!(matches!(
            r.check_open(Some(4)),
            Err(ReplayError::Finished(ReplayState::Failed))
        ));
    }

    #[test]
    fn failures_round_trip_through_their_columns() {
        for failure in [
            ReplayFailure::Rejected {
                partition: 3,
                offset: Offset(9),
                reason: "too large".into(),
            },
            ReplayFailure::HoldExceeded {
                limit: LimitKind::Bytes,
            },
            ReplayFailure::Fatal("boom".into()),
        ] {
            let (error, partition, offset) = failure.to_columns();
            assert_eq!(
                ReplayFailure::from_columns(error, partition, offset),
                failure
            );
        }
        for state in ["pending", "running", "completed", "cancelled", "failed"] {
            assert_eq!(ReplayState::parse(state).unwrap().as_str(), state);
        }
    }

    /// 2026-01-02T03:04:05.000006Z
    const T: i64 = 1_767_323_045_000_006;

    #[test]
    fn range_trimmed_message_is_exact() {
        let trimmed = ReplayError::RangeTrimmed {
            partitions: vec![(0, Offset(1), Offset(4)), (2, Offset(3), Offset(9))],
        };
        assert_eq!(
            trimmed.to_string(),
            "partition 0: offset 1 was trimmed; the log starts at 4; \
             partition 2: offset 3 was trimmed; the log starts at 9; \
             pass --from-log-start to replay what is left"
        );
    }

    /// What the rest is, whatever ended the replay: everything it was not seen to deliver, up to the
    /// ends of its ranges, not only what is known to be lost.
    #[test]
    fn the_next_step_covers_all_that_was_not_delivered() {
        let range = |partition, from, to, cursor: Option<u64>| ReplayRange {
            partition,
            from: Offset(from),
            to: Offset(to),
            cursor: cursor.map(Offset),
        };
        let lost = |partition, from, to| Undelivered {
            partition,
            from: Offset(from),
            to: Offset(to),
            changes: 1,
        };
        let mut r = replay();
        r.failure = None;
        r.ranges = vec![
            // Lost before the cursor, and the rest was never read.
            range(0, 0, 100, Some(40)),
            range(1, 0, 50, Some(20)),
            // At its end, with one change lost, and at its end with none.
            range(2, 5, 9, Some(9)),
            range(3, 0, 7, Some(7)),
            // Never begun.
            range(4, 3, 8, None),
        ];
        r.undelivered = vec![lost(0, 30, 35), lost(0, 38, 40), lost(2, 6, 7)];
        let ranges = "partition 0 offsets 30..100, partition 1 offsets 20..50, partition 2 offsets \
                      6..9, partition 4 offsets 3..8.";
        for state in [ReplayState::Cancelled, ReplayState::Failed] {
            r.state = state;
            let told = r.next_step().unwrap();
            assert_eq!(
                told,
                format!(
                    "to send the rest, start a new replay with the same target, tables, keys and \
                     rate of: {ranges} Fix the cause first: a change that the target refused for \
                     good fails the new replay too. Changes in these ranges that did arrive are \
                     sent twice. Start soon: this replay no longer keeps the entries, and once the \
                     log has deleted them they cannot be replayed"
                )
            );
        }
        // Only what was lost: it got to the end of every range.
        r.state = ReplayState::Completed;
        let told = r.next_step().unwrap();
        assert!(
            told.contains(
                "of: partition 0 offsets 30..35, partition 0 offsets 38..40, partition 2 offsets 6..7."
            ),
            "{told}"
        );
        let one_each = "A replay takes one range per partition: start one for each range of the \
                        same partition.";
        assert!(told.contains(one_each), "{told}");
        r.undelivered.remove(0);
        let told = r.next_step().unwrap();
        assert!(!told.contains("one range per partition"), "{told}");
        for state in [ReplayState::Pending, ReplayState::Running] {
            r.state = state;
            assert_eq!(r.next_step(), None);
        }
        // Under the other guarantees, from the cursors.
        r.undelivered = Vec::new();
        r.state = ReplayState::Cancelled;
        let told = r.next_step().unwrap();
        let ranges =
            "partition 0 offsets 40..100, partition 1 offsets 20..50, partition 4 offsets 3..8.";
        assert!(told.contains(ranges), "{told}");
        assert!(!told.contains("cause"), "{told}");
        r.failure = Some(ReplayFailure::Fatal("x".into()));
        assert!(r.next_step().unwrap().contains("Fix the cause first"));
        r.state = ReplayState::Completed;
        assert_eq!(r.next_step(), None);
    }

    #[test]
    fn time_trimmed_and_empty_messages_are_exact() {
        let oldest = |start, append_us| OldestRetained {
            start: Offset(start),
            append_us,
            deleted: Deleted::default(),
        };
        let mut partitions = vec![(0, oldest(4, Some(T))), (3, oldest(9, None))];
        let trimmed = ReplayError::TimeTrimmed {
            since: 0,
            partitions: partitions.clone(),
        };
        assert_eq!(
            trimmed.to_string(),
            "entries appended since 1970-01-01T00:00:00.000000Z may already be deleted; \
             partition 0: the log starts at 4 and the oldest retained entry was appended at \
             2026-01-02T03:04:05.000006Z; \
             partition 3: the log starts at 9 and nothing is retained; \
             pass --from-log-start to replay what is left"
        );
        // Known in one partition is known.
        partitions[1].1.deleted.newest_us = Some(0);
        let trimmed = ReplayError::TimeTrimmed {
            since: 0,
            partitions,
        };
        assert_eq!(
            trimmed.to_string(),
            "entries appended since 1970-01-01T00:00:00.000000Z were deleted; \
             partition 0 (possibly): the log starts at 4 and the oldest retained entry was \
             appended at 2026-01-02T03:04:05.000006Z; \
             partition 3: the log starts at 9 and nothing is retained; \
             pass --from-log-start to replay what is left"
        );
        let empty = |oldest_append_us| ReplayError::Empty { oldest_append_us }.to_string();
        assert_eq!(
            empty(Some(T)),
            "nothing in the log matches; the oldest retained entry was appended at \
             2026-01-02T03:04:05.000006Z"
        );
        assert_eq!(empty(None), "nothing in the log matches");
        // Times a calendar cannot show do not panic.
        for at in [i64::MIN, -1, i64::MAX] {
            assert!(empty(Some(at)).ends_with("microseconds since the Unix epoch"));
        }
    }

    #[test]
    fn selection_is_exactly_one_of_time_and_offsets() {
        let range = RequestedRange {
            partition: 0,
            from: Offset(0),
            to: None,
        };
        let request = |since, until, ranges: &[RequestedRange]| ReplayRequest {
            since,
            until,
            ranges: ranges.to_vec(),
            from_log_start: false,
        };
        let time = |since, until| Ok(Selection::Time { since, until });
        let refused = "bad replay selection: ";
        let cases = [
            (request(Some(5), Some(9), &[]), time(5, 9)),
            (request(Some(5), None, &[]), time(5, 100)),
            (request(Some(5), Some(500), &[]), time(5, 500)),
            (request(None, None, &[range]), Ok(Selection::Offsets)),
            (
                request(None, None, &[]),
                Err("give a time range or offset ranges"),
            ),
            (
                request(Some(5), None, &[range]),
                Err("give a time range or offset ranges, not both"),
            ),
            (
                request(None, Some(5), &[range]),
                Err("give a time range or offset ranges, not both"),
            ),
            (request(None, Some(5), &[]), Err("until needs since")),
            (
                request(Some(5), Some(5), &[]),
                Err("until must be after since"),
            ),
            (
                request(Some(5), Some(4), &[]),
                Err("until must be after since"),
            ),
            (
                request(Some(100), None, &[]),
                Err("until must be after since"),
            ),
        ];
        for (request, want) in cases {
            let got = request.selection(100).map_err(|e| e.to_string());
            assert_eq!(
                got,
                want.map_err(|e| format!("{refused}{e}")),
                "{request:?}"
            );
        }
    }
}
