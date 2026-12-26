//! Turning what an operator asked for into offset ranges.
//!
//! **The edges of a time range.** A range is chosen by append time, a batch at a time: from the
//! first batch appended at or after `since`, up to but not including the first one appended at or
//! after `until`. Concurrent appends can record times slightly out of offset order
//! ([`LogStore::first_offset_at`]), so near an edge:
//!
//! - at `since`, a batch appended just before it can be included; none appended at or after it is
//!   left out;
//! - at `until`, a batch appended just before it is left out if a batch at a lower offset has a
//!   time at or after `until`. To be sure of everything up to a moment, ask for a slightly later
//!   `until`;
//! - a range is refused when the newest append time ever trimmed from the partition
//!   ([`Deleted::newest_us`](crate::log::Deleted::newest_us)) is at or after `since`. As it is the
//!   maximum, a trimmed batch with a time later than its neighbours' refuses a `since` up to its
//!   own time, and none goes unnoticed;
//! - for a time at which trims left no record, the first retained batch decides
//!   ([`LogStore::oldest`]). There, an unrecorded batch that overlapped it can go unnoticed when
//!   `since` falls between their two times. An earlier `since` is refused.

use std::collections::BTreeSet;

use super::{ReplayError, ReplayRange, Selection};
use crate::log::{LogStore, Offset};

/// What a replay should cover, before it is resolved: a time range or offset ranges, not both.
/// Times are microseconds since the Unix epoch.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ReplayRequest {
    pub since: Option<i64>,
    /// Exclusive; `None` is the time the replay is created. Only with `since`.
    pub until: Option<i64>,
    /// Offset ranges, one per partition; empty when a time range is asked for.
    pub ranges: Vec<RequestedRange>,
    /// Replay what is left of a trimmed range instead of refusing it.
    pub from_log_start: bool,
}

/// The offsets `[from, to)` asked for in one partition.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RequestedRange {
    pub partition: u32,
    pub from: Offset,
    /// `None`: the partition's end when the request is resolved.
    pub to: Option<Offset>,
}

impl ReplayRequest {
    /// The selection to store in the replay's spec, with `until` defaulting to `now_us`.
    /// [`ReplayError::BadSelection`] unless the request has exactly one of a time range and offset
    /// ranges, and `until` is after `since`.
    pub fn selection(&self, now_us: i64) -> Result<Selection, ReplayError> {
        let time = self.since.is_some() || self.until.is_some();
        match (time, self.ranges.is_empty()) {
            (true, false) => Err(ReplayError::BadSelection(
                "give a time range or offset ranges, not both",
            )),
            (false, true) => Err(ReplayError::BadSelection(
                "give a time range or offset ranges",
            )),
            (false, false) => Ok(Selection::Offsets),
            (true, true) => {
                let since = self
                    .since
                    .ok_or(ReplayError::BadSelection("until needs since"))?;
                let until = self.until.unwrap_or(now_us);
                if until <= since {
                    return Err(ReplayError::BadSelection("until must be after since"));
                }
                Ok(Selection::Time { since, until })
            }
        }
    }
}

/// The ranges `request` selects in `log` (the view of the pipeline's source) at `now_us`, in
/// partition order for a time range and in the given order otherwise. Ranges with nothing in them
/// are dropped; when none is left the error is [`ReplayError::Empty`]. No range passes its
/// partition's end as read here, even with an `until` in the future, so a replay never chases live
/// data.
///
/// A time range whose entries were or may be deleted is [`ReplayError::TimeTrimmed`], naming every
/// such partition ([`OldestRetained::may_miss_since`](crate::log::OldestRetained::may_miss_since)).
/// The module docs tell what the edges of a time range include.
///
/// A given `from` below the log start is returned as it is:
/// [`ReplayStore::create`](super::ReplayStore::create) refuses it under its locks. A caller that
/// does not create the replay (a dry run) must pass the ranges to [`check_retained`].
///
/// With `from_log_start` neither is an error: every `from` is raised to the log start.
/// `create` does so again, as a trim can come in between.
pub async fn resolve(
    log: &dyn LogStore,
    request: &ReplayRequest,
    now_us: i64,
) -> Result<Vec<ReplayRange>, ReplayError> {
    match request.selection(now_us)? {
        Selection::Time { since, until } => {
            resolve_time(log, since, until, request.from_log_start).await
        }
        Selection::Offsets => resolve_offsets(log, &request.ranges, request.from_log_start).await,
    }
}

async fn resolve_time(
    log: &dyn LogStore,
    since: i64,
    until: i64,
    from_log_start: bool,
) -> Result<Vec<ReplayRange>, ReplayError> {
    let mut ranges = Vec::new();
    let mut trimmed = Vec::new();
    let mut oldest_append_us = None;
    for partition in 0..log.partitions() {
        // In this order a trim between the two reads shows as a start above `from`.
        let from = log.first_offset_at(partition, since).await?;
        let oldest = log.oldest(partition).await?;
        let to = log.first_offset_at(partition, until).await?;
        oldest_append_us = earlier(oldest_append_us, oldest.append_us);
        let missing = from < oldest.start || oldest.may_miss_since(since);
        // Before an empty range is dropped: all of it may be what was deleted.
        if missing && !from_log_start {
            trimmed.push((partition, oldest));
            continue;
        }
        ranges.extend(range(partition, from.max(oldest.start), to));
    }
    if !trimmed.is_empty() {
        return Err(ReplayError::TimeTrimmed {
            since,
            partitions: trimmed,
        });
    }
    if ranges.is_empty() {
        return Err(ReplayError::Empty { oldest_append_us });
    }
    Ok(ranges)
}

async fn resolve_offsets(
    log: &dyn LogStore,
    requested: &[RequestedRange],
    from_log_start: bool,
) -> Result<Vec<ReplayRange>, ReplayError> {
    let mut ranges = Vec::new();
    let mut seen = BTreeSet::new();
    for asked in requested {
        let partition = asked.partition;
        if partition >= log.partitions() {
            return Err(ReplayError::NoSuchPartition(partition));
        }
        let end = log.end(partition).await?;
        let to = asked.to.unwrap_or(end);
        if !seen.insert(partition) || asked.from > to || to > end {
            return Err(ReplayError::BadRange { partition });
        }
        let mut from = asked.from;
        if from_log_start {
            from = from.max(log.oldest(partition).await?.start);
        }
        ranges.extend(range(partition, from, to));
    }
    if ranges.is_empty() {
        let mut oldest_append_us = None;
        for partition in seen {
            oldest_append_us = earlier(oldest_append_us, log.oldest(partition).await?.append_us);
        }
        return Err(ReplayError::Empty { oldest_append_us });
    }
    Ok(ranges)
}

/// `[from, to)` of `partition`, unless it is empty.
fn range(partition: u32, from: Offset, to: Offset) -> Option<ReplayRange> {
    (from < to).then_some(ReplayRange {
        partition,
        from,
        to,
        cursor: None,
    })
}

/// The earlier of two times, either of which may be missing.
fn earlier(a: Option<i64>, b: Option<i64>) -> Option<i64> {
    a.into_iter().chain(b).min()
}

/// Whether `ranges` are still retained: [`ReplayError::RangeTrimmed`], naming every range whose
/// `from` is below its log start, as [`ReplayStore::create`](super::ReplayStore::create) without
/// `from_log_start` would refuse them now. For a dry run only: a trim can follow, so creating a
/// replay relies on `create`'s own check.
pub async fn check_retained(log: &dyn LogStore, ranges: &[ReplayRange]) -> Result<(), ReplayError> {
    let mut partitions = Vec::new();
    for range in ranges {
        let start = log.oldest(range.partition).await?.start;
        if range.from < start {
            partitions.push((range.partition, range.from, start));
        }
    }
    if partitions.is_empty() {
        Ok(())
    } else {
        Err(ReplayError::RangeTrimmed { partitions })
    }
}
