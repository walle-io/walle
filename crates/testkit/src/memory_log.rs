use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::net::{IpAddr, Ipv4Addr};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use tokio::sync::{Mutex, MutexGuard, Notify};
use walle_core::audit::{AuditEvent, AuditResult};
use walle_core::log::{
    ConsumerGroup, ConsumerLease, Floor, LogEntry, LogError, LogStore, Offset, OffsetRange,
    ReplayWarnings, WriterLease,
};
use walle_core::parking::OwnerFence;
use walle_core::retention::{
    BatchSpan, Discard, DiscardKind, FORGET_GROUP_ACTION, FloorRaise, ForgetBy, GroupUsage,
    LogRetention, LogUsage, PartitionUsage, Trimmed,
};
use walle_core::{Change, Position};

/// In-memory `LogStore` and `LogRetention` for tests. Not durable. Batches are kept as appended,
/// with the length of their JSON encoding as their bytes (what `PgLog` stores), so retention
/// trims whole batches like a SQL backend.
pub struct MemoryLog {
    partitions: u32,
    state: Mutex<State>,
    wakeups: Vec<Notify>,
    replay_warnings: ReplayWarnings,
}

#[derive(Default)]
struct State {
    data: Vec<Partition>,
    epochs: HashMap<String, u64>,
    commits: HashMap<(ConsumerGroup, u32), Offset>,
    consumer_epochs: HashMap<(ConsumerGroup, u32), u64>,
    floors: HashMap<(ConsumerGroup, u32), Floor>,
    positions: HashMap<(String, u32), Dedupe>,
    /// Orphaned group → first seen.
    orphans: BTreeMap<String, i64>,
    /// `(seq, discard)`, in sequence order.
    discards: Vec<(i64, Discard)>,
    /// What `forget_group` audited.
    audit: Vec<AuditEvent>,
}

/// Holds a [`MemoryLog`]'s consumer epochs after a passed fence check (see
/// [`MemoryLog::hold_fence`]).
pub(crate) struct FenceGuard<'a>(#[allow(dead_code)] MutexGuard<'a, State>);

/// One partition's retained batches, gap-free from `start` to `end`.
#[derive(Clone, Default)]
struct Partition {
    /// The log start: the first retained offset.
    start: u64,
    /// The head: the next offset to write.
    end: u64,
    batches: VecDeque<Batch>,
}

#[derive(Clone)]
struct Batch {
    start: u64,
    changes: Vec<Change>,
    bytes: u64,
    created_at: i64,
}

impl Batch {
    fn end(&self) -> u64 {
        self.start + self.changes.len() as u64
    }

    fn span(&self) -> BatchSpan {
        BatchSpan {
            start: Offset(self.start),
            end: Offset(self.end()),
            bytes: self.bytes,
            created_at: self.created_at,
        }
    }
}

impl Partition {
    /// The index of the batch containing `offset`, or of the first one after it.
    fn batch_at(&self, offset: u64) -> usize {
        self.batches.partition_point(|b| b.end() <= offset)
    }

    /// Entries, bytes and age of the backlog from `from`: whole batches from the one containing
    /// it (or the first retained one after it).
    fn backlog(&self, from: u64) -> (u64, u64, Option<i64>) {
        let first = self.batch_at(from);
        let bytes = self.batches.range(first..).map(|b| b.bytes).sum();
        let oldest = self.batches.get(first).map(|b| b.created_at);
        (self.end.saturating_sub(from), bytes, oldest)
    }
}

/// Per `(writer, partition)`: the last appended position and the idempotency keys appended at it.
type Dedupe = (Position, HashSet<[u8; 16]>);

/// The store's clock: unix microseconds.
fn now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_micros()).unwrap_or(i64::MAX))
}

impl MemoryLog {
    /// # Panics
    /// If `partitions` is 0.
    pub fn new(partitions: u32) -> Self {
        assert!(partitions > 0, "a log needs at least one partition");
        Self {
            partitions,
            state: Mutex::new(State {
                data: vec![Partition::default(); partitions as usize],
                ..State::default()
            }),
            wakeups: (0..partitions).map(|_| Notify::new()).collect(),
            replay_warnings: ReplayWarnings::default(),
        }
    }

    /// Delete the whole batches of `partition` that end at or before `to` and move the log start
    /// past them, ignoring what consumer groups still need. For tests of a trim retention should
    /// never make.
    #[doc(hidden)]
    pub async fn test_trim_unchecked(&self, partition: u32, to: Offset) {
        let mut state = self.state.lock().await;
        let log = &mut state.data[partition as usize];
        while let Some(first) = log.batches.front()
            && first.end() <= to.0
        {
            log.start = first.end();
            log.batches.pop_front();
        }
    }

    /// The audit rows `forget_group` wrote, oldest first.
    pub async fn audit_rows(&self) -> Vec<AuditEvent> {
        self.state.lock().await.audit.clone()
    }

    /// Check `fence` against the consumer epochs this log recorded, holding them until the
    /// returned guard drops, so no commit, join or claim records a newer epoch meanwhile: a
    /// store that writes while holding the guard writes atomically with the check (what
    /// `MemoryParking::fenced_by` does). `Err(current)` when the recorded epoch is above
    /// `fence.epoch`.
    pub(crate) async fn hold_fence(&self, fence: &OwnerFence) -> Result<FenceGuard<'_>, u64> {
        let state = self.state.lock().await;
        match state.fenced(fence) {
            Some(current) => Err(current),
            None => Ok(FenceGuard(state)),
        }
    }

    fn check(&self, partition: u32) -> Result<usize, LogError> {
        if partition < self.partitions {
            Ok(partition as usize)
        } else {
            Err(LogError::NoSuchPartition(partition))
        }
    }
}

impl State {
    /// The epoch recorded for `fence`'s `(group, partition)` when it is above `fence.epoch`
    /// (an owner-fenced write must not apply); `None` when there is none or it is not above.
    fn fenced(&self, fence: &OwnerFence) -> Option<u64> {
        self.consumer_epochs
            .get(&(fence.group.clone(), fence.partition))
            .copied()
            .filter(|current| *current > fence.epoch)
    }

    /// `max(committed, floor)` of `group` in `partition`.
    fn needs(&self, group: &ConsumerGroup, partition: u32, committed: Offset) -> Offset {
        let key = (group.clone(), partition);
        committed.max(self.floors.get(&key).map_or(Offset(0), |f| f.offset))
    }

    fn record(&mut self, discard: Discard) -> Discard {
        let seq = self.discards.last().map_or(1, |(seq, _)| seq + 1);
        let discard = Discard {
            at: now(),
            ..discard
        };
        self.discards.push((seq, discard.clone()));
        discard
    }
}

/// Changes an append skipped as replayed: how many, and the position of the first.
struct Skipped {
    count: usize,
    first: Position,
}

/// What [`skip_replayed`] made of a batch.
struct Replay {
    /// The changes to append.
    kept: Vec<Change>,
    /// The dedupe state to store after appending them; `None` when nothing is kept.
    state: Option<Dedupe>,
    /// `None` when nothing was skipped.
    skipped: Option<Skipped>,
}

/// The changes of `batch` not already appended according to `last` (see `LogStore::append`),
/// with the dedupe state after appending them and what was skipped.
fn skip_replayed(last: Option<&Dedupe>, batch: Vec<Change>) -> Replay {
    let mut state = last.cloned();
    let mut kept = Vec::new();
    let mut skipped: Option<Skipped> = None;
    for change in batch {
        let key = change.idempotency_key();
        let replayed = match &mut state {
            Some((position, _)) if change.position < *position => true,
            Some((position, keys)) if change.position == *position => !keys.insert(key),
            _ => {
                state = Some((change.position.clone(), HashSet::from([key])));
                false
            }
        };
        if replayed {
            match &mut skipped {
                Some(s) => s.count += 1,
                None => {
                    skipped = Some(Skipped {
                        count: 1,
                        first: change.position.clone(),
                    })
                }
            }
            continue;
        }
        kept.push(change);
    }
    Replay {
        state: state.filter(|_| !kept.is_empty()),
        kept,
        skipped,
    }
}

#[async_trait]
impl LogStore for MemoryLog {
    fn partitions(&self) -> u32 {
        self.partitions
    }

    async fn append(
        &self,
        lease: &WriterLease,
        partition: u32,
        batch: Vec<Change>,
    ) -> Result<OffsetRange, LogError> {
        let p = self.check(partition)?;
        let mut state = self.state.lock().await;
        let current = state.epochs.get(&lease.writer).copied().unwrap_or(0);
        if lease.epoch < current {
            return Err(LogError::Fenced {
                writer: lease.writer.clone(),
                epoch: lease.epoch,
                current,
            });
        }
        state.epochs.insert(lease.writer.clone(), lease.epoch);
        let stored = state.positions.get(&(lease.writer.clone(), partition));
        let stored_position = stored.map(|(position, _)| position.clone());
        let replay = skip_replayed(stored, batch);
        if let Some(skipped) = &replay.skipped
            && self
                .replay_warnings
                .should_warn(&lease.writer, partition, Instant::now())
        {
            tracing::warn!(
                writer = %lease.writer,
                partition,
                skipped = skipped.count,
                stored_position = %stored_position.map_or("none".into(), |p| p.to_string()),
                first_skipped = %skipped.first,
                "append skipped changes at or below the writer's stored position as replayed"
            );
        }
        let start = Offset(state.data[p].end);
        let (kept, Some(last)) = (replay.kept, replay.state) else {
            return Ok(OffsetRange { start, end: start });
        };
        state
            .positions
            .insert((lease.writer.clone(), partition), last);
        let bytes = serde_json::to_vec(&kept).map_or(0, |encoded| encoded.len() as u64);
        let log = &mut state.data[p];
        log.batches.push_back(Batch {
            start: log.end,
            bytes,
            created_at: now(),
            changes: kept,
        });
        log.end += log.batches.back().map_or(0, |b| b.changes.len() as u64);
        let end = Offset(log.end);
        drop(state);
        self.wakeups[p].notify_waiters();
        Ok(OffsetRange { start, end })
    }

    async fn read(
        &self,
        partition: u32,
        from: Offset,
        max: usize,
    ) -> Result<Vec<LogEntry>, LogError> {
        let p = self.check(partition)?;
        let state = self.state.lock().await;
        let log = &state.data[p];
        if from.0 > log.end {
            return Err(LogError::OffsetOutOfRange {
                partition,
                offset: from.0,
            });
        }
        if max == 0 || from.0 == log.end {
            return Ok(Vec::new());
        }
        if from.0 < log.start {
            return Err(LogError::Truncated {
                partition,
                offset: from.0,
                start: log.start,
            });
        }
        Ok(log
            .batches
            .range(log.batch_at(from.0)..)
            .flat_map(|b| b.changes.iter().zip(b.start..))
            .filter(|(_, at)| *at >= from.0)
            .take(max)
            .map(|(change, at)| LogEntry {
                offset: Offset(at),
                change: change.clone(),
            })
            .collect())
    }

    async fn end(&self, partition: u32) -> Result<Offset, LogError> {
        let p = self.check(partition)?;
        Ok(Offset(self.state.lock().await.data[p].end))
    }

    async fn wait_for(
        &self,
        partition: u32,
        after: Offset,
        timeout: Duration,
    ) -> Result<bool, LogError> {
        let p = self.check(partition)?;
        let wait = async {
            loop {
                // Register before checking so an append between check and await is not missed.
                let notified = self.wakeups[p].notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                if self.state.lock().await.data[p].end > after.0 {
                    return;
                }
                notified.await;
            }
        };
        Ok(tokio::time::timeout(timeout, wait).await.is_ok())
    }

    async fn commit(
        &self,
        group: &ConsumerGroup,
        lease: &ConsumerLease,
        partition: u32,
        next: Offset,
    ) -> Result<(), LogError> {
        let p = self.check(partition)?;
        let mut state = self.state.lock().await;
        let key = (group.clone(), partition);
        let current = state.consumer_epochs.get(&key).copied().unwrap_or(0);
        if lease.epoch < current {
            return Err(LogError::ConsumerFenced {
                group: group.0.clone(),
                partition,
                member: lease.member.clone(),
                epoch: lease.epoch,
                current,
            });
        }
        if let Some(committed) = state.commits.get(&key)
            && next < *committed
        {
            return Err(LogError::CommitRegression {
                group: group.0.clone(),
                partition,
                committed: committed.0,
                next: next.0,
            });
        }
        if next.0 > state.data[p].end {
            return Err(LogError::OffsetOutOfRange {
                partition,
                offset: next.0,
            });
        }
        state.consumer_epochs.insert(key.clone(), lease.epoch);
        state.commits.insert(key, next);
        Ok(())
    }

    async fn committed(
        &self,
        group: &ConsumerGroup,
        partition: u32,
    ) -> Result<Option<Offset>, LogError> {
        self.check(partition)?;
        Ok(self
            .state
            .lock()
            .await
            .commits
            .get(&(group.clone(), partition))
            .copied())
    }

    async fn join(
        &self,
        group: &ConsumerGroup,
        lease: &ConsumerLease,
        partition: u32,
    ) -> Result<Offset, LogError> {
        let p = self.check(partition)?;
        let mut state = self.state.lock().await;
        let key = (group.clone(), partition);
        let current = state.consumer_epochs.get(&key).copied().unwrap_or(0);
        if lease.epoch < current {
            return Err(LogError::ConsumerFenced {
                group: group.0.clone(),
                partition,
                member: lease.member.clone(),
                epoch: lease.epoch,
                current,
            });
        }
        if let Some(committed) = state.commits.get(&key) {
            return Ok(*committed);
        }
        let start = Offset(state.data[p].start);
        state.consumer_epochs.insert(key.clone(), lease.epoch);
        state.commits.insert(key, start);
        Ok(start)
    }

    async fn claim(
        &self,
        group: &ConsumerGroup,
        lease: &ConsumerLease,
        partition: u32,
    ) -> Result<Offset, LogError> {
        let p = self.check(partition)?;
        let mut state = self.state.lock().await;
        let key = (group.clone(), partition);
        let current = state.consumer_epochs.get(&key).copied().unwrap_or(0);
        if lease.epoch < current {
            return Err(LogError::ConsumerFenced {
                group: group.0.clone(),
                partition,
                member: lease.member.clone(),
                epoch: lease.epoch,
                current,
            });
        }
        state.consumer_epochs.insert(key.clone(), lease.epoch);
        let start = Offset(state.data[p].start);
        Ok(*state.commits.entry(key).or_insert(start))
    }

    async fn floor(
        &self,
        group: &ConsumerGroup,
        partition: u32,
    ) -> Result<Option<Floor>, LogError> {
        self.check(partition)?;
        Ok(self
            .state
            .lock()
            .await
            .floors
            .get(&(group.clone(), partition))
            .copied())
    }
}

#[async_trait]
impl LogRetention for MemoryLog {
    async fn usage(&self) -> Result<LogUsage, LogError> {
        let state = self.state.lock().await;
        let partitions = state
            .data
            .iter()
            .zip(0..)
            .map(|(log, partition)| PartitionUsage {
                partition,
                start: Offset(log.start),
                end: Offset(log.end),
                bytes: log.batches.iter().map(|b| b.bytes).sum(),
                oldest: log.batches.front().map(|b| b.created_at),
            })
            .collect();
        let mut groups: Vec<GroupUsage> = state
            .commits
            .iter()
            .map(|((group, partition), committed)| {
                let floor = state
                    .floors
                    .get(&(group.clone(), *partition))
                    .map(|f| f.offset);
                let from = state.needs(group, *partition, *committed);
                let (entries, bytes, oldest) = state.data[*partition as usize].backlog(from.0);
                GroupUsage {
                    group: group.0.clone(),
                    partition: *partition,
                    committed: *committed,
                    floor,
                    entries,
                    bytes,
                    oldest,
                }
            })
            .collect();
        groups.sort_by(|a, b| (&a.group, a.partition).cmp(&(&b.group, b.partition)));
        Ok(LogUsage {
            now: now(),
            partitions,
            groups,
        })
    }

    async fn trim(
        &self,
        partition: u32,
        keep: Duration,
        max_batches: u32,
    ) -> Result<Option<Trimmed>, LogError> {
        let p = self.check(partition)?;
        let mut state = self.state.lock().await;
        let start = state.data[p].start;
        let needed = state
            .commits
            .iter()
            .filter(|((_, at), _)| *at == partition)
            .map(|((group, _), committed)| state.needs(group, partition, *committed).0)
            .min()
            .unwrap_or(start);
        let cutoff = now().saturating_sub(i64::try_from(keep.as_micros()).unwrap_or(i64::MAX));
        let log = &mut state.data[p];
        let mut trimmed = Trimmed {
            partition,
            batches: 0,
            entries: 0,
            bytes: 0,
            start: Offset(start),
        };
        while trimmed.batches < u64::from(max_batches)
            && let Some(first) = log.batches.front()
            && first.end() <= needed
            && (keep.is_zero() || first.created_at <= cutoff)
        {
            let batch = log.batches.pop_front().expect("front exists");
            trimmed.batches += 1;
            trimmed.entries += batch.changes.len() as u64;
            trimmed.bytes += batch.bytes;
            trimmed.start = Offset(batch.end());
        }
        log.start = trimmed.start.0;
        Ok(Some(trimmed))
    }

    async fn oldest_batches(
        &self,
        partition: u32,
        from: Offset,
        limit: u32,
    ) -> Result<Vec<BatchSpan>, LogError> {
        let p = self.check(partition)?;
        let state = self.state.lock().await;
        let log = &state.data[p];
        Ok(log
            .batches
            .range(log.batch_at(from.0)..)
            .take(limit as usize)
            .map(Batch::span)
            .collect())
    }

    async fn raise_floors(
        &self,
        group: &str,
        raises: &[FloorRaise],
    ) -> Result<Option<Vec<Discard>>, LogError> {
        for raise in raises {
            self.check(raise.partition)?;
        }
        let mut state = self.state.lock().await;
        let g = ConsumerGroup(group.to_owned());
        let mut written = Vec::new();
        for raise in raises {
            let key = (g.clone(), raise.partition);
            let old = state.floors.get(&key).map(|f| f.offset);
            if old.is_some_and(|old| old >= raise.to) {
                continue;
            }
            let committed = state.commits.get(&key).copied().unwrap_or(Offset(0));
            let from = committed.max(old.unwrap_or(Offset(0)));
            state.floors.insert(
                key,
                Floor {
                    offset: raise.to,
                    reason: raise.reason,
                },
            );
            if raise.to > from {
                written.push(state.record(Discard {
                    pipeline: group.to_owned(),
                    partition: raise.partition,
                    from,
                    to: raise.to,
                    entries: raise.to.0 - from.0,
                    kind: DiscardKind::FloorRaised,
                    reason: raise.reason,
                    at: 0,
                }));
            }
        }
        Ok(Some(written))
    }

    async fn record_skip(
        &self,
        discard: &Discard,
        fence: Option<&OwnerFence>,
    ) -> Result<(), LogError> {
        self.check(discard.partition)?;
        let mut state = self.state.lock().await;
        if let Some(fence) = fence
            && let Some(current) = state.fenced(fence)
        {
            return Err(LogError::ConsumerFenced {
                group: fence.group.0.clone(),
                partition: fence.partition,
                member: String::new(),
                epoch: fence.epoch,
                current,
            });
        }
        state.record(discard.clone());
        Ok(())
    }

    async fn discards(
        &self,
        pipeline: &str,
        after_seq: Option<i64>,
        limit: u32,
    ) -> Result<Vec<(i64, Discard)>, LogError> {
        Ok(self
            .state
            .lock()
            .await
            .discards
            .iter()
            .filter(|(seq, d)| d.pipeline == pipeline && after_seq.is_none_or(|after| *seq > after))
            .take(limit as usize)
            .cloned()
            .collect())
    }

    async fn forget_group(&self, group: &str, by: ForgetBy) -> Result<u32, LogError> {
        let mut state = self.state.lock().await;
        let held: Vec<(u32, Offset)> = state
            .commits
            .iter()
            .filter(|((g, _), _)| g.0 == group)
            .map(|((_, partition), committed)| (*partition, *committed))
            .collect();
        let g = ConsumerGroup(group.to_owned());
        let (mut entries, mut bytes) = (0, 0);
        for (partition, committed) in &held {
            let from = state.needs(&g, *partition, *committed);
            let (e, b, _) = state.data[*partition as usize].backlog(from.0);
            entries += e;
            bytes += b;
        }
        state.commits.retain(|(g, _), _| g.0 != group);
        state.consumer_epochs.retain(|(g, _), _| g.0 != group);
        state.floors.retain(|(g, _), _| g.0 != group);
        state.orphans.remove(group);
        if held.is_empty() && by == ForgetBy::Grace {
            return Ok(0);
        }
        let at = now();
        let id = state.audit.len() as i64 + 1;
        state.audit.push(AuditEvent {
            id,
            at,
            finished_at: Some(at),
            actor: by.actor().to_owned(),
            actor_kind: by.actor_kind().to_owned(),
            action: FORGET_GROUP_ACTION.to_owned(),
            resource: format!("pipeline:{group}"),
            request_id: uuid::Uuid::now_v7().to_string(),
            source_addr: IpAddr::V4(Ipv4Addr::LOCALHOST),
            params: serde_json::json!({ "entries": entries, "bytes": bytes }),
            result: AuditResult::Ok,
            status: None,
            detail: None,
        });
        Ok(held.len() as u32)
    }

    async fn mark_orphans(
        &self,
        orphans: &BTreeSet<String>,
        configured: &BTreeSet<String>,
    ) -> Result<Vec<(String, i64)>, LogError> {
        let mut state = self.state.lock().await;
        let at = now();
        for orphan in orphans {
            state.orphans.entry(orphan.clone()).or_insert(at);
        }
        state.orphans.retain(|group, _| !configured.contains(group));
        Ok(orphans
            .iter()
            .filter_map(|o| state.orphans.get(o).map(|seen| (o.clone(), *seen)))
            .collect())
    }

    async fn vacuum(&self) -> Result<bool, LogError> {
        Ok(true)
    }

    async fn orphans(&self) -> Result<Vec<(String, i64)>, LogError> {
        let state = self.state.lock().await;
        Ok(state
            .orphans
            .iter()
            .map(|(g, at)| (g.clone(), *at))
            .collect())
    }

    async fn discarded_entries(&self, pipeline: &str) -> Result<u64, LogError> {
        let state = self.state.lock().await;
        Ok(state
            .discards
            .iter()
            .filter(|(_, d)| d.pipeline == pipeline && d.kind == DiscardKind::Skipped)
            .map(|(_, d)| d.entries)
            .sum())
    }

    async fn physical_bytes(&self) -> Result<u64, LogError> {
        let state = self.state.lock().await;
        Ok(state
            .data
            .iter()
            .flat_map(|log| log.batches.iter())
            .map(|b| b.bytes)
            .sum())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::change;

    /// A change at `(lsn, 0)` of table `table`: same position, distinct idempotency key per table.
    fn at(lsn: u64, table: &str) -> Change {
        Change {
            table: table.into(),
            ..change("s", lsn, 1)
        }
    }

    #[test]
    fn skip_replayed_reports_what_it_skipped() {
        let stored: Dedupe = (
            Position::postgres(5, 0),
            HashSet::from([at(5, "a").idempotency_key()]),
        );
        let batch = vec![at(3, "a"), at(5, "a"), at(5, "b"), at(7, "a"), at(7, "a")];
        let replay = skip_replayed(Some(&stored), batch);
        let kept: Vec<_> = replay.kept.iter().map(|c| c.table.clone()).collect();
        assert_eq!(kept, vec!["b", "a"]);
        let skipped = replay.skipped.expect("skipped some");
        assert_eq!(skipped.count, 3);
        assert_eq!(skipped.first, Position::postgres(3, 0));
        assert_eq!(replay.state.expect("state").0, Position::postgres(7, 0));

        // Nothing skipped: nothing to warn about.
        let fresh = skip_replayed(Some(&stored), vec![at(9, "a")]);
        assert!(fresh.skipped.is_none());
        assert_eq!(fresh.kept.len(), 1);
        // Everything skipped: nothing to append or store.
        let replay = skip_replayed(Some(&stored), vec![at(1, "a")]);
        assert!(replay.kept.is_empty() && replay.state.is_none());
        assert_eq!(replay.skipped.expect("skipped").count, 1);
    }
}
