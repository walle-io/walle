use std::collections::{HashMap, HashSet};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use tokio::sync::{Mutex, Notify};
use walle_core::log::{
    ConsumerGroup, ConsumerLease, LogEntry, LogError, LogStore, Offset, OffsetRange,
    ReplayWarnings, WriterLease,
};
use walle_core::{Change, Position};

/// In-memory `LogStore` for tests. Not durable.
pub struct MemoryLog {
    partitions: u32,
    state: Mutex<State>,
    wakeups: Vec<Notify>,
    replay_warnings: ReplayWarnings,
}

#[derive(Default)]
struct State {
    data: Vec<Vec<Change>>,
    epochs: HashMap<String, u64>,
    commits: HashMap<(ConsumerGroup, u32), Offset>,
    consumer_epochs: HashMap<(ConsumerGroup, u32), u64>,
    positions: HashMap<(String, u32), Dedupe>,
}

/// Per `(writer, partition)`: the last appended position and the idempotency keys appended at it.
type Dedupe = (Position, HashSet<[u8; 16]>);

impl MemoryLog {
    /// # Panics
    /// If `partitions` is 0.
    pub fn new(partitions: u32) -> Self {
        assert!(partitions > 0, "a log needs at least one partition");
        Self {
            partitions,
            state: Mutex::new(State {
                data: vec![Vec::new(); partitions as usize],
                ..State::default()
            }),
            wakeups: (0..partitions).map(|_| Notify::new()).collect(),
            replay_warnings: ReplayWarnings::default(),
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
        let start = Offset(state.data[p].len() as u64);
        let (kept, Some(last)) = (replay.kept, replay.state) else {
            return Ok(OffsetRange { start, end: start });
        };
        state
            .positions
            .insert((lease.writer.clone(), partition), last);
        let log = &mut state.data[p];
        log.extend(kept);
        let end = Offset(log.len() as u64);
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
        if from.0 > log.len() as u64 {
            return Err(LogError::OffsetOutOfRange {
                partition,
                offset: from.0,
            });
        }
        Ok(log
            .iter()
            .enumerate()
            .skip(from.0 as usize)
            .take(max)
            .map(|(i, change)| LogEntry {
                offset: Offset(i as u64),
                change: change.clone(),
            })
            .collect())
    }

    async fn end(&self, partition: u32) -> Result<Offset, LogError> {
        let p = self.check(partition)?;
        Ok(Offset(self.state.lock().await.data[p].len() as u64))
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
                if self.state.lock().await.data[p].len() as u64 > after.0 {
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
        if next.0 > state.data[p].len() as u64 {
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
