use std::collections::HashMap;
use std::time::Duration;

use async_trait::async_trait;
use tokio::sync::{Mutex, Notify};
use walle_core::Change;
use walle_core::log::{
    ConsumerGroup, ConsumerLease, LogEntry, LogError, LogStore, Offset, OffsetRange, WriterLease,
};

/// In-memory `LogStore` for tests. Not durable.
pub struct MemoryLog {
    partitions: u32,
    state: Mutex<State>,
    wakeups: Vec<Notify>,
}

#[derive(Default)]
struct State {
    data: Vec<Vec<Change>>,
    epochs: HashMap<String, u64>,
    commits: HashMap<(ConsumerGroup, u32), Offset>,
    consumer_epochs: HashMap<(ConsumerGroup, u32), u64>,
}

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
        let log = &mut state.data[p];
        let start = Offset(log.len() as u64);
        log.extend(batch);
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
