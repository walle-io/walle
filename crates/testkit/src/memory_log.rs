use std::collections::HashMap;

use async_trait::async_trait;
use tokio::sync::Mutex;
use walle_core::Change;
use walle_core::log::{
    ConsumerGroup, LogEntry, LogError, LogStore, Offset, OffsetRange, WriterLease,
};

/// In-memory `LogStore` for tests. Not durable.
pub struct MemoryLog {
    partitions: u32,
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    data: Vec<Vec<Change>>,
    epochs: HashMap<String, u64>,
    commits: HashMap<(ConsumerGroup, u32), Offset>,
}

impl MemoryLog {
    pub fn new(partitions: u32) -> Self {
        Self {
            partitions,
            state: Mutex::new(State {
                data: vec![Vec::new(); partitions as usize],
                ..State::default()
            }),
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
        Ok(OffsetRange {
            start,
            end: Offset(log.len() as u64),
        })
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

    async fn commit(
        &self,
        group: &ConsumerGroup,
        partition: u32,
        next: Offset,
    ) -> Result<(), LogError> {
        self.check(partition)?;
        self.state
            .lock()
            .await
            .commits
            .insert((group.clone(), partition), next);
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
