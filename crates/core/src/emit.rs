//! Handing changes from a source to the durable log.

use std::collections::BTreeMap;
use std::sync::Arc;

use async_trait::async_trait;

use crate::Change;
use crate::log::{LogError, LogStore, WriterLease};
use crate::partition_for;

#[async_trait]
pub trait Emitter: Send + Sync {
    /// Returns only after every change in `batch` is durable. Sources may ack their
    /// position after `Ok`.
    async fn emit(&self, batch: Vec<Change>) -> Result<(), LogError>;
}

/// Emits into a `LogStore`, routing each change by `partition_for(group_key)`.
///
/// Not atomic across partitions: on error some partitions may already hold their part of the
/// batch. The caller must not ack and will re-emit the same batch under the same lease; replay
/// dedupe in `LogStore::append` then skips the parts already appended, so no duplicates reach
/// the log. Each partition still receives at most one append per `emit`, so one writer's appends
/// to a partition stay sequential as long as `emit` calls are.
pub struct LogEmitter {
    log: Arc<dyn LogStore>,
    lease: WriterLease,
}

impl LogEmitter {
    pub fn new(log: Arc<dyn LogStore>, lease: WriterLease) -> Self {
        Self { log, lease }
    }
}

#[async_trait]
impl Emitter for LogEmitter {
    async fn emit(&self, batch: Vec<Change>) -> Result<(), LogError> {
        let partitions = self.log.partitions();
        let mut groups: BTreeMap<u32, Vec<Change>> = BTreeMap::new();
        for change in batch {
            groups
                .entry(partition_for(&change.group_key(), partitions))
                .or_default()
                .push(change);
        }
        futures::future::try_join_all(
            groups
                .into_iter()
                .map(|(partition, changes)| self.log.append(&self.lease, partition, changes)),
        )
        .await?;
        Ok(())
    }
}
