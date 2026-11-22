//! The durable internal log between readers/backfillers and workers.

use async_trait::async_trait;
use serde::{Deserialize, Serialize};

use crate::Change;

/// Position of a change within one log partition. Contiguous, starting at 0.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct Offset(pub u64);

/// Half-open offset range `[start, end)`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct OffsetRange {
    pub start: Offset,
    pub end: Offset,
}

/// Proof of write ownership. `writer` names a fencing domain, e.g. `"reader:<source_id>"` or
/// `"backfill:<backfill_id>"`, so a source's reader and its backfillers fence independently.
///
/// Appends whose `epoch` is lower than the highest seen for `writer` (in any partition) are
/// rejected, fencing a stale writer after failover. Equal epochs are accepted, so whoever grants
/// leases must issue a strictly increasing epoch per grant.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WriterLease {
    pub writer: String,
    pub epoch: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ConsumerGroup(pub String);

#[derive(Debug, Clone, PartialEq)]
pub struct LogEntry {
    pub offset: Offset,
    pub change: Change,
}

#[derive(Debug, thiserror::Error)]
pub enum LogError {
    #[error("writer {writer} fenced: epoch {epoch} < {current}")]
    Fenced {
        writer: String,
        epoch: u64,
        current: u64,
    },
    #[error("partition {0} out of range")]
    NoSuchPartition(u32),
    #[error("offset {offset} unavailable in partition {partition}")]
    OffsetOutOfRange { partition: u32, offset: u64 },
    #[error(transparent)]
    Backend(Box<dyn std::error::Error + Send + Sync>),
}

#[async_trait]
pub trait LogStore: Send + Sync {
    fn partitions(&self) -> u32;

    /// Durable when it returns `Ok`. Atomic: all of `batch` or nothing.
    /// An empty batch writes nothing and returns `[next, next)`.
    async fn append(
        &self,
        lease: &WriterLease,
        partition: u32,
        batch: Vec<Change>,
    ) -> Result<OffsetRange, LogError>;

    /// Up to `max` entries starting at `from`. `from == end` → empty; `from > end` → `OffsetOutOfRange`.
    async fn read(
        &self,
        partition: u32,
        from: Offset,
        max: usize,
    ) -> Result<Vec<LogEntry>, LogError>;

    /// Record that `group` has processed everything before `next` in `partition`.
    async fn commit(
        &self,
        group: &ConsumerGroup,
        partition: u32,
        next: Offset,
    ) -> Result<(), LogError>;

    async fn committed(
        &self,
        group: &ConsumerGroup,
        partition: u32,
    ) -> Result<Option<Offset>, LogError>;
}
