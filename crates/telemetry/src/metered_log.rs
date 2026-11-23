//! A [`LogStore`] wrapper that times appends and commits.

use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use opentelemetry::KeyValue;
use tracing::Instrument as _;
use walle_core::Change;
use walle_core::log::{
    ConsumerGroup, ConsumerLease, LogEntry, LogError, LogStore, Offset, OffsetRange, WriterLease,
};

use crate::LogMetrics;

/// Wraps a [`LogStore`]: `append` and `commit` are timed (`outcome` `ok`/`error`) and appended
/// changes counted; every other method delegates untouched.
pub struct MeteredLog {
    inner: Arc<dyn LogStore>,
    metrics: LogMetrics,
    ok: [KeyValue; 1],
    error: [KeyValue; 1],
}

impl MeteredLog {
    pub fn new(inner: Arc<dyn LogStore>, metrics: LogMetrics) -> Self {
        Self {
            inner,
            metrics,
            ok: [KeyValue::new("outcome", "ok")],
            error: [KeyValue::new("outcome", "error")],
        }
    }

    fn attributes<T, E>(&self, result: &Result<T, E>) -> &[KeyValue] {
        if result.is_ok() {
            &self.ok
        } else {
            &self.error
        }
    }
}

#[async_trait]
impl LogStore for MeteredLog {
    fn partitions(&self) -> u32 {
        self.inner.partitions()
    }

    async fn append(
        &self,
        lease: &WriterLease,
        partition: u32,
        batch: Vec<Change>,
    ) -> Result<OffsetRange, LogError> {
        let span = tracing::info_span!("log.append", partition, changes = batch.len());
        let started = Instant::now();
        let result = self
            .inner
            .append(lease, partition, batch)
            .instrument(span)
            .await;
        self.metrics
            .append_duration
            .record(started.elapsed().as_secs_f64(), self.attributes(&result));
        if let Ok(range) = &result {
            // Replayed changes the log skipped are not in the range.
            let appended = range.end.0.saturating_sub(range.start.0);
            if appended > 0 {
                self.metrics.append_changes.add(appended, &[]);
            }
        }
        result
    }

    async fn read(
        &self,
        partition: u32,
        from: Offset,
        max: usize,
    ) -> Result<Vec<LogEntry>, LogError> {
        self.inner.read(partition, from, max).await
    }

    async fn end(&self, partition: u32) -> Result<Offset, LogError> {
        self.inner.end(partition).await
    }

    async fn wait_for(
        &self,
        partition: u32,
        after: Offset,
        timeout: Duration,
    ) -> Result<bool, LogError> {
        self.inner.wait_for(partition, after, timeout).await
    }

    async fn commit(
        &self,
        group: &ConsumerGroup,
        lease: &ConsumerLease,
        partition: u32,
        next: Offset,
    ) -> Result<(), LogError> {
        let started = Instant::now();
        let result = self.inner.commit(group, lease, partition, next).await;
        self.metrics
            .commit_duration
            .record(started.elapsed().as_secs_f64(), self.attributes(&result));
        result
    }

    async fn committed(
        &self,
        group: &ConsumerGroup,
        partition: u32,
    ) -> Result<Option<Offset>, LogError> {
        self.inner.committed(group, partition).await
    }
}
