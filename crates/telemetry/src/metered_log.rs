//! A [`LogStore`] wrapper that times appends and commits.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use opentelemetry::KeyValue;
use tracing::Instrument as _;
use walle_core::Change;
use walle_core::log::{
    ConsumerGroup, ConsumerLease, Floor, LogEntry, LogError, LogStore, Offset, OffsetRange,
    OldestRetained, WriterLease,
};

use crate::LogMetrics;

/// Appended ranges awaiting their first read, per partition, at most this many; the oldest are
/// dropped beyond it (a log nobody reads in this process must not grow without bound).
const PENDING_VISIBLE: usize = 4096;

/// Appended ranges of one partition awaiting their first read, as `(end offset, return time)`
/// kept sorted by end offset, so the front is the minimum. Concurrent appends to a partition
/// commit in offset order but can return, and reach [`Pending::push`], in another order.
#[derive(Default)]
struct Pending(VecDeque<(u64, Instant)>);

impl Pending {
    fn push(&mut self, end: u64, at: Instant) {
        if self.0.len() >= PENDING_VISIBLE {
            self.0.pop_front();
        }
        // Almost always the newest: scan from the back.
        let index = self
            .0
            .iter()
            .rposition(|(e, _)| *e <= end)
            .map_or(0, |i| i + 1);
        self.0.insert(index, (end, at));
    }

    /// Removes every entry with end offset at most `visible`, returning their return times.
    fn pop_visible(&mut self, visible: u64) -> Vec<Instant> {
        let mut popped = Vec::new();
        while let Some(&(end, at)) = self.0.front() {
            if end > visible {
                break;
            }
            self.0.pop_front();
            popped.push(at);
        }
        popped
    }
}

/// Wraps a [`LogStore`], normally one source's namespace view: `append` and `commit` are timed
/// (`outcome` `ok`/`error`) and appended changes counted; `read` records
/// `walle.log.visible.latency` for appends made through this wrapper; every other method
/// delegates untouched. Every instrument it records carries the `namespace` attribute (the
/// source id, decision N12).
///
/// The visible latency is stamped when the inner append returns, so it can be a little short
/// (the commit happened earlier). The other way round, a read can return the range before the
/// stamp: `PgLog` wakes waiters in this process directly at commit, just before its append
/// returns, and a woken worker's read may win that race. Such a range is not yet pending, so its
/// sample is recorded at the next read past it instead (or, if none, never), which overstates it.
pub struct MeteredLog {
    inner: Arc<dyn LogStore>,
    metrics: LogMetrics,
    /// Per partition: the end offset (exclusive) and return time of appends not yet read.
    pending: Vec<Mutex<Pending>>,
    ok: [KeyValue; 2],
    error: [KeyValue; 2],
    /// `namespace` alone, for the instruments without an outcome.
    namespace: [KeyValue; 1],
}

impl MeteredLog {
    /// Meters `view`, the view of `namespace`.
    pub fn new(view: Arc<dyn LogStore>, namespace: &str, metrics: LogMetrics) -> Self {
        let pending = (0..view.partitions()).map(|_| Mutex::default()).collect();
        let namespace = KeyValue::new("namespace", namespace.to_owned());
        Self {
            inner: view,
            metrics,
            pending,
            ok: [KeyValue::new("outcome", "ok"), namespace.clone()],
            error: [KeyValue::new("outcome", "error"), namespace.clone()],
            namespace: [namespace],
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

    async fn identity(
        &self,
        group: &walle_core::log::ConsumerGroup,
    ) -> Result<walle_core::log::LogIdentity, walle_core::log::LogError> {
        self.inner.identity(group).await
    }

    async fn shared_end(&self, partition: u32) -> Result<Offset, LogError> {
        self.inner.shared_end(partition).await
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
        // Stamped first, before any recording, to keep the visible latency honest.
        let returned = Instant::now();
        self.metrics
            .append_duration
            .record(started.elapsed().as_secs_f64(), self.attributes(&result));
        if let Ok(range) = &result {
            // Replayed changes the log skipped are not in the range.
            let appended = range.end.0.saturating_sub(range.start.0);
            if appended > 0 {
                self.metrics.append_changes.add(appended, &self.namespace);
                if let Some(pending) = self.pending.get(partition as usize) {
                    let mut pending = pending.lock().unwrap_or_else(|e| e.into_inner());
                    pending.push(range.end.0, returned);
                }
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
        let entries = self.inner.read(partition, from, max).await?;
        if let (Some(last), Some(pending)) = (entries.last(), self.pending.get(partition as usize))
        {
            let seen = Instant::now();
            let visible = last.offset.0 + 1;
            let popped = pending
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .pop_visible(visible);
            for appended in popped {
                self.metrics.visible_latency.record(
                    seen.saturating_duration_since(appended).as_secs_f64(),
                    &self.namespace,
                );
            }
        }
        Ok(entries)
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

    async fn join(
        &self,
        group: &ConsumerGroup,
        lease: &ConsumerLease,
        partition: u32,
    ) -> Result<Offset, LogError> {
        self.inner.join(group, lease, partition).await
    }

    async fn claim(
        &self,
        group: &ConsumerGroup,
        lease: &ConsumerLease,
        partition: u32,
    ) -> Result<Offset, LogError> {
        self.inner.claim(group, lease, partition).await
    }

    async fn join_at(
        &self,
        group: &ConsumerGroup,
        lease: &ConsumerLease,
        partition: u32,
        at: Offset,
    ) -> Result<Offset, LogError> {
        self.inner.join_at(group, lease, partition, at).await
    }

    async fn claim_existing(
        &self,
        group: &ConsumerGroup,
        lease: &ConsumerLease,
        partition: u32,
    ) -> Result<Option<Offset>, LogError> {
        self.inner.claim_existing(group, lease, partition).await
    }

    async fn commit_existing(
        &self,
        group: &ConsumerGroup,
        lease: &ConsumerLease,
        partition: u32,
        next: Offset,
    ) -> Result<(), LogError> {
        let started = Instant::now();
        let result = self
            .inner
            .commit_existing(group, lease, partition, next)
            .await;
        self.metrics
            .commit_duration
            .record(started.elapsed().as_secs_f64(), self.attributes(&result));
        result
    }

    async fn first_offset_at(&self, partition: u32, at_us: i64) -> Result<Offset, LogError> {
        self.inner.first_offset_at(partition, at_us).await
    }

    async fn oldest(&self, partition: u32) -> Result<OldestRetained, LogError> {
        self.inner.oldest(partition).await
    }

    async fn floor(
        &self,
        group: &ConsumerGroup,
        partition: u32,
    ) -> Result<Option<Floor>, LogError> {
        self.inner.floor(group, partition).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn out_of_order_pushes_pop_by_end_offset() {
        let now = Instant::now();
        let mut pending = Pending::default();
        pending.push(20, now);
        pending.push(10, now);
        assert_eq!(pending.pop_visible(10).len(), 1);
        assert_eq!(pending.pop_visible(10).len(), 0);
        assert_eq!(pending.pop_visible(20).len(), 1);
    }

    #[test]
    fn one_read_pops_every_visible_append() {
        let now = Instant::now();
        let mut pending = Pending::default();
        for end in [3, 6, 9, 12] {
            pending.push(end, now);
        }
        assert_eq!(pending.pop_visible(9).len(), 3);
        assert_eq!(pending.pop_visible(100).len(), 1);
    }

    #[test]
    fn cap_evicts_the_oldest() {
        let now = Instant::now();
        let mut pending = Pending::default();
        for end in 1..=(PENDING_VISIBLE as u64 + 5) {
            pending.push(end, now);
        }
        assert_eq!(pending.0.len(), PENDING_VISIBLE);
        assert_eq!(pending.0.front().unwrap().0, 6);
    }
}
