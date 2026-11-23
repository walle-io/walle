//! Worker: reads the durable log per partition and delivers it to a sink, preserving per-key
//! order with at-least-once semantics.
//!
//! One sequential loop per partition. A batch is read from the committed offset, delivered, and
//! the offset advances only past the prefix the sink acknowledged, so anything after the first
//! failure is redelivered. A worker configured with a source delivers only that source's changes
//! and commits past the others' (partitions are shared by all sources).

use std::sync::Arc;
use std::time::Duration;

use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;
use walle_core::SourceId;
use walle_core::log::{ConsumerGroup, ConsumerLease, LogError, LogStore, Offset};
use walle_core::sink::{ErrorClass, Sink};

/// How long an idle partition waits for new data before checking for shutdown again.
const IDLE_WAIT: Duration = Duration::from_secs(1);

/// Exponential backoff between retries of a failing partition: `initial`, doubling up to `max`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RetryPolicy {
    pub initial: Duration,
    pub max: Duration,
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self {
            initial: Duration::from_millis(100),
            max: Duration::from_secs(30),
        }
    }
}

#[derive(Debug, Clone)]
pub struct WorkerConfig {
    pub group: ConsumerGroup,
    pub lease: ConsumerLease,
    /// Static assignment (spike): the partitions this worker consumes.
    pub partitions: Vec<u32>,
    pub max_batch: usize,
    pub retry: RetryPolicy,
    /// Deliver only changes of this source. Other sources' changes in the same partitions are
    /// skipped (never delivered) and committed past. `None` delivers every change.
    pub source: Option<SourceId>,
}

impl WorkerConfig {
    pub const DEFAULT_MAX_BATCH: usize = 500;

    /// All of `partitions`, every source, default batch size and retry policy.
    pub fn new(group: ConsumerGroup, lease: ConsumerLease, partitions: Vec<u32>) -> Self {
        Self {
            group,
            lease,
            partitions,
            max_batch: Self::DEFAULT_MAX_BATCH,
            retry: RetryPolicy::default(),
            source: None,
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum WorkerError {
    /// The sink reported a non-retryable error for the message at `offset`, or returned an
    /// outcome whose length differs from its batch (then `offset` is the batch's first).
    #[error("fatal sink error on partition {partition} at offset {offset}: {message}")]
    Fatal {
        partition: u32,
        offset: u64,
        message: String,
    },
    /// A log error that retrying cannot fix, notably `ConsumerFenced` (another worker owns the
    /// partition now).
    #[error(transparent)]
    Log(#[from] LogError),
}

pub struct Worker {
    log: Arc<dyn LogStore>,
    sink: Arc<dyn Sink>,
    config: WorkerConfig,
}

impl Worker {
    pub fn new(log: Arc<dyn LogStore>, sink: Arc<dyn Sink>, config: WorkerConfig) -> Self {
        Self { log, sink, config }
    }

    /// One task per partition. A partition that hits a fatal sink error or a non-retryable log
    /// error (e.g. fenced) stops the whole worker: the remaining partitions are cancelled and
    /// that first error is returned once they have stopped. Otherwise returns `Ok` after
    /// `shutdown` fires.
    pub async fn run(&self, shutdown: CancellationToken) -> Result<(), WorkerError> {
        let shutdown = shutdown.child_token();
        let mut tasks = JoinSet::new();
        for &partition in &self.config.partitions {
            let partition_worker = PartitionWorker {
                log: Arc::clone(&self.log),
                sink: Arc::clone(&self.sink),
                config: self.config.clone(),
                partition,
                shutdown: shutdown.clone(),
            };
            tasks.spawn(partition_worker.run());
        }

        let mut first_error = None;
        while let Some(joined) = tasks.join_next().await {
            match joined {
                Ok(Ok(())) => {}
                Ok(Err(e)) => {
                    tracing::error!(error = %e, "partition stopped");
                    shutdown.cancel();
                    first_error.get_or_insert(e);
                }
                Err(join) => {
                    // Nothing aborts these tasks, so a failed join is a panic: propagate it.
                    std::panic::resume_unwind(join.into_panic());
                }
            }
        }
        first_error.map_or(Ok(()), Err)
    }
}

struct PartitionWorker {
    log: Arc<dyn LogStore>,
    sink: Arc<dyn Sink>,
    config: WorkerConfig,
    partition: u32,
    shutdown: CancellationToken,
}

impl PartitionWorker {
    async fn run(self) -> Result<(), WorkerError> {
        let p = self.partition;
        let policy = self.config.retry;
        let mut delay = policy.initial;
        let Some(mut from) = self.load_committed(&mut delay).await? else {
            return Ok(());
        };

        while !self.shutdown.is_cancelled() {
            let entries = match self.log.read(p, from, self.config.max_batch).await {
                Ok(entries) => entries,
                Err(LogError::Backend(e)) => {
                    tracing::warn!(partition = p, error = %e, "log read failed, retrying");
                    self.backoff(&mut delay, policy).await;
                    continue;
                }
                Err(e) => return Err(e.into()),
            };

            if entries.is_empty() {
                // Data is available iff `end > from`, so wait with `after = from`.
                let waited = tokio::select! {
                    () = self.shutdown.cancelled() => break,
                    waited = self.log.wait_for(p, from, IDLE_WAIT) => waited,
                };
                match waited {
                    Ok(_) => {}
                    Err(LogError::Backend(e)) => {
                        tracing::warn!(partition = p, error = %e, "log wait failed, retrying");
                        self.backoff(&mut delay, policy).await;
                    }
                    Err(e) => return Err(e.into()),
                }
                continue;
            }

            // Offset just past this read, and the wanted changes with their offsets.
            let read_end = entries.last().map_or(from, |e| Offset(e.offset.0 + 1));
            let (offsets, batch): (Vec<Offset>, Vec<_>) = entries
                .iter()
                .filter(|e| self.wanted(&e.change))
                .map(|e| (e.offset, e.change.clone()))
                .unzip();
            let outcome = if batch.is_empty() {
                Vec::new()
            } else {
                self.sink.deliver(&batch).await
            };
            if outcome.len() != batch.len() {
                // A broken sink: which changes it delivered is unknown, so nothing is committed.
                return Err(WorkerError::Fatal {
                    partition: p,
                    offset: from.0,
                    message: format!(
                        "sink {} returned {} results for {} changes",
                        self.sink.kind(),
                        outcome.len(),
                        batch.len()
                    ),
                });
            }
            // Everything before the first failure was delivered; anything after it is redelivered
            // (the sink contract treats it as undelivered), which keeps per-key order. Skipped
            // changes of other sources before the failure are committed past with the rest.
            let delivered = outcome
                .iter()
                .position(Result::is_err)
                .unwrap_or(batch.len());
            let next = offsets.get(delivered).copied().unwrap_or(read_end);

            if next > from {
                match self
                    .log
                    .commit(&self.config.group, &self.config.lease, p, next)
                    .await
                {
                    Ok(()) => {
                        from = next;
                        delay = policy.initial;
                    }
                    Err(LogError::Backend(e)) => {
                        // The commit may or may not have landed: resume from what the log says.
                        tracing::warn!(partition = p, error = %e, "commit failed, retrying");
                        self.backoff(&mut delay, policy).await;
                        match self.load_committed(&mut delay).await? {
                            Some(committed) => from = committed,
                            None => break,
                        }
                        continue;
                    }
                    Err(e) => return Err(e.into()),
                }
            }

            if let Some(Err(err)) = outcome.get(delivered) {
                match err.class {
                    ErrorClass::Fatal => {
                        return Err(WorkerError::Fatal {
                            partition: p,
                            offset: from.0,
                            message: err.message.clone(),
                        });
                    }
                    ErrorClass::Retryable => {
                        tracing::warn!(partition = p, offset = from.0, error = %err, "retryable sink error");
                        self.backoff(&mut delay, policy).await;
                    }
                }
            }
        }
        Ok(())
    }

    /// Whether `change` is for this worker's source.
    fn wanted(&self, change: &walle_core::Change) -> bool {
        self.config
            .source
            .as_ref()
            .is_none_or(|source| *source == change.source_id)
    }

    /// The committed offset (0 if none), retrying backend errors with backoff. `None` if shutdown
    /// fired first.
    async fn load_committed(&self, delay: &mut Duration) -> Result<Option<Offset>, WorkerError> {
        let p = self.partition;
        loop {
            if self.shutdown.is_cancelled() {
                return Ok(None);
            }
            match self.log.committed(&self.config.group, p).await {
                Ok(committed) => return Ok(Some(committed.unwrap_or(Offset(0)))),
                Err(LogError::Backend(e)) => {
                    tracing::warn!(partition = p, error = %e, "reading committed offset failed, retrying");
                    self.backoff(delay, self.config.retry).await;
                }
                Err(e) => return Err(e.into()),
            }
        }
    }

    /// Sleep `delay` (cut short by shutdown), then double it up to the policy maximum.
    async fn backoff(&self, delay: &mut Duration, policy: RetryPolicy) {
        tokio::select! {
            () = self.shutdown.cancelled() => {}
            () = tokio::time::sleep(*delay) => {}
        }
        *delay = (*delay * 2).min(policy.max);
    }
}
