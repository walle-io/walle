//! A worker is ready once every partition has read its start offset from the log.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use tokio_util::sync::CancellationToken;
use walle_core::Change;
use walle_core::health::ReadyFlag;
use walle_core::log::{
    ConsumerGroup, ConsumerLease, Floor, LogEntry, LogError, LogStore, Offset, OffsetRange,
    OldestRetained, WriterLease,
};
use walle_core::sink::{BatchOutcome, Sink};
use walle_testkit::{MemoryLog, MemoryParking, MemorySchemaRegistry};
use walle_worker::{Worker, WorkerConfig};

const PARTITIONS: u32 = 4;

struct NullSink;

#[async_trait]
impl Sink for NullSink {
    fn kind(&self) -> &'static str {
        "null"
    }

    async fn deliver(&self, batch: &[Change]) -> BatchOutcome {
        batch.iter().map(|_| Ok(())).collect()
    }
}

/// Delegates to `inner`, but `committed` fails with a backend error until `released` is set.
struct GatedLog {
    inner: MemoryLog,
    released: AtomicBool,
}

#[async_trait]
impl LogStore for GatedLog {
    fn partitions(&self) -> u32 {
        self.inner.partitions()
    }

    async fn identity(
        &self,
        group: &walle_core::log::ConsumerGroup,
    ) -> Result<walle_core::log::LogIdentity, walle_core::log::LogError> {
        self.inner.identity(group).await
    }

    async fn shared_end(
        &self,
        partition: u32,
    ) -> Result<walle_core::log::Offset, walle_core::log::LogError> {
        self.inner.shared_end(partition).await
    }

    async fn append(
        &self,
        lease: &WriterLease,
        partition: u32,
        batch: Vec<Change>,
    ) -> Result<OffsetRange, LogError> {
        self.inner.append(lease, partition, batch).await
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
        self.inner.commit(group, lease, partition, next).await
    }

    async fn committed(
        &self,
        group: &ConsumerGroup,
        partition: u32,
    ) -> Result<Option<Offset>, LogError> {
        if self.released.load(Ordering::SeqCst) {
            self.inner.committed(group, partition).await
        } else {
            Err(LogError::Backend("log unavailable".into()))
        }
    }

    async fn join(
        &self,
        group: &ConsumerGroup,
        lease: &ConsumerLease,
        partition: u32,
    ) -> Result<Offset, LogError> {
        if self.released.load(Ordering::SeqCst) {
            self.inner.join(group, lease, partition).await
        } else {
            Err(LogError::Backend("log unavailable".into()))
        }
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
        self.inner
            .commit_existing(group, lease, partition, next)
            .await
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

fn worker(log: Arc<dyn LogStore>, flag: ReadyFlag) -> Arc<Worker> {
    let config = WorkerConfig::new(
        "p",
        ConsumerGroup("g".into()),
        ConsumerLease {
            member: "w1".into(),
            epoch: 1,
        },
        (0..PARTITIONS).collect(),
    );
    Arc::new(
        Worker::new(
            log,
            Arc::new(MemoryParking::new()),
            Arc::new(MemorySchemaRegistry::new()),
            Arc::new(NullSink),
            config,
        )
        .with_readiness(flag),
    )
}

async fn wait_ready(flag: &ReadyFlag, bound: Duration) -> bool {
    let deadline = tokio::time::Instant::now() + bound;
    while tokio::time::Instant::now() < deadline {
        if flag.is_ready() {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    flag.is_ready()
}

#[tokio::test]
async fn worker_is_ready_after_every_partition_started() {
    let flag = ReadyFlag::detached();
    let worker = worker(Arc::new(MemoryLog::new(PARTITIONS)), flag.clone());
    assert!(!flag.is_ready());

    let shutdown = CancellationToken::new();
    let run = tokio::spawn({
        let (worker, shutdown) = (Arc::clone(&worker), shutdown.clone());
        async move { worker.run(shutdown).await }
    });
    assert!(wait_ready(&flag, Duration::from_secs(2)).await);

    shutdown.cancel();
    run.await.unwrap().unwrap();
}

#[tokio::test]
async fn worker_not_ready_while_committed_offset_unreadable() {
    let flag = ReadyFlag::detached();
    let log = Arc::new(GatedLog {
        inner: MemoryLog::new(PARTITIONS),
        released: AtomicBool::new(false),
    });
    let worker = worker(log.clone(), flag.clone());
    let shutdown = CancellationToken::new();
    let run = tokio::spawn({
        let (worker, shutdown) = (Arc::clone(&worker), shutdown.clone());
        async move { worker.run(shutdown).await }
    });

    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(!flag.is_ready(), "ready while the log is unreadable");

    log.released.store(true, Ordering::SeqCst);
    assert!(
        wait_ready(&flag, Duration::from_secs(5)).await,
        "not ready after the log recovered"
    );

    shutdown.cancel();
    run.await.unwrap().unwrap();
}
