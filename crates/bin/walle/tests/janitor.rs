//! The log janitor against a real Postgres (`WALLE_TEST_PG`, default 17): two janitors on one
//! system DB, and what trims and vacuums cost appends. Run with
//! `cargo test -p walle --test janitor -- --ignored`.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use sqlx::Connection;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;
use walle::janitor::{self, JanitorSettings, Limits};
use walle_core::Change;
use walle_core::health::Readiness;
use walle_core::instances::{Instance, InstanceRegistry, InstanceReport, Totals};
use walle_core::log::{ConsumerGroup, ConsumerLease, LogError, LogStore, Offset, WriterLease};
use walle_core::retention::{
    BacklogDiscard, BacklogLimits, BatchSpan, Discard, FloorRaise, ForgetBy, LogRetention,
    LogUsage, Trimmed,
};
use walle_log_sql::PgLog;
use walle_telemetry::LogMetrics;
use walle_telemetry::testing::MetricsCapture;
use walle_testkit::MemoryInstances;
use walle_testkit::pg::PgContainer;

const PARTITIONS: u32 = 4;

/// A `LogRetention` that counts the errors of the one it wraps.
struct Checked {
    inner: Arc<PgLog>,
    errors: AtomicUsize,
}

impl Checked {
    fn new(inner: Arc<PgLog>) -> Arc<Self> {
        Arc::new(Self {
            inner,
            errors: AtomicUsize::new(0),
        })
    }

    fn count<T>(&self, result: Result<T, LogError>) -> Result<T, LogError> {
        if let Err(error) = &result {
            eprintln!("janitor store error: {error}");
            self.errors.fetch_add(1, Ordering::SeqCst);
        }
        result
    }
}

#[async_trait]
impl LogRetention for Checked {
    async fn usage(&self) -> Result<LogUsage, LogError> {
        self.count(self.inner.usage().await)
    }

    async fn trim(&self, p: u32, keep: Duration, max: u32) -> Result<Option<Trimmed>, LogError> {
        self.count(self.inner.trim(p, keep, max).await)
    }

    async fn oldest_batches(
        &self,
        p: u32,
        from: Offset,
        limit: u32,
    ) -> Result<Vec<BatchSpan>, LogError> {
        self.count(self.inner.oldest_batches(p, from, limit).await)
    }

    async fn raise_floors(
        &self,
        group: &str,
        raises: &[FloorRaise],
    ) -> Result<Option<Vec<Discard>>, LogError> {
        self.count(self.inner.raise_floors(group, raises).await)
    }

    async fn record_skip(
        &self,
        discard: &Discard,
        fence: Option<&walle_core::parking::OwnerFence>,
    ) -> Result<(), LogError> {
        self.count(self.inner.record_skip(discard, fence).await)
    }

    async fn discards(
        &self,
        pipeline: &str,
        after: Option<i64>,
        limit: u32,
    ) -> Result<Vec<(i64, Discard)>, LogError> {
        self.count(self.inner.discards(pipeline, after, limit).await)
    }

    async fn forget_group(&self, group: &str, by: ForgetBy) -> Result<u32, LogError> {
        self.count(self.inner.forget_group(group, by).await)
    }

    async fn mark_orphans(
        &self,
        orphans: &BTreeSet<String>,
        configured: &BTreeSet<String>,
    ) -> Result<Vec<(String, i64)>, LogError> {
        self.count(self.inner.mark_orphans(orphans, configured).await)
    }

    async fn vacuum(&self) -> Result<bool, LogError> {
        self.count(self.inner.vacuum().await)
    }

    async fn orphans(&self) -> Result<Vec<(String, i64)>, LogError> {
        self.count(self.inner.orphans().await)
    }

    async fn discarded_entries(&self, pipeline: &str) -> Result<u64, LogError> {
        self.count(self.inner.discarded_entries(pipeline).await)
    }

    async fn physical_bytes(&self) -> Result<u64, LogError> {
        self.count(self.inner.physical_bytes().await)
    }
}

/// A registry listing one instance whose config has `pipelines`.
async fn registry(pipelines: &[&str]) -> Arc<dyn InstanceRegistry> {
    let registry = MemoryInstances::new();
    registry
        .heartbeat(&Instance {
            id: Uuid::from_u128(1),
            hostname: "h".into(),
            version: "0".into(),
            roles: vec!["worker".into()],
            started_at: 0,
            last_seen: 0,
            config_digest: String::new(),
            report: InstanceReport {
                readiness: Readiness::new().report(),
                totals: Totals::default(),
                slots: Vec::new(),
                paused: BTreeMap::new(),
                pipelines: pipelines.iter().map(|p| (*p).to_owned()).collect(),
                blocked: None,
                log: None,
                cluster: None,
            },
        })
        .await
        .unwrap();
    Arc::new(registry)
}

fn settings(configured: &[&str], registry: Arc<dyn InstanceRegistry>) -> JanitorSettings {
    JanitorSettings {
        interval: Duration::from_millis(100),
        keep: Duration::ZERO,
        batch: 5000,
        vacuum_every: Duration::from_secs(1),
        orphan_grace: Some(Duration::from_secs(3600)),
        configured: configured.iter().map(|p| (*p).to_owned()).collect(),
        sources: vec!["main".into()],
        registry,
    }
}

fn lease() -> ConsumerLease {
    ConsumerLease {
        member: "m".into(),
        epoch: 1,
    }
}

async fn fresh_url(pg: &PgContainer, name: &str) -> String {
    pg.create_db(name).await;
    pg.url(name)
}

/// Appends batches of 10 changes round-robin over the partitions until `stop`, returning each
/// append's latency.
fn appender(
    log: Arc<PgLog>,
    stop: CancellationToken,
    max: usize,
) -> tokio::task::JoinHandle<Vec<Duration>> {
    static LSN: AtomicU64 = AtomicU64::new(1);
    tokio::spawn(async move {
        let writer = WriterLease {
            writer: "reader:main".into(),
            epoch: 1,
        };
        let mut latencies = Vec::new();
        while !stop.is_cancelled() && latencies.len() < max {
            let first = LSN.fetch_add(10, Ordering::Relaxed);
            let changes: Vec<Change> = (first..first + 10)
                .map(|lsn| walle_testkit::change("main", lsn, lsn as i64))
                .collect();
            let partition = (latencies.len() as u32) % PARTITIONS;
            let started = Instant::now();
            log.append(&writer, partition, changes)
                .await
                .expect("append");
            latencies.push(started.elapsed());
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        latencies
    })
}

/// Commits `group` at every partition's end every 100 ms until `stop`.
fn committer(
    log: Arc<PgLog>,
    group: &'static str,
    stop: CancellationToken,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let g = ConsumerGroup(group.into());
        while !stop.is_cancelled() {
            for p in 0..PARTITIONS {
                let end = log.end(p).await.expect("end");
                log.commit(&g, &lease(), p, end).await.expect("commit");
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
}

async fn join(log: &PgLog, group: &str) {
    let g = ConsumerGroup(group.into());
    for p in 0..PARTITIONS {
        log.join(&g, &lease(), p).await.expect("join");
    }
}

/// Two janitors on one system DB for 10 s of appends and commits: neither fails, the log ends at
/// every group's position, and each floor raise is recorded once.
#[tokio::test]
#[ignore = "needs Docker"]
async fn two_janitors_share_the_work() {
    let pg = PgContainer::start().await;
    let url = fresh_url(&pg, "two_janitors").await;
    let log = Arc::new(PgLog::connect(&url, PARTITIONS).await.unwrap());
    // `fast` keeps up; `lagging` never commits and drops its oldest entries (`discard: old`).
    join(&log, "fast").await;
    join(&log, "lagging").await;
    let limits: Limits = Arc::new(|group| {
        if group == "lagging" {
            BacklogLimits {
                max_messages: Some(400),
                discard: BacklogDiscard::Old,
                ..BacklogLimits::default()
            }
        } else {
            BacklogLimits::default()
        }
    });
    let registry = registry(&["fast", "lagging"]).await;
    let shutdown = CancellationToken::new();
    let mut janitors = Vec::new();
    let mut stores = Vec::new();
    for _ in 0..2 {
        let store = Checked::new(Arc::new(PgLog::connect(&url, PARTITIONS).await.unwrap()));
        let capture = MetricsCapture::new();
        let (task, report) = janitor::spawn(
            store.clone(),
            settings(&["fast", "lagging"], registry.clone()),
            limits.clone(),
            None,
            LogMetrics::new(&capture.meter()),
            shutdown.clone(),
        );
        janitors.push((task, report));
        stores.push(store);
    }

    let traffic = CancellationToken::new();
    let appends = appender(log.clone(), traffic.clone(), usize::MAX);
    let commits = committer(log.clone(), "fast", traffic.clone());
    tokio::time::sleep(Duration::from_secs(10)).await;
    traffic.cancel();
    let appended = appends.await.unwrap().len();
    commits.await.unwrap();
    assert!(appended > 100, "only {appended} appends");
    // Every group's final position: `fast` at the end, `lagging` at its floor.
    let g = ConsumerGroup("fast".into());
    for p in 0..PARTITIONS {
        let end = log.end(p).await.unwrap();
        log.commit(&g, &lease(), p, end).await.unwrap();
    }

    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let usage = log.usage().await.unwrap();
        let mut settled = true;
        for p in &usage.partitions {
            let needed = usage
                .groups
                .iter()
                .filter(|g| g.partition == p.partition)
                .map(|g| g.committed.max(g.floor.unwrap_or(Offset(0))))
                .min()
                .unwrap();
            settled &= p.start == needed;
        }
        let lagging: u64 = usage
            .groups
            .iter()
            .filter(|g| g.group == "lagging")
            .map(|g| g.entries)
            .sum();
        if settled && lagging < 400 {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the log never settled: {usage:?}"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    shutdown.cancel();
    for (task, _) in janitors {
        task.await.unwrap();
    }
    for store in &stores {
        assert_eq!(
            store.errors.load(Ordering::SeqCst),
            0,
            "a janitor's store failed"
        );
    }

    let mut conn = sqlx::PgConnection::connect(&url).await.unwrap();
    let raised: i64 =
        sqlx::query_scalar("SELECT count(*) FROM walle.log_discards WHERE kind = 'floor_raised'")
            .fetch_one(&mut conn)
            .await
            .unwrap();
    assert!(raised > 0, "lagging was never over its limit");
    let duplicates: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM (SELECT 1 FROM walle.log_discards WHERE kind = 'floor_raised' \
         GROUP BY pipeline, partition, to_offset HAVING count(*) > 1) d",
    )
    .fetch_one(&mut conn)
    .await
    .unwrap();
    assert_eq!(duplicates, 0, "a floor raise was recorded twice");
    let overlapping: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM walle.log_discards a JOIN walle.log_discards b \
         ON a.pipeline = b.pipeline AND a.partition = b.partition AND a.seq < b.seq \
         AND a.kind = 'floor_raised' AND b.kind = 'floor_raised' AND b.from_offset < a.to_offset",
    )
    .fetch_one(&mut conn)
    .await
    .unwrap();
    assert_eq!(overlapping, 0, "two floor raises gave up the same entries");
}

fn p99(mut latencies: Vec<Duration>) -> Duration {
    latencies.sort();
    latencies[(latencies.len() * 99 / 100).min(latencies.len() - 1)]
}

/// A coarse guard (Task 10 measures): with the janitor trimming and vacuuming, append p99 stays
/// within max(3×, +50 ms) of its p99 without it, over 2,000 appends each.
#[tokio::test]
#[ignore = "needs Docker"]
async fn janitor_trim_keeps_append_latency() {
    const APPENDS: usize = 2_000;
    let pg = PgContainer::start().await;
    let url = fresh_url(&pg, "append_latency").await;
    let log = Arc::new(PgLog::connect(&url, PARTITIONS).await.unwrap());
    join(&log, "g").await;

    // Without the janitor (the consumer commits all the same).
    let traffic = CancellationToken::new();
    let commits = committer(log.clone(), "g", traffic.clone());
    let without = appender(log.clone(), traffic.clone(), APPENDS)
        .await
        .unwrap();
    traffic.cancel();
    commits.await.unwrap();

    // With it.
    let shutdown = CancellationToken::new();
    let capture = MetricsCapture::new();
    let (task, _report) = janitor::spawn(
        Arc::new(PgLog::connect(&url, PARTITIONS).await.unwrap()),
        settings(&["g"], registry(&["g"]).await),
        Arc::new(|_| BacklogLimits::default()),
        None,
        LogMetrics::new(&capture.meter()),
        shutdown.clone(),
    );
    let traffic = CancellationToken::new();
    let commits = committer(log.clone(), "g", traffic.clone());
    let with = appender(log.clone(), traffic.clone(), APPENDS)
        .await
        .unwrap();
    traffic.cancel();
    commits.await.unwrap();
    shutdown.cancel();
    task.await.unwrap();

    let trimmed = capture
        .collect()
        .await
        .counter("walle.log.trimmed.entries", &[])
        .unwrap_or(0.0);
    assert!(trimmed > 0.0, "the janitor never trimmed");
    let (without, with) = (p99(without), p99(with));
    eprintln!("append p99 without the janitor {without:?}, with it {with:?}");
    let bound = (without * 3).max(without + Duration::from_millis(50));
    assert!(
        with <= bound,
        "append p99 {with:?} with the janitor, {without:?} without"
    );
}
