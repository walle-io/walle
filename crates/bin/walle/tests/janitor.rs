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
use walle_core::emit::{AppendGate, BlockMap, Blocked, Emitter, LogEmitter};
use walle_core::health::Readiness;
use walle_core::instances::{Instance, InstanceRegistry, InstanceReport, Totals};
use walle_core::log::{
    ConsumerGroup, ConsumerLease, LogError, LogNamespaces, LogStore, Offset, WriterLease,
};
use walle_core::retention::LimitKind;
use walle_core::retention::{
    BacklogDiscard, BacklogLimits, BatchSpan, Discard, FloorRaise, ForgetBy, LogRetention,
    LogUsage, ReplayHold, ReplayLimits, Trimmed, UnconsumedBound,
};
use walle_core::{Change, SourceId};
use walle_log_sql::PgLog;
use walle_telemetry::LogMetrics;
use walle_telemetry::testing::MetricsCapture;
use walle_testkit::pg::PgContainer;
use walle_testkit::{MemoryInstances, MemoryLog, MemoryReplays};

const PARTITIONS: u32 = 4;

/// The log at `url` (its retention, over physical partitions), and its view of namespace `main`
/// (the source the tests append for).
async fn open_main(url: &str) -> (Arc<PgLog>, Arc<dyn LogStore>) {
    let log = Arc::new(PgLog::connect(url, PARTITIONS).await.unwrap());
    let view = log.open(&SourceId::from("main")).await.unwrap();
    (log, view)
}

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
    async fn replay_holds(&self, keep: Duration) -> Result<Vec<ReplayHold>, LogError> {
        self.count(self.inner.replay_holds(keep).await)
    }

    async fn usage(&self) -> Result<LogUsage, LogError> {
        self.count(self.inner.usage().await)
    }

    async fn trim(
        &self,
        p: u32,
        keep: Duration,
        max: u32,
        unconsumed: Option<UnconsumedBound>,
    ) -> Result<Option<Trimmed>, LogError> {
        self.count(self.inner.trim(p, keep, max, unconsumed).await)
    }

    async fn oldest_batches(
        &self,
        namespace: &str,
        p: u32,
        from: Offset,
        limit: u32,
    ) -> Result<Vec<BatchSpan>, LogError> {
        self.count(self.inner.oldest_batches(namespace, p, from, limit).await)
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
        pipeline_sources: configured
            .iter()
            .map(|p| ((*p).to_owned(), SourceId::from("main")))
            .collect(),
        sources: vec!["main".into()],
        registry,
        // No replays: these logs have none.
        replays: Arc::new(MemoryReplays::new(Arc::new(MemoryLog::new(1)))),
        replay_limits: ReplayLimits::default(),
        replay_leases: false,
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
    log: Arc<dyn LogStore>,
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
    log: Arc<dyn LogStore>,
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

async fn join(log: &dyn LogStore, group: &str) {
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
    let (root, log) = open_main(&url).await;
    // `fast` keeps up; `lagging` never commits and drops its oldest entries (`discard: old`).
    join(&*log, "fast").await;
    join(&*log, "lagging").await;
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
        let store = Checked::new(open_main(&url).await.0);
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
        let usage = root.usage().await.unwrap();
        let mut settled = true;
        // `main`'s partitions: the shared range holds nothing.
        for p in usage.partitions.iter().filter(|p| p.namespace == "main") {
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
    let (_, log) = open_main(&url).await;
    join(&*log, "g").await;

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
        open_main(&url).await.0,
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

/// The production janitor on a `PgLog` (physical partitions in its usage, each with its
/// namespace and logical index) trims a namespace's partitions once their group committed past
/// them.
#[tokio::test]
#[ignore = "needs Docker"]
async fn janitor_trims_namespace_partitions() {
    let pg = PgContainer::start().await;
    let url = fresh_url(&pg, "namespace_trim").await;
    let log = Arc::new(PgLog::connect(&url, PARTITIONS).await.unwrap());
    let view = log.open(&SourceId::from("main")).await.unwrap();
    join(&*view, "g").await;
    let writer = WriterLease {
        writer: "reader:main".into(),
        epoch: 1,
    };
    for p in 0..PARTITIONS {
        for lsn in 0..3u64 {
            let lsn = u64::from(p) * 10 + lsn + 1;
            view.append(&writer, p, vec![walle_testkit::change("main", lsn, 1)])
                .await
                .unwrap();
        }
        let end = view.end(p).await.unwrap();
        view.commit(&ConsumerGroup("g".into()), &lease(), p, end)
            .await
            .unwrap();
    }

    let shutdown = CancellationToken::new();
    let capture = MetricsCapture::new();
    let (task, _report) = janitor::spawn(
        log.clone(),
        settings(&["g"], registry(&["g"]).await),
        Arc::new(|_| BacklogLimits::default()),
        None,
        LogMetrics::new(&capture.meter()),
        shutdown.clone(),
    );
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let usage = log.usage().await.unwrap();
        let namespace: Vec<_> = usage
            .partitions
            .iter()
            .filter(|p| p.namespace == "main")
            .collect();
        assert_eq!(namespace.len(), PARTITIONS as usize, "{usage:?}");
        if namespace
            .iter()
            .all(|p| p.start == p.end && p.end == Offset(3))
        {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the janitor never trimmed the namespace's partitions: {usage:?}"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    shutdown.cancel();
    task.await.unwrap();
}

/// A reader of `source`: `LogEmitter` on its namespace's view, held at `gate` scoped to it, as
/// `run` builds one.
fn reader(view: Arc<dyn LogStore>, gate: &AppendGate, source: &str) -> Arc<LogEmitter> {
    Arc::new(
        LogEmitter::new(
            view,
            WriterLease {
                writer: format!("reader:{source}"),
                epoch: 1,
            },
        )
        .with_gate(gate.for_source(&SourceId::from(source))),
    )
}

/// `count` changes of `source` in batches of 10, keys from `first`, positions continuing from
/// the last call for the source.
async fn emit(emitter: &LogEmitter, source: &str, first: i64, count: i64) {
    static LSN: AtomicU64 = AtomicU64::new(1);
    for batch in 0..count / 10 {
        let lsn = LSN.fetch_add(10, Ordering::Relaxed);
        let changes: Vec<Change> = (0..10)
            .map(|i| {
                let key = first + batch * 10 + i;
                walle_testkit::change(source, lsn + i as u64, key)
            })
            .collect();
        emitter.dispatch(changes).await.expect("emit");
    }
}

/// Commits `group` at the end of every partition of `view`.
async fn deliver(view: &dyn LogStore, group: &str) {
    let g = ConsumerGroup(group.into());
    for p in 0..PARTITIONS {
        let end = view.end(p).await.unwrap();
        view.commit(&g, &lease(), p, end).await.unwrap();
    }
}

async fn entries_of(view: &dyn LogStore) -> u64 {
    let mut total = 0;
    for p in 0..PARTITIONS {
        total += view.end(p).await.unwrap().0;
    }
    total
}

/// Wait up to 30 s for `done`.
async fn eventually(what: &str, mut done: impl AsyncFnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(30);
    while !done().await {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// Decision N7: sources `a` and `b`; pipeline `pa` (source a) is paused over `max_messages:
/// 100` with `discard: block`, `pb` (source b) delivers everything. a's gate closes and its
/// reader waits; b keeps appending and delivering. Resuming `pa` reopens a's gate.
#[tokio::test]
#[ignore = "needs Docker"]
async fn block_stops_only_its_source() {
    let pg = PgContainer::start().await;
    let url = fresh_url(&pg, "block_per_source").await;
    let log = Arc::new(PgLog::connect(&url, PARTITIONS).await.unwrap());
    let a = log.open(&SourceId::from("a")).await.unwrap();
    let b = log.open(&SourceId::from("b")).await.unwrap();
    join(&*a, "pa").await;
    join(&*b, "pb").await;
    let limits: Limits = Arc::new(|group| match group {
        "pa" => BacklogLimits {
            max_messages: Some(100),
            discard: BacklogDiscard::Block,
            ..BacklogLimits::default()
        },
        _ => BacklogLimits::default(),
    });
    let (block_tx, gate) = AppendGate::channel();
    let reader_a = reader(a.clone(), &gate, "a");
    let reader_b = reader(b.clone(), &gate, "b");
    // The first 200 of each land before the janitor starts: a tick between a's 100th and its
    // 200th entry would hold a's reader mid-emit.
    emit(&reader_a, "a", 0, 200).await;
    emit(&reader_b, "b", 0, 200).await;
    deliver(&*b, "pb").await;

    let shutdown = CancellationToken::new();
    let capture = MetricsCapture::new();
    let (task, mut report) = janitor::spawn(
        log.clone(),
        JanitorSettings {
            pipeline_sources: BTreeMap::from([
                ("pa".to_owned(), SourceId::from("a")),
                ("pb".to_owned(), SourceId::from("b")),
            ]),
            sources: vec!["a".into(), "b".into()],
            ..settings(&["pa", "pb"], registry(&["pa", "pb"]).await)
        },
        limits,
        Some(block_tx),
        LogMetrics::new(&capture.meter()),
        shutdown.clone(),
    );
    let held = Blocked {
        pipelines: vec!["pa".into()],
        reasons: vec![LimitKind::Messages],
    };
    tokio::time::timeout(
        Duration::from_secs(30),
        report.wait_for(|r| !r.block.is_empty()),
    )
    .await
    .expect("a is held")
    .unwrap();
    assert_eq!(
        gate.blocked_map(),
        BlockMap::from([(SourceId::from("a"), held.clone())]),
        "only a's gate is closed"
    );
    assert_eq!(
        gate.for_source(&SourceId::from("b")).blocked(),
        None,
        "b's gate is open"
    );

    // a's reader waits; b's appends and deliveries go on.
    let a_before = entries_of(&*a).await;
    let waiting = tokio::spawn({
        let reader_a = reader_a.clone();
        async move { emit(&reader_a, "a", 200, 10).await }
    });
    let b_before = entries_of(&*b).await;
    tokio::time::timeout(Duration::from_secs(30), emit(&reader_b, "b", 200, 200))
        .await
        .expect("b's reader is not held");
    deliver(&*b, "pb").await;
    assert_eq!(entries_of(&*b).await, b_before + 200);
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(!waiting.is_finished(), "a's reader appended while held");
    assert_eq!(entries_of(&*a).await, a_before, "a's log grew while held");
    let usage = log.usage().await.unwrap();
    let pb: u64 = usage
        .groups
        .iter()
        .filter(|g| g.group == "pb")
        .map(|g| g.entries)
        .sum();
    assert_eq!(pb, 0, "pb delivered everything b appended");

    // Resuming pa drains it and reopens a.
    deliver(&*a, "pa").await;
    tokio::time::timeout(Duration::from_secs(30), waiting)
        .await
        .expect("a's reader resumes")
        .unwrap();
    assert_eq!(entries_of(&*a).await, a_before + 10);
    eventually("a's gate open", async || gate.blocked_map().is_empty()).await;
    shutdown.cancel();
    task.await.unwrap();
}

/// Decision N8 (Review Focus 6): source `c` has no pipeline. Under `log.backlog` with
/// `max_messages: 50` and `discard: old`, its namespace stays at or under 50 entries plus one
/// batch and the discard is recorded with an empty pipeline and namespace `c`. With `block`
/// instead, c's gate closes and a's stays open.
#[tokio::test]
#[ignore = "needs Docker"]
async fn unconsumed_namespace_is_bounded() {
    let pg = PgContainer::start().await;
    let url = fresh_url(&pg, "unconsumed_namespace").await;
    let log = Arc::new(PgLog::connect(&url, PARTITIONS).await.unwrap());
    let a = log.open(&SourceId::from("a")).await.unwrap();
    let c = log.open(&SourceId::from("c")).await.unwrap();
    join(&*a, "pa").await;
    // `pa` has its own (no) limits; every other group, and c, `log.backlog`.
    let default = |discard| -> Limits {
        Arc::new(move |group| match group {
            "pa" => BacklogLimits::default(),
            _ => BacklogLimits {
                max_messages: Some(50),
                discard,
                ..BacklogLimits::default()
            },
        })
    };
    let settings = async || JanitorSettings {
        pipeline_sources: BTreeMap::from([("pa".to_owned(), SourceId::from("a"))]),
        sources: vec!["a".into(), "c".into()],
        ..settings(&["pa"], registry(&["pa"]).await)
    };
    let c_entries = async |log: &PgLog| -> u64 {
        log.usage()
            .await
            .unwrap()
            .partitions
            .iter()
            .filter(|p| p.namespace == "c")
            .map(|p| p.end.0 - p.start.0)
            .sum()
    };

    // discard: old.
    let (block_tx, gate) = AppendGate::channel();
    let shutdown = CancellationToken::new();
    let capture = MetricsCapture::new();
    let (task, _report) = janitor::spawn(
        log.clone(),
        settings().await,
        default(BacklogDiscard::Old),
        Some(block_tx),
        LogMetrics::new(&capture.meter()),
        shutdown.clone(),
    );
    let reader_a = reader(a.clone(), &gate, "a");
    let reader_c = reader(c.clone(), &gate, "c");
    for round in 0..10 {
        emit(&reader_c, "c", round * 40, 40).await;
        emit(&reader_a, "a", round * 10, 10).await;
        deliver(&*a, "pa").await;
        tokio::time::sleep(Duration::from_millis(150)).await;
    }
    assert!(gate.blocked_map().is_empty(), "discard: old never blocks");
    // 400 appended; the janitor keeps c at or under 50 plus one batch (10).
    eventually("c bounded", async || c_entries(&log).await <= 60).await;
    shutdown.cancel();
    task.await.unwrap();
    let discards: Vec<Discard> = log
        .discards("", None, 1000)
        .await
        .unwrap()
        .into_iter()
        .map(|(_, d)| d)
        .collect();
    assert!(!discards.is_empty(), "no discard recorded");
    assert!(
        discards
            .iter()
            .all(|d| d.pipeline.is_empty() && d.namespace.as_deref() == Some("c")),
        "{discards:?}"
    );
    let given_up: u64 = discards.iter().map(|d| d.entries).sum();
    assert_eq!(given_up + c_entries(&log).await, 400, "{discards:?}");
    let a_usage: u64 = log
        .usage()
        .await
        .unwrap()
        .groups
        .iter()
        .filter(|g| g.group == "pa")
        .map(|g| g.entries)
        .sum();
    assert_eq!(a_usage, 0);

    // block.
    let (block_tx, gate) = AppendGate::channel();
    let shutdown = CancellationToken::new();
    let (task, mut report) = janitor::spawn(
        log.clone(),
        settings().await,
        default(BacklogDiscard::Block),
        Some(block_tx),
        LogMetrics::new(&capture.meter()),
        shutdown.clone(),
    );
    let reader_a = reader(a.clone(), &gate, "a");
    let reader_c = reader(c.clone(), &gate, "c");
    // c may already be at its limit, so its reader can be held at once.
    let filling = tokio::spawn({
        let reader_c = reader_c.clone();
        async move { emit(&reader_c, "c", 1000, 60).await }
    });
    tokio::time::timeout(
        Duration::from_secs(30),
        report.wait_for(|r| !r.block.is_empty()),
    )
    .await
    .expect("c is held")
    .unwrap();
    assert_eq!(
        gate.blocked_map(),
        BlockMap::from([(
            SourceId::from("c"),
            Blocked {
                pipelines: Vec::new(),
                reasons: vec![LimitKind::Messages],
            }
        )])
    );
    let waiting = tokio::spawn({
        let reader_c = reader_c.clone();
        async move { emit(&reader_c, "c", 2000, 10).await }
    });
    tokio::time::timeout(Duration::from_secs(30), emit(&reader_a, "a", 1000, 50))
        .await
        .expect("a's reader is not held");
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(!waiting.is_finished(), "c's reader appended while held");
    waiting.abort();
    filling.abort();
    shutdown.cancel();
    task.await.unwrap();
}
