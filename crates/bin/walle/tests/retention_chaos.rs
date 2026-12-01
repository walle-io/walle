//! Retention under chaos against a real Postgres (`WALLE_TEST_PG`, default 17): two janitors on
//! one system DB trim every 100 ms while writers append to 8 partitions and three pipelines
//! consume them (`at_least_once` with a flaky sink, `exactly_once`, and one paused for 30 s with
//! `discard: block`), and every 5 to 10 s a worker or a janitor is aborted and restarted. No
//! entry a consumer still needs may be deleted. Run with
//! `cargo test -p walle --test retention_chaos -- --ignored --nocapture`.

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;
use walle::janitor::{self, JanitorSettings, Limits};
use walle_core::Change;
use walle_core::control::PauseGate;
use walle_core::health::Readiness;
use walle_core::instances::{Instance, InstanceRegistry, InstanceReport, Totals};
use walle_core::log::{ConsumerGroup, ConsumerLease, LogStore, Offset, WriterLease};
use walle_core::parking::ParkingStore;
use walle_core::retention::{BacklogDiscard, BacklogLimits, LogRetention};
use walle_core::sink::{BatchOutcome, DeliveryGuarantee, Sink, SinkError};
use walle_log_sql::PgLog;
use walle_telemetry::LogMetrics;
use walle_testkit::pg::PgContainer;
use walle_testkit::{MemoryInstances, MemoryParking, MemorySchemaRegistry, MemoryTxnSink};
use walle_worker::{FailurePolicy, RetryPolicy, Worker, WorkerConfig, WorkerError};

const PARTITIONS: u32 = 8;
/// Changes per append: a trimmed partition's start is at most this far below the minimum
/// committed offset.
const APPEND_BATCH: u64 = 10;
/// How long the chaos lasts; the writers stop a little earlier so the end is quiet.
const CHAOS: Duration = Duration::from_secs(90);
const WRITING: Duration = Duration::from_secs(80);
/// The paused pipeline is paused over `[PAUSE_FROM, PAUSE_FROM + PAUSE_FOR)` from the start.
const PAUSE_FROM: Duration = Duration::from_secs(5);
const PAUSE_FOR: Duration = Duration::from_secs(30);
/// How long every pipeline gets to catch up once the chaos stops.
const DRAIN: Duration = Duration::from_secs(180);

const AT_LEAST_ONCE: &str = "alo";
const EXACTLY_ONCE: &str = "eos";
const PAUSED: &str = "paused";
const PIPELINES: [&str; 3] = [AT_LEAST_ONCE, EXACTLY_ONCE, PAUSED];

/// xorshift64*: enough randomness for chaos, reproducible from the printed seed.
struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Self {
        Self(seed.max(1))
    }

    fn next(&mut self) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

fn lsn_of(c: &Change) -> u64 {
    c.position.as_postgres().expect("postgres position").0
}

/// Records every lsn delivered; with `flaky`, about one batch in ten fails from a random change
/// on (each of them `Retryable`, which keeps per-key order as the sink contract asks).
struct RecordingSink {
    delivered: Mutex<HashSet<u64>>,
    rng: Mutex<Option<Rng>>,
}

impl RecordingSink {
    fn new(flaky_seed: Option<u64>) -> Arc<Self> {
        Arc::new(Self {
            delivered: Mutex::default(),
            rng: Mutex::new(flaky_seed.map(Rng::new)),
        })
    }

    fn missing(&self, appended: &[u64]) -> Vec<u64> {
        let delivered = self.delivered.lock().unwrap();
        appended
            .iter()
            .copied()
            .filter(|lsn| !delivered.contains(lsn))
            .collect()
    }
}

#[async_trait]
impl Sink for RecordingSink {
    fn kind(&self) -> &'static str {
        "recording"
    }

    async fn deliver(&self, batch: &[Change]) -> BatchOutcome {
        let fail_from =
            self.rng.lock().unwrap().as_mut().and_then(|rng| {
                (rng.below(10) == 0).then(|| rng.below(batch.len() as u64) as usize)
            });
        let mut delivered = self.delivered.lock().unwrap();
        batch
            .iter()
            .enumerate()
            .map(|(i, c)| {
                if fail_from.is_some_and(|from| i >= from) {
                    return Err(SinkError::retryable("flaky"));
                }
                delivered.insert(lsn_of(c));
                Ok(())
            })
            .collect()
    }
}

/// What was appended, per partition, in offset order.
type Appended = Arc<Mutex<Vec<Vec<u64>>>>;

/// One writer per partition: batches of `APPEND_BATCH` changes until `stop`. Lsns are unique
/// over all partitions and grow per writer, as a reader's do.
fn writer(
    log: Arc<PgLog>,
    partition: u32,
    appended: Appended,
    stop: CancellationToken,
) -> JoinHandle<()> {
    static LSN: AtomicU64 = AtomicU64::new(1);
    tokio::spawn(async move {
        let lease = WriterLease {
            writer: format!("writer:{partition}"),
            epoch: 1,
        };
        while !stop.is_cancelled() {
            let first = LSN.fetch_add(APPEND_BATCH, Ordering::SeqCst);
            let lsns: Vec<u64> = (first..first + APPEND_BATCH).collect();
            let changes = lsns
                .iter()
                .map(|&lsn| walle_testkit::change("main", lsn, (lsn % 64) as i64))
                .collect();
            let range = log
                .append(&lease, partition, changes)
                .await
                .expect("append");
            assert_eq!(range.end.0 - range.start.0, APPEND_BATCH, "nothing deduped");
            appended.lock().unwrap()[partition as usize].extend(lsns);
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
}

/// A registry listing one instance whose config has every pipeline.
async fn registry() -> Arc<dyn InstanceRegistry> {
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
                pipelines: PIPELINES.iter().map(|p| (*p).to_owned()).collect(),
                blocked: None,
                log: None,
                cluster: None,
            },
        })
        .await
        .unwrap();
    Arc::new(registry)
}

/// A janitor on `log`, ticking every 100 ms and trimming at most 200 batches per partition.
fn spawn_janitor(log: Arc<PgLog>, registry: Arc<dyn InstanceRegistry>) -> JoinHandle<()> {
    let settings = JanitorSettings {
        interval: Duration::from_millis(100),
        keep: Duration::ZERO,
        batch: 200,
        vacuum_every: Duration::from_secs(1),
        orphan_grace: Some(Duration::from_secs(3600)),
        configured: PIPELINES.iter().map(|p| (*p).to_owned()).collect(),
        sources: vec!["main".into()],
        registry,
    };
    // The paused pipeline blocks with generous limits it never reaches; nothing else has any.
    let limits: Limits = Arc::new(|group| {
        if group == PAUSED {
            BacklogLimits {
                max_messages: Some(100_000_000),
                max_bytes: Some(100 * 1024 * 1024 * 1024),
                max_age: None,
                discard: BacklogDiscard::Block,
            }
        } else {
            BacklogLimits::default()
        }
    });
    let (task, _report) = janitor::spawn(
        log,
        settings,
        limits,
        None,
        LogMetrics::new(&opentelemetry::global::meter("chaos")),
        CancellationToken::new(),
    );
    task
}

/// A pipeline's sink and the stores its workers share across restarts.
#[derive(Clone)]
enum PipelineSink {
    Plain(Arc<RecordingSink>),
    Transactional(Arc<MemoryTxnSink>),
}

#[derive(Clone)]
struct Pipeline {
    id: &'static str,
    log: Arc<PgLog>,
    sink: PipelineSink,
    parking: Arc<dyn ParkingStore>,
    pause: PauseGate,
}

type WorkerTask = JoinHandle<Result<(), WorkerError>>;

impl Pipeline {
    /// A worker for every partition, leased with `epoch` (a restart takes a higher one, as a new
    /// owner would).
    fn spawn(&self, epoch: u64, shutdown: CancellationToken) -> WorkerTask {
        let config = WorkerConfig {
            max_batch: 100,
            delivery: match self.sink {
                PipelineSink::Plain(_) => DeliveryGuarantee::AtLeastOnce,
                PipelineSink::Transactional(_) => DeliveryGuarantee::ExactlyOnce,
            },
            failure: FailurePolicy {
                retry: RetryPolicy {
                    initial: Duration::from_millis(20),
                    max: Duration::from_millis(200),
                    max_attempts: None,
                    jitter: 0.1,
                },
                ..FailurePolicy::default()
            },
            ..WorkerConfig::new(
                self.id,
                ConsumerGroup(self.id.into()),
                ConsumerLease {
                    member: format!("{}-{epoch}", self.id),
                    epoch,
                },
                (0..PARTITIONS).collect(),
            )
        };
        let log: Arc<dyn LogStore> = self.log.clone();
        let schemas = Arc::new(MemorySchemaRegistry::new());
        let worker = match &self.sink {
            PipelineSink::Plain(sink) => {
                Worker::new(log, self.parking.clone(), schemas, sink.clone(), config)
            }
            PipelineSink::Transactional(sink) => {
                Worker::exactly_once(log, self.parking.clone(), schemas, sink.clone(), config)
            }
        }
        .with_retention(self.log.clone())
        .with_pause(self.pause.clone());
        tokio::spawn(async move { worker.run(shutdown).await })
    }
}

/// A running worker task and what restarts it.
struct Running {
    pipeline: Pipeline,
    epoch: u64,
    task: WorkerTask,
    shutdown: CancellationToken,
}

impl Running {
    fn start(pipeline: Pipeline) -> Self {
        let shutdown = CancellationToken::new();
        Self {
            task: pipeline.spawn(1, shutdown.clone()),
            pipeline,
            epoch: 1,
            shutdown,
        }
    }

    /// Abort the worker mid-flight (no graceful shutdown) and start a new one.
    async fn kill_and_restart(&mut self) {
        self.task.abort();
        match (&mut self.task).await {
            Ok(result) => {
                result.unwrap_or_else(|e| panic!("worker {} failed: {e}", self.pipeline.id));
            }
            Err(join) => assert!(join.is_cancelled(), "worker panicked: {join}"),
        }
        self.epoch += 1;
        self.shutdown = CancellationToken::new();
        self.task = self.pipeline.spawn(self.epoch, self.shutdown.clone());
    }

    /// A worker that stopped on its own failed: no `LogTruncated`, nor anything else.
    fn check_alive(&mut self) {
        assert!(
            !self.task.is_finished(),
            "worker {} stopped on its own",
            self.pipeline.id
        );
    }

    async fn stop(self) {
        self.shutdown.cancel();
        tokio::time::timeout(Duration::from_secs(30), self.task)
            .await
            .expect("worker stops after shutdown")
            .expect("worker task")
            .unwrap_or_else(|e| panic!("worker {} failed: {e}", self.pipeline.id));
    }
}

async fn committed(log: &PgLog, group: &str, partition: u32) -> Offset {
    log.committed(&ConsumerGroup(group.into()), partition)
        .await
        .unwrap()
        .unwrap_or(Offset(0))
}

/// Retention under chaos: no needed entry is deleted, every pipeline gets everything (the
/// exactly-once one exactly once, in order), nothing is recorded as skipped, no worker stops with
/// `LogTruncated`, and once everyone is caught up the log start is the minimum committed offset
/// to within one append.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs Docker"]
async fn retention_never_loses_needed_entries_under_chaos() {
    let seed = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos() as u64;
    eprintln!("chaos seed {seed}");
    let mut rng = Rng::new(seed);
    let started = Instant::now();

    let pg = PgContainer::start().await;
    pg.create_db("chaos").await;
    let url = pg.url("chaos");
    let log_a = Arc::new(PgLog::connect(&url, PARTITIONS).await.unwrap());
    let log_b = Arc::new(PgLog::connect(&url, PARTITIONS).await.unwrap());
    let logs = [log_a.clone(), log_b.clone()];
    let registry = registry().await;

    // Every pipeline joins before anything is appended, so each must see the whole log.
    let alo_sink = RecordingSink::new(Some(seed ^ 0x5eed));
    let eos_sink = Arc::new(MemoryTxnSink::new());
    let paused_sink = RecordingSink::new(None);
    let (pause_tx, pause_rx) = watch::channel(false);
    let pipelines = [
        Pipeline {
            id: AT_LEAST_ONCE,
            log: log_a.clone(),
            sink: PipelineSink::Plain(alo_sink.clone()),
            parking: Arc::new(MemoryParking::new()),
            pause: PauseGate::never(),
        },
        Pipeline {
            id: EXACTLY_ONCE,
            log: log_b.clone(),
            sink: PipelineSink::Transactional(eos_sink.clone()),
            parking: Arc::new(MemoryParking::new()),
            pause: PauseGate::never(),
        },
        Pipeline {
            id: PAUSED,
            log: log_b.clone(),
            sink: PipelineSink::Plain(paused_sink.clone()),
            parking: Arc::new(MemoryParking::new()),
            pause: PauseGate::new(pause_rx),
        },
    ];
    for pipeline in PIPELINES {
        let group = ConsumerGroup(pipeline.into());
        let lease = ConsumerLease {
            member: format!("{pipeline}-1"),
            epoch: 1,
        };
        for p in 0..PARTITIONS {
            assert_eq!(log_a.join(&group, &lease, p).await.unwrap(), Offset(0));
        }
    }
    let mut workers: Vec<Running> = pipelines.iter().cloned().map(Running::start).collect();
    let mut janitors: Vec<JoinHandle<()>> = logs
        .iter()
        .map(|log| spawn_janitor(log.clone(), registry.clone()))
        .collect();

    let appended: Appended = Arc::new(Mutex::new(vec![Vec::new(); PARTITIONS as usize]));
    let stop_writing = CancellationToken::new();
    let writers: Vec<JoinHandle<()>> = (0..PARTITIONS)
        .map(|p| {
            writer(
                logs[p as usize % 2].clone(),
                p,
                appended.clone(),
                stop_writing.clone(),
            )
        })
        .collect();

    // The chaos: every 5 to 10 s (the only random part), abort and restart the next worker or
    // janitor in turn, so each is killed.
    let chaos_started = Instant::now();
    let mut kills: Vec<String> = Vec::new();
    let (mut paused_at, mut resumed_at) = (None, None);
    // `(trimmed, appended)` when the writers stop: the janitors trimmed while they wrote.
    let mut while_writing: Option<(u64, u64)> = None;
    while chaos_started.elapsed() < CHAOS {
        let next = Duration::from_millis(5_000 + rng.below(5_000));
        let wake = tokio::time::Instant::now() + next;
        while tokio::time::Instant::now() < wake {
            tokio::time::sleep(Duration::from_millis(250)).await;
            let at = chaos_started.elapsed();
            if paused_at.is_none() && at >= PAUSE_FROM {
                pause_tx.send(true).unwrap();
                paused_at = Some(at);
            }
            if resumed_at.is_none() && at >= PAUSE_FROM + PAUSE_FOR {
                pause_tx.send(false).unwrap();
                resumed_at = Some(at);
            }
            if at >= WRITING && while_writing.is_none() {
                stop_writing.cancel();
                let usage = log_a.usage().await.unwrap();
                while_writing = Some((
                    usage.partitions.iter().map(|p| p.start.0).sum(),
                    usage.partitions.iter().map(|p| p.end.0).sum(),
                ));
            }
            for worker in &mut workers {
                worker.check_alive();
            }
            for janitor in &janitors {
                assert!(!janitor.is_finished(), "a janitor stopped on its own");
            }
        }
        if chaos_started.elapsed() >= CHAOS {
            break;
        }
        let victim = kills.len() % (workers.len() + janitors.len());
        if victim < workers.len() {
            workers[victim].kill_and_restart().await;
            kills.push(format!("worker {}", PIPELINES[victim]));
        } else {
            let j = victim - workers.len();
            janitors[j].abort();
            match (&mut janitors[j]).await {
                Ok(()) => panic!("janitor {j} stopped on its own before it was aborted"),
                Err(join) => assert!(join.is_cancelled(), "janitor {j} panicked: {join}"),
            }
            janitors[j] = spawn_janitor(logs[j].clone(), registry.clone());
            kills.push(format!("janitor {j}"));
        }
    }
    stop_writing.cancel();
    for writer in writers {
        writer.await.expect("writer");
    }
    assert!(paused_at.is_some() && resumed_at.is_some(), "the pause ran");
    eprintln!(
        "chaos over after {:.1}s: {} kills: {kills:?}",
        chaos_started.elapsed().as_secs_f64(),
        kills.len()
    );
    assert!(kills.len() >= 8, "too little chaos: {kills:?}");
    let victims: Vec<String> = PIPELINES
        .iter()
        .map(|p| format!("worker {p}"))
        .chain((0..janitors.len()).map(|j| format!("janitor {j}")))
        .collect();
    for victim in &victims {
        assert!(
            kills.contains(victim),
            "{victim} was never killed: {kills:?}"
        );
    }
    // The janitors trimmed while the writers wrote.
    let (trimmed, written) = while_writing.expect("the writers stopped during the chaos");
    eprintln!("when the writers stopped: {trimmed} of {written} entries trimmed");
    assert!(trimmed > 0, "nothing was trimmed while writing");

    // Drain: every group commits every partition's end.
    let appended = appended.lock().unwrap().clone();
    let total: usize = appended.iter().map(Vec::len).sum();
    let drain_started = Instant::now();
    loop {
        let mut behind = Vec::new();
        for p in 0..PARTITIONS {
            let end = log_a.end(p).await.unwrap();
            assert_eq!(end.0, appended[p as usize].len() as u64);
            for group in PIPELINES {
                let at = committed(&log_a, group, p).await;
                if at < end {
                    behind.push((group, p, end.0 - at.0));
                }
            }
            if eos_sink.committed(p).map(|c| c.next) != Some(end) {
                behind.push(("eos sink", p, 0));
            }
        }
        let alo_missing: Vec<u64> = appended
            .iter()
            .flat_map(|lsns| alo_sink.missing(lsns))
            .collect();
        if behind.is_empty() && alo_missing.is_empty() {
            break;
        }
        for worker in &mut workers {
            worker.check_alive();
        }
        assert!(
            drain_started.elapsed() < DRAIN,
            "not caught up: behind {behind:?}, {} at-least-once changes undelivered",
            alo_missing.len()
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    let drain_secs = drain_started.elapsed().as_secs_f64();

    // Every appended entry was delivered: at least once, exactly once in order, or at least once
    // after the pause. None was skipped.
    for p in 0..PARTITIONS {
        let lsns = &appended[p as usize];
        assert!(alo_sink.missing(lsns).is_empty(), "alo lost entries of {p}");
        assert!(
            paused_sink.missing(lsns).is_empty(),
            "paused pipeline lost {} entries of {p}",
            paused_sink.missing(lsns).len()
        );
        let visible: Vec<u64> = eos_sink.visible(p).iter().map(lsn_of).collect();
        assert_eq!(
            visible.len(),
            lsns.len(),
            "exactly_once partition {p}: {} visible, {} appended",
            visible.len(),
            lsns.len()
        );
        assert!(
            visible == *lsns,
            "exactly_once partition {p} out of order or duplicated"
        );
    }
    for pipeline in PIPELINES {
        let discards = log_a.discards(pipeline, None, 100).await.unwrap();
        assert!(
            discards.is_empty(),
            "{pipeline} recorded discards: {discards:?}"
        );
    }

    // With everyone caught up, the janitors trim to the minimum committed offset: the start is
    // at most one append below it.
    let deadline = Instant::now() + Duration::from_secs(60);
    let mut starts;
    loop {
        let usage = log_a.usage().await.unwrap();
        starts = BTreeSet::new();
        let mut settled = true;
        for part in &usage.partitions {
            let mut min = Offset(u64::MAX);
            for group in PIPELINES {
                min = min.min(committed(&log_a, group, part.partition).await);
            }
            assert!(
                part.start <= min,
                "partition {}: start {} past the minimum committed {}",
                part.partition,
                part.start.0,
                min.0
            );
            settled &= min.0 - part.start.0 < APPEND_BATCH;
            starts.insert((part.partition, part.start.0, min.0));
        }
        if settled {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "never trimmed to the minimum: {starts:?}"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }

    for worker in workers {
        worker.stop().await;
    }
    for janitor in janitors {
        janitor.abort();
    }
    eprintln!(
        "appended {total} changes; drained in {drain_secs:.1}s; whole test {:.1}s; \
         (partition, start, min committed): {starts:?}",
        started.elapsed().as_secs_f64()
    );
}
