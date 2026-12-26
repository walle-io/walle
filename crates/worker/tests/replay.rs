//! Replays under `at_least_once` and `at_most_once`: a stored range of the log delivered again
//! beside live delivery. The lsn of a change equals its offset. Time is paused in most tests, so
//! a backoff or a rate costs nothing and is exact.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use tokio::sync::{Notify, watch};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use walle_core::cluster::{GuardClock, GuardControl, LeaseGuard, LeaseName, ManualClock};
use walle_core::control::PauseGate;
use walle_core::log::{
    ConsumerGroup, ConsumerLease, Floor, LogEntry, LogError, LogIdentity, LogStore, Offset,
    OffsetRange, OldestRetained, WriterLease,
};
use walle_core::parking::{ParkedFilter, ParkingStore as _};
use walle_core::replay::{
    HOLD_MEMBER, LossReport, NO_LIMIT, Replay, ReplayCounters, ReplayFailure, ReplayId,
    ReplayRange, ReplaySpec, ReplayState, ReplayStore as _, Selection, UndecodableKeys,
    Undelivered, WaitReason, Waiting,
};
use walle_core::schema::{Column, NewSchema, SchemaRegistry as _};
use walle_core::sink::{BatchOutcome, Delivery, DeliveryGuarantee, Sink, SinkError};
use walle_core::{
    Change, EnrichError, EnrichErrorKind, Enricher, Kill, Op, Origin, Position, PythonError, Row,
    SourceId, Value,
};
use walle_telemetry::WorkerMetrics;
use walle_telemetry::testing::MetricsCapture;
use walle_testkit::logs::Capture;
use walle_testkit::{
    FakePython, MemoryEnricher, MemoryLog, MemoryParking, MemoryReplays, MemorySchemaRegistry,
    change, python_out,
};
use walle_transform::{
    ColumnRule, EnrichConfig, ExplodeSpec, OnTransformError, TableSelection, Transform,
    TransformConfig,
};
use walle_worker::{
    FailurePolicy, ReplayContext, ReplayEnd, ReplayResult, ReplayStop, RetryPolicy, Worker,
    WorkerConfig, run_replay,
};

#[path = "replay/exactly_once.rs"]
mod exactly_once;

const PIPELINE: &str = "p";
const EPOCH: u64 = 7;
const BACKOFF: Duration = Duration::from_secs(1);

fn lsn_of(c: &Change) -> u64 {
    c.position.as_postgres().expect("postgres position").0
}

/// `public.t` rows are `(id)`, `public.orders` rows `(id, customer_id)`.
async fn registry() -> Arc<MemorySchemaRegistry> {
    let registry = Arc::new(MemorySchemaRegistry::new());
    let column = |name: &str, key: Option<u16>| Column {
        name: name.into(),
        type_name: "int8".into(),
        nullable: key.is_none(),
        key_ordinal: key,
        source: serde_json::Value::Null,
    };
    for (table, columns) in [
        ("t", vec![column("id", Some(1))]),
        (
            "orders",
            vec![column("id", Some(1)), column("customer_id", None)],
        ),
    ] {
        registry
            .register(NewSchema {
                source_id: SourceId::from("s"),
                namespace: "public".into(),
                table: table.into(),
                columns,
                first_position: Position::postgres(0, 0),
            })
            .await
            .unwrap();
    }
    registry
}

fn order(lsn: u64, id: i64, customer: i64) -> Change {
    Change {
        table: "orders".into(),
        after: Some(Row(vec![Value::Int(id), Value::Int(customer)])),
        ..change("s", lsn, id)
    }
}

/// Appends `changes` to `partition` as one stored batch.
async fn append(log: &dyn LogStore, partition: u32, changes: Vec<Change>) {
    let lease = WriterLease {
        writer: "test".into(),
        epoch: 1,
    };
    log.append(&lease, partition, changes).await.unwrap();
}

/// Appends changes with `keys` to `partition` as one stored batch, lsn == offset.
async fn fill(log: &dyn LogStore, partition: u32, keys: &[i64]) {
    let start = log.end(partition).await.unwrap().0;
    let changes = (start..).zip(keys).map(|(lsn, k)| change("s", lsn, *k));
    append(log, partition, changes.collect()).await;
}

fn range(partition: u32, from: u64, to: u64) -> ReplayRange {
    ReplayRange {
        partition,
        from: Offset(from),
        to: Offset(to),
        cursor: None,
    }
}

/// A running replay `rp-1` of `ranges`, whose hold is taken as its creation does.
async fn hold(log: &dyn LogStore, ranges: &[ReplayRange]) -> Replay {
    let replay = Replay {
        id: ReplayId("rp-1".into()),
        pipeline: PIPELINE.into(),
        target: None,
        namespace: SourceId::from("s"),
        selection: Selection::Offsets,
        ranges: ranges.to_vec(),
        tables: vec![],
        keys: Ok(vec![]),
        rate: None,
        state: ReplayState::Running,
        epoch: 0,
        counters: ReplayCounters::default(),
        undelivered: vec![],
        counted: false,
        waiting: None,
        failure: None,
        created_by: None,
        created_at: 0,
        updated_at: 0,
        finished_at: None,
    };
    let creator = ConsumerLease {
        member: HOLD_MEMBER.into(),
        epoch: 0,
    };
    for r in ranges {
        log.join_at(&replay.group(), &creator, r.partition, r.from)
            .await
            .unwrap();
    }
    replay
}

#[derive(Clone, Copy, PartialEq)]
enum Answer {
    Take,
    Retryable,
    Fatal,
    /// As [`Self::Retryable`], with a status.
    Busy,
    /// The whole call never returns.
    Hang,
    /// Taken, once the call may return ([`TestSink::gate`]).
    Wait,
    /// As [`Self::Retryable`], once the call may return.
    WaitAndFail,
}

/// `(partition, offset, output index)` of a sent output.
type Sent = (u32, u64, u32);

type Script = dyn Fn(&Change, usize) -> Answer + Send + Sync;

/// Records every call, and what it took. `script` answers per output, given how often that output
/// was sent before. After a key's first failure in a call its later outputs fail too.
struct TestSink {
    script: Box<Script>,
    calls: Mutex<Vec<Vec<Sent>>>,
    taken: Mutex<Vec<(Sent, Change)>>,
    at: Mutex<Vec<Instant>>,
    called: Notify,
    whole_batch: bool,
    /// Breaks the contract: takes a key's later outputs after a failed one.
    lax: bool,
    /// Breaks it too: answers for one change too few.
    short: bool,
    gate: Gate,
}

/// Holds whoever waits at it until it is opened.
struct Gate(watch::Sender<bool>);

impl Gate {
    fn new(open: bool) -> Self {
        Self(watch::channel(open).0)
    }

    fn set(&self, open: bool) {
        self.0.send_replace(open);
    }

    async fn pass(&self) {
        self.0.subscribe().wait_for(|open| *open).await.unwrap();
    }
}

impl TestSink {
    fn new(script: impl Fn(&Change, usize) -> Answer + Send + Sync + 'static) -> Arc<Self> {
        Arc::new(Self {
            script: Box::new(script),
            calls: Mutex::default(),
            taken: Mutex::default(),
            at: Mutex::default(),
            called: Notify::new(),
            whole_batch: false,
            lax: false,
            short: false,
            gate: Gate::new(false),
        })
    }

    fn ok() -> Arc<Self> {
        Self::new(|_, _| Answer::Take)
    }

    /// Answers `answer` for the change at each of `lsns` the first `times` times.
    fn failing(lsns: &'static [u64], answer: Answer, times: usize) -> Arc<Self> {
        Self::new(move |c, sent| {
            if lsns.contains(&lsn_of(c)) && sent < times {
                answer
            } else {
                Answer::Take
            }
        })
    }

    fn calls(&self) -> Vec<Vec<Sent>> {
        self.calls.lock().unwrap().clone()
    }

    /// The offsets of each call of `partition`.
    fn offsets(&self, partition: u32) -> Vec<Vec<u64>> {
        self.calls()
            .into_iter()
            .filter(|call| call[0].0 == partition)
            .map(|call| call.into_iter().map(|(_, offset, _)| offset).collect())
            .collect()
    }

    /// The offsets `partition`'s calls took, in order.
    fn taken(&self, partition: u32) -> Vec<u64> {
        let taken = self.taken.lock().unwrap();
        (taken.iter().filter(|((p, _, _), _)| *p == partition))
            .map(|((_, offset, _), _)| *offset)
            .collect()
    }

    fn changes(&self) -> Vec<Change> {
        let taken = self.taken.lock().unwrap();
        taken.iter().map(|(_, c)| c.clone()).collect()
    }

    /// Returns once `calls` calls were made.
    async fn until_calls(&self, calls: usize) {
        loop {
            let called = self.called.notified();
            if self.calls.lock().unwrap().len() >= calls {
                return;
            }
            called.await;
        }
    }
}

#[async_trait]
impl Sink for TestSink {
    fn kind(&self) -> &'static str {
        "test"
    }

    async fn deliver(&self, _: &[Change]) -> BatchOutcome {
        unreachable!("the worker delivers fenced")
    }

    async fn deliver_fenced(&self, batch: &[Change], delivery: Delivery<'_>) -> BatchOutcome {
        assert_eq!(delivery.pipeline, PIPELINE);
        let sent: Vec<Sent> = (batch.iter().zip(delivery.offsets))
            .map(|(c, offset)| (delivery.partition, *offset, c.output_index))
            .collect();
        let earlier = |s: &Sent| {
            let calls = self.calls.lock().unwrap();
            calls.iter().flatten().filter(|e| *e == s).count()
        };
        let answers: Vec<Answer> = (batch.iter().zip(&sent))
            .map(|(c, s)| (self.script)(c, earlier(s)))
            .collect();
        self.calls.lock().unwrap().push(sent.clone());
        self.at.lock().unwrap().push(Instant::now());
        self.called.notify_waiters();
        if answers.contains(&Answer::Hang) {
            std::future::pending::<()>().await;
        }
        if answers.contains(&Answer::Wait) || answers.contains(&Answer::WaitAndFail) {
            self.gate.pass().await;
        }
        let mut failed: HashSet<Bytes> = HashSet::new();
        let mut outcome: BatchOutcome = Vec::new();
        for (c, answer) in batch.iter().zip(answers) {
            let key = c.group_key();
            let result = match answer {
                _ if failed.contains(&key) && !self.lax => Err(SinkError::retryable("held back")),
                Answer::Take | Answer::Wait => Ok(()),
                Answer::Retryable | Answer::WaitAndFail => Err(SinkError::retryable("SECRET down")),
                Answer::Busy => Err(SinkError::retryable("SECRET busy").with_status(503)),
                Answer::Fatal => Err(SinkError::fatal("SECRET too large").with_status(413)),
                Answer::Hang => unreachable!(),
            };
            if result.is_err() {
                failed.insert(key);
            }
            outcome.push(result);
        }
        if self.short {
            outcome.pop();
            return outcome;
        }
        if self.whole_batch
            && let Some(error) = outcome.iter().find_map(|r| r.clone().err())
        {
            return batch.iter().map(|_| Err(error.clone())).collect();
        }
        let mut taken = self.taken.lock().unwrap();
        for ((c, s), result) in batch.iter().zip(sent).zip(&outcome) {
            if result.is_ok() {
                taken.push((s, c.clone()));
            }
        }
        outcome
    }
}

type Landed = Box<dyn Fn(u64) + Send>;

/// The log, with every read recorded and faults on demand.
struct ProbeLog {
    inner: Arc<MemoryLog>,
    /// `(partition, from, max)` of every read.
    reads: Mutex<Vec<(u32, u64, usize)>>,
    /// Offsets of every `commit_existing` that landed.
    commits: Mutex<Vec<(u32, u64)>>,
    /// Backend errors the next commits return without committing.
    fail_commits: AtomicU32,
    /// How many of the next reads of the log's identity fail.
    fail_identity: AtomicU32,
    /// How many of the next claims fail.
    fail_claims: AtomicU32,
    hang_reads: AtomicBool,
    /// Commits wait here, before they land.
    commit_gate: Gate,
    committing: Notify,
    /// Runs right after a commit landed, before its caller hears of it.
    landed: Mutex<Option<Landed>>,
}

impl ProbeLog {
    fn new(inner: Arc<MemoryLog>) -> Arc<Self> {
        Arc::new(Self {
            inner,
            reads: Mutex::default(),
            commits: Mutex::default(),
            fail_commits: AtomicU32::new(0),
            fail_identity: AtomicU32::new(0),
            fail_claims: AtomicU32::new(0),
            hang_reads: AtomicBool::new(false),
            commit_gate: Gate::new(true),
            committing: Notify::new(),
            landed: Mutex::default(),
        })
    }
}

/// No replay calls these: they start a group that has no row, or bring one back.
fn never<T>(what: &str) -> T {
    panic!("a replay must not call {what}")
}

#[async_trait]
impl LogStore for ProbeLog {
    fn partitions(&self) -> u32 {
        self.inner.partitions()
    }
    async fn identity(&self, group: &ConsumerGroup) -> Result<LogIdentity, LogError> {
        let left = self.fail_identity.load(Ordering::SeqCst);
        if left > 0 {
            self.fail_identity.store(left - 1, Ordering::SeqCst);
            return Err(LogError::Backend("SECRET away".into()));
        }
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
        self.inner.append(lease, partition, batch).await
    }
    async fn read(
        &self,
        partition: u32,
        from: Offset,
        max: usize,
    ) -> Result<Vec<LogEntry>, LogError> {
        self.reads.lock().unwrap().push((partition, from.0, max));
        if self.hang_reads.load(Ordering::SeqCst) {
            std::future::pending::<()>().await;
        }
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
        _: &ConsumerGroup,
        _: &ConsumerLease,
        _: u32,
        _: Offset,
    ) -> Result<(), LogError> {
        never("commit")
    }
    async fn committed(
        &self,
        group: &ConsumerGroup,
        partition: u32,
    ) -> Result<Option<Offset>, LogError> {
        self.inner.committed(group, partition).await
    }
    async fn join(&self, _: &ConsumerGroup, _: &ConsumerLease, _: u32) -> Result<Offset, LogError> {
        never("join")
    }
    async fn join_at(
        &self,
        _: &ConsumerGroup,
        _: &ConsumerLease,
        _: u32,
        _: Offset,
    ) -> Result<Offset, LogError> {
        never("join_at")
    }
    async fn claim(
        &self,
        _: &ConsumerGroup,
        _: &ConsumerLease,
        _: u32,
    ) -> Result<Offset, LogError> {
        never("claim")
    }
    async fn claim_existing(
        &self,
        group: &ConsumerGroup,
        lease: &ConsumerLease,
        partition: u32,
    ) -> Result<Option<Offset>, LogError> {
        let left = &self.fail_claims;
        if left
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
            .is_ok()
        {
            return Err(LogError::Backend("connection reset".into()));
        }
        self.inner.claim_existing(group, lease, partition).await
    }
    async fn commit_existing(
        &self,
        group: &ConsumerGroup,
        lease: &ConsumerLease,
        partition: u32,
        next: Offset,
    ) -> Result<(), LogError> {
        self.committing.notify_one();
        self.commit_gate.pass().await;
        let left = &self.fail_commits;
        if left
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
            .is_ok()
        {
            return Err(LogError::Backend("connection reset".into()));
        }
        self.inner
            .commit_existing(group, lease, partition, next)
            .await?;
        self.commits.lock().unwrap().push((partition, next.0));
        if let Some(landed) = &*self.landed.lock().unwrap() {
            landed(next.0);
        }
        Ok(())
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

fn config() -> WorkerConfig {
    WorkerConfig {
        max_batch: 4,
        failure: FailurePolicy {
            retry: RetryPolicy {
                initial: BACKOFF,
                max: BACKOFF,
                max_attempts: None,
                jitter: 0.0,
            },
            ..FailurePolicy::default()
        },
        // The live group: a replay must not use it.
        ..WorkerConfig::new(PIPELINE, live_group(), consumer("live", 1), vec![0])
    }
}

fn at_most_once() -> WorkerConfig {
    WorkerConfig {
        delivery: DeliveryGuarantee::AtMostOnce,
        ..config()
    }
}

fn live_group() -> ConsumerGroup {
    ConsumerGroup(PIPELINE.into())
}

fn consumer(member: &str, epoch: u64) -> ConsumerLease {
    ConsumerLease {
        member: member.into(),
        epoch,
    }
}

fn compile(config: TransformConfig) -> Arc<Transform> {
    Arc::new(Transform::compile(&config, &[]).unwrap())
}

/// Fails on key `9`, whose division by zero is an error, and drops key `8`.
fn failing_on_nine(on_transform_error: OnTransformError) -> Arc<Transform> {
    compile(TransformConfig {
        filter: Some("key.id != 8 && 10 / (key.id - 9) < 100".into()),
        on_transform_error,
        ..TransformConfig::default()
    })
}

struct Fixture {
    log: Arc<MemoryLog>,
    probe: Arc<ProbeLog>,
    registry: Arc<MemorySchemaRegistry>,
    sink: Arc<TestSink>,
    stop: ReplayStop,
    progress: Arc<Mutex<Vec<ReplayCounters>>>,
    losses: Arc<Mutex<Vec<LossReport>>>,
    /// What it was told that the replay waits for, each time.
    waits: Arc<Mutex<Vec<Option<Waiting>>>>,
}

impl Fixture {
    async fn new(partitions: u32, sink: Arc<TestSink>) -> Self {
        let log = Arc::new(MemoryLog::new(partitions));
        Self {
            probe: ProbeLog::new(log.clone()),
            log,
            registry: registry().await,
            sink,
            stop: ReplayStop::default(),
            progress: Arc::default(),
            losses: Arc::default(),
            waits: Arc::default(),
        }
    }

    /// One partition holding changes of `keys` in stored batches of five.
    async fn with_keys(keys: &[i64], sink: Arc<TestSink>) -> Self {
        let f = Self::new(1, sink).await;
        for batch in keys.chunks(5) {
            fill(&*f.log, 0, batch).await;
        }
        f
    }

    fn context(&self, config: WorkerConfig) -> ReplayContext {
        let progress = Arc::clone(&self.progress);
        let losses = Arc::clone(&self.losses);
        let waits = Arc::clone(&self.waits);
        ReplayContext::new(
            self.probe.clone(),
            self.registry.clone(),
            self.sink.clone(),
            config,
            consumer("m", EPOCH),
        )
        .with_jitter_seed(1)
        .with_progress(Arc::new(move |delta| progress.lock().unwrap().push(delta)))
        .with_on_loss(Arc::new(move |loss| losses.lock().unwrap().push(loss)))
        .with_on_waiting(Arc::new(move |w| waits.lock().unwrap().push(w)))
    }

    /// What it waits for now, as last told.
    fn waits_now(&self) -> Option<Waiting> {
        self.waits.lock().unwrap().last().cloned().flatten()
    }

    /// What a record that had `before` holds once it has every report of the runs since.
    fn recorded(&self, before: &[Undelivered]) -> Vec<Undelivered> {
        let mut recorded = before.to_vec();
        for report in self.losses.lock().unwrap().iter() {
            report.apply(&mut recorded);
        }
        recorded
    }

    async fn run(&self, replay: &Replay, config: WorkerConfig) -> ReplayResult {
        self.run_with(replay, self.context(config)).await
    }

    async fn run_with(&self, replay: &Replay, ctx: ReplayContext) -> ReplayResult {
        let run = run_replay(replay, ctx, self.stop.clone());
        tokio::time::timeout(Duration::from_secs(3600), run)
            .await
            .expect("the run ends")
    }

    fn spawn(&self, replay: &Replay, ctx: ReplayContext) -> tokio::task::JoinHandle<ReplayResult> {
        let (replay, stop) = (replay.clone(), self.stop.clone());
        tokio::spawn(async move { run_replay(&replay, ctx, stop).await })
    }

    async fn committed(&self, replay: &Replay, partition: u32) -> Option<u64> {
        let at = self.log.committed(&replay.group(), partition).await;
        at.unwrap().map(|at| at.0)
    }

    /// `result` ended as `end` with its cursors where the group's commits are.
    async fn ended(&self, replay: &Replay, result: &ReplayResult, end: &ReplayEnd) {
        assert_eq!(result.end, *end);
        for (partition, cursor) in &result.cursors {
            let committed = self.committed(replay, *partition).await;
            assert_eq!(committed, Some(cursor.0), "partition {partition}");
        }
    }
}

fn counters(delivered: u64, filtered: u64, skipped: u64) -> ReplayCounters {
    ReplayCounters {
        delivered,
        filtered,
        skipped,
    }
}

/// The failure is told while a sibling's batch, committed under `at_most_once`, still waits for its
/// sink: whoever records it need not wait for that answer.
#[tokio::test(start_paused = true)]
async fn a_failure_is_told_before_the_siblings_end() {
    let sink = TestSink::new(|change, _| match lsn_of(change) {
        1 => Answer::Fatal,
        _ => Answer::Wait,
    });
    let f = Fixture::new(2, sink).await;
    fill(&*f.log, 0, &[1, 2]).await;
    fill(&*f.log, 1, &[3]).await;
    let replay = hold(&*f.log, &[range(0, 1, 2), range(1, 0, 1)]).await;
    let told: Arc<Mutex<Vec<ReplayFailure>>> = Arc::default();
    let on_failure = {
        let told = told.clone();
        Arc::new(move |failure: &ReplayFailure| told.lock().unwrap().push(failure.clone()))
    };
    let config = WorkerConfig {
        delivery: DeliveryGuarantee::AtMostOnce,
        ..config()
    };
    let running = f.spawn(&replay, f.context(config).with_on_failure(on_failure));
    tokio::time::sleep(Duration::from_secs(5)).await;
    assert!(!running.is_finished(), "the sibling waits for its sink");
    let failure = told.lock().unwrap().clone();
    assert!(
        matches!(
            &failure[..],
            [ReplayFailure::Rejected {
                partition: 0,
                offset: Offset(1),
                ..
            }]
        ),
        "{failure:?}"
    );
    f.sink.gate.set(true);
    let result = running.await.unwrap();
    assert_eq!(result.end, ReplayEnd::Failed(failure[0].clone()));
    assert_eq!(told.lock().unwrap().len(), 1, "told once");
}

/// What is left counts log entries, those that are filtered included, from the committed cursors:
/// a resumed run does not start over at the whole range.
#[tokio::test(start_paused = true)]
async fn remaining_follows_the_cursors() {
    let sink = TestSink::new(|change, _| match lsn_of(change) {
        4.. => Answer::Wait,
        _ => Answer::Take,
    });
    let f = Fixture::with_keys(&[1, 2, 3, 4, 5, 6, 7, 8], sink).await;
    let replay = hold(&*f.log, &[range(0, 0, 8)]).await;
    let config = WorkerConfig {
        max_batch: 2,
        ..config()
    };
    let remaining = Arc::new(AtomicU64::new(0));
    let running = f.spawn(
        &replay,
        f.context(config.clone()).with_remaining(remaining.clone()),
    );
    tokio::time::sleep(Duration::from_secs(5)).await;
    assert_eq!(f.committed(&replay, 0).await, Some(4));
    assert_eq!(remaining.load(Ordering::Relaxed), 4);
    running.abort();
    // The next run, before its first report.
    let remaining = Arc::new(AtomicU64::new(0));
    let running = f.spawn(&replay, f.context(config).with_remaining(remaining.clone()));
    tokio::time::sleep(Duration::from_millis(10)).await;
    assert_eq!(remaining.load(Ordering::Relaxed), 4);
    f.sink.gate.set(true);
    running.await.unwrap();
    assert_eq!(remaining.load(Ordering::Relaxed), 0);
}

/// `result` failed at `offset` of `partition`; returns the reason, which has no row data.
fn rejected_at(result: &ReplayResult, partition: u32, offset: u64) -> String {
    let ReplayEnd::Failed(ReplayFailure::Rejected {
        partition: p,
        offset: at,
        reason,
    }) = &result.end
    else {
        panic!("expected a rejection, got {result:?}");
    };
    assert_eq!((*p, at.0), (partition, offset), "{reason}");
    assert!(!reason.contains("SECRET"), "{reason}");
    reason.clone()
}

fn fatal(result: &ReplayResult) -> &str {
    match &result.end {
        ReplayEnd::Failed(ReplayFailure::Fatal(error)) => error,
        other => panic!("expected a fatal failure, got {other:?}"),
    }
}

async fn both(test: impl AsyncFn(WorkerConfig)) {
    for config in [config(), at_most_once()] {
        test(config).await;
    }
}

#[tokio::test(start_paused = true)]
async fn replay_delivers_exactly_the_range_in_order() {
    both(async |config| {
        let f = Fixture::new(3, TestSink::ok()).await;
        for p in 0..3 {
            fill(&*f.log, p, &[1, 2, 3, 1, 2, 3, 1, 2, 3, 1]).await;
        }
        let replay = hold(&*f.log, &[range(0, 2, 9), range(2, 0, 10)]).await;
        let result = f.run(&replay, config).await;
        f.ended(&replay, &result, &ReplayEnd::Completed).await;
        assert_eq!(f.sink.taken(0), (2..9).collect::<Vec<_>>());
        assert_eq!(f.sink.taken(1), Vec::<u64>::new());
        assert_eq!(f.sink.taken(2), (0..10).collect::<Vec<_>>());
        assert_eq!(result.counters, counters(17, 0, 0));
        assert_eq!(
            result.cursors,
            BTreeMap::from([(0, Offset(9)), (2, Offset(10))])
        );
        // Every change says which replay sent it, under this run's epoch.
        for c in f.sink.changes() {
            let mark = c.replay.expect("marked");
            assert_eq!((mark.id.0.as_str(), mark.epoch), ("rp-1", EPOCH));
        }
        // The progress reported adds up.
        let reported = f
            .progress
            .lock()
            .unwrap()
            .iter()
            .map(|d| d.delivered)
            .sum::<u64>();
        assert_eq!(reported, 17);
    })
    .await;
}

/// The range ends inside a stored batch and inside a read, starts inside a stored batch, and the
/// log grows meanwhile: nothing at or past `to` is read or delivered.
#[tokio::test(start_paused = true)]
async fn replay_stops_at_to_while_live_appends_continue() {
    both(async |config| {
        let f = Fixture::new(1, TestSink::ok()).await;
        fill(&*f.log, 0, &[1, 2, 3, 4, 5, 6]).await;
        fill(&*f.log, 0, &[1, 2, 3, 4, 5, 6]).await;
        let replay = hold(&*f.log, &[range(0, 3, 9)]).await;
        let running = f.spawn(&replay, f.context(config));
        for _ in 0..20 {
            fill(&*f.log, 0, &[1, 2]).await;
            tokio::task::yield_now().await;
        }
        let result = running.await.unwrap();
        f.ended(&replay, &result, &ReplayEnd::Completed).await;
        assert_eq!(f.sink.offsets(0), [vec![3, 4, 5, 6], vec![7, 8]]);
        assert_eq!(*f.probe.reads.lock().unwrap(), [(0, 3, 4), (0, 7, 2)]);
        assert_eq!(f.committed(&replay, 0).await, Some(9));
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn an_empty_range_completes_without_a_read() {
    let f = Fixture::with_keys(&[1, 2, 3], TestSink::ok()).await;
    let replay = hold(&*f.log, &[range(0, 2, 2)]).await;
    let result = f.run(&replay, config()).await;
    f.ended(&replay, &result, &ReplayEnd::Completed).await;
    assert_eq!(result.cursors, BTreeMap::from([(0, Offset(2))]));
    assert!(f.probe.reads.lock().unwrap().is_empty());
    assert!(f.sink.calls().is_empty());
}

fn customer(required: bool) -> EnrichConfig {
    EnrichConfig {
        name: "customer".into(),
        tables: vec!["public.orders".into()],
        query: "SELECT id, name FROM customers WHERE id = ANY($1::int8[])".into(),
        key: "id".into(),
        join_on: "after.customer_id".into(),
        required,
        dsn: None,
        timeout: EnrichConfig::default_timeout(),
        max_connections: EnrichConfig::default_max_connections(),
    }
}

fn enriching(base: WorkerConfig, required: bool, enricher: &Arc<MemoryEnricher>) -> WorkerConfig {
    WorkerConfig {
        transform: compile(TransformConfig {
            enrich: vec![customer(required)],
            ..TransformConfig::default()
        }),
        enricher: Some(enricher.clone()),
        ..base
    }
}

/// Customers 1 to 3.
fn customers() -> Arc<MemoryEnricher> {
    let enricher = Arc::new(MemoryEnricher::new());
    for id in 1..=3 {
        let row = serde_json::json!({"id": id, "name": format!("c{id}")});
        enricher.insert("customer", &id.to_string(), row);
    }
    enricher
}

/// The selection is applied before the lookups: what it drops costs none.
#[tokio::test(start_paused = true)]
async fn replay_applies_tables_and_keys() {
    let f = Fixture::new(1, TestSink::ok()).await;
    let changes = vec![
        order(0, 10, 1),
        change("s", 1, 10),
        order(2, 11, 2),
        order(3, 10, 3),
        order(4, 11, 2),
        change("s", 5, 11),
    ];
    append(&*f.log, 0, changes).await;
    let mut replay = hold(&*f.log, &[range(0, 0, 6)]).await;
    replay.tables = vec!["public.orders".into()];
    let key = serde_json::json!({"id": 10});
    replay.keys = Ok(vec![key.as_object().unwrap().clone()]);
    let enricher = customers();
    let result = f.run(&replay, enriching(config(), false, &enricher)).await;
    f.ended(&replay, &result, &ReplayEnd::Completed).await;
    assert_eq!(f.sink.taken(0), [0, 3]);
    assert_eq!(result.counters, counters(2, 4, 0));
    let looked_up: Vec<String> = enricher.calls().into_iter().flat_map(|c| c.1).collect();
    assert_eq!(looked_up, ["1", "3"]);
}

#[tokio::test(start_paused = true)]
async fn replay_skips_backfill_rows_not_targeted() {
    let f = Fixture::new(1, TestSink::ok()).await;
    let row = |lsn, pipelines: Option<&[&str]>| Change {
        origin: Origin::Backfill {
            backfill_id: "b".into(),
            pipelines: pipelines.map(|names| names.iter().map(|n| (*n).to_owned()).collect()),
        },
        ..change("s", lsn, 1)
    };
    let changes = vec![
        row(0, Some(&["other"])),
        row(1, None),
        row(2, Some(&["other", PIPELINE])),
        change("s", 3, 1),
        row(4, Some(&["other"])),
    ];
    append(&*f.log, 0, changes).await;
    let replay = hold(&*f.log, &[range(0, 0, 5)]).await;
    let result = f.run(&replay, config()).await;
    f.ended(&replay, &result, &ReplayEnd::Completed).await;
    assert_eq!(f.sink.taken(0), [1, 2, 3]);
    // Like live delivery, a replay does not count what was never this pipeline's.
    assert_eq!(result.counters, counters(3, 0, 0));
    assert_eq!(result.cursors[&0], Offset(5));
}

/// Old entries against today's state: a table deselected since, a schema version the registry
/// forgot (positional names), and an enrichment row that is gone, under each policy.
#[tokio::test(start_paused = true)]
async fn replay_uses_current_config_for_old_entries() {
    for (required, on_error) in [
        (false, OnTransformError::Dead),
        (true, OnTransformError::Skip),
        (true, OnTransformError::Dead),
    ] {
        let f = Fixture::new(1, TestSink::ok()).await;
        let forgotten = Change {
            schema_version: 40,
            ..order(1, 11, 1)
        };
        let changes = vec![
            change("s", 0, 1),
            forgotten,
            order(2, 12, 99),
            order(3, 13, 2),
        ];
        append(&*f.log, 0, changes).await;
        let replay = hold(&*f.log, &[range(0, 0, 4)]).await;
        let transform = TransformConfig {
            tables: TableSelection {
                include: Some(vec!["public.orders".into()]),
                ..TableSelection::default()
            },
            enrich: vec![EnrichConfig {
                join_on: "'customer_id' in after ? after.customer_id : null".into(),
                ..customer(required)
            }],
            on_transform_error: on_error,
            ..TransformConfig::default()
        };
        let config = WorkerConfig {
            transform: compile(transform),
            enricher: Some(customers()),
            ..config()
        };
        let result = f.run(&replay, config).await;
        let sent = f.sink.changes();
        let names: Vec<String> = (sent[0].schema.as_ref().unwrap().columns.iter())
            .map(|c| c.name.clone())
            .collect();
        assert_eq!(names, ["1", "2"], "the forgotten version");
        match (required, on_error) {
            (false, _) => {
                f.ended(&replay, &result, &ReplayEnd::Completed).await;
                assert_eq!(f.sink.taken(0), [1, 2, 3]);
                assert_eq!(sent[1].enriched.as_ref().unwrap()["customer"], None);
                assert_eq!(result.counters, counters(3, 1, 0));
            }
            (true, OnTransformError::Skip) => {
                f.ended(&replay, &result, &ReplayEnd::Completed).await;
                assert_eq!(f.sink.taken(0), [1, 3]);
                assert_eq!(result.counters, counters(2, 1, 1));
            }
            (true, OnTransformError::Dead) => {
                let reason = rejected_at(&result, 0, 2);
                // The join value is row data.
                assert!(
                    reason.contains("enrich") && !reason.contains("99"),
                    "{reason}"
                );
                assert_eq!(f.sink.taken(0), [1]);
                assert_eq!(result.counters, counters(1, 1, 0));
                assert_eq!(result.cursors[&0], Offset(2));
            }
        }
    }
}

/// A rejection ends the replay there: what precedes it is delivered and committed, nothing is
/// parked or tombstoned, nothing more is sent.
#[tokio::test(start_paused = true)]
async fn replay_never_parks() {
    let sink = TestSink::failing(&[5], Answer::Fatal, usize::MAX);
    let f = Fixture::with_keys(&[1, 2, 3, 4, 5, 1, 6, 7, 8, 9], sink).await;
    let replay = hold(&*f.log, &[range(0, 0, 10)]).await;
    let result = f.run(&replay, config()).await;
    let reason = rejected_at(&result, 0, 5);
    assert_eq!(
        reason,
        "the test sink did not take the change (status 413); walle's log has its error"
    );
    f.ended(&replay, &result, &result.end).await;
    assert_eq!(result.cursors[&0], Offset(5));
    assert_eq!(result.counters, counters(5, 0, 0));
    // One call for each chunk, the second with the rejected change; none after it.
    assert_eq!(f.sink.offsets(0), [vec![0, 1, 2, 3], vec![4, 5, 6, 7]]);
}

/// Changes before the rejected one that failed for now are delivered first, so the cursor is the
/// rejected change's offset. What follows it is not sent again.
#[tokio::test(start_paused = true)]
async fn a_rejection_waits_for_the_changes_before_it() {
    let sink = TestSink::new(|c, sent| match lsn_of(c) {
        1 if sent < 3 => Answer::Retryable,
        2 => Answer::Fatal,
        3 => Answer::Retryable,
        _ => Answer::Take,
    });
    let f = Fixture::with_keys(&[1, 2, 3, 4, 5], sink).await;
    let replay = hold(&*f.log, &[range(0, 0, 5)]).await;
    let result = f.run(&replay, config()).await;
    rejected_at(&result, 0, 2);
    assert_eq!(result.cursors[&0], Offset(2));
    assert_eq!(result.counters, counters(2, 0, 0));
    assert_eq!(
        f.sink.offsets(0),
        [vec![0, 1, 2, 3], vec![1], vec![1], vec![1]]
    );
}

/// A failed change is sent again alone with its key's later ones, which never pass it; the rest is
/// not repeated, and the next chunk waits. `max_attempts` does not end it.
#[tokio::test(start_paused = true)]
async fn a_retry_sends_only_what_failed_in_key_order() {
    let sink = TestSink::failing(&[1], Answer::Retryable, 4);
    let f = Fixture::with_keys(&[1, 2, 2, 3, 2, 4], sink).await;
    let replay = hold(&*f.log, &[range(0, 0, 6)]).await;
    let mut config = config();
    config.failure.retry.max_attempts = Some(2);
    let started = Instant::now();
    let result = f.run(&replay, config).await;
    f.ended(&replay, &result, &ReplayEnd::Completed).await;
    assert_eq!(
        f.sink.offsets(0),
        [
            vec![0, 1, 2, 3],
            vec![1, 2],
            vec![1, 2],
            vec![1, 2],
            vec![1, 2],
            vec![4, 5]
        ]
    );
    assert_eq!(f.sink.taken(0), [0, 3, 1, 2, 4, 5]);
    assert_eq!(result.counters, counters(6, 0, 0));
    assert_eq!(started.elapsed(), 4 * BACKOFF);
    // What precedes the failed change is committed without waiting for it.
    assert_eq!(*f.probe.commits.lock().unwrap(), [(0, 1), (0, 4), (0, 6)]);
}

/// A sink that reports one outcome for the batch gets it again per key, as in live delivery.
#[tokio::test(start_paused = true)]
async fn a_retry_through_a_sink_without_per_message_outcomes() {
    let mut sink = TestSink::failing(&[1], Answer::Retryable, 3);
    Arc::get_mut(&mut sink).unwrap().whole_batch = true;
    let f = Fixture::with_keys(&[1, 2, 1, 2], sink).await;
    let replay = hold(&*f.log, &[range(0, 0, 4)]).await;
    let config = WorkerConfig {
        per_message_outcome: false,
        ..config()
    };
    let result = f.run(&replay, config).await;
    f.ended(&replay, &result, &ReplayEnd::Completed).await;
    assert_eq!(
        f.sink.offsets(0),
        [
            vec![0, 1, 2, 3],
            vec![0, 2],
            vec![1, 3],
            vec![1, 3],
            vec![1, 3]
        ]
    );
    assert_eq!(result.counters, counters(4, 0, 0));
}

/// `explode: [1, 2, 3]` for every change of `public.t`.
fn fanning() -> Arc<Transform> {
    compile(TransformConfig {
        columns: vec![ColumnRule {
            tables: vec!["public.t".into()],
            explode: Some(ExplodeSpec {
                expr: "[1, 2, 3]".into(),
                r#as: "n".into(),
            }),
            ..ColumnRule::default()
        }],
        ..TransformConfig::default()
    })
}

/// Every output of a fanned-out change is marked, only the outputs the sink did not take are sent
/// again, and the change counts once.
#[tokio::test(start_paused = true)]
async fn a_fanned_out_change_is_marked_and_counted_once() {
    let sink = TestSink::new(|c, sent| {
        if c.output_index == 1 && lsn_of(c) == 0 && sent == 0 {
            Answer::Retryable
        } else {
            Answer::Take
        }
    });
    let f = Fixture::with_keys(&[1, 2], sink).await;
    let replay = hold(&*f.log, &[range(0, 0, 2)]).await;
    let config = WorkerConfig {
        transform: fanning(),
        ..config()
    };
    let result = f.run(&replay, config).await;
    f.ended(&replay, &result, &ReplayEnd::Completed).await;
    assert_eq!(result.counters, counters(2, 0, 0));
    assert_eq!(f.sink.calls()[1], [(0, 0, 1), (0, 0, 2)]);
    let sent = f.sink.changes();
    assert_eq!(sent.len(), 6);
    assert!(sent.iter().all(|c| c.replay.is_some()));
}

/// `on_transform_error`: `skip` counts the change, `dead` ends the replay before it.
#[tokio::test(start_paused = true)]
async fn a_transform_failure_is_skipped_or_ends_the_replay() {
    both(async |base| {
        let f = Fixture::with_keys(&[1, 8, 9, 2, 9, 3], TestSink::ok()).await;
        let replay = hold(&*f.log, &[range(0, 0, 6)]).await;
        let config = WorkerConfig {
            transform: failing_on_nine(OnTransformError::Skip),
            ..base.clone()
        };
        let result = f.run(&replay, config).await;
        f.ended(&replay, &result, &ReplayEnd::Completed).await;
        assert_eq!(f.sink.taken(0), [0, 3, 5]);
        assert_eq!(result.counters, counters(3, 1, 2));

        let f = Fixture::with_keys(&[1, 8, 9, 2, 9, 3], TestSink::ok()).await;
        let replay = hold(&*f.log, &[range(0, 0, 6)]).await;
        let config = WorkerConfig {
            transform: failing_on_nine(OnTransformError::Dead),
            ..base
        };
        let result = f.run(&replay, config).await;
        let reason = rejected_at(&result, 0, 2);
        assert!(reason.contains("stage filter"), "{reason}");
        assert_eq!(result.cursors[&0], Offset(2));
        assert_eq!(f.sink.taken(0), [0]);
        assert_eq!(result.counters, counters(1, 1, 0));
    })
    .await;
}

fn lookup_error() -> EnrichError {
    EnrichError {
        kind: EnrichErrorKind::Connect,
        message: "SECRET host is down".into(),
    }
}

/// A failed lookup is retried like an outage: the changes that need no lookup go on, except those
/// of a key that waits.
#[tokio::test(start_paused = true)]
async fn a_failed_lookup_is_retried_at_least_once() {
    let f = Fixture::new(1, TestSink::ok()).await;
    let other = Change {
        table: "orders".into(),
        after: None,
        op: Op::Delete,
        ..change("s", 2, 10)
    };
    let changes = vec![change("s", 0, 1), order(1, 10, 1), other, change("s", 3, 2)];
    append(&*f.log, 0, changes).await;
    let replay = hold(&*f.log, &[range(0, 0, 4)]).await;
    let enricher = customers();
    enricher.fail_next(lookup_error());
    enricher.fail_next(lookup_error());
    let mut config = enriching(config(), false, &enricher);
    config.failure.retry.max_attempts = Some(1);
    let started = Instant::now();
    let result = f.run(&replay, config).await;
    f.ended(&replay, &result, &ReplayEnd::Completed).await;
    assert_eq!(f.sink.taken(0), [0, 3, 1, 2]);
    assert_eq!(started.elapsed(), 2 * BACKOFF);
    assert_eq!(result.counters, counters(4, 0, 0));
}

fn with_python(
    f: &Fixture,
    step: FakePython,
    config: WorkerConfig,
) -> (ReplayContext, Arc<FakePython>) {
    let step = Arc::new(step);
    let ctx = f.context(WorkerConfig {
        python: Some(Arc::new(FakePython::new())),
        ..config
    });
    (ctx.with_python(step.clone()), step)
}

/// Fails key 9, filters key 8 and kills the first `kills` calls of the change at offset 1.
fn python(kills: u64) -> FakePython {
    let killed = AtomicU64::new(0);
    FakePython::new()
        .function("f", Duration::from_secs(60), move |c| match c.key.0[0] {
            _ if lsn_of(c) == 1 && killed.fetch_add(1, Ordering::SeqCst) < kills => {
                Err(PythonError::killed(Kill::Timeout, "SECRET"))
            }
            Value::Int(8) => Ok(vec![]),
            Value::Int(9) => Err(PythonError::failed("f: ValueError: SECRET")),
            _ => Ok(vec![python_out(c.clone())]),
        })
        .kills_on_timeout(true)
}

#[tokio::test]
async fn python_runs_on_selected_changes_only_and_its_outputs_are_marked() {
    let f = Fixture::with_keys(&[1, 8, 2, 3], TestSink::ok()).await;
    let mut replay = hold(&*f.log, &[range(0, 0, 4)]).await;
    replay.tables = vec!["public.t".into()];
    let key = |id: i64| serde_json::json!({"id": id}).as_object().unwrap().clone();
    replay.keys = Ok(vec![key(1), key(8), key(2)]);
    let (ctx, step) = with_python(&f, python(0), config());
    let result = f.run_with(&replay, ctx).await;
    f.ended(&replay, &result, &ReplayEnd::Completed).await;
    assert_eq!(f.sink.taken(0), [0, 2]);
    assert_eq!(result.counters, counters(2, 2, 0));
    let called: Vec<u64> = step.calls().iter().map(|(_, c)| lsn_of(c)).collect();
    assert_eq!(called, [0, 1, 2]);
    assert!(f.sink.changes().iter().all(|c| c.replay.is_some()));
    assert_eq!(step.holds().first(), Some(&1));
    assert_eq!(step.holds().last(), Some(&0));
}

/// A Python call that does not finish is tried `max_attempts` times, then ends the replay there;
/// one that recovers before that does not.
#[tokio::test]
async fn a_python_call_that_keeps_timing_out_ends_the_replay() {
    for (kills, max) in [(3, Some(3)), (2, Some(3)), (5, None)] {
        let f = Fixture::with_keys(&[1, 7, 2, 7], TestSink::ok()).await;
        let replay = hold(&*f.log, &[range(0, 0, 4)]).await;
        let mut config = config();
        config.failure.retry = RetryPolicy {
            initial: Duration::from_millis(1),
            max: Duration::from_millis(1),
            max_attempts: max,
            jitter: 0.0,
        };
        // The change at 3 has the same key, and its own calls finish: it waits for the one at 1.
        let step = python(kills);
        let (ctx, _) = with_python(&f, step, config);
        let result = f.run_with(&replay, ctx).await;
        if Some(kills) == max.map(u64::from) {
            let reason = rejected_at(&result, 0, 1);
            assert!(reason.contains("3 attempt"), "{reason}");
            assert_eq!(result.cursors[&0], Offset(1));
            assert_eq!(result.counters, counters(1, 0, 0));
        } else {
            f.ended(&replay, &result, &ReplayEnd::Completed).await;
            assert_eq!(result.counters, counters(4, 0, 0));
            let taken = f.sink.taken(0);
            let at = |lsn| taken.iter().position(|t| *t == lsn);
            assert!(at(1) < at(3), "{taken:?}");
        }
    }
}

/// P24: under `at_most_once` nothing is retried. Whatever keeps a change from the sink ends the
/// replay at it.
#[tokio::test]
async fn at_most_once_retries_nothing() {
    // The sink's failure, for now or for good, is known after the commit: the batch is spent.
    for (answer, status) in [(Answer::Retryable, ""), (Answer::Fatal, " (status 413)")] {
        let sink = TestSink::failing(&[5], answer, 1);
        let f = Fixture::with_keys(&[1, 2, 3, 4, 5, 6, 7, 6, 8, 9], sink).await;
        let replay = hold(&*f.log, &[range(0, 0, 10)]).await;
        let result = f.run(&replay, at_most_once()).await;
        let reason = rejected_at(&result, 0, 5);
        assert!(reason.contains(&format!("change{status};")), "{reason}");
        assert_eq!(f.sink.offsets(0), [vec![0, 1, 2, 3], vec![4, 5, 6, 7]]);
        assert_eq!(f.sink.taken(0), [0, 1, 2, 3, 4, 6]);
        assert_eq!(result.counters, counters(6, 0, 0));
        assert_eq!(result.cursors[&0], Offset(8));
        assert_eq!(f.committed(&replay, 0).await, Some(8));
    }

    // Also through a sink without per-message outcomes: the batch is not sent again per key.
    let mut sink = TestSink::failing(&[1], Answer::Retryable, 1);
    Arc::get_mut(&mut sink).unwrap().whole_batch = true;
    let f = Fixture::with_keys(&[1, 2, 3], sink).await;
    let replay = hold(&*f.log, &[range(0, 0, 3)]).await;
    let per_key = WorkerConfig {
        per_message_outcome: false,
        ..at_most_once()
    };
    let result = f.run(&replay, per_key).await;
    rejected_at(&result, 0, 0);
    assert_eq!(f.sink.calls().len(), 1);
    assert_eq!(result.counters, counters(0, 0, 0));

    // A failed lookup and a Python call that did not finish are known before the commit.
    let f = Fixture::new(1, TestSink::ok()).await;
    let changes = vec![change("s", 0, 1), order(1, 10, 1), change("s", 2, 2)];
    append(&*f.log, 0, changes).await;
    let replay = hold(&*f.log, &[range(0, 0, 3)]).await;
    let enricher = customers();
    enricher.fail_next(lookup_error());
    let result = f
        .run(&replay, enriching(at_most_once(), false, &enricher))
        .await;
    let reason = rejected_at(&result, 0, 1);
    assert!(reason.contains("lookup"), "{reason}");
    assert_eq!((f.sink.taken(0), enricher.calls().len()), (vec![0], 1));
    assert_eq!(result.cursors[&0], Offset(1));

    let f = Fixture::with_keys(&[1, 7, 2], TestSink::ok()).await;
    let replay = hold(&*f.log, &[range(0, 0, 3)]).await;
    let (ctx, _) = with_python(&f, python(1), at_most_once());
    let result = f.run_with(&replay, ctx).await;
    rejected_at(&result, 0, 1);
    assert_eq!(f.sink.taken(0), [0]);
    assert_eq!(result.cursors[&0], Offset(1));

    // A sink that answers for another number of changes: what it took is unknown.
    struct Short;
    #[async_trait]
    impl Sink for Short {
        fn kind(&self) -> &'static str {
            "short"
        }
        async fn deliver(&self, _: &[Change]) -> BatchOutcome {
            vec![Ok(())]
        }
    }
    for config in [config(), at_most_once()] {
        let f = Fixture::with_keys(&[1, 2, 3], TestSink::ok()).await;
        let replay = hold(&*f.log, &[range(0, 0, 3)]).await;
        let lease = consumer("m", EPOCH);
        let ctx = ReplayContext::new(
            f.probe.clone(),
            f.registry.clone(),
            Arc::new(Short),
            config,
            lease,
        );
        let result = f.run_with(&replay, ctx).await;
        assert!(fatal(&result).contains("1 results for 3 changes"));
        assert_eq!(result.counters, counters(0, 0, 0));
    }
}

/// A commit that fails for a while is redone; under `at_most_once` the batch it covers is neither
/// lost nor sent before it landed.
#[tokio::test(start_paused = true)]
async fn a_failed_commit_is_retried() {
    both(async |config| {
        let f = Fixture::with_keys(&[1, 2, 3, 4, 5, 6], TestSink::ok()).await;
        let replay = hold(&*f.log, &[range(0, 0, 6)]).await;
        f.probe.fail_commits.store(3, Ordering::SeqCst);
        let result = f.run(&replay, config).await;
        f.ended(&replay, &result, &ReplayEnd::Completed).await;
        assert_eq!(f.sink.offsets(0), [vec![0, 1, 2, 3], vec![4, 5]]);
        assert_eq!(result.counters, counters(6, 0, 0));
    })
    .await;
}

/// The run stops inside the second sink call and another one resumes: the call's batch is
/// repeated, nothing else.
#[tokio::test(start_paused = true)]
async fn replay_at_least_once_crash_repeats_at_most_one_batch() {
    let sink = TestSink::failing(&[5], Answer::Hang, 1);
    let f = Fixture::with_keys(&[1, 2, 3, 4, 5, 6, 7, 8, 9, 10], sink).await;
    let replay = hold(&*f.log, &[range(0, 0, 10)]).await;
    let crashed = f.spawn(&replay, f.context(config()));
    f.sink.until_calls(2).await;
    crashed.abort();
    assert!(crashed.await.unwrap_err().is_cancelled());
    let result = f.run(&replay, config()).await;
    f.ended(&replay, &result, &ReplayEnd::Completed).await;
    let calls = f.sink.offsets(0);
    assert_eq!(
        calls,
        [
            vec![0, 1, 2, 3],
            vec![4, 5, 6, 7],
            vec![4, 5, 6, 7],
            vec![8, 9]
        ]
    );
    assert_eq!(result.counters, counters(6, 0, 0), "of this run only");
}

#[tokio::test(start_paused = true)]
async fn replay_at_most_once_crash_loses_at_most_one_batch() {
    let sink = TestSink::failing(&[5], Answer::Hang, 1);
    let f = Fixture::with_keys(&[1, 2, 3, 4, 5, 6, 7, 8, 9, 10], sink).await;
    let replay = hold(&*f.log, &[range(0, 0, 10)]).await;
    let crashed = f.spawn(&replay, f.context(at_most_once()));
    f.sink.until_calls(2).await;
    crashed.abort();
    assert!(crashed.await.unwrap_err().is_cancelled());
    let result = f.run(&replay, at_most_once()).await;
    f.ended(&replay, &result, &ReplayEnd::Completed).await;
    assert_eq!(f.sink.taken(0), [0, 1, 2, 3, 8, 9]);
    assert_eq!(f.sink.calls().len(), 3);
}

/// Paused before it starts, and between two attempts of a chunk: nothing is read or sent.
#[tokio::test(start_paused = true)]
async fn replay_waits_while_pipeline_paused() {
    let sink = TestSink::failing(&[0], Answer::Retryable, 1);
    let f = Fixture::with_keys(&[1, 2, 3, 4, 5, 6], sink).await;
    let replay = hold(&*f.log, &[range(0, 0, 6)]).await;
    let (pause, gate) = watch::channel(true);
    let ctx = f.context(config()).with_pause(PauseGate::new(gate));
    let running = f.spawn(&replay, ctx);
    let hour = Duration::from_secs(3600);
    tokio::time::sleep(hour).await;
    assert!(f.probe.reads.lock().unwrap().is_empty());
    pause.send(false).unwrap();
    f.sink.until_calls(1).await;
    pause.send(true).unwrap();
    tokio::time::sleep(hour).await;
    assert_eq!(f.sink.calls().len(), 1);
    pause.send(false).unwrap();
    let result = running.await.unwrap();
    f.ended(&replay, &result, &ReplayEnd::Completed).await;
    assert_eq!(f.sink.offsets(0), [vec![0, 1, 2, 3], vec![0], vec![4, 5]]);
}

/// A pause that arrives while the replay waits for its rate holds the changes it waited for.
#[tokio::test(start_paused = true)]
async fn a_pause_during_the_rate_wait_holds_the_replay() {
    let f = Fixture::with_keys(&[1, 2], TestSink::ok()).await;
    let mut replay = hold(&*f.log, &[range(0, 0, 2)]).await;
    replay.rate = Some(1);
    let (pause, gate) = watch::channel(false);
    let ctx = f.context(at_most_once()).with_pause(PauseGate::new(gate));
    let running = f.spawn(&replay, ctx);
    tokio::time::sleep(Duration::from_millis(500)).await;
    pause.send(true).unwrap();
    tokio::time::sleep(Duration::from_secs(60)).await;
    assert!(f.sink.calls().is_empty());
    assert_eq!(f.committed(&replay, 0).await, Some(0));
    pause.send(false).unwrap();
    assert_eq!(running.await.unwrap().end, ReplayEnd::Completed);
}

/// The live worker runs beside a replay of the same partition, with a parked change of a blocked
/// key: its offsets, parked rows, tombstones and metrics are as without the replay, which delivers
/// the blocked key's changes too.
#[tokio::test]
async fn live_offsets_untouched_by_replay() {
    let snapshot = async |replayed: bool| {
        // The live delivery of offset 1 (key 2) fails; a replayed one does not.
        let sink = TestSink::new(|c, _| {
            if c.replay.is_none() && lsn_of(c) == 1 {
                Answer::Retryable
            } else {
                Answer::Take
            }
        });
        let f = Fixture::with_keys(&[1, 2, 3, 2, 1], sink).await;
        let capture = MetricsCapture::new();
        let parking = Arc::new(MemoryParking::new());
        let mut config = config();
        config.failure.retry.initial = Duration::from_secs(3600);
        config.failure.retry.max = Duration::from_secs(3600);
        let worker = Worker::new(
            f.log.clone(),
            parking.clone(),
            f.registry.clone(),
            f.sink.clone(),
            config.clone(),
        )
        .with_metrics(WorkerMetrics::new(&capture.meter()));
        let shutdown = CancellationToken::new();
        let live = tokio::spawn({
            let shutdown = shutdown.clone();
            async move { worker.run(shutdown).await }
        });
        let live_at = async |at: u64| {
            while f.log.committed(&live_group(), 0).await.unwrap() != Some(Offset(at)) {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        };
        live_at(5).await;
        if replayed {
            let replay = hold(&*f.log, &[range(0, 0, 5)]).await;
            let running = f.spawn(&replay, f.context(config));
            // Live goes on meanwhile.
            fill(&*f.log, 0, &[4, 2, 5]).await;
            let result = running.await.unwrap();
            f.ended(&replay, &result, &ReplayEnd::Completed).await;
            assert_eq!(result.counters, counters(5, 0, 0));
        } else {
            fill(&*f.log, 0, &[4, 2, 5]).await;
        }
        live_at(8).await;
        shutdown.cancel();
        live.await.unwrap().unwrap();
        let filter = ParkedFilter {
            status: None,
            partition: None,
            after: None,
            limit: 100,
        };
        let parked = parking.list(PIPELINE, filter).await.unwrap();
        let parked: Vec<_> = (parked.into_iter())
            .map(|e| (e.log_offset.0, e.attempts, e.change))
            .collect();
        assert!(parked.iter().all(|(_, _, change)| change.replay.is_none()));
        let metrics = capture.collect().await;
        let deliveries = |outcome| {
            let labels = [
                ("pipeline", PIPELINE),
                ("sink", "unknown"),
                ("outcome", outcome),
            ];
            metrics.counter("walle.deliveries", &labels)
        };
        let live_taken: Vec<u64> = (f.sink.changes().iter())
            .filter(|c| c.replay.is_none())
            .map(lsn_of)
            .collect();
        (
            parked,
            parking.tombstones(PIPELINE, 100).await.unwrap(),
            f.log.committed(&live_group(), 0).await.unwrap(),
            f.log.floor(&live_group(), 0).await.unwrap(),
            [deliveries("ok"), deliveries("retryable")],
            live_taken,
        )
    };
    let with = snapshot(true).await;
    let without = snapshot(false).await;
    assert_eq!(with, without);
    assert_eq!(with.0.len(), 3, "key 2's changes are parked");
    assert!(with.4[0].is_some());
}

/// At the start: no row, a cursor outside the range, a floor, a trimmed cursor. Nothing is
/// delivered and nothing written.
#[tokio::test(start_paused = true)]
async fn a_replay_whose_hold_is_broken_does_not_start() {
    both(async |config| {
        let start = async || {
            let f = Fixture::with_keys(&[1, 2, 3, 4, 5, 6, 7, 8, 9, 10], TestSink::ok()).await;
            let replay = hold(&*f.log, &[range(0, 5, 8)]).await;
            (f, replay)
        };
        let failed = async |f: &Fixture, replay: &Replay, why: &str| {
            let result = f.run(replay, config.clone()).await;
            assert!(fatal(&result).contains(why), "{result:?}");
            assert!(f.sink.calls().is_empty());
            assert_eq!(result.counters, counters(0, 0, 0));
        };

        let (f, replay) = start().await;
        let elsewhere = Replay {
            id: ReplayId("rp-2".into()),
            ..replay.clone()
        };
        failed(&f, &elsewhere, "p~rp-2 has no committed offset").await;
        assert_eq!(f.committed(&elsewhere, 0).await, None);

        for (from, to) in [(6, 8), (0, 4)] {
            let outside = Replay {
                ranges: vec![range(0, from, to)],
                ..replay.clone()
            };
            failed(&f, &outside, "cursor 5 is outside its range").await;
        }

        // Even a floor below the cursor: something treats the group as one that may skip.
        f.log.test_set_floor("p~rp-1", 0, Offset(1)).await;
        failed(&f, &replay, "discard floor").await;
        assert_eq!(f.committed(&replay, 0).await, Some(5));

        let (f, replay) = start().await;
        f.log.test_trim_unchecked(0, Offset(10)).await;
        failed(&f, &replay, "was trimmed").await;
        assert_eq!(f.committed(&replay, 0).await, Some(5));
    })
    .await;
}

/// The same in mid-run, while a chunk is being delivered: the run ends at the next commit or
/// read, and what was committed stays committed.
#[tokio::test(start_paused = true)]
async fn a_hold_broken_in_mid_run_ends_the_replay() {
    #[derive(Clone, Copy, PartialEq)]
    enum Break {
        Row,
        Floor,
        Trim,
    }
    for (how, why) in [
        (Break::Row, "has no committed offset"),
        (Break::Floor, "discard floor"),
        (Break::Trim, "was trimmed"),
    ] {
        // The first attempt at offset 0 fails, so the run waits out a backoff inside chunk 1.
        let sink = TestSink::failing(&[0], Answer::Retryable, 1);
        let f = Fixture::with_keys(&[1, 2, 3, 4, 5, 6, 7, 8, 9, 10], sink).await;
        let replay = hold(&*f.log, &[range(0, 0, 10)]).await;
        let running = f.spawn(&replay, f.context(config()));
        f.sink.until_calls(1).await;
        match how {
            Break::Row => forget(&f.log, &replay).await,
            Break::Floor => f.log.test_set_floor("p~rp-1", 0, Offset(0)).await,
            Break::Trim => f.log.test_trim_unchecked(0, Offset(5)).await,
        }
        let result = running.await.unwrap();
        assert!(fatal(&result).contains(why), "{result:?}");
        assert_eq!(f.sink.offsets(0), [vec![0, 1, 2, 3], vec![0]]);
        let committed = f.committed(&replay, 0).await;
        if how == Break::Row {
            // The commit did not bring the hold back.
            assert_eq!(committed, None);
            assert_eq!(result.counters, counters(0, 0, 0));
        } else {
            assert_eq!(committed, Some(4));
            assert_eq!(result.counters, counters(4, 0, 0));
        }
    }
}

/// An operator cancels the replay in its store while a sink call is out: the runner, which has not
/// heard of it, commits into nothing, and the partition is not held again.
#[tokio::test(start_paused = true)]
async fn a_commit_after_a_cancel_recreates_nothing() {
    both(async |config| {
        let sink = TestSink::new(|_, _| Answer::Take);
        let f = Fixture::with_keys(&[1, 2, 3, 4, 5, 6, 7, 8], sink).await;
        let store = MemoryReplays::new(f.log.clone());
        let spec = ReplaySpec {
            pipeline: PIPELINE.into(),
            target: None,
            selection: Selection::Offsets,
            ranges: vec![range(0, 0, 8)],
            tables: vec![],
            keys: vec![],
            rate: Some(4),
            from_log_start: false,
        };
        let namespace = SourceId::from(MemoryLog::DEFAULT_NAMESPACE);
        let created = store.create(&namespace, spec, None).await.unwrap();
        let replay = store
            .claim_running(&created.id, EPOCH, NO_LIMIT)
            .await
            .unwrap();
        let running = f.spawn(&replay, f.context(config));
        // The second chunk waits for the rate.
        f.sink.until_calls(1).await;
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert_eq!(f.committed(&replay, 0).await, Some(4));
        store.cancel(&replay.id).await.unwrap();
        assert_eq!(f.committed(&replay, 0).await, None);
        let result = running.await.unwrap();
        assert!(fatal(&result).contains("no committed offset"), "{result:?}");
        assert_eq!(f.committed(&replay, 0).await, None);
        assert_eq!(result.counters, counters(4, 0, 0));
        assert!(store.release_ended().await.unwrap().is_empty());
    })
    .await;
}

async fn forget(log: &MemoryLog, replay: &Replay) {
    use walle_core::retention::{ForgetBy, LogRetention as _};
    log.forget_group(&replay.group().0, ForgetBy::Grace)
        .await
        .unwrap();
}

fn guard() -> (GuardControl, LeaseGuard) {
    let clock: Arc<dyn GuardClock> = Arc::new(ManualClock::new());
    let name = LeaseName::Partition {
        pipeline: PIPELINE.into(),
        partition: 0,
    };
    // Longer than any test sleeps: the clock follows tokio's.
    let deadline = clock.now() + Duration::from_secs(100_000);
    LeaseGuard::issue(name, EPOCH, deadline, clock)
}

/// Losing the lease, being asked for it and being fenced by a newer runner end the run, but do not
/// fail the replay; the commits of the runner that lost are refused.
#[tokio::test(start_paused = true)]
async fn a_lost_lease_is_not_a_failure() {
    for revoke in [false, true] {
        let sink = TestSink::failing(&[5], Answer::Hang, 1);
        let f = Fixture::with_keys(&[1, 2, 3, 4, 5, 6, 7, 8], sink).await;
        let replay = hold(&*f.log, &[range(0, 0, 8)]).await;
        let (control, guard) = guard();
        let ctx = f.context(config()).with_guard(guard);
        let running = f.spawn(&replay, ctx);
        f.sink.until_calls(2).await;
        if revoke {
            control.request_revoke();
        } else {
            control.mark_lost();
        }
        let result = running.await.unwrap();
        let end = if revoke {
            ReplayEnd::Revoked
        } else {
            ReplayEnd::LeaseLost
        };
        f.ended(&replay, &result, &end).await;
        assert_eq!(result.cursors[&0], Offset(4));
    }

    let sink = TestSink::failing(&[0], Answer::Retryable, 1);
    let f = Fixture::with_keys(&[1, 2, 3], sink).await;
    let replay = hold(&*f.log, &[range(0, 0, 3)]).await;
    let running = f.spawn(&replay, f.context(config()));
    f.sink.until_calls(1).await;
    let newer = consumer("n", EPOCH + 1);
    let claimed = f.log.claim_existing(&replay.group(), &newer, 0).await;
    assert_eq!(claimed.unwrap(), Some(Offset(0)));
    let result = running.await.unwrap();
    f.ended(&replay, &result, &ReplayEnd::LeaseLost).await;
    assert_eq!(f.committed(&replay, 0).await, Some(0));
}

/// The lease runs out while the last commit lands: the loop is done, but this member may no longer
/// say so.
#[tokio::test(start_paused = true)]
async fn a_range_finished_without_the_lease_is_not_completed() {
    both(async |config| {
        let f = Fixture::with_keys(&[1, 2, 3], TestSink::ok()).await;
        let replay = hold(&*f.log, &[range(0, 0, 3)]).await;
        let (control, guard) = guard();
        let ctx = f.context(config).with_guard(guard);
        *f.probe.landed.lock().unwrap() = Some(Box::new(move |_| control.mark_lost()));
        let result = f.run_with(&replay, ctx).await;
        f.ended(&replay, &result, &ReplayEnd::LeaseLost).await;
        assert_eq!(f.committed(&replay, 0).await, Some(3));
    })
    .await;
}

/// A cancel, and under `at_least_once` a shutdown, ends the run at once from every wait, with
/// nothing committed that was not delivered.
#[tokio::test(start_paused = true)]
async fn cancel_ends_every_wait() {
    #[derive(Clone, Copy, Debug, PartialEq)]
    enum Wait {
        Backoff,
        Rate,
        Pause,
        SinkCall,
        Read,
        CommitBackoff,
        Lookup,
    }
    /// Never answers.
    struct Silent;
    #[async_trait]
    impl Enricher for Silent {
        async fn lookup(
            &self,
            _: &str,
            _: &[String],
        ) -> Result<HashMap<String, serde_json::Value>, EnrichError> {
            std::future::pending().await
        }
    }
    let waits = [
        Wait::Backoff,
        Wait::Rate,
        Wait::Pause,
        Wait::SinkCall,
        Wait::Read,
        Wait::CommitBackoff,
        Wait::Lookup,
    ];
    let cases = waits.into_iter().flat_map(|w| [(w, false), (w, true)]);
    for (wait, shutdown) in cases {
        let sink = TestSink::new(move |_, _| match wait {
            Wait::Backoff => Answer::Retryable,
            Wait::SinkCall => Answer::Hang,
            _ => Answer::Take,
        });
        let f = Fixture::new(1, sink).await;
        let orders = (0..3).map(|lsn| order(lsn, 1, 1));
        append(&*f.log, 0, orders.collect()).await;
        let mut replay = hold(&*f.log, &[range(0, 0, 3)]).await;
        let mut config = config();
        if wait == Wait::Lookup {
            config = WorkerConfig {
                enricher: Some(Arc::new(Silent)),
                ..enriching(config, false, &customers())
            };
        }
        config.failure.retry.initial = Duration::from_secs(3600);
        config.failure.retry.max = Duration::from_secs(3600);
        replay.rate = (wait == Wait::Rate).then_some(1);
        if wait == Wait::Rate {
            // Three selected changes at one a second: cancelled before the first.
            config.max_batch = 1;
        }
        f.probe
            .hang_reads
            .store(wait == Wait::Read, Ordering::SeqCst);
        if wait == Wait::CommitBackoff {
            f.probe.fail_commits.store(u32::MAX, Ordering::SeqCst);
        }
        let (_pause, gate) = watch::channel(wait == Wait::Pause);
        let ctx = f.context(config).with_pause(PauseGate::new(gate));
        let running = f.spawn(&replay, ctx);
        tokio::time::sleep(Duration::from_millis(900)).await;
        assert!(!running.is_finished(), "{wait:?}");
        let cancelled = Instant::now();
        let end = if shutdown {
            f.stop.shutdown.cancel();
            ReplayEnd::Shutdown
        } else {
            f.stop.cancel.cancel();
            ReplayEnd::Cancelled
        };
        let result = running.await.unwrap();
        assert_eq!(cancelled.elapsed(), Duration::ZERO, "{wait:?}");
        f.ended(&replay, &result, &end).await;
        assert_eq!(f.committed(&replay, 0).await, Some(0), "{wait:?}");
        assert_eq!(result.counters, counters(0, 0, 0), "{wait:?}");
    }
}

/// `rate` counts selected changes over all partitions, whatever the batch size, and starts at the
/// rate rather than with a second's worth at once.
#[tokio::test(start_paused = true)]
async fn rate_holds_over_partitions_and_large_batches() {
    let f = Fixture::new(2, TestSink::ok()).await;
    // Half of each partition's 60 changes are not selected.
    for p in 0..2 {
        fill(&*f.log, p, &[1, 2].repeat(30)).await;
    }
    let mut replay = hold(&*f.log, &[range(0, 0, 60), range(1, 0, 60)]).await;
    replay.tables = vec!["public.t".into()];
    let key = serde_json::json!({"id": 1});
    replay.keys = Ok(vec![key.as_object().unwrap().clone()]);
    replay.rate = Some(10);
    let config = WorkerConfig {
        max_batch: 500,
        ..config()
    };
    let started = Instant::now();
    let result = f.run(&replay, config).await;
    f.ended(&replay, &result, &ReplayEnd::Completed).await;
    assert_eq!(result.counters, counters(60, 60, 0));
    let took = started.elapsed();
    let six = Duration::from_secs(6);
    assert!(
        took >= six && took < six + Duration::from_millis(100),
        "{took:?}"
    );
    let mut sent = 0;
    for (call, at) in f.sink.calls().iter().zip(&*f.sink.at.lock().unwrap()) {
        sent += call.len();
        let allowed = (*at - started).as_secs_f64() * 10.0 + 0.1;
        assert!(sent as f64 <= allowed, "{sent} sent, {allowed} allowed");
    }
    // Progress came while it ran, about once a second.
    let progress = f.progress.lock().unwrap();
    assert!((5..=8).contains(&progress.len()), "{progress:?}");
    let total: u64 = progress.iter().map(|d| d.delivered + d.filtered).sum();
    assert_eq!(total, 120);
}

/// One partition's failure stops the others where they are, and ranges that had no turn yet never
/// start.
#[tokio::test(start_paused = true)]
async fn one_failing_partition_stops_the_others() {
    let sink = TestSink::new(|c, _| match c.key.0[0] {
        Value::Int(66) => Answer::Fatal,
        Value::Int(55) => Answer::Hang,
        _ => Answer::Take,
    });
    let f = Fixture::new(3, sink).await;
    fill(&*f.log, 0, &[1, 2, 3, 4, 55, 6]).await;
    fill(&*f.log, 1, &[1, 2, 3, 4, 5, 66, 7]).await;
    fill(&*f.log, 2, &[1, 2, 3]).await;
    let ranges = [range(0, 0, 6), range(1, 0, 7), range(2, 0, 3)];
    let replay = hold(&*f.log, &ranges).await;
    let ctx = f.context(config()).with_parallelism(2);
    let result = f.run_with(&replay, ctx).await;
    rejected_at(&result, 1, 5);
    f.ended(&replay, &result, &result.end).await;
    assert_eq!(
        result.cursors,
        BTreeMap::from([(0, Offset(4)), (1, Offset(5))])
    );
    assert_eq!(result.counters, counters(9, 0, 0));
    assert_eq!(f.sink.taken(2), Vec::<u64>::new());
}

#[tokio::test(start_paused = true)]
async fn at_most_parallelism_partitions_run_at_once() {
    /// Tracks how many partitions are in a call at once.
    struct Slow(AtomicUsize, AtomicUsize);
    #[async_trait]
    impl Sink for Slow {
        fn kind(&self) -> &'static str {
            "slow"
        }
        async fn deliver(&self, batch: &[Change]) -> BatchOutcome {
            let now = self.0.fetch_add(1, Ordering::SeqCst) + 1;
            self.1.fetch_max(now, Ordering::SeqCst);
            tokio::time::sleep(Duration::from_secs(1)).await;
            self.0.fetch_sub(1, Ordering::SeqCst);
            batch.iter().map(|_| Ok(())).collect()
        }
    }
    let f = Fixture::new(5, TestSink::ok()).await;
    for p in 0..5 {
        fill(&*f.log, p, &[1, 2, 3, 4, 5]).await;
    }
    let ranges: Vec<ReplayRange> = (0..5).map(|p| range(p, 0, 5)).collect();
    let replay = hold(&*f.log, &ranges).await;
    let sink = Arc::new(Slow(AtomicUsize::new(0), AtomicUsize::new(0)));
    let lease = consumer("m", EPOCH);
    let ctx = ReplayContext::new(
        f.probe.clone(),
        f.registry.clone(),
        sink.clone(),
        config(),
        lease,
    );
    let result = f.run_with(&replay, ctx.with_parallelism(2)).await;
    f.ended(&replay, &result, &ReplayEnd::Completed).await;
    assert_eq!(result.counters, counters(25, 0, 0));
    assert_eq!(sink.1.load(Ordering::SeqCst), 2);
}

/// What cannot run as it is asked is refused before anything is claimed.
#[tokio::test(start_paused = true)]
async fn a_replay_that_cannot_run_is_refused() {
    let f = Fixture::with_keys(&[1, 2, 3], TestSink::ok()).await;
    let replay = hold(&*f.log, &[range(0, 0, 3)]).await;
    let exactly_once = WorkerConfig {
        delivery: DeliveryGuarantee::ExactlyOnce,
        ..config()
    };
    let functions = WorkerConfig {
        python: Some(Arc::new(python(0))),
        ..config()
    };
    let elsewhere = WorkerConfig {
        pipeline: "q".into(),
        ..config()
    };
    let undecodable = Replay {
        keys: Err(UndecodableKeys),
        ..replay.clone()
    };
    let zero = Replay {
        rate: Some(0),
        ..replay.clone()
    };
    for (replay, config, why) in [
        (&replay, exactly_once, "exactly_once"),
        (&replay, functions, "Python functions"),
        (&replay, elsewhere, "not q"),
        (&undecodable, config(), "do not decode"),
        (&zero, config(), "rate"),
    ] {
        let result = f.run(replay, config).await;
        assert!(fatal(&result).contains(why), "{result:?}");
        assert!(result.cursors.is_empty());
    }
    // A step for a pipeline whose current config has no functions.
    let ctx = f.context(config()).with_python(Arc::new(python(0)));
    let result = f.run_with(&replay, ctx).await;
    assert!(fatal(&result).contains("no Python functions"), "{result:?}");
    assert!(f.sink.calls().is_empty());
    // Nothing was claimed: an older epoch still may.
    let older = consumer("o", 1);
    let claimed = f.log.claim_existing(&replay.group(), &older, 0).await;
    assert_eq!(claimed.unwrap(), Some(Offset(0)));
}

/// Cancelled while a Python call runs: the run does not wait for it.
#[tokio::test]
async fn cancel_ends_a_python_call() {
    let f = Fixture::with_keys(&[1, 2], TestSink::ok()).await;
    let replay = hold(&*f.log, &[range(0, 0, 2)]).await;
    let (started, mut calling) = tokio::sync::mpsc::unbounded_channel();
    let (release, released) = std::sync::mpsc::channel::<()>();
    let released = Mutex::new(released);
    let step = FakePython::new()
        .function("f", Duration::from_secs(3600), move |c| {
            started.send(()).unwrap();
            // Returns when the test lets go of the sender.
            let _ = released.lock().unwrap().recv();
            Ok(vec![python_out(c.clone())])
        })
        .kills_on_timeout(true);
    let (ctx, step) = with_python(&f, step, config());
    let running = f.spawn(&replay, ctx);
    calling.recv().await.unwrap();
    f.stop.cancel.cancel();
    let result = tokio::time::timeout(Duration::from_secs(10), running).await;
    let result = result.expect("ends while the call runs").unwrap();
    f.ended(&replay, &result, &ReplayEnd::Cancelled).await;
    assert_eq!(f.committed(&replay, 0).await, Some(0));
    assert_eq!(step.holds().last(), Some(&0));
    assert!(f.sink.calls().is_empty());
    drop(release);
}

/// The one WARN about a batch that was, or may have been, committed and not delivered.
const GIVEN_UP: &str = "may not have been delivered";

/// Asserts that `logs` give up exactly `[from, to)` of partition 0, or nothing.
fn gave_up(logs: &Capture, range: Option<(u64, u64, usize)>) {
    let text = logs.text();
    let lines: Vec<&str> = text.lines().filter(|l| l.contains(GIVEN_UP)).collect();
    let Some((from, to, changes)) = range else {
        assert!(lines.is_empty(), "{text}");
        return;
    };
    assert_eq!(lines.len(), 1, "{text}");
    assert!(lines[0].contains("WARN"), "{text}");
    for field in [
        "replay=rp-1".to_owned(),
        format!("pipeline=\"{PIPELINE}\""),
        "partition=0".to_owned(),
        format!("from={from}"),
        format!("to={to}"),
        format!("changes={changes}"),
    ] {
        assert!(lines[0].contains(&field), "{field} in {text}");
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Fire {
    Shutdown,
    Revoke,
    Cancel,
    Lose,
}

impl Fire {
    fn at(self, f: &Fixture, control: &GuardControl) {
        match self {
            Self::Shutdown => f.stop.shutdown.cancel(),
            Self::Revoke => control.request_revoke(),
            Self::Cancel => f.stop.cancel.cancel(),
            Self::Lose => control.mark_lost(),
        }
    }

    fn end(self) -> ReplayEnd {
        match self {
            Self::Shutdown => ReplayEnd::Shutdown,
            Self::Revoke => ReplayEnd::Revoked,
            Self::Cancel => ReplayEnd::Cancelled,
            Self::Lose => ReplayEnd::LeaseLost,
        }
    }
}

/// An `at_most_once` run of keys 1 to 8 (changes 1 and 6 filtered) that waits inside its first
/// batch: in the commit, or in the sink call after it.
async fn in_a_batch(
    in_commit: bool,
) -> (
    Fixture,
    Replay,
    GuardControl,
    tokio::task::JoinHandle<ReplayResult>,
) {
    let sink = TestSink::new(move |_, _| {
        if in_commit {
            Answer::Take
        } else {
            Answer::Wait
        }
    });
    let f = Fixture::with_keys(&[1, 8, 3, 4, 5, 6, 8, 7], sink).await;
    let replay = hold(&*f.log, &[range(0, 0, 8)]).await;
    let config = WorkerConfig {
        transform: failing_on_nine(OnTransformError::Dead),
        ..at_most_once()
    };
    f.probe.commit_gate.set(!in_commit);
    let (control, guard) = guard();
    let running = f.spawn(&replay, f.context(config).with_guard(guard));
    if in_commit {
        f.probe.committing.notified().await;
    } else {
        f.sink.until_calls(1).await;
    }
    (f, replay, control, running)
}

/// P26: no later run delivers a batch that is committed, so a shutdown or a revoke that comes
/// during its commit or its sink call finishes both, however long they take, and only then stops.
#[tokio::test(start_paused = true)]
async fn a_graceful_stop_finishes_a_committed_at_most_once_batch() {
    for in_commit in [true, false] {
        for fire in [Fire::Shutdown, Fire::Revoke] {
            let logs = Capture::start();
            let (f, replay, control, running) = in_a_batch(in_commit).await;
            fire.at(&f, &control);
            tokio::time::sleep(Duration::from_secs(3600)).await;
            assert!(!running.is_finished(), "{fire:?}, in commit: {in_commit}");
            f.probe.commit_gate.set(true);
            f.sink.gate.set(true);
            let result = running.await.unwrap();
            f.ended(&replay, &result, &fire.end()).await;
            assert_eq!(f.sink.offsets(0), [[0, 2, 3]]);
            assert_eq!(f.sink.taken(0), [0, 2, 3]);
            assert_eq!(result.cursors[&0], Offset(4));
            assert_eq!(result.counters, counters(3, 1, 0));
            assert_eq!(
                f.probe.reads.lock().unwrap().len(),
                1,
                "nothing new is read"
            );
            gave_up(&logs, None);
        }
    }
}

/// An operator's cancel and a lost lease drop the batch at once, also while a graceful stop
/// finishes it, and say what may be lost.
#[tokio::test(start_paused = true)]
async fn a_hard_stop_drops_an_at_most_once_batch_and_says_so() {
    for in_commit in [true, false] {
        for fire in [Fire::Cancel, Fire::Lose] {
            for first in [None, Some(Fire::Shutdown), Some(Fire::Revoke)] {
                let logs = Capture::start();
                let (f, replay, control, running) = in_a_batch(in_commit).await;
                if let Some(first) = first {
                    first.at(&f, &control);
                    tokio::time::sleep(Duration::from_secs(60)).await;
                }
                let fired = Instant::now();
                fire.at(&f, &control);
                let result = running.await.unwrap();
                assert_eq!(fired.elapsed(), Duration::ZERO);
                f.ended(&replay, &result, &fire.end()).await;
                assert!(f.sink.taken(0).is_empty());
                // The commit that did not return never landed here, which the run cannot know.
                let (at, filtered) = if in_commit { (0, 0) } else { (4, 1) };
                assert_eq!(result.cursors[&0], Offset(at));
                assert_eq!(result.counters, counters(0, filtered, 0));
                gave_up(&logs, Some((0, 4, 3)));
                assert_eq!(result.undelivered, [lost(0, 0, 4, 3)]);
                assert_eq!(f.recorded(&[]), result.undelivered);
            }
        }
    }
}

/// So does dropping the run.
#[tokio::test(start_paused = true)]
async fn a_dropped_run_says_what_it_gave_up() {
    let logs = Capture::start();
    let (f, _replay, _control, running) = in_a_batch(false).await;
    running.abort();
    assert!(running.await.unwrap_err().is_cancelled());
    tokio::task::yield_now().await;
    gave_up(&logs, Some((0, 4, 3)));
    assert_eq!(f.recorded(&[]), [lost(0, 0, 4, 3)]);
}

/// A commit that fails is tried again until it is known to have landed, except once the process
/// stops, as in live delivery: its outcome is then unknown.
#[tokio::test(start_paused = true)]
async fn a_shutdown_gives_up_an_at_most_once_commit_that_fails() {
    let logs = Capture::start();
    let f = Fixture::with_keys(&[1, 2, 3, 4, 5], TestSink::ok()).await;
    let replay = hold(&*f.log, &[range(0, 0, 5)]).await;
    f.probe.fail_commits.store(u32::MAX, Ordering::SeqCst);
    let running = f.spawn(&replay, f.context(at_most_once()));
    tokio::time::sleep(Duration::from_secs(60)).await;
    f.stop.shutdown.cancel();
    let result = running.await.unwrap();
    f.ended(&replay, &result, &ReplayEnd::Shutdown).await;
    assert_eq!(result.cursors[&0], Offset(0));
    assert!(f.sink.calls().is_empty());
    gave_up(&logs, Some((0, 4, 4)));
}

/// After a revoke the lease is still held, so a commit that fails is tried again as in live
/// delivery, also when the other partitions have stopped.
#[tokio::test(start_paused = true)]
async fn a_revoke_does_not_give_up_an_at_most_once_commit_that_fails() {
    let logs = Capture::start();
    let f = Fixture::new(2, TestSink::ok()).await;
    fill(&*f.log, 0, &[1, 2, 3, 4, 5]).await;
    // Partition 1 has nothing selected and waits for its next read when the revoke comes.
    let mut other = change("s", 0, 1);
    other.table = "other".into();
    append(&*f.log, 1, vec![other]).await;
    let mut replay = hold(&*f.log, &[range(0, 0, 5), range(1, 0, 1)]).await;
    replay.tables = vec!["public.t".into()];
    f.probe.fail_commits.store(8, Ordering::SeqCst);
    let (control, guard) = guard();
    let running = f.spawn(&replay, f.context(at_most_once()).with_guard(guard));
    tokio::time::sleep(Duration::from_millis(50)).await;
    control.request_revoke();
    let result = running.await.unwrap();
    f.ended(&replay, &result, &ReplayEnd::Revoked).await;
    assert_eq!(f.sink.offsets(0), [[0, 1, 2, 3]]);
    assert_eq!(result.cursors[&0], Offset(4));
    gave_up(&logs, None);
}

/// A commit that was refused moved nothing: another run delivers the batch.
#[tokio::test(start_paused = true)]
async fn a_refused_at_most_once_commit_gives_up_nothing() {
    let logs = Capture::start();
    let (f, replay, _control, running) = in_a_batch(true).await;
    let newer = consumer("n", EPOCH + 1);
    let claimed = f.log.claim_existing(&replay.group(), &newer, 0).await;
    claimed.unwrap();
    f.probe.commit_gate.set(true);
    let result = running.await.unwrap();
    f.ended(&replay, &result, &ReplayEnd::LeaseLost).await;
    gave_up(&logs, None);
    assert_eq!(f.recorded(&[]), []);
}

/// A batch finished during a stop can still fail the replay, which the stop must not hide: a
/// resumed run would start past it.
#[tokio::test(start_paused = true)]
async fn a_batch_finished_during_a_stop_can_fail_the_replay() {
    let sink = TestSink::new(|c, _| match lsn_of(c) {
        0 => Answer::Wait,
        2 => Answer::Fatal,
        _ => Answer::Take,
    });
    let f = Fixture::with_keys(&[1, 2, 3, 4, 5], sink).await;
    let replay = hold(&*f.log, &[range(0, 0, 5)]).await;
    let running = f.spawn(&replay, f.context(at_most_once()));
    f.sink.until_calls(1).await;
    f.stop.shutdown.cancel();
    tokio::time::sleep(BACKOFF).await;
    f.sink.gate.set(true);
    let result = running.await.unwrap();
    rejected_at(&result, 0, 2);
    assert_eq!(result.counters, counters(3, 0, 0));
}

/// When another partition fails, a partition finishes the batch it has committed.
#[tokio::test(start_paused = true)]
async fn a_failing_partition_lets_the_others_finish_their_batch() {
    let logs = Capture::start();
    let sink = TestSink::new(|c, _| match c.key.0[0] {
        Value::Int(66) => Answer::Fatal,
        Value::Int(55) => Answer::Wait,
        _ => Answer::Take,
    });
    let f = Fixture::new(2, sink).await;
    fill(&*f.log, 0, &[55, 2, 3, 4, 5]).await;
    fill(&*f.log, 1, &[66]).await;
    let replay = hold(&*f.log, &[range(0, 0, 5), range(1, 0, 1)]).await;
    let running = f.spawn(&replay, f.context(at_most_once()));
    f.sink.until_calls(2).await;
    tokio::time::sleep(BACKOFF).await;
    f.sink.gate.set(true);
    let result = running.await.unwrap();
    rejected_at(&result, 1, 0);
    assert_eq!(f.sink.offsets(0), [[0, 1, 2, 3]]);
    assert_eq!(result.cursors[&0], Offset(4));
    assert_eq!(result.counters, counters(4, 0, 0));
    gave_up(&logs, None);
}

/// After a key's first failure in a call its later changes count as not delivered, whatever the
/// sink says of them.
#[tokio::test(start_paused = true)]
async fn at_most_once_counts_nothing_after_a_failure_of_the_key() {
    let mut sink = TestSink::failing(&[1], Answer::Retryable, 1);
    Arc::get_mut(&mut sink).unwrap().lax = true;
    let f = Fixture::with_keys(&[1, 2, 2, 3], sink).await;
    let replay = hold(&*f.log, &[range(0, 0, 4)]).await;
    let result = f.run(&replay, at_most_once()).await;
    rejected_at(&result, 0, 1);
    assert_eq!(result.counters, counters(2, 0, 0));
}

/// A failed lookup after a rejected change needs no retry: the replay fails at once.
#[tokio::test(start_paused = true)]
async fn a_rejection_does_not_wait_out_a_backoff_for_what_it_drops() {
    let logs = Capture::start();
    let f = Fixture::new(1, TestSink::failing(&[1], Answer::Fatal, 1)).await;
    let changes = vec![change("s", 0, 1), change("s", 1, 2), order(2, 10, 1)];
    append(&*f.log, 0, changes).await;
    let replay = hold(&*f.log, &[range(0, 0, 3)]).await;
    let enricher = customers();
    enricher.fail_next(lookup_error());
    let started = Instant::now();
    let result = f.run(&replay, enriching(config(), false, &enricher)).await;
    rejected_at(&result, 0, 1);
    assert_eq!(started.elapsed(), Duration::ZERO);
    assert!(!logs.text().contains("retrying them"), "{}", logs.text());
}

/// One output of a fanned-out change fails: the change is not delivered, whatever became of its
/// other outputs, and ends the replay.
#[tokio::test(start_paused = true)]
async fn a_partly_failed_fan_out_ends_the_replay() {
    for (base, answer) in [
        (config(), Answer::Fatal),
        (at_most_once(), Answer::Fatal),
        (at_most_once(), Answer::Retryable),
    ] {
        let sink = TestSink::new(move |c, _| {
            if (lsn_of(c), c.output_index) == (1, 1) {
                answer
            } else {
                Answer::Take
            }
        });
        let f = Fixture::with_keys(&[1, 2, 3], sink).await;
        let replay = hold(&*f.log, &[range(0, 0, 3)]).await;
        let at_least_once = base.delivery == DeliveryGuarantee::AtLeastOnce;
        let config = WorkerConfig {
            transform: fanning(),
            ..base
        };
        let result = f.run(&replay, config).await;
        rejected_at(&result, 0, 1);
        assert_eq!(f.sink.calls().len(), 1);
        assert_eq!(f.sink.taken(0), [0, 0, 0, 1, 2, 2, 2]);
        // Under at_most_once the change after it is committed, and was taken.
        let (delivered, cursor) = if at_least_once { (1, 1) } else { (2, 3) };
        assert_eq!(result.counters, counters(delivered, 0, 0));
        assert_eq!(result.cursors[&0], Offset(cursor));
    }
}

fn lost(partition: u32, from: u64, to: u64, changes: u64) -> Undelivered {
    Undelivered {
        partition,
        from: Offset(from),
        to: Offset(to),
        changes,
    }
}

/// With the target away, every partition loses the batch it has committed: also the ones whose
/// sink call ends after the first failure, which the replay's error does not name.
#[tokio::test(start_paused = true)]
async fn every_partition_reports_what_it_lost() {
    let logs = Capture::start();
    let sink = TestSink::new(|c, _| match c.key.0[0] {
        Value::Int(10..) => Answer::WaitAndFail,
        _ => Answer::Retryable,
    });
    let f = Fixture::new(3, sink).await;
    fill(&*f.log, 0, &[1, 2, 3, 4, 5]).await;
    fill(&*f.log, 1, &[11, 12]).await;
    fill(&*f.log, 2, &[21, 8, 22]).await;
    let ranges = [range(0, 0, 5), range(1, 0, 2), range(2, 0, 3)];
    let replay = hold(&*f.log, &ranges).await;
    let config = WorkerConfig {
        transform: failing_on_nine(OnTransformError::Dead),
        ..at_most_once()
    };
    let running = f.spawn(&replay, f.context(config));
    f.sink.until_calls(3).await;
    tokio::time::sleep(BACKOFF).await;
    assert_eq!(f.recorded(&[]), [lost(0, 0, 4, 4)], "told at once");
    f.sink.gate.set(true);
    let result = running.await.unwrap();
    rejected_at(&result, 0, 0);
    assert_eq!(result.counters, counters(0, 1, 0));
    let all = [lost(0, 0, 4, 4), lost(1, 0, 2, 2), lost(2, 0, 3, 2)];
    assert_eq!(f.recorded(&[]), all);
    assert_eq!(result.undelivered, all);
    // The log has each range too.
    let text = logs.text();
    for u in all {
        let (partition, to) = (u.partition, u.to.0);
        let fields = format!("partition={partition} from=0 to={to} changes={}", u.changes);
        let lines = text.lines().filter(|l| l.contains(&fields));
        assert_eq!(lines.count(), 1, "{fields} in {text}");
    }
}

/// Only what the sink did not take is lost, and a fanned-out change is one change.
#[tokio::test(start_paused = true)]
async fn a_partly_taken_batch_reports_the_rest() {
    // Keys 2 and 2: the second fails with the first.
    let f = Fixture::with_keys(&[1, 2, 2, 3], TestSink::failing(&[1], Answer::Fatal, 1)).await;
    let replay = hold(&*f.log, &[range(0, 0, 4)]).await;
    let result = f.run(&replay, at_most_once()).await;
    rejected_at(&result, 0, 1);
    assert_eq!(result.counters, counters(2, 0, 0));
    assert_eq!(f.recorded(&[]), [lost(0, 1, 3, 2)]);

    let sink = TestSink::new(|c, _| match (lsn_of(c), c.output_index) {
        (1, 1) => Answer::Fatal,
        _ => Answer::Take,
    });
    let f = Fixture::with_keys(&[1, 2, 3], sink).await;
    let replay = hold(&*f.log, &[range(0, 0, 3)]).await;
    let config = WorkerConfig {
        transform: fanning(),
        ..at_most_once()
    };
    let result = f.run(&replay, config).await;
    assert_eq!(result.counters, counters(2, 0, 0));
    assert_eq!(f.recorded(&[]), [lost(0, 1, 2, 1)]);
}

/// A sink that breaks its contract says nothing of any change: all of the batch may be lost.
#[tokio::test(start_paused = true)]
async fn an_answer_of_the_wrong_length_loses_the_batch() {
    let mut sink = TestSink::ok();
    Arc::get_mut(&mut sink).unwrap().short = true;
    let f = Fixture::with_keys(&[1, 2, 3], sink).await;
    let replay = hold(&*f.log, &[range(0, 0, 3)]).await;
    let result = f.run(&replay, at_most_once()).await;
    fatal(&result);
    assert_eq!(f.recorded(&[]), [lost(0, 0, 3, 3)]);
}

/// Nothing is committed before it is delivered, so nothing is ever lost.
#[tokio::test(start_paused = true)]
async fn at_least_once_loses_nothing() {
    let (f, replay) = {
        let f = Fixture::with_keys(&[1, 2, 3], TestSink::failing(&[1], Answer::Fatal, 1)).await;
        let replay = hold(&*f.log, &[range(0, 0, 3)]).await;
        (f, replay)
    };
    let result = f.run(&replay, config()).await;
    rejected_at(&result, 0, 1);
    assert_eq!((result.undelivered, f.recorded(&[])), (vec![], vec![]));
}

/// A commit whose outcome is not known counts as lost. The next run finds out: what it reads again
/// is taken back, what it does not stays, and in neither case does a change count twice.
#[tokio::test(start_paused = true)]
async fn a_takeover_settles_a_commit_of_unknown_outcome() {
    for landed in [false, true] {
        let f = Fixture::with_keys(&[1, 2, 3, 4, 5], TestSink::ok()).await;
        let mut replay = hold(&*f.log, &[range(0, 0, 5)]).await;
        f.probe.fail_commits.store(u32::MAX, Ordering::SeqCst);
        let running = f.spawn(&replay, f.context(at_most_once()));
        tokio::time::sleep(Duration::from_secs(60)).await;
        f.stop.shutdown.cancel();
        assert_eq!(running.await.unwrap().end, ReplayEnd::Shutdown);
        // An older loss, which stands.
        let older = lost(1, 0, 2, 2);
        replay.undelivered = f.recorded(&[older]);
        assert_eq!(replay.undelivered, [lost(0, 0, 4, 4), older]);
        f.probe.fail_commits.store(0, Ordering::SeqCst);
        if landed {
            let (group, lease) = (replay.group(), consumer("m", EPOCH));
            let commit = f.log.commit_existing(&group, &lease, 0, Offset(4));
            commit.await.unwrap();
        }
        let f = Fixture {
            stop: ReplayStop::default(),
            losses: Arc::default(),
            ..f
        };
        let result = f.run(&replay, at_most_once()).await;
        assert_eq!(result.end, ReplayEnd::Completed);
        let stands = [lost(0, 0, 4, 4), older];
        let (taken, recorded) = match landed {
            true => (vec![4], &stands[..]),
            false => (vec![0, 1, 2, 3, 4], &stands[1..]),
        };
        assert_eq!(f.sink.taken(0), taken);
        assert_eq!(
            f.recorded(&replay.undelivered),
            recorded,
            "landed: {landed}"
        );
        assert_eq!(result.undelivered, []);
    }
}

/// The reason, partition, attempts and detail of a wait; it quotes nothing.
fn told(waiting: Option<Waiting>) -> (WaitReason, u32, Option<u32>, String) {
    let w = waiting.expect("it waits");
    let shown = format!("{w:?} {}", w.message());
    assert!(!shown.contains("SECRET"), "{shown}");
    let detail = w.detail.unwrap_or_default();
    (
        w.reason,
        w.partition.expect("a partition"),
        w.attempts,
        detail,
    )
}

/// A sink that keeps failing is the reason, with its class and status, since when, and how often
/// it was tried; nothing is told twice, and it is gone once the sink takes the change.
#[tokio::test(start_paused = true)]
async fn a_failing_sink_is_why_a_replay_waits() {
    let sink = TestSink::failing(&[5], Answer::Busy, 60);
    let f = Fixture::with_keys(&[1, 2, 3, 4, 5, 6, 7, 8], sink).await;
    let replay = hold(&*f.log, &[range(0, 0, 8)]).await;
    let slow = WorkerConfig {
        failure: FailurePolicy {
            retry: RetryPolicy {
                initial: Duration::from_secs(20),
                max: Duration::from_secs(20),
                max_attempts: None,
                jitter: 0.0,
            },
            ..FailurePolicy::default()
        },
        ..config()
    };
    let running = f.spawn(&replay, f.context(slow));
    tokio::time::sleep(Duration::from_secs(5)).await;
    let first = f.waits_now();
    let detail = "test, retryable, status 503".to_owned();
    assert_eq!(
        told(first.clone()),
        (WaitReason::Sink, 0, Some(1), detail.clone())
    );
    tokio::time::sleep(Duration::from_secs(100)).await;
    let later = f.waits_now();
    assert_eq!(told(later.clone()), (WaitReason::Sink, 0, Some(6), detail));
    assert_eq!(first.unwrap().since, later.unwrap().since);
    // Once per attempt, however many seconds pass between them.
    assert_eq!(f.waits.lock().unwrap().len(), 6);
    let result = running.await.unwrap();
    assert_eq!(result.end, ReplayEnd::Completed);
    let waits = f.waits.lock().unwrap().clone();
    assert_eq!(waits.last(), Some(&None));
    assert_eq!(waits.iter().filter(|w| w.is_none()).count(), 1);
}

/// Told once a run goes on, although it has not ended.
#[tokio::test(start_paused = true)]
async fn a_reason_is_cleared_when_the_replay_goes_on() {
    let sink = TestSink::failing(&[0], Answer::Retryable, 3);
    let keys: Vec<i64> = (1..=100).collect();
    let f = Fixture::with_keys(&keys, sink).await;
    let mut replay = hold(&*f.log, &[range(0, 0, 100)]).await;
    replay.rate = Some(1);
    let running = f.spawn(&replay, f.context(config()));
    until(|| f.waits_now().is_some()).await;
    until(|| f.waits_now().is_none()).await;
    assert!(!running.is_finished());
    assert!(!f.sink.taken(0).is_empty());
    // It waits for its rate, which is no reason to look into.
    tokio::time::sleep(Duration::from_secs(20)).await;
    assert_eq!(f.waits_now(), None);
}

async fn until(done: impl Fn() -> bool) {
    for _ in 0..3_000 {
        if done() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("it never happens");
}

/// A call that does not return is the reason after a while, under each guarantee; a cancel ends it.
#[tokio::test(start_paused = true)]
async fn a_sink_that_does_not_answer_is_why_a_replay_waits() {
    for config in [config(), at_most_once()] {
        let sink = TestSink::failing(&[1], Answer::Hang, 1);
        let f = Fixture::with_keys(&[1, 2, 3], sink).await;
        let replay = hold(&*f.log, &[range(0, 0, 3)]).await;
        let running = f.spawn(&replay, f.context(config));
        tokio::time::sleep(Duration::from_secs(5)).await;
        assert_eq!(f.waits_now(), None, "an answer may take a while");
        tokio::time::sleep(Duration::from_secs(10)).await;
        let expected = (WaitReason::Sink, 0, None, "test".to_owned());
        assert_eq!(told(f.waits_now()), expected);
        f.stop.cancel.cancel();
        running.await.unwrap();
        assert_eq!(f.waits_now(), None);
    }
}

/// While two partitions wait, the one that has waited longer is told, here the second; the other
/// once that one goes on.
#[tokio::test(start_paused = true)]
async fn the_longest_wait_is_told() {
    let sink = TestSink::new(|c, sent| match c.key.0[0] {
        Value::Int(1) if sent < 60 => Answer::WaitAndFail,
        Value::Int(2) if sent < 30 => Answer::Busy,
        _ => Answer::Take,
    });
    let f = Fixture::new(2, sink).await;
    fill(&*f.log, 0, &[1]).await;
    fill(&*f.log, 1, &[2]).await;
    let replay = hold(&*f.log, &[range(0, 0, 1), range(1, 0, 1)]).await;
    let running = f.spawn(&replay, f.context(config()));
    until(|| f.waits_now().is_some()).await;
    assert_eq!(told(f.waits_now()).1, 1, "partition 0 is in its first call");
    // `since` is of the wall clock, which the paused one does not move.
    std::thread::sleep(Duration::from_millis(5));
    f.sink.gate.set(true);
    let failed = |partition| f.sink.offsets(partition).len();
    until(|| failed(0) > 5).await;
    assert!(failed(0) < 30 && failed(1) < 30, "both wait");
    let named = |waits: &[Option<Waiting>]| -> Vec<u32> {
        waits.iter().flatten().filter_map(|w| w.partition).collect()
    };
    let while_both = named(&f.waits.lock().unwrap());
    assert!(while_both.iter().all(|p| *p == 1), "{while_both:?}");
    until(|| failed(1) > 30).await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(told(f.waits_now()).1, 0);
    assert_eq!(running.await.unwrap().end, ReplayEnd::Completed);
    assert_eq!(f.waits_now(), None);
}

/// A failed lookup and a Python call that does not finish are told apart, and from the sink.
#[tokio::test(start_paused = true)]
async fn a_failing_lookup_is_why_a_replay_waits() {
    let f = Fixture::new(1, TestSink::ok()).await;
    append(&*f.log, 0, vec![order(0, 10, 1)]).await;
    let replay = hold(&*f.log, &[range(0, 0, 1)]).await;
    let enricher = customers();
    for _ in 0..5 {
        enricher.fail_next(EnrichError {
            message: "SECRET".into(),
            ..lookup_error()
        });
    }
    let running = f.spawn(&replay, f.context(enriching(config(), false, &enricher)));
    until(|| f.waits_now().is_some()).await;
    let (reason, _, attempts, detail) = told(f.waits_now());
    assert_eq!((reason, &detail[..]), (WaitReason::Lookup, "retryable"));
    assert!(attempts >= Some(1));
    assert_eq!(running.await.unwrap().end, ReplayEnd::Completed);
    assert_eq!(f.waits_now(), None);
}

#[tokio::test(start_paused = true)]
async fn a_python_call_that_times_out_is_why_a_replay_waits() {
    let f = Fixture::with_keys(&[1, 7, 2], TestSink::ok()).await;
    let replay = hold(&*f.log, &[range(0, 0, 3)]).await;
    let (ctx, _) = with_python(&f, python(6), config());
    let running = f.spawn(&replay, ctx);
    until(|| f.waits_now().is_some()).await;
    let (reason, _, attempts, _) = told(f.waits_now());
    assert_eq!(reason, WaitReason::Python);
    assert!(attempts >= Some(1));
    assert_eq!(running.await.unwrap().end, ReplayEnd::Completed);
    assert_eq!(f.waits_now(), None);
}

/// In process, a call that never returns holds the pipeline's place for stuck calls. No further
/// call is made, so there are no attempts to count. In real time: tokio's clock does not advance by
/// itself while a call blocks a thread.
#[tokio::test]
async fn a_python_call_that_never_returns_is_why_a_replay_waits() {
    let f = Fixture::with_keys(&[1], TestSink::ok()).await;
    let replay = hold(&*f.log, &[range(0, 0, 1)]).await;
    let (release, released) = std::sync::mpsc::channel::<()>();
    let released = Mutex::new(released);
    let step = FakePython::new().function("f", Duration::from_millis(50), move |c| {
        let _ = released.lock().unwrap().recv();
        Ok(vec![python_out(c.clone())])
    });
    let (ctx, _) = with_python(&f, step, config());
    let running = f.spawn(&replay, ctx);
    let deadline = Instant::now() + Duration::from_secs(30);
    while !f.waits_now().is_some_and(|w| w.attempts.is_none()) {
        assert!(Instant::now() < deadline, "it is never told");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let (reason, partition, _, _) = told(f.waits_now());
    assert_eq!((reason, partition), (WaitReason::Python, 0));
    f.stop.cancel.cancel();
    assert_eq!(running.await.unwrap().end, ReplayEnd::Cancelled);
    assert_eq!(f.waits_now(), None);
    drop(release);
}

/// The log is away.
#[tokio::test(start_paused = true)]
async fn a_failing_log_is_why_a_replay_waits() {
    let f = Fixture::with_keys(&[1, 2], TestSink::ok()).await;
    let replay = hold(&*f.log, &[range(0, 0, 2)]).await;
    f.probe.fail_commits.store(10, Ordering::SeqCst);
    let running = f.spawn(&replay, f.context(at_most_once()));
    until(|| f.waits_now().is_some()).await;
    assert_eq!(told(f.waits_now()).0, WaitReason::Log);
    assert_eq!(running.await.unwrap().end, ReplayEnd::Completed);
    assert_eq!(f.waits_now(), None);
}

/// A pause is for the pipeline's control row to tell: what failed before it is not told meanwhile.
#[tokio::test(start_paused = true)]
async fn a_pause_ends_what_was_waited_for() {
    let sink = TestSink::failing(&[0], Answer::Retryable, usize::MAX);
    let f = Fixture::with_keys(&[1], sink).await;
    let replay = hold(&*f.log, &[range(0, 0, 1)]).await;
    let (pause, gate) = watch::channel(false);
    let ctx = f.context(config()).with_pause(PauseGate::new(gate));
    let _running = f.spawn(&replay, ctx);
    until(|| f.waits_now().is_some()).await;
    pause.send(true).unwrap();
    tokio::time::sleep(Duration::from_secs(5)).await;
    assert_eq!(f.waits_now(), None);
    pause.send(false).unwrap();
    tokio::time::sleep(Duration::from_secs(5)).await;
    assert_eq!(told(f.waits_now()).0, WaitReason::Sink);
}
