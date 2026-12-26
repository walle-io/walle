//! The runner against memory stores, on tokio's paused clock, with runs that do what a script says.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, AtomicUsize};

use async_trait::async_trait;
use tokio::task::JoinHandle;
use uuid::Uuid;
use walle_core::SourceId;
use walle_core::cluster::{ClusterSettings, Coordinator, LeaseStore as _, ScopeKind, ScopeSpec};
use walle_core::log::{LogStore as _, Offset, WriterLease};
use walle_core::replay::{ReplayRange, ReplaySpec, Selection, Undelivered};
use walle_core::retention::LogRetention as _;
use walle_telemetry::testing::MetricsCapture;
use walle_testkit::logs::Capture;
use walle_testkit::{MemoryLeases, MemoryLog, MemoryReplays, change};

use super::*;

const PIPELINE: &str = "orders";
const EPOCH: u64 = 100;
const DRAIN: Duration = Duration::from_secs(10);
const TTL: Duration = Duration::from_secs(10);

/// What a run does.
#[derive(Clone)]
enum Act {
    /// Ends so after a while, whatever is asked of it.
    End(ReplayEnd, Duration),
    /// Runs until it is stopped, and ends as the stop says.
    UntilStopped,
    /// Ends only when it is cancelled: a sink call that does not return at a shutdown.
    Stuck,
    /// Says that it fails, then ends only when it is cancelled.
    FailsAndHangs(ReplayFailure),
    /// Says that it fails, if it does, and after a while that it lost [`batch`]; then ends so.
    Loses(Option<ReplayFailure>, Duration, ReplayEnd),
    /// Waits for its sink from the first second on, in a new attempt every 10 s, until the 30th.
    Waits,
    /// Waits for its sink until it is stopped, and does not say that it ends.
    WaitsUntilStopped,
    /// Runs until it is stopped, and loses [`batch`] by that.
    LosesWhenStopped,
    /// Runs until it is stopped, and delivers two more changes meanwhile.
    CountsWhenStopped,
    Panic,
    PanicPreparing,
    Refuse(&'static str),
    Retry,
}

type Script = dyn Fn(&Replay, usize) -> Act + Send + Sync;

/// A run as it was asked for.
#[derive(Debug, Clone, PartialEq)]
struct Ran {
    id: ReplayId,
    epoch: u64,
    first_run: bool,
}

/// Runs by a script, given how many runs the replay had here.
struct Scripted {
    targets: Vec<String>,
    script: Box<Script>,
    runs: Mutex<Vec<Ran>>,
    /// Running now, and the most there were, by pipeline, over everybody who shares it.
    load: Arc<Mutex<BTreeMap<String, (usize, usize)>>>,
    /// Changes each run counts per second.
    delivers: u64,
}

impl Scripted {
    fn new(script: impl Fn(&Replay, usize) -> Act + Send + Sync + 'static) -> Self {
        Self {
            targets: Vec::new(),
            script: Box::new(script),
            runs: Mutex::default(),
            load: Arc::default(),
            delivers: 0,
        }
    }

    fn runs(&self) -> Vec<Ran> {
        self.runs.lock().unwrap().clone()
    }

    fn ids(&self) -> Vec<ReplayId> {
        self.runs().into_iter().map(|r| r.id).collect()
    }

    fn most(&self, pipeline: &str) -> usize {
        self.load.lock().unwrap().get(pipeline).map_or(0, |l| l.1)
    }
}

struct Loaded(Arc<Mutex<BTreeMap<String, (usize, usize)>>>, String);

impl Loaded {
    fn new(load: &Arc<Mutex<BTreeMap<String, (usize, usize)>>>, pipeline: &str) -> Self {
        let mut all = load.lock().unwrap();
        let (now, most) = all.entry(pipeline.to_owned()).or_default();
        *now += 1;
        *most = (*most).max(*now);
        Self(Arc::clone(load), pipeline.to_owned())
    }
}

impl Drop for Loaded {
    fn drop(&mut self) {
        let mut all = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        all.get_mut(&self.1).unwrap().0 -= 1;
    }
}

fn delivered(delivered: u64) -> ReplayCounters {
    ReplayCounters {
        delivered,
        ..ReplayCounters::default()
    }
}

/// Three changes of a batch that was committed and not delivered.
fn batch() -> Undelivered {
    Undelivered {
        partition: 0,
        from: Offset(1),
        to: Offset(5),
        changes: 3,
    }
}

/// What a run that waits says, with a part of a secret in it.
fn waits(attempt: u32) -> Waiting {
    Waiting {
        reason: WaitReason::Sink,
        since: 1_700_000_000_000_000,
        attempts: Some(attempt),
        partition: Some(0),
        detail: Some("s3cretvalue".into()),
    }
}

fn lost_batch() -> LossReport {
    LossReport {
        resent: vec![],
        lost: vec![batch()],
    }
}

#[async_trait]
impl Deliver for Scripted {
    fn has_target(&self, replay: &Replay) -> bool {
        (replay.target.as_ref()).is_none_or(|target| self.targets.contains(target))
    }

    async fn prepare(
        &self,
        request: RunRequest,
    ) -> Result<BoxFuture<'static, ReplayResult>, SetupError> {
        let id = request.replay.id.clone();
        let earlier = self.runs().iter().filter(|r| r.id == id).count();
        self.runs.lock().unwrap().push(Ran {
            id,
            epoch: request.lease.epoch,
            first_run: request.first_run,
        });
        let act = (self.script)(&request.replay, earlier);
        match act {
            Act::PanicPreparing => panic!("preparing"),
            Act::Refuse(why) => return Err(SetupError::Refused(why.into())),
            Act::Retry => return Err(SetupError::Retry("away".into())),
            _ => {}
        }
        let loaded = Loaded::new(&self.load, &request.replay.pipeline);
        let delivers = self.delivers;
        Ok(Box::pin(async move {
            let _loaded = loaded;
            let RunRequest {
                stop,
                guard,
                on_progress,
                on_failure,
                on_loss,
                on_waiting,
                ..
            } = request;
            let counting = async {
                loop {
                    tokio::time::sleep(Duration::from_secs(1)).await;
                    if delivers > 0 {
                        on_progress(delivered(delivers));
                    }
                }
            };
            let ending = async {
                match act {
                    Act::End(end, after) => {
                        tokio::time::sleep(after).await;
                        end
                    }
                    Act::UntilStopped => {
                        // As a run does at its first report.
                        on_waiting(None);
                        stopped(&stop, guard, Duration::MAX).await.unwrap()
                    }
                    Act::Stuck => {
                        stop.cancel.cancelled().await;
                        ReplayEnd::Cancelled
                    }
                    Act::FailsAndHangs(failure) => {
                        on_failure(&failure);
                        stop.cancel.cancelled().await;
                        ReplayEnd::Failed(failure)
                    }
                    Act::Loses(failure, after, end) => {
                        if let Some(failure) = failure {
                            on_failure(&failure);
                        }
                        tokio::time::sleep(after).await;
                        on_loss(lost_batch());
                        end
                    }
                    Act::Waits => {
                        for attempt in 1..=3 {
                            on_waiting(Some(waits(attempt)));
                            tokio::time::sleep(Duration::from_secs(10)).await;
                        }
                        on_waiting(None);
                        stopped(&stop, guard, Duration::MAX).await.unwrap()
                    }
                    Act::WaitsUntilStopped => {
                        on_waiting(Some(waits(1)));
                        stopped(&stop, guard, Duration::MAX).await.unwrap()
                    }
                    Act::LosesWhenStopped => {
                        let end = stopped(&stop, guard, Duration::MAX).await.unwrap();
                        on_loss(lost_batch());
                        end
                    }
                    Act::CountsWhenStopped => {
                        let end = stopped(&stop, guard, Duration::MAX).await.unwrap();
                        on_progress(delivered(2));
                        end
                    }
                    Act::Panic => panic!("running"),
                    _ => unreachable!(),
                }
            };
            let end = tokio::select! {
                end = ending => end,
                () = counting => unreachable!(),
            };
            ReplayResult {
                end,
                counters: ReplayCounters::default(),
                undelivered: vec![],
                cursors: BTreeMap::new(),
            }
        }))
    }
}

/// A store whose calls can fail, with a list of those that were made.
struct Store {
    inner: MemoryReplays,
    calls: Mutex<Vec<&'static str>>,
    /// How many of the next `finish`, `progress` and `record_losses` calls fail.
    fail_finish: AtomicUsize,
    fail_progress: AtomicUsize,
    /// How many of the next `progress` calls are done and answered with an error.
    lose_progress: AtomicUsize,
    fail_losses: AtomicUsize,
    fail_waiting: AtomicUsize,
    /// Another member claims this one just before the next claim gets through.
    claimed_first: Mutex<Option<ReplayId>>,
    /// How many of the next `finish` calls are done and answered with an error.
    lose_finish: AtomicUsize,
    /// Cancels the replay before a `finish` gets through.
    cancel_first: AtomicBool,
}

impl Store {
    fn called(&self, call: &'static str) {
        self.calls.lock().unwrap().push(call);
    }

    fn calls(&self, call: &str) -> usize {
        self.calls
            .lock()
            .unwrap()
            .iter()
            .filter(|c| **c == call)
            .count()
    }

    fn fails(&self, left: &AtomicUsize) -> Result<(), ReplayError> {
        if left.load(Ordering::SeqCst) == 0 {
            return Ok(());
        }
        left.fetch_sub(1, Ordering::SeqCst);
        Err(ReplayError::Backend("the system DB is away".into()))
    }
}

#[async_trait]
impl ReplayStore for Store {
    async fn create(
        &self,
        namespace: &SourceId,
        spec: ReplaySpec,
        created_by: Option<&str>,
    ) -> Result<Replay, ReplayError> {
        self.inner.create(namespace, spec, created_by).await
    }

    async fn get(&self, id: &ReplayId) -> Result<Option<Replay>, ReplayError> {
        self.called("get");
        self.inner.get(id).await
    }

    async fn list(
        &self,
        pipeline: Option<&str>,
        states: &[ReplayState],
    ) -> Result<Vec<Replay>, ReplayError> {
        self.called("list");
        self.inner.list(pipeline, states).await
    }

    async fn claim_running(
        &self,
        id: &ReplayId,
        epoch: u64,
        max_running: u32,
    ) -> Result<Replay, ReplayError> {
        self.called("claim_running");
        let first = self.claimed_first.lock().unwrap().take();
        if let Some(first) = first {
            self.inner.claim_running(&first, 7, max_running).await?;
        }
        self.inner.claim_running(id, epoch, max_running).await
    }

    async fn progress(
        &self,
        id: &ReplayId,
        epoch: u64,
        counted: ReplayCounters,
        last: bool,
    ) -> Result<(), ReplayError> {
        self.called("progress");
        self.fails(&self.fail_progress)?;
        self.inner.progress(id, epoch, counted, last).await?;
        self.fails(&self.lose_progress)
    }

    async fn set_waiting(
        &self,
        id: &ReplayId,
        epoch: u64,
        waiting: Option<&Waiting>,
    ) -> Result<(), ReplayError> {
        self.called("set_waiting");
        self.fails(&self.fail_waiting)?;
        self.inner.set_waiting(id, epoch, waiting).await
    }

    async fn record_losses(
        &self,
        id: &ReplayId,
        epoch: u64,
        report: &LossReport,
    ) -> Result<(), ReplayError> {
        self.called("record_losses");
        self.fails(&self.fail_losses)?;
        self.inner.record_losses(id, epoch, report).await
    }

    async fn finish(
        &self,
        id: &ReplayId,
        epoch: u64,
        state: ReplayState,
        failure: Option<ReplayFailure>,
    ) -> Result<Replay, ReplayError> {
        self.called("finish");
        self.fails(&self.fail_finish)?;
        if self.cancel_first.swap(false, Ordering::SeqCst) {
            self.inner.cancel(id).await?;
        }
        let ended = self.inner.finish(id, epoch, state, failure).await?;
        self.fails(&self.lose_finish)?;
        Ok(ended)
    }

    async fn fail(&self, id: &ReplayId, failure: ReplayFailure) -> Result<Replay, ReplayError> {
        self.called("fail");
        self.inner.fail(id, failure).await
    }

    async fn cancel(&self, id: &ReplayId) -> Result<Replay, ReplayError> {
        self.inner.cancel(id).await
    }

    async fn release_ended(&self) -> Result<Vec<String>, ReplayError> {
        self.inner.release_ended().await
    }
}

/// A log of eight changes in partition 0 and the replays of it.
struct Fixture {
    log: Arc<MemoryLog>,
    store: Arc<Store>,
    capture: MetricsCapture,
}

fn namespace() -> SourceId {
    SourceId::from(MemoryLog::DEFAULT_NAMESPACE)
}

impl Fixture {
    async fn new() -> Self {
        let log = Arc::new(MemoryLog::new(1));
        let writer = WriterLease {
            writer: "w".into(),
            epoch: 1,
        };
        for lsn in 0..8 {
            let changes = vec![change("s", lsn, 1)];
            log.append(&writer, 0, changes).await.unwrap();
        }
        let store = Store {
            inner: MemoryReplays::new(Arc::clone(&log)),
            calls: Mutex::default(),
            lose_finish: AtomicUsize::new(0),
            fail_finish: AtomicUsize::new(0),
            fail_progress: AtomicUsize::new(0),
            lose_progress: AtomicUsize::new(0),
            fail_losses: AtomicUsize::new(0),
            fail_waiting: AtomicUsize::new(0),
            claimed_first: Mutex::default(),
            cancel_first: AtomicBool::new(false),
        };
        Self {
            log,
            store: Arc::new(store),
            capture: MetricsCapture::new(),
        }
    }

    async fn create_to(&self, pipeline: &str, target: Option<&str>) -> ReplayId {
        let range = ReplayRange {
            partition: 0,
            from: Offset(1),
            to: Offset(6),
            cursor: None,
        };
        let spec = ReplaySpec {
            pipeline: pipeline.into(),
            target: target.map(str::to_owned),
            selection: Selection::Offsets,
            ranges: vec![range],
            tables: vec![],
            keys: vec![],
            rate: None,
            from_log_start: false,
        };
        let created = self.store.create(&namespace(), spec, None).await.unwrap();
        // Ids are listed by their number.
        created.id
    }

    async fn create(&self) -> ReplayId {
        self.create_to(PIPELINE, None).await
    }

    async fn replay(&self, id: &ReplayId) -> Replay {
        self.store.inner.get(id).await.unwrap().unwrap()
    }

    async fn state(&self, id: &ReplayId) -> ReplayState {
        self.replay(id).await.state
    }

    /// Whether the replay still keeps the log from being trimmed.
    async fn holds(&self, id: &ReplayId) -> bool {
        let groups = self.log.usage().await.unwrap().groups;
        groups.iter().any(|g| g.group.ends_with(&id.0))
    }

    async fn until_state(&self, id: &ReplayId, state: ReplayState) {
        until(async || self.state(id).await == state).await;
    }

    fn runner(&self, deliver: Arc<Scripted>, leases: Leases) -> ReplayRunner {
        ReplayRunner {
            store: self.store.clone(),
            deliver,
            leases,
            pipelines: [PIPELINE.to_owned(), "audit".to_owned()].into(),
            max_running: 1,
            drain: DRAIN,
            metrics: ReplayMetrics::new(&self.capture.meter(), [PIPELINE.to_owned()]),
            waker: ReplayWaker::default(),
            interpolated: Arc::default(),
        }
    }

    /// A single process that runs replays.
    fn single(&self, deliver: &Arc<Scripted>) -> Process {
        let runner = self.runner(deliver.clone(), Leases::Single { epoch: EPOCH });
        Process::start(runner)
    }

    async fn finished(&self, state: &str) -> Option<f64> {
        let snapshot = self.capture.collect().await;
        let attributes = [("pipeline", PIPELINE), ("state", state)];
        snapshot.counter("walle.replay.finished", &attributes)
    }
}

struct Process {
    stop: CancellationToken,
    runner: AbortOnDropHandle<()>,
}

impl Process {
    fn start(runner: ReplayRunner) -> Self {
        let stop = CancellationToken::new();
        Self {
            runner: spawn(runner, stop.clone()),
            stop,
        }
    }

    /// Returns how long the stop took.
    async fn stop(self) -> Duration {
        let begun = Instant::now();
        self.stop.cancel();
        self.runner.await.expect("the runner stops");
        begun.elapsed()
    }
}

/// Polls `done` in (paused) time.
async fn until(mut done: impl AsyncFnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(3600);
    while !done().await {
        assert!(Instant::now() < deadline, "it never happens");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

async fn seconds(n: u64) {
    tokio::time::sleep(Duration::from_secs(n)).await;
}

fn completes_after(seconds: u64) -> Act {
    Act::End(ReplayEnd::Completed, Duration::from_secs(seconds))
}

fn rejected(reason: &str) -> ReplayFailure {
    ReplayFailure::Rejected {
        partition: 0,
        offset: Offset(3),
        reason: reason.into(),
    }
}

#[tokio::test(start_paused = true)]
async fn a_replay_is_run_and_its_end_recorded() {
    let f = Fixture::new().await;
    let id = f.create().await;
    let deliver = Arc::new(Scripted {
        delivers: 3,
        ..Scripted::new(|_, _| Act::End(ReplayEnd::Completed, Duration::from_millis(3500)))
    });
    let process = f.single(&deliver);
    f.until_state(&id, ReplayState::Running).await;
    let running = async || {
        let snapshot = f.capture.collect().await;
        snapshot.gauge("walle.replay.running", &[("pipeline", PIPELINE)])
    };
    assert_eq!(running().await, Some(1.0));
    // Progress is there about once a second, while it runs.
    until(async || f.replay(&id).await.counters.delivered >= 3).await;
    assert_eq!(f.state(&id).await, ReplayState::Running);
    f.until_state(&id, ReplayState::Completed).await;
    assert_eq!(f.replay(&id).await.counters, delivered(9));
    assert!(!f.holds(&id).await);
    assert_eq!(
        deliver.runs(),
        [Ran {
            id,
            epoch: EPOCH,
            first_run: true
        }]
    );
    assert_eq!(f.finished("completed").await, Some(1.0));
    assert_eq!(running().await, Some(0.0));
    let snapshot = f.capture.collect().await;
    let changes = [
        ("pipeline", PIPELINE),
        ("target", ""),
        ("outcome", "delivered"),
    ];
    assert_eq!(
        snapshot.counter("walle.replay.changes", &changes),
        Some(9.0)
    );
    assert!(process.stop().await < Duration::from_secs(1));
}

/// The failure is stored as the run says, without what it quotes of the config, and never by the
/// unfenced call.
#[tokio::test(start_paused = true)]
async fn a_failure_is_recorded_and_masked() {
    let logs = Capture::start();
    let f = Fixture::new().await;
    let id = f.create().await;
    let failure = rejected("refused by http://h/?k=s3cretvalue");
    let deliver = Arc::new(Scripted::new(move |_, _| {
        Act::End(ReplayEnd::Failed(failure.clone()), Duration::ZERO)
    }));
    let config = Config::parse_with_env(
        "system_db: postgres://u:${TOKEN}@db/sys\nsources: []\npipelines: []\n",
        |name| (name == "TOKEN").then(|| "s3cretvalue".into()),
    )
    .unwrap();
    let runner = ReplayRunner {
        interpolated: Arc::clone(&config.interpolated),
        ..f.runner(deliver.clone(), Leases::Single { epoch: EPOCH })
    };
    let _process = Process::start(runner);
    f.until_state(&id, ReplayState::Failed).await;
    let failure = f.replay(&id).await.failure;
    assert_eq!(failure, Some(rejected("refused by http://h/?k=${TOKEN}")));
    // Said once it is recorded, as it is recorded.
    let text = logs.text();
    let failed = text.lines().filter(|l| l.contains("replay failed"));
    let failed: Vec<_> = failed.collect();
    assert_eq!(failed.len(), 1, "{text}");
    for part in ["ERROR", "offset=3", "${TOKEN}"] {
        assert!(failed[0].contains(part), "{part}: {text}");
    }
    assert!(!f.holds(&id).await);
    assert_eq!(f.store.calls("fail"), 0);
    assert_eq!(f.finished("failed").await, Some(1.0));
    seconds(5).await;
    assert_eq!(deliver.runs().len(), 1);
}

#[tokio::test(start_paused = true)]
async fn runner_cancel_stops_within_a_second_and_releases_hold() {
    let f = Fixture::new().await;
    let id = f.create().await;
    let deliver = Arc::new(Scripted::new(|_, _| Act::Stuck));
    let _process = f.single(&deliver);
    f.until_state(&id, ReplayState::Running).await;
    f.store.cancel(&id).await.unwrap();
    let cancelled = Instant::now();
    let load = deliver.load.clone();
    until(async || load.lock().unwrap()[PIPELINE].0 == 0).await;
    let took = cancelled.elapsed();
    assert!(took <= Duration::from_millis(1100), "{took:?}");
    assert!(!f.holds(&id).await);
    seconds(5).await;
    assert_eq!(f.state(&id).await, ReplayState::Cancelled);
    assert_eq!(f.store.calls("finish"), 0, "its end is in the store");
    assert_eq!(f.finished("cancelled").await, Some(1.0));
    assert_eq!(deliver.runs().len(), 1);
}

/// The janitor's failure ends the run and stands.
#[tokio::test(start_paused = true)]
async fn a_replay_failed_by_the_janitor_stops() {
    let f = Fixture::new().await;
    let id = f.create().await;
    let next = f.create().await;
    let deliver = Arc::new(Scripted::new(|_, _| Act::Stuck));
    let _process = f.single(&deliver);
    f.until_state(&id, ReplayState::Running).await;
    let exceeded = ReplayFailure::HoldExceeded {
        limit: walle_core::retention::LimitKind::Bytes,
    };
    f.store.fail(&id, exceeded.clone()).await.unwrap();
    // It makes room at once.
    f.until_state(&next, ReplayState::Running).await;
    assert_eq!(f.replay(&id).await.failure, Some(exceeded));
    assert_eq!(f.finished("failed").await, Some(1.0));
}

/// A stop records nothing; the next process goes on, and knows that somebody was there before.
#[tokio::test(start_paused = true)]
async fn a_stopped_replay_is_resumed_by_the_next_process() {
    let f = Fixture::new().await;
    let id = f.create().await;
    let deliver = Arc::new(Scripted::new(|_, earlier| match earlier {
        0 => Act::UntilStopped,
        _ => completes_after(1),
    }));
    let process = f.single(&deliver);
    f.until_state(&id, ReplayState::Running).await;
    seconds(3).await;
    assert!(process.stop().await < Duration::from_secs(1));
    assert_eq!(f.state(&id).await, ReplayState::Running);
    assert!(f.holds(&id).await);
    assert_eq!(f.store.calls("finish"), 0);
    let leases = Leases::Single { epoch: EPOCH + 1 };
    let _process = Process::start(f.runner(deliver.clone(), leases));
    f.until_state(&id, ReplayState::Completed).await;
    let runs = deliver.runs();
    let seen: Vec<_> = runs.iter().map(|r| (r.epoch, r.first_run)).collect();
    assert_eq!(seen, [(EPOCH, true), (EPOCH + 1, false)]);
}

/// A run that does not end at a stop gets the drain, then it is ended; the process does not wait
/// longer.
#[tokio::test(start_paused = true)]
async fn a_stop_waits_no_longer_than_the_drain() {
    let f = Fixture::new().await;
    let id = f.create().await;
    let deliver = Arc::new(Scripted::new(|_, _| Act::Stuck));
    let process = f.single(&deliver);
    f.until_state(&id, ReplayState::Running).await;
    let took = process.stop().await;
    // It is told to end, and does: it is not aborted.
    assert!(took >= DRAIN && took < DRAIN + ABORT_WAIT / 2, "{took:?}");
    assert_eq!(f.state(&id).await, ReplayState::Running);
    assert_eq!(deliver.load.lock().unwrap()[PIPELINE].0, 0);
}

/// Cancelled between its last change and its end: the refused `finish` is no error, and the replay
/// is not run again.
#[tokio::test(start_paused = true)]
async fn a_refused_finish_is_no_error() {
    let logs = Capture::start();
    let f = Fixture::new().await;
    let id = f.create().await;
    f.store.cancel_first.store(true, Ordering::SeqCst);
    let deliver = Arc::new(Scripted::new(|_, _| completes_after(0)));
    let _process = f.single(&deliver);
    f.until_state(&id, ReplayState::Cancelled).await;
    seconds(5).await;
    assert_eq!(f.store.calls("finish"), 1);
    assert_eq!(deliver.runs().len(), 1);
    assert_eq!(f.finished("cancelled").await, Some(1.0));
    assert_eq!(f.finished("completed").await, None);
    let text = logs.text();
    assert!(!text.contains("ERROR") && !text.contains("WARN"), "{text}");
}

/// The system DB is away when the replay ends: its end is stored later, and nothing runs again.
#[tokio::test(start_paused = true)]
async fn a_failing_finish_is_retried_and_the_replay_not_run_again() {
    let f = Fixture::new().await;
    let id = f.create().await;
    f.store.fail_finish.store(6, Ordering::SeqCst);
    let deliver = Arc::new(Scripted::new(|_, _| completes_after(0)));
    let _process = f.single(&deliver);
    f.until_state(&id, ReplayState::Completed).await;
    assert_eq!(f.store.calls("finish"), 7);
    assert_eq!(deliver.runs().len(), 1);
}

/// A stop does not wait for ever for a store that stays away.
#[tokio::test(start_paused = true)]
async fn a_stop_gives_up_a_finish_that_keeps_failing() {
    let f = Fixture::new().await;
    f.create().await;
    f.store.fail_finish.store(usize::MAX, Ordering::SeqCst);
    let deliver = Arc::new(Scripted::new(|_, _| completes_after(0)));
    let process = f.single(&deliver);
    until(async || f.store.calls("finish") > 2).await;
    let took = process.stop().await;
    assert!(took <= DRAIN + ABORT_WAIT, "{took:?}");
}

/// Progress that cannot be stored neither stops the run nor is lost.
#[tokio::test(start_paused = true)]
async fn failed_progress_is_added_later() {
    let f = Fixture::new().await;
    let id = f.create().await;
    f.store.fail_progress.store(3, Ordering::SeqCst);
    let deliver = Arc::new(Scripted {
        delivers: 2,
        ..Scripted::new(|_, _| Act::End(ReplayEnd::Completed, Duration::from_millis(5500)))
    });
    let _process = f.single(&deliver);
    f.until_state(&id, ReplayState::Completed).await;
    assert_eq!(f.replay(&id).await.counters, delivered(10));
    assert_eq!(deliver.runs().len(), 1);
}

/// A run tells its counters as they are: one whose answer is lost is told again, and counts once.
#[tokio::test(start_paused = true)]
async fn progress_told_twice_counts_once() {
    let f = Fixture::new().await;
    let id = f.create().await;
    f.store.lose_progress.store(3, Ordering::SeqCst);
    let deliver = Arc::new(Scripted {
        delivers: 2,
        ..Scripted::new(|_, _| Act::End(ReplayEnd::Completed, Duration::from_millis(5500)))
    });
    let _process = f.single(&deliver);
    f.until_state(&id, ReplayState::Completed).await;
    assert_eq!(f.replay(&id).await.counters, delivered(10));
}

/// What a run delivers until it sees that its replay was cancelled, or failed by the janitor, is
/// counted, also when the store is away for a while; until then the record says that more may come.
#[tokio::test(start_paused = true)]
async fn what_a_run_counts_after_a_cancel_is_stored() {
    for janitor in [false, true] {
        let f = Fixture::new().await;
        let id = f.create().await;
        let deliver = Arc::new(Scripted::new(|_, _| Act::CountsWhenStopped));
        let _process = f.single(&deliver);
        f.until_state(&id, ReplayState::Running).await;
        f.store.fail_progress.store(3, Ordering::SeqCst);
        let ended = match janitor {
            true => f.store.fail(&id, rejected("x")).await.unwrap(),
            false => f.store.cancel(&id).await.unwrap(),
        };
        assert!(!ended.counts_final());
        until(async || f.replay(&id).await.counts_final()).await;
        let after = f.replay(&id).await;
        assert_eq!(after.counters, delivered(2));
        assert_eq!((after.state, after.failure), (ended.state, ended.failure));
        seconds(5).await;
        assert_eq!(f.store.calls("progress"), 4);
    }
}

/// A run that a newer one replaced counts nothing any more, also after the replay was cancelled.
#[tokio::test(start_paused = true)]
async fn a_replaced_run_counts_nothing_after_a_cancel() {
    let f = Fixture::new().await;
    let id = f.create().await;
    let deliver = Arc::new(Scripted::new(|_, _| Act::CountsWhenStopped));
    let _process = f.single(&deliver);
    f.until_state(&id, ReplayState::Running).await;
    let newer = EPOCH + 1;
    f.store.inner.claim_running(&id, newer, 1).await.unwrap();
    f.store.cancel(&id).await.unwrap();
    seconds(5).await;
    let after = f.replay(&id).await;
    assert_eq!((after.epoch, after.counters), (newer, delivered(0)));
    assert!(!after.counts_final());
}

/// A partition that commits after a cancel finds the hold gone, which ends its run as a failure.
/// The replay was cancelled all the same, and nothing says that it failed.
#[tokio::test(start_paused = true)]
async fn a_cancel_is_not_logged_as_a_failure() {
    let logs = Capture::start();
    let f = Fixture::new().await;
    let id = f.create().await;
    f.store.cancel_first.store(true, Ordering::SeqCst);
    let failure = ReplayFailure::Fatal("the hold is gone".into());
    let deliver = Arc::new(Scripted::new(move |_, _| {
        Act::End(ReplayEnd::Failed(failure.clone()), Duration::ZERO)
    }));
    let _process = f.single(&deliver);
    f.until_state(&id, ReplayState::Cancelled).await;
    seconds(5).await;
    let text = logs.text();
    assert!(!text.contains("ERROR"), "{text}");
    assert!(!text.contains("replay failed"), "{text}");
    assert_eq!(f.finished("cancelled").await, Some(1.0));
}

/// The answer to the `finish` that stored the failure is lost: it is said all the same, once.
#[tokio::test(start_paused = true)]
async fn a_failure_whose_answer_was_lost_is_logged() {
    let logs = Capture::start();
    let f = Fixture::new().await;
    let id = f.create().await;
    f.store.lose_finish.store(1, Ordering::SeqCst);
    let deliver = Arc::new(Scripted::new(|_, _| {
        Act::End(ReplayEnd::Failed(rejected("refused")), Duration::ZERO)
    }));
    let _process = f.single(&deliver);
    f.until_state(&id, ReplayState::Failed).await;
    seconds(5).await;
    assert_eq!(f.store.calls("finish"), 2);
    let text = logs.text();
    let failed = text.lines().filter(|l| l.contains("replay failed"));
    let failed: Vec<_> = failed.collect();
    assert_eq!(failed.len(), 1, "{text}");
    for part in ["ERROR", "offset=3", "refused"] {
        assert!(failed[0].contains(part), "{part}: {text}");
    }
    assert_eq!(f.finished("failed").await, Some(1.0));
}

/// Somebody else's failure, which came first, is not said to be this run's.
#[tokio::test(start_paused = true)]
async fn a_failure_after_another_one_is_not_logged() {
    let logs = Capture::start();
    let f = Fixture::new().await;
    let id = f.create().await;
    f.store.fail_finish.store(1, Ordering::SeqCst);
    let deliver = Arc::new(Scripted::new(|_, _| {
        Act::End(ReplayEnd::Failed(rejected("refused")), Duration::ZERO)
    }));
    let _process = f.single(&deliver);
    until(async || f.store.calls("finish") == 1).await;
    let gone = ReplayFailure::Fatal("its pipeline was forgotten".into());
    f.store.inner.fail(&id, gone.clone()).await.unwrap();
    seconds(5).await;
    assert_eq!(f.replay(&id).await.failure, Some(gone));
    let text = logs.text();
    assert!(!text.contains("replay failed"), "{text}");
}

/// A replay is cancelled in the store first, so what its run gives up by that is known only after
/// its end. It is stored all the same, also when the store is away for a while, and counted.
#[tokio::test(start_paused = true)]
async fn what_a_cancel_loses_is_stored_after_the_end() {
    let f = Fixture::new().await;
    let id = f.create().await;
    f.store.fail_losses.store(3, Ordering::SeqCst);
    let deliver = Arc::new(Scripted::new(|_, _| Act::LosesWhenStopped));
    let _process = f.single(&deliver);
    f.until_state(&id, ReplayState::Running).await;
    let cancelled = f.store.cancel(&id).await.unwrap();
    until(async || f.replay(&id).await.undelivered == [batch()]).await;
    let after = f.replay(&id).await;
    assert_eq!(after.state, ReplayState::Cancelled);
    assert_eq!(after.finished_at, cancelled.finished_at);
    seconds(5).await;
    assert_eq!(f.store.calls("record_losses"), 4);
    let snapshot = f.capture.collect().await;
    let lost = [
        ("pipeline", PIPELINE),
        ("target", ""),
        ("outcome", "undelivered"),
    ];
    assert_eq!(snapshot.counter("walle.replay.changes", &lost), Some(3.0));
}

/// What is lost when a replay fails is in its record when it says so, however often the store fails
/// before; what another partition loses after that is added.
#[tokio::test(start_paused = true)]
async fn a_failure_shows_what_was_lost_before_and_after_it() {
    let f = Fixture::new().await;
    let id = f.create().await;
    f.store.fail_losses.store(4, Ordering::SeqCst);
    let failure = rejected("away");
    let deliver = Arc::new(Scripted::new(move |_, _| {
        let failure = failure.clone();
        Act::Loses(None, Duration::ZERO, ReplayEnd::Failed(failure))
    }));
    let process = f.single(&deliver);
    f.until_state(&id, ReplayState::Failed).await;
    assert_eq!(f.replay(&id).await.undelivered, [batch()]);
    process.stop().await;

    let id = f.create().await;
    let failure = rejected("away");
    let deliver = Arc::new(Scripted::new(move |_, _| {
        let end = ReplayEnd::Failed(failure.clone());
        Act::Loses(Some(failure.clone()), Duration::from_secs(20), end)
    }));
    let _process = f.single(&deliver);
    f.until_state(&id, ReplayState::Failed).await;
    assert_eq!(f.replay(&id).await.undelivered, []);
    seconds(25).await;
    let after = f.replay(&id).await;
    assert_eq!(after.undelivered, [batch()]);
    assert_eq!(after.failure, Some(rejected("away")));
}

/// Another runner has the replay: the run's counts are refused, but what it lost is lost.
#[tokio::test(start_paused = true)]
async fn what_a_fenced_run_lost_is_stored() {
    let f = Fixture::new().await;
    let id = f.create().await;
    let deliver = Arc::new(Scripted {
        delivers: 1,
        ..Scripted::new(|_, earlier| match earlier {
            0 => Act::Loses(None, Duration::from_millis(2500), ReplayEnd::LeaseLost),
            _ => Act::UntilStopped,
        })
    });
    let _process = f.single(&deliver);
    f.until_state(&id, ReplayState::Running).await;
    let newer = EPOCH + 1;
    f.store.inner.claim_running(&id, newer, 1).await.unwrap();
    seconds(5).await;
    let replay = f.replay(&id).await;
    assert_eq!((replay.epoch, replay.counters), (newer, delivered(0)));
    assert_eq!(replay.undelivered, [batch()]);
}

/// A stop stores what was lost, but does not wait for ever for a store that stays away.
#[tokio::test(start_paused = true)]
async fn a_stop_stores_what_was_lost_or_gives_up() {
    for away in [false, true] {
        let logs = Capture::start();
        let f = Fixture::new().await;
        let id = f.create().await;
        let deliver = Arc::new(Scripted::new(|_, _| Act::LosesWhenStopped));
        let process = f.single(&deliver);
        f.until_state(&id, ReplayState::Running).await;
        if away {
            f.store.fail_losses.store(usize::MAX, Ordering::SeqCst);
        }
        let took = process.stop().await;
        assert!(took <= DRAIN + ABORT_WAIT, "{took:?}");
        let undelivered = f.replay(&id).await.undelivered;
        assert_eq!(undelivered.is_empty(), away);
        assert_eq!(logs.text().contains("counts too few"), away);
    }
}

/// Why a run waits is in the record while it does, written when it changes and not every second,
/// tried again when the store is away, and masked. It is gone when the replay goes on.
#[tokio::test(start_paused = true)]
async fn why_a_run_waits_is_stored_until_it_goes_on() {
    let f = Fixture::new().await;
    let id = f.create().await;
    f.store.fail_waiting.store(2, Ordering::SeqCst);
    let deliver = Arc::new(Scripted::new(|_, _| Act::Waits));
    let config = Config::parse_with_env(
        "system_db: postgres://u:${TOKEN}@db/sys\nsources: []\npipelines: []\n",
        |name| (name == "TOKEN").then(|| "s3cretvalue".into()),
    )
    .unwrap();
    let runner = ReplayRunner {
        interpolated: Arc::clone(&config.interpolated),
        ..f.runner(deliver, Leases::Single { epoch: EPOCH })
    };
    let _process = Process::start(runner);
    let masked = |attempt| {
        Some(Waiting {
            detail: Some("${TOKEN}".into()),
            ..waits(attempt)
        })
    };
    for attempt in 1..=3 {
        until(async || f.replay(&id).await.waiting == masked(attempt)).await;
    }
    until(async || f.replay(&id).await.waiting.is_none()).await;
    seconds(30).await;
    assert_eq!(f.state(&id).await, ReplayState::Running);
    assert_eq!(f.store.calls("set_waiting"), 2 + 3 + 1);
}

/// A run that is stopped while it waits takes the reason with it: nobody runs the replay then.
#[tokio::test(start_paused = true)]
async fn a_stopped_run_leaves_no_reason() {
    let f = Fixture::new().await;
    let id = f.create().await;
    let deliver = Arc::new(Scripted::new(|_, _| Act::WaitsUntilStopped));
    let process = f.single(&deliver);
    until(async || f.replay(&id).await.waiting.is_some()).await;
    process.stop().await;
    let replay = f.replay(&id).await;
    assert_eq!(replay.state, ReplayState::Running);
    assert_eq!(replay.waiting, None);
}

/// A run that cannot be prepared says so, with how often it was tried.
#[tokio::test(start_paused = true)]
async fn a_run_that_cannot_be_prepared_says_so() {
    let f = Fixture::new().await;
    let id = f.create().await;
    let deliver = Arc::new(Scripted::new(|_, earlier| match earlier {
        0..5 => Act::Retry,
        _ => Act::UntilStopped,
    }));
    let _process = f.single(&deliver);
    let mut seen = BTreeSet::new();
    until(async || {
        let waiting = f.replay(&id).await.waiting;
        if let Some(waiting) = &waiting {
            assert_eq!(waiting.reason, WaitReason::Setup);
            seen.insert((waiting.since, waiting.attempts));
        }
        deliver.runs().len() > 5 && waiting.is_none()
    })
    .await;
    let attempts: Vec<_> = seen.iter().map(|(_, n)| n.unwrap()).collect();
    assert_eq!(attempts, [1, 2, 3, 4, 5]);
    let since: BTreeSet<_> = seen.iter().map(|(since, _)| since).collect();
    assert_eq!(since.len(), 1);
    assert_eq!(f.state(&id).await, ReplayState::Running);
}

/// A panic fails its replay, wherever it is, and nothing else: the next replay runs.
#[tokio::test(start_paused = true)]
async fn a_panic_fails_only_its_replay() {
    let f = Fixture::new().await;
    let (running, preparing, fine) = (f.create().await, f.create().await, f.create().await);
    let ids = (running.clone(), preparing.clone());
    let deliver = Arc::new(Scripted::new(move |replay, _| match &replay.id {
        id if *id == ids.0 => Act::Panic,
        id if *id == ids.1 => Act::PanicPreparing,
        _ => completes_after(1),
    }));
    let process = f.single(&deliver);
    f.until_state(&fine, ReplayState::Completed).await;
    for id in [&running, &preparing] {
        let replay = f.replay(id).await;
        assert_eq!(replay.state, ReplayState::Failed);
        let Some(ReplayFailure::Fatal(why)) = replay.failure else {
            panic!("{replay:?}");
        };
        assert!(why.contains("panicked"), "{why}");
        assert!(!f.holds(id).await);
    }
    assert_eq!(deliver.runs().len(), 3);
    assert!(!process.runner.is_finished());
}

/// One partition failed; another still waits for its sink. The failure is in the store, the
/// replay's place is free, and the hanging run is not taken for one to cancel.
#[tokio::test(start_paused = true)]
async fn a_failure_is_recorded_while_the_run_hangs() {
    let f = Fixture::new().await;
    let id = f.create().await;
    let next = f.create().await;
    let first = id.clone();
    let deliver = Arc::new(Scripted::new(move |replay, _| {
        if replay.id == first {
            Act::FailsAndHangs(rejected("too large"))
        } else {
            completes_after(1)
        }
    }));
    let process = f.single(&deliver);
    f.until_state(&id, ReplayState::Failed).await;
    assert_eq!(f.replay(&id).await.failure, Some(rejected("too large")));
    f.until_state(&next, ReplayState::Completed).await;
    assert_eq!(
        deliver.load.lock().unwrap()[PIPELINE].0,
        1,
        "it still waits"
    );
    assert_eq!(f.store.calls("finish"), 2);
    let took = process.stop().await;
    assert!(took <= DRAIN + ABORT_WAIT, "{took:?}");
    assert_eq!(f.replay(&id).await.failure, Some(rejected("too large")));
}

#[tokio::test(start_paused = true)]
async fn runner_respects_max_running() {
    for max in [1, 2] {
        let f = Fixture::new().await;
        let mut ids = Vec::new();
        for _ in 0..5 {
            ids.push(f.create().await);
        }
        let other = f.create_to("audit", None).await;
        let deliver = Arc::new(Scripted::new(|_, _| completes_after(3)));
        let runner = ReplayRunner {
            max_running: max,
            ..f.runner(deliver.clone(), Leases::Single { epoch: EPOCH })
        };
        let _process = Process::start(runner);
        for id in ids.iter().chain([&other]) {
            f.until_state(id, ReplayState::Completed).await;
        }
        assert_eq!(deliver.most(PIPELINE), max as usize);
        assert_eq!(deliver.most("audit"), 1, "each pipeline has its own");
        let mut order = deliver.ids();
        order.retain(|id| *id != other);
        assert_eq!(order, ids, "oldest first");
        let claims = f.store.calls("claim_running");
        assert_eq!(claims, ids.len() + 1, "none is claimed in vain");
    }
}

/// A replay left Running by a process that died goes before an older one that waits.
#[tokio::test(start_paused = true)]
async fn a_running_replay_is_resumed_before_a_pending_one_starts() {
    let f = Fixture::new().await;
    let (older, left) = (f.create().await, f.create().await);
    f.store.inner.claim_running(&left, 7, 1).await.unwrap();
    let deliver = Arc::new(Scripted::new(|_, _| completes_after(2)));
    let _process = f.single(&deliver);
    f.until_state(&older, ReplayState::Completed).await;
    assert_eq!(deliver.ids(), [left, older]);
    assert_eq!(deliver.most(PIPELINE), 1);
    assert!(!deliver.runs()[0].first_run && deliver.runs()[1].first_run);
}

/// More are left Running than may run now, because the limit was lowered: they are resumed one after
/// the other.
#[tokio::test(start_paused = true)]
async fn a_lowered_limit_holds_for_what_is_resumed() {
    let f = Fixture::new().await;
    let ids = [f.create().await, f.create().await, f.create().await];
    for id in &ids {
        f.store.inner.claim_running(id, 7, 3).await.unwrap();
    }
    let deliver = Arc::new(Scripted::new(|_, _| completes_after(2)));
    let _process = f.single(&deliver);
    for id in &ids {
        f.until_state(id, ReplayState::Completed).await;
    }
    assert_eq!(deliver.ids(), ids);
    assert_eq!(deliver.most(PIPELINE), 1);
}

/// What the config refuses fails the replay with the reason; what is only away does not.
#[tokio::test(start_paused = true)]
async fn setup_errors_fail_or_are_retried() {
    let f = Fixture::new().await;
    let (refused, away) = (f.create().await, f.create_to("audit", None).await);
    let deliver = Arc::new(Scripted::new(|replay, earlier| {
        match (replay.pipeline.as_str(), earlier) {
            (PIPELINE, _) => Act::Refuse("no such target"),
            (_, 0..4) => Act::Retry,
            _ => completes_after(0),
        }
    }));
    let _process = f.single(&deliver);
    f.until_state(&refused, ReplayState::Failed).await;
    let why = ReplayFailure::Fatal("no such target".into());
    assert_eq!(f.replay(&refused).await.failure, Some(why));
    f.until_state(&away, ReplayState::Completed).await;
    // Under one claim: it stayed this process's.
    let calls = f.store.calls("claim_running");
    assert_eq!((deliver.runs().len(), calls), (6, 2));
}

/// A run that waits for something that is away can be cancelled.
#[tokio::test(start_paused = true)]
async fn a_replay_that_cannot_start_can_be_cancelled() {
    let f = Fixture::new().await;
    let id = f.create().await;
    let deliver = Arc::new(Scripted::new(|_, _| Act::Retry));
    let _process = f.single(&deliver);
    until(async || deliver.runs().len() > 6).await;
    f.store.cancel(&id).await.unwrap();
    seconds(2).await;
    let tried = deliver.runs().len();
    seconds(120).await;
    assert_eq!(deliver.runs().len(), tried);
    assert_eq!(f.finished("cancelled").await, Some(1.0));
}

/// Nobody can tell what such a replay selects, so it cannot run, and must not hold the log.
#[tokio::test(start_paused = true)]
async fn undecodable_keys_fail_the_replay() {
    let f = Fixture::new().await;
    let id = f.create().await;
    f.store.inner.test_corrupt_keys(&id).await;
    let deliver = Arc::new(Scripted::new(|_, _| completes_after(0)));
    let _process = f.single(&deliver);
    let state = async || {
        let all = f.store.inner.list(None, &[]).await.unwrap();
        all[0].state
    };
    until(async || state().await == ReplayState::Failed).await;
    assert!(!f.holds(&id).await);
    assert_eq!(deliver.runs(), []);
}

/// With nothing to do the runner reads once a second and writes nothing.
#[tokio::test(start_paused = true)]
async fn an_idle_runner_only_lists() {
    let f = Fixture::new().await;
    let done = f.create().await;
    let deliver = Arc::new(Scripted::new(|_, _| completes_after(0)));
    let _process = f.single(&deliver);
    f.until_state(&done, ReplayState::Completed).await;
    // Another process's pipeline is not this one's business.
    f.create_to("elsewhere", None).await;
    seconds(2).await;
    f.store.calls.lock().unwrap().clear();
    seconds(30).await;
    let calls = f.store.calls.lock().unwrap().clone();
    assert!(calls.iter().all(|call| *call == "list"), "{calls:?}");
    assert!((29..=31).contains(&calls.len()), "{}", calls.len());
}

#[tokio::test(start_paused = true)]
async fn a_wake_is_not_a_poll_late() {
    let f = Fixture::new().await;
    let deliver = Arc::new(Scripted::new(|_, _| Act::Stuck));
    let runner = f.runner(deliver.clone(), Leases::Single { epoch: EPOCH });
    let waker = runner.waker.clone();
    let _process = Process::start(runner);
    tokio::time::sleep(Duration::from_millis(1500)).await;
    let id = f.create().await;
    waker.wake();
    tokio::time::sleep(Duration::from_millis(10)).await;
    assert_eq!(f.state(&id).await, ReplayState::Running);
    f.store.cancel(&id).await.unwrap();
    waker.wake();
    tokio::time::sleep(Duration::from_millis(10)).await;
    assert_eq!(deliver.load.lock().unwrap()[PIPELINE].0, 0);
}

/// Members of a cluster that share the lease store of a [`Fixture`].
struct Cluster {
    leases: Arc<MemoryLeases>,
}

struct Member {
    process: Process,
    coordinator: JoinHandle<()>,
    /// The coordinator's own stop, which the process's fires.
    stop: CancellationToken,
    id: MemberId,
}

impl Cluster {
    fn new() -> Self {
        let start = Instant::now();
        let clock = move || 1_800_000_000_000_000 + start.elapsed().as_micros() as i64;
        Self {
            leases: Arc::new(MemoryLeases::with_clock(Arc::new(clock))),
        }
    }

    fn join(&self, n: u128, f: &Fixture, deliver: &Arc<Scripted>) -> Member {
        self.join_with(n, f, deliver, |runner| runner)
    }

    fn join_with(
        &self,
        n: u128,
        f: &Fixture,
        deliver: &Arc<Scripted>,
        with: impl FnOnce(ReplayRunner) -> ReplayRunner,
    ) -> Member {
        let id = MemberId(Uuid::from_u128(n));
        let source = MemoryLog::DEFAULT_NAMESPACE;
        let own = [target_item(source, PIPELINE, None)].into_iter();
        let named = deliver.targets.iter();
        let items = own.chain(named.map(|t| target_item(source, PIPELINE, Some(t))));
        let scope = ScopeSpec {
            scope: REPLAYS_SCOPE.into(),
            items: items.collect(),
            kind: ScopeKind::Replays,
            digest: "d".into(),
        };
        let settings = ClusterSettings {
            lease_ttl: TTL,
            ..ClusterSettings::default()
        };
        let stop = CancellationToken::new();
        let (handle, coordinator) =
            Coordinator::spawn(self.leases.clone(), id, settings, vec![scope], stop.clone())
                .unwrap();
        let leases = Leases::Distributed {
            member: id,
            coordinator: handle,
        };
        Member {
            process: Process::start(with(f.runner(deliver.clone(), leases))),
            coordinator,
            stop,
            id,
        }
    }

    async fn holder(&self, id: &ReplayId) -> Option<MemberId> {
        let name = LeaseName::Replay { id: id.0.clone() }.as_key();
        let leases = self.leases.list().await.unwrap().leases;
        leases
            .iter()
            .find(|l| l.name == name)
            .and_then(|l| l.holder)
    }
}

impl Member {
    /// The process dies: nothing is handed back.
    fn crash(self) {
        self.coordinator.abort();
        drop(self.process);
    }

    /// Returns how long it took, until the coordinator has left: it waits for every lease.
    async fn stop(self) -> Duration {
        let begun = Instant::now();
        self.stop.cancel();
        self.process.stop().await;
        self.coordinator.await.unwrap();
        begun.elapsed()
    }
}

/// Members that all look at once start no more than may run, over the whole cluster, and every
/// replay is run once, oldest first.
#[tokio::test(start_paused = true)]
async fn the_limit_holds_across_members() {
    for max in [1, 2] {
        let (f, cluster) = (Fixture::new().await, Cluster::new());
        let mut ids = Vec::new();
        for _ in 0..6 {
            ids.push(f.create().await);
        }
        let deliver = Arc::new(Scripted::new(|_, _| completes_after(3)));
        let members: Vec<_> = (1..=3)
            .map(|n| {
                cluster.join_with(n, &f, &deliver, |runner| ReplayRunner {
                    max_running: max,
                    ..runner
                })
            })
            .collect();
        for id in &ids {
            f.until_state(id, ReplayState::Completed).await;
        }
        assert_eq!(deliver.most(PIPELINE), max as usize);
        assert_eq!(deliver.ids(), ids);
        seconds(1).await;
        for id in &ids {
            assert_eq!(cluster.holder(id).await, None, "handed back at its end");
        }
        let epochs = deliver.runs();
        assert!(epochs.iter().all(|r| r.epoch > EPOCH && r.first_run));
        for member in members {
            member.stop().await;
        }
    }
}

/// Another member, which cannot run the older replay, starts the younger one between this member's
/// look and its claim: the claim is refused, and the older one waits its turn.
#[tokio::test(start_paused = true)]
async fn a_claim_refused_at_the_limit_waits() {
    let (f, cluster) = (Fixture::new().await, Cluster::new());
    let (older, younger) = (f.create().await, f.create().await);
    *f.store.claimed_first.lock().unwrap() = Some(younger.clone());
    let deliver = Arc::new(Scripted::new(|_, _| completes_after(1)));
    let _a = cluster.join(1, &f, &deliver);
    f.until_state(&younger, ReplayState::Running).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(f.store.calls("claim_running"), 1);
    assert_eq!(f.state(&older).await, ReplayState::Pending);
    assert_eq!(deliver.runs(), []);
    // Nobody runs the younger one, so it is resumed here, and then it is the older one's turn.
    f.until_state(&older, ReplayState::Completed).await;
    assert_eq!(deliver.ids(), [younger, older]);
    assert_eq!(deliver.most(PIPELINE), 1);
}

/// Members with different limits, as in a rolling deploy: each keeps to its own, counting the
/// others' replays.
#[tokio::test(start_paused = true)]
async fn members_with_different_limits_count_each_others_replays() {
    let (f, cluster) = (Fixture::new().await, Cluster::new());
    for _ in 0..4 {
        f.create().await;
    }
    let deliver = Arc::new(Scripted::new(|_, _| Act::UntilStopped));
    let two = |runner| ReplayRunner {
        max_running: 2,
        ..runner
    };
    let _a = cluster.join_with(1, &f, &deliver, two);
    let _b = cluster.join(2, &f, &deliver);
    seconds(60).await;
    assert_eq!(deliver.most(PIPELINE), 2);
    let running = [ReplayState::Running];
    assert_eq!(f.store.inner.list(None, &running).await.unwrap().len(), 2);
}

/// The member that runs a replay dies: another takes it over once the lease has expired, at a
/// higher epoch.
#[tokio::test(start_paused = true)]
async fn a_dead_members_replay_is_taken_over() {
    let (f, cluster) = (Fixture::new().await, Cluster::new());
    let id = f.create().await;
    let hangs = Arc::new(Scripted::new(|_, _| Act::Stuck));
    let a = cluster.join(1, &f, &hangs);
    f.until_state(&id, ReplayState::Running).await;
    let deliver = Arc::new(Scripted::new(|_, _| completes_after(1)));
    let b = cluster.join(2, &f, &deliver);
    seconds(30).await;
    assert_eq!(deliver.runs(), [], "it is a's");
    a.crash();
    let crashed = Instant::now();
    f.until_state(&id, ReplayState::Completed).await;
    assert!(crashed.elapsed() < 2 * TTL);
    let (before, after) = (hangs.runs(), deliver.runs());
    assert!(after[0].epoch > before[0].epoch);
    assert!(!after[0].first_run);
    assert_eq!(
        f.store.inner.get(&id).await.unwrap().unwrap().epoch,
        after[0].epoch
    );
    b.stop().await;
}

/// A stop hands the replay to another member at once: the lease goes back when the run has ended.
#[tokio::test(start_paused = true)]
async fn a_stop_hands_the_replay_over() {
    let (f, cluster) = (Fixture::new().await, Cluster::new());
    let id = f.create().await;
    let deliver = Arc::new(Scripted::new(|_, _| Act::UntilStopped));
    let a = cluster.join(1, &f, &deliver);
    f.until_state(&id, ReplayState::Running).await;
    let b = cluster.join(2, &f, &deliver);
    seconds(5).await;
    assert_eq!(cluster.holder(&id).await, Some(a.id));
    assert!(a.stop().await < Duration::from_secs(1));
    let stopped = Instant::now();
    until(async || cluster.holder(&id).await == Some(b.id)).await;
    assert!(stopped.elapsed() <= Duration::from_secs(3));
    until(async || deliver.runs().len() == 2).await;
    assert_eq!(f.state(&id).await, ReplayState::Running);
}

/// A run that a newer one fenced is not an end: nothing is recorded, and the replay goes on.
#[tokio::test(start_paused = true)]
async fn a_lost_lease_records_nothing() {
    let (f, cluster) = (Fixture::new().await, Cluster::new());
    let id = f.create().await;
    let deliver = Arc::new(Scripted::new(|_, earlier| match earlier {
        0 => Act::End(ReplayEnd::LeaseLost, Duration::from_secs(1)),
        _ => completes_after(1),
    }));
    let _a = cluster.join(1, &f, &deliver);
    f.until_state(&id, ReplayState::Completed).await;
    assert_eq!(f.store.calls("finish"), 1);
    assert_eq!(deliver.runs().len(), 2);
    assert!(deliver.runs()[1].epoch > deliver.runs()[0].epoch);
}

/// While the system DB takes no `finish`, the lease goes: the end is not this process's to record
/// any more.
#[tokio::test(start_paused = true)]
async fn a_finish_is_not_retried_without_the_lease() {
    let (f, cluster) = (Fixture::new().await, Cluster::new());
    let id = f.create().await;
    f.store.fail_finish.store(usize::MAX, Ordering::SeqCst);
    let deliver = Arc::new(Scripted::new(|_, _| completes_after(0)));
    let a = cluster.join(1, &f, &deliver);
    until(async || f.store.calls("finish") > 1).await;
    a.coordinator.abort();
    seconds(TTL.as_secs()).await;
    let calls = f.store.calls("finish");
    seconds(120).await;
    assert_eq!(f.store.calls("finish"), calls);
    assert_eq!(f.state(&id).await, ReplayState::Running);
}

/// In a rolling deploy the member that has the target runs the replay; one that lacks it neither
/// fails it nor holds up what it can run itself.
#[tokio::test(start_paused = true)]
async fn a_replay_is_left_to_a_member_with_its_target() {
    let (f, cluster) = (Fixture::new().await, Cluster::new());
    let old = Arc::new(Scripted::new(|_, _| completes_after(1)));
    let _old = cluster.join(1, &f, &old);
    let id = f.create_to(PIPELINE, Some("side")).await;
    let other = f.create().await;
    f.until_state(&other, ReplayState::Completed).await;
    seconds(NO_TARGET_GRACE.as_secs() / 2).await;
    assert_eq!(f.state(&id).await, ReplayState::Pending);
    let new = Arc::new(Scripted {
        targets: vec!["side".into()],
        ..Scripted::new(|_, _| Act::UntilStopped)
    });
    let _new = cluster.join(2, &f, &new);
    f.until_state(&id, ReplayState::Running).await;
    seconds(2 * NO_TARGET_GRACE.as_secs()).await;
    assert_eq!(new.ids(), std::slice::from_ref(&id));
    assert_eq!(old.ids(), [other]);
    assert_eq!(f.state(&id).await, ReplayState::Running);
}

/// No member has the target, and none gets it: the replay fails with the reason instead of holding
/// the log.
#[tokio::test(start_paused = true)]
async fn a_replay_whose_target_no_member_has_fails_after_a_while() {
    let (f, cluster) = (Fixture::new().await, Cluster::new());
    let deliver = Arc::new(Scripted::new(|_, _| Act::Refuse("no target side")));
    let _a = cluster.join(1, &f, &deliver);
    let _b = cluster.join(2, &f, &deliver);
    let id = f.create_to(PIPELINE, Some("side")).await;
    // Running when the target went: it must not keep its place for ever either.
    f.store.inner.claim_running(&id, 7, 1).await.unwrap();
    let created = Instant::now();
    f.until_state(&id, ReplayState::Failed).await;
    assert!(created.elapsed() >= NO_TARGET_GRACE);
    assert!(created.elapsed() < NO_TARGET_GRACE + Duration::from_secs(10));
    let why = ReplayFailure::Fatal("no target side".into());
    assert_eq!(f.replay(&id).await.failure, Some(why));
}

#[test]
fn members_list_what_they_can_deliver_to() {
    let yaml = "
system_db: postgres://db/sys
sources:
  - { id: main, kind: postgres, connection: 'postgres://h/app', publication: pub }
pipelines:
  - { id: a, source: main, sink: { kind: stdout } }
  - id: b
    source: main
    sink: { kind: stdout }
    replay: { targets: { x: { kind: stdout }, y: { kind: stdout } } }
";
    let config = Config::parse_with_env(yaml, |_| None).unwrap();
    let items = ["main/a", "main/b", "main/b~x", "main/b~y"];
    assert_eq!(target_items(&config), items);
}

/// `AtomicU64` of [`RunRequest::remaining`] is the gauge's.
#[tokio::test(start_paused = true)]
async fn what_is_left_is_measured() {
    struct Measured(Arc<Scripted>);
    #[async_trait]
    impl Deliver for Measured {
        fn has_target(&self, _: &Replay) -> bool {
            true
        }
        async fn prepare(
            &self,
            request: RunRequest,
        ) -> Result<BoxFuture<'static, ReplayResult>, SetupError> {
            let remaining: Arc<AtomicU64> = Arc::clone(&request.remaining);
            remaining.store(42, Ordering::Relaxed);
            self.0.prepare(request).await
        }
    }
    let f = Fixture::new().await;
    let id = f.create().await;
    let deliver = Arc::new(Scripted::new(|_, _| completes_after(5)));
    let runner = ReplayRunner {
        deliver: Arc::new(Measured(deliver.clone())),
        ..f.runner(deliver, Leases::Single { epoch: EPOCH })
    };
    let _process = Process::start(runner);
    f.until_state(&id, ReplayState::Running).await;
    seconds(1).await;
    let left = async || {
        let snapshot = f.capture.collect().await;
        let pipeline = [("pipeline", PIPELINE)];
        snapshot.gauge("walle.replay.remaining.changes", &pipeline)
    };
    assert_eq!(left().await, Some(42.0));
    f.until_state(&id, ReplayState::Completed).await;
    assert_eq!(left().await, Some(0.0));
}

/// `yaml`'s pipelines over an empty log of source `main`.
fn pipelines(yaml: &str) -> PipelineReplays {
    let env = |name: &str| (name == "TOKEN").then(|| "s3cretvalue".to_owned());
    let config = Config::parse_with_env(yaml, env).unwrap();
    let log: Arc<dyn walle_core::log::LogStore> = Arc::new(MemoryLog::new(1));
    PipelineReplays::new(
        Arc::new(config),
        [("main".to_owned(), log)].into(),
        Arc::new(walle_testkit::MemorySchemaRegistry::new()),
        BTreeMap::new(),
    )
}

const SOURCES: &str = "
system_db: postgres://db/sys
sources:
  - { id: main, kind: postgres, connection: 'postgres://h/app', publication: pub }
";

fn request(replay: Replay) -> RunRequest {
    RunRequest {
        replay,
        lease: ConsumerLease {
            member: "m".into(),
            epoch: EPOCH,
        },
        guard: None,
        first_run: true,
        stop: ReplayStop::default(),
        on_progress: Arc::new(|_| {}),
        on_failure: Arc::new(|_| {}),
        on_loss: Arc::new(|_| {}),
        on_waiting: Arc::new(|_| {}),
        remaining: Arc::default(),
    }
}

/// A config that does not allow the replay any more says why; the caller stores it.
#[tokio::test]
async fn a_config_that_lost_the_replay_refuses_it() {
    let f = Fixture::new().await;
    let id = f.create_to(PIPELINE, Some("side")).await;
    let created = f.replay(&id).await;
    let of_main = |target: Option<&str>| Replay {
        namespace: SourceId::from("main"),
        target: target.map(str::to_owned),
        ..created.clone()
    };
    let deliver = pipelines(&format!(
        "{SOURCES}pipelines:\n  - id: orders\n    source: main\n    sink: {{ kind: stdout }}\n    \
         replay: {{ targets: {{ side: {{ kind: stdout }} }} }}\n"
    ));
    let elsewhere = Replay {
        namespace: SourceId::from("other"),
        ..of_main(None)
    };
    let gone = Replay {
        pipeline: "gone".into(),
        ..of_main(None)
    };
    for (replay, why) in [
        (of_main(Some("side")), None),
        (of_main(None), None),
        (
            of_main(Some("nope")),
            Some("no running instance has replay target nope of pipeline orders in its config"),
        ),
        (
            elsewhere,
            Some("pipeline orders reads source main now, and the replay is of source other"),
        ),
        (gone, Some("the config has no pipeline gone any more")),
    ] {
        assert_eq!(deliver.has_target(&replay), why.is_none());
        match (deliver.prepare(request(replay)).await, why) {
            (Ok(_), None) => {}
            (Err(SetupError::Refused(refused)), Some(why)) => {
                assert!(refused.starts_with(why), "{refused}");
            }
            (other, why) => panic!("{why:?}: {:?}", other.err()),
        }
    }
}

/// What is said of a sink that cannot be built is stored: it quotes nothing of its config,
/// interpolated or not.
#[tokio::test]
async fn a_sink_that_cannot_be_built_is_refused_without_its_config() {
    let f = Fixture::new().await;
    let id = f.create().await;
    for url in ["nope://user:l1teral@h/", "nope://u:${TOKEN}@h/"] {
        let deliver = pipelines(&format!(
            "{SOURCES}pipelines:\n  - {{ id: orders, source: main, \
             sink: {{ kind: webhook, config: {{ url: '{url}' }} }} }}\n"
        ));
        let replay = Replay {
            namespace: SourceId::from("main"),
            ..f.replay(&id).await
        };
        let Err(SetupError::Refused(why)) = deliver.prepare(request(replay)).await else {
            panic!("the url is no http url");
        };
        assert!(why.contains("sink"), "{why}");
        assert!(
            !why.contains("l1teral") && !why.contains("s3cretvalue"),
            "{why}"
        );
    }
}
