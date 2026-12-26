//! Replays under `exactly_once`: every selected change is stored once per replay, at a sink
//! position of the replay's own. *K* is what the sink has committed, *W* the committed offset of
//! the replay's group. [`ProbeLog`](super::ProbeLog) panics on every call that could start a group
//! or bring one back, so each test also shows that the log side stays closed.

use std::collections::BTreeSet;

use walle_core::log::LogId;
use walle_core::sink::{SinkCommit, SinkSession, TransactionalSink, TxnOutcome};
use walle_testkit::{MemoryTxnSink, TxnScript};
use walle_worker::BuildTransactional;

use super::*;

const SCOPE: &str = "p~rp-1";
/// The most any test waits, in (mostly paused) time.
const LONG: Duration = Duration::from_secs(600);

fn config() -> WorkerConfig {
    WorkerConfig {
        delivery: DeliveryGuarantee::ExactlyOnce,
        ..super::config()
    }
}

/// A broker: one transactional sink per scope, as Kafka and NATS keep one position per name.
#[derive(Default)]
struct Broker(Mutex<BTreeMap<String, Arc<MemoryTxnSink>>>);

impl Broker {
    fn scope(&self, scope: &str) -> Arc<MemoryTxnSink> {
        let mut sinks = self.0.lock().unwrap();
        sinks.entry(scope.to_owned()).or_default().clone()
    }
}

struct Eos {
    f: Fixture,
    broker: Arc<Broker>,
    /// The sink of `rp-1`.
    sink: Arc<MemoryTxnSink>,
    id: LogId,
}

impl Eos {
    /// Partition 0 holds changes of `keys`; no group of the log may have an unidentified position.
    async fn new(keys: &[i64]) -> Self {
        let id = LogId::from_u128(0xa);
        let log = Arc::new(MemoryLog::new(1).with_identity(id, Some(BTreeSet::new())));
        fill(&*log, 0, keys).await;
        let broker = Arc::new(Broker::default());
        Self {
            f: Fixture {
                probe: ProbeLog::new(log.clone()),
                log,
                registry: registry().await,
                sink: TestSink::ok(),
                stop: ReplayStop::default(),
                progress: Arc::default(),
                losses: Arc::default(),
                waits: Arc::default(),
            },
            sink: broker.scope(SCOPE),
            broker,
            id,
        }
    }

    fn build(&self) -> BuildTransactional {
        let broker = self.broker.clone();
        Arc::new(move |scope| Ok(broker.scope(scope)))
    }

    /// The context of the runner with lease `epoch`.
    fn context(&self, config: WorkerConfig, epoch: u64) -> ReplayContext {
        self.context_with(self.build(), config, epoch)
    }

    fn context_with(
        &self,
        build: BuildTransactional,
        config: WorkerConfig,
        epoch: u64,
    ) -> ReplayContext {
        let progress = Arc::clone(&self.f.progress);
        let waits = Arc::clone(&self.f.waits);
        ReplayContext::exactly_once(
            self.f.probe.clone(),
            self.f.registry.clone(),
            build,
            config,
            consumer(&format!("m{epoch}"), epoch),
        )
        .with_jitter_seed(1)
        .with_progress(Arc::new(move |delta| progress.lock().unwrap().push(delta)))
        .with_on_waiting(Arc::new(move |w| waits.lock().unwrap().push(w)))
    }

    async fn run(&self, replay: &Replay, config: WorkerConfig) -> ReplayResult {
        self.f.run_with(replay, self.context(config, EPOCH)).await
    }

    /// The offsets the replay stored, in order.
    fn stored(&self) -> Vec<u64> {
        self.sink.visible(0).iter().map(lsn_of).collect()
    }

    fn k(&self) -> Option<u64> {
        self.sink.committed(0).map(|c| c.next.0)
    }

    async fn w(&self, replay: &Replay) -> Option<u64> {
        self.f.committed(replay, 0).await
    }

    fn position(&self, next: u64, seq: u64, epoch: u64) -> SinkCommit {
        SinkCommit {
            next: Offset(next),
            seq,
            epoch,
            log: Some(self.id),
        }
    }

    /// Returns once `writes` writes were started.
    async fn until_writes(&self, writes: usize) {
        until(async || self.sink.deliveries().len() >= writes).await;
    }

    fn reported(&self) -> u64 {
        let reported = self.f.progress.lock().unwrap();
        reported.iter().map(|d| d.delivered).sum()
    }
}

async fn until(mut done: impl AsyncFnMut() -> bool) {
    tokio::time::timeout(LONG, async {
        while !done().await {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("it happens");
}

/// The runner dies, some time after it last reported its progress.
async fn crash(running: tokio::task::JoinHandle<ReplayResult>) {
    tokio::time::sleep(Duration::from_secs(2)).await;
    running.abort();
    assert!(running.await.unwrap_err().is_cancelled());
}

/// Four runners, each with a newer lease: the first dies before the sink's commit, the second
/// between that and *W*, the third after *W*.
#[tokio::test(start_paused = true)]
async fn replay_eos_writes_each_change_once_across_crashes() {
    let keys: Vec<i64> = (0..16).map(|i| i % 3).collect();
    let e = Eos::new(&keys).await;
    let replay = hold(&*e.f.log, &[range(0, 1, 14)]).await;
    let start = |epoch| e.f.spawn(&replay, e.context(config(), epoch));

    // [1, 5) is stored, [5, 9) is written and not committed.
    e.sink.script([TxnScript::Commit, TxnScript::Hang]);
    let running = start(10);
    e.until_writes(2).await;
    crash(running).await;
    assert_eq!((e.k(), e.w(&replay).await), (Some(5), Some(5)));

    // [5, 9) is stored, and the log does not know.
    e.sink.script([TxnScript::CommitThenHang]);
    let running = start(11);
    e.until_writes(3).await;
    crash(running).await;
    assert_eq!((e.k(), e.w(&replay).await), (Some(9), Some(5)));

    // [9, 13) is stored, and the log knows.
    e.sink.script([TxnScript::Commit, TxnScript::Hang]);
    let running = start(12);
    e.until_writes(5).await;
    assert_eq!(e.w(&replay).await, Some(13));
    crash(running).await;

    let result = start(13).await.unwrap();
    e.f.ended(&replay, &result, &ReplayEnd::Completed).await;
    assert_eq!(e.stored(), (1..14).collect::<Vec<_>>());
    assert_eq!(e.w(&replay).await, Some(14));
    // One sequence over all runs, each commit under its writer's epoch and the log's identity.
    assert_eq!(e.sink.committed(0), Some(e.position(14, 4, 13)));
    let epochs: Vec<u64> = (e.sink.visible(0).iter())
        .map(|c| c.replay.as_ref().expect("marked").epoch)
        .collect();
    assert_eq!(epochs[..4], [10; 4]);
    assert_eq!(epochs[4..8], [11; 4]);
    assert_eq!(epochs[8..12], [12; 4]);
    assert_eq!(epochs[12..], [13]);
    // The four changes found stored again are in nobody's count: no run saw their fate.
    assert_eq!(e.reported(), 13 - 4);
    assert_eq!(result.counters, counters(1, 0, 0));
}

/// Within one run nothing is unknown: a commit of *W* that fails is made up for before the next
/// write, so *W* is never more than one transaction behind, and its changes count once.
#[tokio::test(start_paused = true)]
async fn a_failed_commit_of_the_cursor_is_caught_up() {
    let whole = (config(), vec![(0, 0), (0, 4), (0, 6)]);
    // Three outputs each: a chunk of six changes takes three transactions.
    let split = WorkerConfig {
        transform: fanning(),
        max_batch: 7,
        ..config()
    };
    for (config, expected) in [whole, (split, vec![(0, 0), (0, 2), (0, 4), (0, 6)])] {
        let e = Eos::new(&[1, 2, 3, 4, 5, 6]).await;
        let replay = hold(&*e.f.log, &[range(0, 0, 6)]).await;
        // The first commit repeats the start position.
        let probe = e.f.probe.clone();
        *e.f.probe.landed.lock().unwrap() = Some(Box::new(move |next| {
            if next == 0 {
                probe.fail_commits.store(2, Ordering::SeqCst);
            }
        }));
        let result = e.run(&replay, config).await;
        *e.f.probe.landed.lock().unwrap() = None;
        e.f.ended(&replay, &result, &ReplayEnd::Completed).await;
        let mut stored = e.stored();
        stored.dedup();
        assert_eq!(stored, (0..6).collect::<Vec<_>>());
        assert_eq!(result.counters, counters(6, 0, 0));
        assert_eq!(*e.f.probe.commits.lock().unwrap(), expected);
        let writes = e.sink.writes();
        assert_eq!(writes, BTreeMap::from([("committed", expected.len() - 1)]));
    }
}

/// *W* never passes *K*: a change that is filtered while the ones after it cannot be stored yet
/// stays before both, or the next runner would find the log ahead of the sink.
#[tokio::test(start_paused = true)]
async fn the_cursor_waits_for_the_sink() {
    let e = Eos::new(&[8, 1, 2]).await;
    let replay = hold(&*e.f.log, &[range(0, 0, 3)]).await;
    let config = WorkerConfig {
        transform: failing_on_nine(OnTransformError::Dead),
        ..config()
    };
    e.sink
        .script([TxnScript::Retry("down".into()), TxnScript::Hang]);
    let running = e.f.spawn(&replay, e.context(config.clone(), EPOCH));
    e.until_writes(2).await;
    assert_eq!((e.k(), e.w(&replay).await), (None, Some(0)));
    crash(running).await;
    let ctx = e.context(config, EPOCH + 1);
    let result = e.f.run_with(&replay, ctx).await;
    e.f.ended(&replay, &result, &ReplayEnd::Completed).await;
    assert_eq!(e.stored(), [1, 2]);
    assert_eq!(result.counters, counters(2, 1, 0));
}

/// The sink says the whole range is stored: the log follows, and nothing is sent.
#[tokio::test(start_paused = true)]
async fn a_replay_the_sink_has_whole_completes() {
    let e = Eos::new(&[1, 2, 3, 4]).await;
    let replay = hold(&*e.f.log, &[range(0, 1, 4)]).await;
    e.sink.set_committed(0, Some(e.position(4, 1, 3)));
    let result = e.run(&replay, config()).await;
    e.f.ended(&replay, &result, &ReplayEnd::Completed).await;
    assert_eq!(e.w(&replay).await, Some(4));
    assert!(e.sink.deliveries().is_empty());
    assert_eq!(result.counters, counters(0, 0, 0));
}

/// A position that is not one of this replay's ends it before anything moves, on either side.
#[tokio::test(start_paused = true)]
async fn a_sink_position_that_is_not_the_replays_is_refused() {
    let other = LogId::from_u128(0xb);
    for (next, log, why) in [
        // Below `from`, and so behind W.
        (1, None, "behind"),
        (4, None, "behind"),
        // Past `to`, inside the log and past its end.
        (9, None, "outside its range"),
        (99, None, "past the end"),
        // Of another log, whatever the offset.
        (6, Some(Some(other)), "another walle log"),
        (1, Some(Some(other)), "another walle log"),
        (99, Some(Some(other)), "another walle log"),
        // A replay is newer than its log's identity.
        (6, Some(None), "no log identity"),
        (5, Some(None), "no log identity"),
    ] {
        let e = Eos::new(&[1, 2, 3, 4, 5, 6, 7, 8, 9, 10]).await;
        let replay = hold(&*e.f.log, &[range(0, 2, 8)]).await;
        let earlier = consumer("e", 1);
        let group = replay.group();
        (e.f.log.commit_existing(&group, &earlier, 0, Offset(5)))
            .await
            .unwrap();
        let mut at = e.position(next, 3, 1);
        if let Some(log) = log {
            at.log = log;
        }
        e.sink.set_committed(0, Some(at));
        let result = e.run(&replay, config()).await;
        let reason = fatal(&result);
        assert!(reason.contains(why), "{next}: {reason}");
        // Live's remedy is a new position for the pipeline; a replay has one of its own.
        assert!(!reason.contains("Give the pipeline"), "{reason}");
        assert_eq!(e.w(&replay).await, Some(5), "{next}");
        assert_eq!(e.sink.committed(0), Some(at));
        assert!(e.sink.deliveries().is_empty());
        assert!(e.f.probe.commits.lock().unwrap().is_empty());
        assert_eq!(result.counters, counters(0, 0, 0));
    }
}

/// A hold that is broken at the start ends the replay before the sink is opened: an open fences.
#[tokio::test(start_paused = true)]
async fn a_broken_hold_opens_no_session() {
    let e = Eos::new(&[1, 2, 3, 4]).await;
    let replay = hold(&*e.f.log, &[range(0, 1, 4)]).await;
    e.f.log.test_set_floor(SCOPE, 0, Offset(1)).await;
    let result = e.run(&replay, config()).await;
    assert!(fatal(&result).contains("discard floor"), "{result:?}");
    forget(&e.f.log, &replay).await;
    let result = e.run(&replay, config()).await;
    assert!(fatal(&result).contains("no committed offset"), "{result:?}");
    assert_eq!(e.w(&replay).await, None);
    assert_eq!(e.sink.opens(0), 0);
}

/// Broken in mid-run: what the sink has stays, nothing more is stored, no row comes back.
#[tokio::test(start_paused = true)]
async fn a_hold_broken_in_mid_run_stops_the_replay() {
    for (how, why) in [
        ("row", "no committed offset"),
        ("floor", "discard floor"),
        ("trim", "was trimmed"),
    ] {
        let e = Eos::new(&[1, 2, 3, 4]).await;
        fill(&*e.f.log, 0, &[5, 6, 7, 8]).await;
        let replay = hold(&*e.f.log, &[range(0, 0, 8)]).await;
        e.sink.script([TxnScript::Retry("down".into())]);
        let running = e.f.spawn(&replay, e.context(config(), EPOCH));
        e.until_writes(1).await;
        match how {
            "row" => forget(&e.f.log, &replay).await,
            "floor" => e.f.log.test_set_floor(SCOPE, 0, Offset(0)).await,
            _ => e.f.log.test_trim_unchecked(0, Offset(8)).await,
        }
        let result = running.await.unwrap();
        assert!(fatal(&result).contains(why), "{how}: {result:?}");
        assert_eq!(e.stored(), [0, 1, 2, 3], "{how}");
        let w = (how != "row").then_some(4);
        assert_eq!(e.w(&replay).await, w, "{how}");
    }
}

/// A newer session at the sink means a newer runner: this one stops, and the replay goes on.
#[tokio::test(start_paused = true)]
async fn a_session_fenced_at_the_sink_is_a_lost_lease() {
    let e = Eos::new(&[1, 2, 3, 4, 5]).await;
    let replay = hold(&*e.f.log, &[range(0, 0, 5)]).await;
    e.sink
        .script([TxnScript::Commit, TxnScript::Retry("down".into())]);
    let running = e.f.spawn(&replay, e.context(config(), EPOCH));
    e.until_writes(2).await;
    let _newer = e.sink.open(0).await.unwrap();
    let result = running.await.unwrap();
    e.f.ended(&replay, &result, &ReplayEnd::LeaseLost).await;
    assert_eq!(e.sink.writes()["fenced"], 1);
    assert_eq!(e.stored(), [0, 1, 2, 3]);
    assert_eq!(result.counters, counters(4, 0, 0));

    // The same, found out by the reopen after an unknown outcome.
    let e = Eos::new(&[1, 2, 3]).await;
    let replay = hold(&*e.f.log, &[range(0, 0, 3)]).await;
    let newer = e.position(2, 1, EPOCH + 1);
    e.sink.script([TxnScript::UnknownSetting(Some(newer))]);
    let result = e.run(&replay, config()).await;
    e.f.ended(&replay, &result, &ReplayEnd::LeaseLost).await;
    assert_eq!(e.sink.committed(0), Some(newer));
    assert_eq!(e.w(&replay).await, Some(0));
}

/// Whatever the sink rejects for itself ends the replay at that change: those before it are stored
/// and committed, those after it are not.
#[tokio::test(start_paused = true)]
async fn a_rejected_change_ends_the_replay_at_it() {
    let e = Eos::new(&[1, 2, 3, 4, 5, 6]).await;
    let replay = hold(&*e.f.log, &[range(0, 0, 6)]).await;
    e.sink.reject_if(|c| [2, 3].contains(&lsn_of(c)));
    let result = e.run(&replay, config()).await;
    rejected_at(&result, 0, 2);
    assert_eq!(e.stored(), [0, 1]);
    assert_eq!((e.k(), e.w(&replay).await), (Some(2), Some(2)));
    assert_eq!(result.counters, counters(2, 0, 0));

    // One rejected output rejects its change, whole.
    let e = Eos::new(&[1, 2]).await;
    let replay = hold(&*e.f.log, &[range(0, 0, 2)]).await;
    e.sink.reject_if(|c| lsn_of(c) == 1 && c.output_index == 2);
    let fanning = WorkerConfig {
        transform: fanning(),
        max_batch: 6,
        ..config()
    };
    let result = e.run(&replay, fanning).await;
    rejected_at(&result, 0, 1);
    assert_eq!(e.stored(), [0, 0, 0]);

    // The first change, after one that is filtered: the position still moves to it.
    let e = Eos::new(&[8, 2, 3]).await;
    let replay = hold(&*e.f.log, &[range(0, 0, 3)]).await;
    e.sink.reject_if(|c| lsn_of(c) == 1);
    let filtering = WorkerConfig {
        transform: failing_on_nine(OnTransformError::Dead),
        ..config()
    };
    let result = e.run(&replay, filtering).await;
    rejected_at(&result, 0, 1);
    assert_eq!(e.stored(), Vec::<u64>::new());
    assert_eq!((e.k(), e.w(&replay).await), (Some(1), Some(1)));
    assert_eq!(result.counters, counters(0, 1, 0));
}

/// A NATS server that refuses a batch does not say which change it refused, so the sink rejects
/// them all. The replay still ends at the one it was.
#[tokio::test(start_paused = true)]
async fn a_batch_rejected_as_a_whole_is_narrowed_down() {
    struct Blunt(Arc<MemoryTxnSink>);
    struct Session(Box<dyn SinkSession>);
    #[async_trait]
    impl TransactionalSink for Blunt {
        fn kind(&self) -> &'static str {
            "blunt"
        }
        async fn open(
            &self,
            partition: u32,
        ) -> Result<(Box<dyn SinkSession>, Option<SinkCommit>), SinkError> {
            let (session, committed) = self.0.open(partition).await?;
            Ok((Box::new(Session(session)), committed))
        }
    }
    #[async_trait]
    impl SinkSession for Session {
        async fn write(&mut self, batch: &[Change], commit: SinkCommit) -> TxnOutcome {
            match self.0.write(batch, commit).await {
                TxnOutcome::Rejected(rejected) => {
                    let all = 0..batch.len();
                    TxnOutcome::Rejected(all.map(|i| (i, rejected[0].1.clone())).collect())
                }
                outcome => outcome,
            }
        }
    }
    let e = Eos::new(&[1, 2, 3, 4, 5, 6]).await;
    let replay = hold(&*e.f.log, &[range(0, 0, 6)]).await;
    e.sink.reject_if(|c| lsn_of(c) == 2);
    let sink = e.sink.clone();
    let build: BuildTransactional = Arc::new(move |_| Ok(Arc::new(Blunt(sink.clone()))));
    let ctx = e.context_with(build, config(), EPOCH);
    let result = e.f.run_with(&replay, ctx).await;
    rejected_at(&result, 0, 2);
    assert_eq!(e.stored(), [0, 1]);
    assert_eq!(e.w(&replay).await, Some(2));
}

/// A system DB restored from a backup keeps its log identity and hands out numbers it handed out
/// before. The replay it creates then stores all it selects, whatever the earlier one of that
/// number left at the sink; a replay that is in the backup goes on where the sink is.
#[tokio::test(start_paused = true)]
async fn a_replay_of_a_restored_log_does_not_meet_an_earlier_one() {
    let keys = [1, 2, 3, 4, 5, 6];
    let spec = ReplaySpec {
        pipeline: PIPELINE.into(),
        target: None,
        selection: Selection::Offsets,
        ranges: vec![range(0, 1, 6)],
        tables: vec![],
        keys: vec![],
        rate: None,
        from_log_start: false,
    };
    let namespace = SourceId::from(MemoryLog::DEFAULT_NAMESPACE);
    // `Eos::new` gives both logs one identity.
    let before = Eos::new(&keys).await;
    let store = MemoryReplays::new(before.f.log.clone());
    let created = store.create(&namespace, spec.clone(), None).await.unwrap();
    let old = store
        .claim_running(&created.id, EPOCH, NO_LIMIT)
        .await
        .unwrap();
    let result = before.run(&old, config()).await;
    assert_eq!(result.end, ReplayEnd::Completed);

    let mut restored = Eos::new(&keys).await;
    assert_eq!(restored.id, before.id);
    restored.broker = before.broker.clone();
    let store = MemoryReplays::new(restored.f.log.clone());
    let created = store.create(&namespace, spec, None).await.unwrap();
    let new = store
        .claim_running(&created.id, EPOCH, NO_LIMIT)
        .await
        .unwrap();
    let number = |id: &ReplayId| id.0.split('-').nth(1).map(str::to_owned);
    assert_eq!(number(&new.id), number(&old.id));
    let result = restored.run(&new, config()).await;
    assert_eq!(result.end, ReplayEnd::Completed);
    assert_eq!(result.counters, counters(5, 0, 0));
    let stored = |replay: &Replay| {
        let sink = restored.broker.scope(&replay.group().0);
        sink.visible(0)
    };
    let lsns = |changes: &[Change]| changes.iter().map(lsn_of).collect::<Vec<_>>();
    assert_eq!(lsns(&stored(&old)), [1, 2, 3, 4, 5]);
    assert_eq!(lsns(&stored(&new)), [1, 2, 3, 4, 5]);
    // Consumers do not take the one for the other either.
    for (a, b) in stored(&old).iter().zip(&stored(&new)) {
        assert_ne!(a.idempotency_key(), b.idempotency_key());
        assert_eq!(a.live_idempotency_key(), b.live_idempotency_key());
    }

    // The old replay as the backup had it, not started.
    let copy = hold(&*restored.f.log, &[]).await;
    let resumed = Replay {
        id: old.id.clone(),
        ranges: old.ranges.clone(),
        ..copy
    };
    let creator = consumer(HOLD_MEMBER, 0);
    (restored
        .f
        .log
        .join_at(&resumed.group(), &creator, 0, Offset(1)))
    .await
    .unwrap();
    let ctx = restored.context(config(), EPOCH + 1);
    let result = restored.f.run_with(&resumed, ctx).await;
    assert_eq!(result.end, ReplayEnd::Completed);
    assert_eq!(lsns(&stored(&old)), [1, 2, 3, 4, 5], "nothing twice");
}

/// The live worker of the same pipeline and partition runs meanwhile: its session, position and
/// offsets are as without the replay.
#[tokio::test(start_paused = true)]
async fn replay_eos_never_touches_live_position() {
    let e = Eos::new(&[1, 2, 3, 4, 5, 6]).await;
    let live = e.broker.scope(PIPELINE);
    let worker = Worker::exactly_once(
        e.f.log.clone(),
        Arc::new(MemoryParking::new()),
        e.f.registry.clone(),
        live.clone(),
        config(),
    );
    let shutdown = CancellationToken::new();
    let running = tokio::spawn({
        let shutdown = shutdown.clone();
        async move { worker.run(shutdown).await }
    });
    let live_at = async |at: u64| {
        until(async || e.f.log.committed(&live_group(), 0).await.unwrap() == Some(Offset(at)))
            .await;
    };
    live_at(6).await;
    let before = (live.committed(0), live.opens(0), live.deliveries().len());
    assert_eq!(before.1, 1);

    let replay = hold(&*e.f.log, &[range(0, 1, 6)]).await;
    e.sink.script([
        TxnScript::Retry("down".into()),
        TxnScript::UnknownCommitted,
        TxnScript::Commit,
    ]);
    let result = e.run(&replay, config()).await;
    e.f.ended(&replay, &result, &ReplayEnd::Completed).await;
    assert_eq!(e.stored(), [1, 2, 3, 4, 5]);
    let after = (live.committed(0), live.opens(0), live.deliveries().len());
    assert_eq!(after, before);
    let at = e.f.log.committed(&live_group(), 0).await.unwrap();
    assert_eq!(at, Some(Offset(6)));

    // The live session is still good.
    fill(&*e.f.log, 0, &[7]).await;
    live_at(7).await;
    shutdown.cancel();
    running.await.unwrap().unwrap();
    let stored = live.visible(0);
    let lsns: Vec<u64> = stored.iter().map(lsn_of).collect();
    assert_eq!(lsns, (0..7).collect::<Vec<_>>());
    assert!(stored.iter().all(|c| c.replay.is_none()));
    assert_eq!(live.opens(0), 1);
    assert_eq!(live.writes().get("fenced"), None);
    // The replay's delivery context names the pipeline, not the scope.
    for (_, delivery) in e.sink.deliveries() {
        assert_eq!(delivery.pipeline, PIPELINE);
        assert_eq!(delivery.epoch, EPOCH);
    }
}

#[tokio::test(start_paused = true)]
async fn two_replays_of_a_partition_do_not_fence_each_other() {
    let e = Eos::new(&(0..20).collect::<Vec<_>>()).await;
    let one = hold(&*e.f.log, &[range(0, 0, 20)]).await;
    let two = Replay {
        id: ReplayId("rp-2".into()),
        ranges: vec![range(0, 4, 16)],
        ..one.clone()
    };
    let creator = consumer(HOLD_MEMBER, 0);
    (e.f.log.join_at(&two.group(), &creator, 0, Offset(4)))
        .await
        .unwrap();
    let runs = [&one, &two].map(|r| e.f.spawn(r, e.context(config(), EPOCH)));
    for running in runs {
        assert_eq!(running.await.unwrap().end, ReplayEnd::Completed);
    }
    for (scope, stored) in [(SCOPE, 0..20), ("p~rp-2", 4..16)] {
        let sink = e.broker.scope(scope);
        let lsns: Vec<u64> = sink.visible(0).iter().map(lsn_of).collect();
        assert_eq!(lsns, stored.collect::<Vec<_>>());
        assert_eq!(sink.opens(0), 1);
        assert_eq!(sink.writes().len(), 1, "{:?}", sink.writes());
    }
}

/// During an open transaction every end is prompt: it is not waited for. What the replay goes on
/// with later finds out what became of it.
#[tokio::test(start_paused = true)]
async fn an_open_transaction_delays_no_end() {
    #[derive(Clone, Copy, Debug)]
    enum How {
        Cancel,
        Shutdown,
        Revoke,
        Lost,
    }
    for how in [How::Cancel, How::Shutdown, How::Revoke, How::Lost] {
        for committed in [false, true] {
            let e = Eos::new(&[1, 2, 3]).await;
            let replay = hold(&*e.f.log, &[range(0, 0, 3)]).await;
            e.sink.script([if committed {
                TxnScript::CommitThenHang
            } else {
                TxnScript::Hang
            }]);
            let (control, guard) = guard();
            let ctx = e.context(config(), EPOCH).with_guard(guard);
            let running = e.f.spawn(&replay, ctx);
            e.until_writes(1).await;
            let asked = Instant::now();
            let end = match how {
                How::Cancel => {
                    e.f.stop.cancel.cancel();
                    ReplayEnd::Cancelled
                }
                How::Shutdown => {
                    e.f.stop.shutdown.cancel();
                    ReplayEnd::Shutdown
                }
                How::Revoke => {
                    control.request_revoke();
                    ReplayEnd::Revoked
                }
                How::Lost => {
                    control.mark_lost();
                    ReplayEnd::LeaseLost
                }
            };
            let result = running.await.unwrap();
            assert_eq!(asked.elapsed(), Duration::ZERO, "{how:?}");
            e.f.ended(&replay, &result, &end).await;
            assert_eq!(e.w(&replay).await, Some(0));
            assert_eq!(result.counters, counters(0, 0, 0));

            let stop = ReplayStop::default();
            let next = run_replay(&replay, e.context(config(), EPOCH + 1), stop).await;
            assert_eq!(next.end, ReplayEnd::Completed);
            assert_eq!(e.stored(), [0, 1, 2], "{how:?} {committed}");
        }
    }
}

/// An outage lasts as long as it lasts, whatever `on_failure.retry` says; each unknown outcome is
/// looked up.
#[tokio::test(start_paused = true)]
async fn an_outage_is_retried_and_stores_once() {
    let e = Eos::new(&[1, 2, 3, 4, 5, 6, 7, 8, 9]).await;
    let replay = hold(&*e.f.log, &[range(0, 0, 9)]).await;
    e.sink.fail_opens(3, SinkError::retryable("down"));
    let mut script = vec![TxnScript::Retry("SECRET".into()); 12];
    script.extend([
        TxnScript::UnknownAborted,
        TxnScript::UnknownCommitted,
        TxnScript::UnknownCommitted,
    ]);
    e.sink.script(script);
    let mut config = config();
    config.failure.retry.max_attempts = Some(1);
    let started = Instant::now();
    let result = e.run(&replay, config).await;
    e.f.ended(&replay, &result, &ReplayEnd::Completed).await;
    assert_eq!(e.stored(), (0..9).collect::<Vec<_>>());
    assert_eq!(result.counters, counters(9, 0, 0));
    // Live's schedule: doubling from 100 ms to 30 s. 13 failures in a row take over two minutes.
    assert!(started.elapsed() > Duration::from_secs(120));
}

/// A sink that cannot be opened at all ends the replay; its message may quote its config.
#[tokio::test(start_paused = true)]
async fn a_sink_that_cannot_be_opened_ends_the_replay() {
    let e = Eos::new(&[1, 2]).await;
    let replay = hold(&*e.f.log, &[range(0, 0, 2)]).await;
    e.sink.fail_opens(1, SinkError::fatal("SECRET no stream"));
    let result = e.run(&replay, config()).await;
    let reason = fatal(&result);
    assert!(reason.contains("opening the memory_txn sink"), "{reason}");
    assert!(!reason.contains("SECRET"), "{reason}");
    assert_eq!(e.w(&replay).await, Some(0));
}

/// Stretches with nothing to store move *K* with an empty transaction, then *W*, one per read.
#[tokio::test(start_paused = true)]
async fn filtered_stretches_move_both_positions() {
    // Dropped by the config, then by the replay's selection.
    for by_config in [true, false] {
        let e = Eos::new(&[8, 8, 8, 8, 8, 8, 1, 8, 8]).await;
        let mut replay = hold(&*e.f.log, &[range(0, 0, 9)]).await;
        let mut config = config();
        if by_config {
            config.transform = failing_on_nine(OnTransformError::Dead);
        } else {
            let key = serde_json::json!({"id": 1}).as_object().unwrap().clone();
            replay.tables = vec!["public.t".into()];
            replay.keys = Ok(vec![key]);
        }
        let result = e.run(&replay, config).await;
        e.f.ended(&replay, &result, &ReplayEnd::Completed).await;
        let writes: Vec<_> = (e.sink.deliveries().iter())
            .map(|(commit, d)| (commit.next.0, commit.seq, d.offsets.clone()))
            .collect();
        assert_eq!(writes, [(4, 1, vec![]), (8, 2, vec![6]), (9, 3, vec![])]);
        assert_eq!(e.w(&replay).await, Some(9));
        assert_eq!(result.counters, counters(1, 8, 0));
    }
}

/// Like live, a transaction holds at most `max_batch` outputs, cut between changes.
#[tokio::test(start_paused = true)]
async fn a_transaction_holds_max_batch_outputs() {
    let e = Eos::new(&[1, 2, 3]).await;
    let replay = hold(&*e.f.log, &[range(0, 0, 3)]).await;
    let config = WorkerConfig {
        transform: fanning(),
        max_batch: 7,
        ..config()
    };
    let result = e.run(&replay, config).await;
    e.f.ended(&replay, &result, &ReplayEnd::Completed).await;
    let writes: Vec<_> = (e.sink.deliveries().iter())
        .map(|(commit, d)| (commit.next.0, d.offsets.clone()))
        .collect();
    assert_eq!(writes, [(2, vec![0, 0, 0, 1, 1, 1]), (3, vec![2, 2, 2])]);
    assert_eq!(result.counters, counters(3, 0, 0));
}

/// A failed lookup holds the whole write back, as in live delivery: no change passes it.
#[tokio::test(start_paused = true)]
async fn a_failed_lookup_retries_the_whole_write() {
    let e = Eos::new(&[1]).await;
    append(&*e.f.log, 0, vec![order(1, 10, 1), change("s", 2, 2)]).await;
    let replay = hold(&*e.f.log, &[range(0, 0, 3)]).await;
    let enricher = customers();
    enricher.fail_next(lookup_error());
    enricher.fail_next(lookup_error());
    let result = e.run(&replay, enriching(config(), false, &enricher)).await;
    e.f.ended(&replay, &result, &ReplayEnd::Completed).await;
    let writes: Vec<_> = (e.sink.deliveries().iter())
        .map(|(_, d)| d.offsets.clone())
        .collect();
    assert_eq!(writes, [[0, 1, 2]]);
    assert_eq!(result.counters, counters(3, 0, 0));
}

/// A Python call that does not finish holds back its change and what follows it, and counts
/// against `max_attempts`, as in the other modes.
#[tokio::test]
async fn a_python_call_that_does_not_finish_cuts_the_write() {
    for (kills, max) in [(3, Some(3)), (2, Some(3)), (5, None)] {
        let e = Eos::new(&[1, 7, 2, 8]).await;
        let replay = hold(&*e.f.log, &[range(0, 0, 4)]).await;
        let mut config = config();
        config.failure.retry.max_attempts = max;
        config.python = Some(Arc::new(FakePython::new()));
        let ctx = e.context(config, EPOCH);
        let ctx = ctx.with_python(Arc::new(python(kills)));
        let result = e.f.run_with(&replay, ctx).await;
        if Some(kills) == max.map(u64::from) {
            let reason = rejected_at(&result, 0, 1);
            assert!(reason.contains("3 attempt"), "{reason}");
            assert_eq!(e.stored(), [0]);
            assert_eq!((e.k(), e.w(&replay).await), (Some(1), Some(1)));
        } else {
            e.f.ended(&replay, &result, &ReplayEnd::Completed).await;
            assert_eq!(e.stored(), [0, 1, 2]);
            assert_eq!(result.counters, counters(3, 1, 0));
        }
    }
}

/// The sink had a position and lost it (expired, purged): as live, the replay goes on at *W* and
/// says so. The first run of a replay, whose sink cannot have one yet, says nothing.
#[tokio::test(start_paused = true)]
async fn a_lost_sink_position_starts_at_the_cursor_with_a_warning() {
    let logs = Capture::start();
    let e = Eos::new(&[1, 2, 3, 4, 5]).await;
    let replay = hold(&*e.f.log, &[range(0, 1, 5)]).await;
    e.sink.script([TxnScript::Hang]);
    let running = e.f.spawn(&replay, e.context(config(), EPOCH).first_run());
    e.until_writes(1).await;
    crash(running).await;
    assert!(!logs.text().contains("no committed offsets"));
    let earlier = consumer("e", EPOCH);
    (e.f.log
        .commit_existing(&replay.group(), &earlier, 0, Offset(3)))
    .await
    .unwrap();
    let ctx = e.context(config(), EPOCH + 1);
    let result = e.f.run_with(&replay, ctx).await;
    e.f.ended(&replay, &result, &ReplayEnd::Completed).await;
    assert_eq!(e.stored(), [3, 4]);
    assert!(logs.text().contains("no committed offsets"));
}

/// The first run stored its first transaction, died before *W* moved, and the sink then lost the
/// position: *W* is still at the start of the range, and the transaction is stored twice. That is
/// said, although nothing in the log shows that the replay ran.
#[tokio::test(start_paused = true)]
async fn a_position_lost_before_the_cursor_moved_is_warned_about() {
    let logs = Capture::start();
    let e = Eos::new(&[1, 2, 3, 4]).await;
    let replay = hold(&*e.f.log, &[range(0, 1, 4)]).await;
    let ctx = e.context(config(), EPOCH + 1);
    let result = e.f.run_with(&replay, ctx).await;
    e.f.ended(&replay, &result, &ReplayEnd::Completed).await;
    assert_eq!(e.stored(), [1, 2, 3]);
    let text = logs.text();
    assert!(text.contains("no committed offsets"), "{text}");
    assert!(text.contains("stored twice"), "{text}");
}

/// A sink that refuses a transaction without saying which change it refused would be asked the
/// same again for ever.
#[tokio::test(start_paused = true)]
async fn a_rejection_that_names_no_change_ends_the_replay() {
    struct Vague(Arc<MemoryTxnSink>);
    struct Session;
    #[async_trait]
    impl TransactionalSink for Vague {
        fn kind(&self) -> &'static str {
            "vague"
        }
        async fn open(
            &self,
            partition: u32,
        ) -> Result<(Box<dyn SinkSession>, Option<SinkCommit>), SinkError> {
            let (_, committed) = self.0.open(partition).await?;
            Ok((Box::new(Session), committed))
        }
    }
    #[async_trait]
    impl SinkSession for Session {
        async fn write(&mut self, _: &[Change], _: SinkCommit) -> TxnOutcome {
            TxnOutcome::Rejected(vec![])
        }
    }
    let e = Eos::new(&[1, 2]).await;
    let replay = hold(&*e.f.log, &[range(0, 0, 2)]).await;
    let sink = e.sink.clone();
    let build: BuildTransactional = Arc::new(move |_| Ok(Arc::new(Vague(sink.clone()))));
    let ctx = e.context_with(build, config(), EPOCH);
    let running = e.f.run_with(&replay, ctx);
    let result = tokio::time::timeout(LONG, running).await.expect("it ends");
    let ReplayEnd::Failed(ReplayFailure::Fatal(reason)) = &result.end else {
        panic!("{result:?}");
    };
    assert!(reason.contains("named no change"), "{reason}");
    assert_eq!(e.w(&replay).await, Some(0));
}

/// The sink is built for the replay's scope; one that cannot be, or is of the wrong form, ends the
/// replay before anything is claimed.
#[tokio::test(start_paused = true)]
async fn a_sink_that_does_not_fit_is_refused() {
    let e = Eos::new(&[1, 2]).await;
    let replay = hold(&*e.f.log, &[range(0, 0, 2)]).await;
    let refusing: BuildTransactional =
        Arc::new(|scope| Err(SinkError::fatal(format!("no room for {scope}"))));
    let plain = |delivery| {
        let config = WorkerConfig {
            delivery,
            ..config()
        };
        e.f.context(config)
    };
    for (ctx, why) in [
        (
            e.context_with(refusing, config(), EPOCH),
            "no room for p~rp-1",
        ),
        (
            plain(DeliveryGuarantee::ExactlyOnce),
            "exactly_once needs a transactional sink",
        ),
        (
            e.context(super::config(), EPOCH),
            "a transactional sink delivers exactly_once, not at_least_once",
        ),
    ] {
        let result = e.f.run_with(&replay, ctx).await;
        assert!(fatal(&result).contains(why), "{result:?}");
        assert!(result.cursors.is_empty());
    }
    assert_eq!(e.sink.opens(0), 0);
}

/// A transaction that does not commit, and a sink that cannot be opened, are why it waits.
#[tokio::test(start_paused = true)]
async fn a_failing_transactional_sink_is_why_a_replay_waits() {
    let e = Eos::new(&[1, 2]).await;
    e.sink
        .script(std::iter::repeat_n(TxnScript::Retry("SECRET".into()), 100));
    let replay = hold(&*e.f.log, &[range(0, 0, 2)]).await;
    let running = e.f.spawn(&replay, e.context(config(), EPOCH));
    tokio::time::sleep(Duration::from_secs(60)).await;
    let (reason, partition, attempts, detail) = told(e.f.waits_now());
    assert_eq!((reason, partition), (WaitReason::Sink, 0));
    assert_eq!(detail, e.sink.kind());
    assert!(attempts > Some(1), "{attempts:?}");
    e.f.stop.cancel.cancel();
    running.await.unwrap();
    assert_eq!(e.f.waits_now(), None);

    let e = Eos::new(&[1, 2]).await;
    e.sink
        .fail_opens(usize::MAX, SinkError::retryable("SECRET"));
    let replay = hold(&*e.f.log, &[range(0, 0, 2)]).await;
    let _running = e.f.spawn(&replay, e.context(config(), EPOCH));
    tokio::time::sleep(Duration::from_secs(60)).await;
    let (reason, _, attempts, detail) = told(e.f.waits_now());
    assert_eq!(reason, WaitReason::Sink);
    assert!(attempts > Some(1), "{attempts:?}");
    assert_eq!(detail, format!("{}, retryable", e.sink.kind()));
}

/// A claim that failed and then succeeded is not what a sink that does not open is waited for.
#[tokio::test(start_paused = true)]
async fn a_sink_that_hangs_after_a_failed_claim_is_told_as_the_sink() {
    struct Hangs;
    #[async_trait]
    impl TransactionalSink for Hangs {
        fn kind(&self) -> &'static str {
            "hangs"
        }
        async fn open(
            &self,
            _: u32,
        ) -> Result<(Box<dyn SinkSession>, Option<SinkCommit>), SinkError> {
            std::future::pending().await
        }
    }
    let e = Eos::new(&[1, 2]).await;
    e.f.probe.fail_claims.store(3, Ordering::SeqCst);
    let replay = hold(&*e.f.log, &[range(0, 0, 2)]).await;
    let build: BuildTransactional = Arc::new(|_| Ok(Arc::new(Hangs)));
    let _running = (e.f).spawn(&replay, e.context_with(build, config(), EPOCH));
    tokio::time::sleep(Duration::from_secs(120)).await;
    let (reason, _, attempts, detail) = told(e.f.waits_now());
    assert_eq!((reason, attempts), (WaitReason::Sink, None));
    assert_eq!(detail, "hangs");
}

/// The sink is open, and the system DB fails: that is the log's fault, not the sink's.
#[tokio::test(start_paused = true)]
async fn a_log_that_fails_while_the_sink_is_opened_is_told_as_the_log() {
    let e = Eos::new(&[1, 2]).await;
    // One failed open first, which must not stay the reason.
    e.sink.fail_opens(1, SinkError::retryable("SECRET"));
    e.f.probe.fail_identity.store(20, Ordering::SeqCst);
    let replay = hold(&*e.f.log, &[range(0, 0, 2)]).await;
    let running = e.f.spawn(&replay, e.context(config(), EPOCH));
    tokio::time::sleep(Duration::from_secs(30)).await;
    let (reason, _, attempts, _) = told(e.f.waits_now());
    assert_eq!(reason, WaitReason::Log);
    assert!(attempts > Some(1), "{attempts:?}");
    assert_eq!(running.await.unwrap().end, ReplayEnd::Completed);
    assert_eq!(e.f.waits_now(), None);
}
