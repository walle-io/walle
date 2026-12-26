//! What a replay leaves alone and what it gives back: an `at_most_once` batch at a normal stop, a
//! receiver that fences live deliveries, and the log's retention.

use super::*;
use gate::{Answer, Gate};

/// walle is stopped while an `at_most_once` replay has a call of every partition under way. Their
/// batches are committed already, so the stop waits for the answers: nothing is lost or repeated,
/// and the replay says so.
async fn at_most_once_across_a_stop(mode: Mode) {
    const ROWS: i64 = 300;
    const RATE: usize = 50;
    let _slot = heavy_slot();
    let gate = Gate::start().await;
    let h = Harness::with(Setup {
        targets: vec![format!(
            "gate: {{ kind: webhook, delivery: at_most_once, config: {} }}",
            gate.config()
        )],
        ..Setup::new(mode)
    })
    .await;
    let mut walle = h.start().await;
    h.insert(1..=ROWS).await;
    until("live delivers", || h.live.got().len() == ROWS as usize).await;
    gate.hold_after(None, RATE);
    let ranges = h.everything().await;
    let id = h.replay(Some("gate"), ranges, RATE as u32).await;
    until("a call of every partition waits", || {
        gate.held().len() == PARTITIONS as usize
    })
    .await;
    let running = h.get(&id).await;
    let cursors = h.cursors(&running).await;
    for call in gate.held() {
        let (partition, last) = call.changes.last().expect("a change").at();
        assert_eq!(cursors[&partition], last + 1, "committed before it is sent");
    }

    walle.signal("TERM");
    until("the stop begins", || {
        walle.output().contains("SIGTERM received, shutting down")
    })
    .await;
    let abandoned = || gate.abandoned().len();
    assert_eq!(abandoned(), 0, "it waits for the answers");
    gate.open();
    assert_eq!(walle.exit_code(STOP_BOUND).await, Some(0));
    assert_eq!(abandoned(), 0, "it has got them");
    let stopped = h.get(&id).await;
    assert_eq!(stopped.state, ReplayState::Running);
    assert_eq!(stopped.undelivered, []);
    let committed: u64 = h.cursors(&stopped).await.values().sum();
    assert_eq!(gate.got().len() as u64, committed, "every committed change");
    assert_eq!(stopped.counters.delivered, committed);
    assert!(committed < ROWS as u64, "stopped before its end");

    let mut walle = h.start().await;
    let replay = h.completed(&id, &mut walle).await;
    let got = gate.got();
    assert_eq!(got.len(), ROWS as usize, "once each");
    assert_eq!(once_each(&got), (1..=ROWS).collect::<Vec<_>>());
    assert_eq!(runs(&got).len(), 2);
    assert_eq!(replay.undelivered_changes(), 0);
    assert_eq!(replay.warning(), None);
    assert_eq!(replay.counters.delivered, ROWS as u64);
    walle.terminate().await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn e2e_replay_at_most_once_loses_nothing_at_a_stop() {
    at_most_once_across_a_stop(Mode::Single).await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn e2e_replay_at_most_once_loses_nothing_at_a_stop_sqlite() {
    at_most_once_across_a_stop(Mode::Sqlite).await;
}

/// walle is killed while an `at_most_once` replay has a call of every partition under way. What was
/// in those calls is lost: at most one batch of each partition, which the next run does not send
/// again. Nobody could count it, so `undelivered` stays 0, as the docs say; `delivered` has what was
/// answered, and the difference to the selection is what was lost.
async fn at_most_once_across_a_kill(mode: Mode) {
    const ROWS: i64 = 300;
    const RATE: usize = 50;
    let _slot = heavy_slot();
    let gate = Gate::start().await;
    let h = Harness::with(Setup {
        targets: vec![format!(
            "gate: {{ kind: webhook, delivery: at_most_once, config: {} }}",
            gate.config()
        )],
        ..Setup::new(mode)
    })
    .await;
    let mut walle = h.start().await;
    h.insert(1..=ROWS).await;
    until("live delivers", || h.live.got().len() == ROWS as usize).await;
    gate.hold_after(None, RATE);
    let ranges = h.everything().await;
    let id = h.replay(Some("gate"), ranges, RATE as u32).await;
    until("a call of every partition waits", || {
        gate.held().len() == PARTITIONS as usize
    })
    .await;
    let lost: Vec<Vec<(u32, u64)>> = (gate.held().iter())
        .map(|call| call.changes.iter().map(Got::at).collect())
        .collect();
    let in_calls: usize = lost.iter().map(Vec::len).sum();
    let answered = gate.got().len() - in_calls;
    // The counts of a run's last second die with it: they are stored before the kill here.
    let deadline = Instant::now() + WAIT;
    while h.get(&id).await.counters.delivered < answered as u64 {
        assert!(Instant::now() < deadline, "the counts are not stored");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    walle.child.kill().expect("kill -9");
    walle.child.wait().expect("it is gone");
    let killed = h.get(&id).await;
    assert_eq!(killed.state, ReplayState::Running);
    let cursors = h.cursors(&killed).await;
    let partitions: BTreeSet<u32> = lost.iter().map(|call| call[0].0).collect();
    assert_eq!(partitions.len(), PARTITIONS as usize, "one call of each");
    for call in &lost {
        assert!(call.len() <= RATE, "one batch: {}", call.len());
        let (partition, last) = call[call.len() - 1];
        assert_eq!(cursors[&partition], last + 1, "committed before it is sent");
    }
    gate.rule(|_| Answer::Accept);

    let mut walle = h.start().await;
    let replay = h.completed(&id, &mut walle).await;
    let got = gate.got();
    assert_eq!(got.len(), ROWS as usize, "nothing is sent twice");
    assert_eq!(once_each(&got), (1..=ROWS).collect::<Vec<_>>());
    let runs = runs(&got);
    assert_eq!(runs.len(), 2);
    assert!(!runs[1].1.is_empty());
    for (partition, offset) in &runs[1].1 {
        assert!(*offset >= cursors[partition], "it goes on after the loss");
    }
    assert_eq!(replay.undelivered, []);
    assert_eq!(replay.warning(), None);
    let counters = ReplayCounters {
        delivered: (ROWS as usize - in_calls) as u64,
        ..ReplayCounters::default()
    };
    assert_eq!(replay.counters, counters);
    walle.terminate().await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn e2e_replay_at_most_once_loses_a_batch_at_a_kill() {
    at_most_once_across_a_kill(Mode::Single).await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn e2e_replay_at_most_once_loses_a_batch_at_a_kill_sqlite() {
    at_most_once_across_a_kill(Mode::Sqlite).await;
}

/// The receiver of live delivery keeps the highest `walle-epoch` of each pipeline and partition
/// and refuses what has a lower one, as the docs tell receivers to do. A replay to the same
/// receiver neither is refused nor makes it refuse live. Epochs follow the database's clock, so the
/// replay's, which began later, is higher than every one of live's: as a `walle-epoch` it would shut
/// live out.
#[tokio::test]
#[ignore = "needs Docker"]
async fn e2e_fenced_receiver_accepts_live_during_replay() {
    const ROWS: i64 = 120;
    let _slot = heavy_slot();
    let gate = Gate::start().await;
    let h = Harness::with(Setup {
        sink: Some(format!("{{ kind: webhook, config: {} }}", gate.config())),
        ..Setup::new(Mode::Distributed)
    })
    .await;
    let mut highest: HashMap<(String, String), u64> = HashMap::new();
    gate.rule(move |call| {
        let of = |name| call.header(name).expect("a header").to_owned();
        let Some(epoch) = call.number("walle-epoch") else {
            return Answer::Accept;
        };
        let scope = (of("walle-pipeline"), of("walle-partition"));
        let highest = highest.entry(scope).or_default();
        if epoch < *highest {
            return Answer::Refuse(409);
        }
        *highest = epoch;
        Answer::Accept
    });
    let live = |calls: Vec<gate::Call>| -> Vec<gate::Call> {
        calls.into_iter().filter(|c| c.run().is_none()).collect()
    };
    let ids = |calls: &[gate::Call]| {
        once_each(
            &calls
                .iter()
                .flat_map(|c| c.changes.clone())
                .collect::<Vec<_>>(),
        )
    };
    let mut walle = h.start().await;
    h.insert(1..=ROWS).await;
    until("live delivers", || {
        ids(&live(gate.calls())).len() == ROWS as usize
    })
    .await;

    // From before the replay: a live lease that is lost and taken again later gets a higher one.
    let highest = (live(gate.calls()).iter())
        .map(|c| c.number("walle-epoch").expect("live has one"))
        .max();
    let id = h.replay(None, h.everything().await, 20).await;
    let mut next = ROWS + 1;
    let deadline = Instant::now() + END;
    while !h.get(&id).await.state.is_terminal() {
        assert!(walle.running(), "walle exited");
        assert!(Instant::now() < deadline, "the replay does not end");
        h.insert(next..=next + 3).await;
        next += 4;
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let replay = h.completed(&id, &mut walle).await;
    h.insert(next..=next + 19).await;
    next += 20;
    until("live delivers what came during and after it", || {
        ids(&live(gate.calls())).len() as i64 == next - 1
    })
    .await;

    let calls = gate.calls();
    let refused: Vec<_> = calls
        .iter()
        .filter(|c| c.answer != Answer::Accept)
        .collect();
    assert!(refused.is_empty(), "{refused:?}");
    let first = calls
        .iter()
        .position(|c| c.run().is_some())
        .expect("a call");
    let last = calls.iter().rposition(|c| c.run().is_some()).expect("one");
    assert!(
        calls[first..last].iter().any(|c| c.run().is_none()),
        "live went on during it"
    );
    let replayed: Vec<Got> = (calls.iter())
        .filter(|c| c.run().is_some())
        .flat_map(|c| c.changes.clone())
        .collect();
    assert!(replayed.iter().all(|g| g.header("walle-epoch").is_none()));
    assert_eq!(once_each(&replayed), (1..=ROWS).collect::<Vec<_>>());
    // Else this would say nothing.
    assert!(highest < Some(replay.epoch), "{highest:?}, {replay:?}");
    walle.terminate().await;
}

/// Changes keep coming, and nothing is kept for longer than a second but what a replay needs. It
/// reads everything it selected; the log is trimmed behind it while it runs, never past it, and
/// past its range once it has ended.
async fn retention_waits_for_a_replay(mode: Mode) {
    const STATEMENTS: i64 = 80;
    const EACH: i64 = 10;
    const OLD: i64 = STATEMENTS * EACH;
    let _slot = heavy_slot();
    let mut h = Harness::new(mode).await;
    let mut walle = h.start().await;
    // Many batches: a trim deletes whole ones.
    for n in 0..STATEMENTS {
        h.insert(n * EACH + 1..=(n + 1) * EACH).await;
    }
    until("live delivers", || h.live.got().len() == OLD as usize).await;
    h.live_settled().await;
    walle.terminate().await;
    let id = h.replay(Some("side"), h.everything().await, 100).await;
    let small = h.yaml.replace("keep: 1h", "keep: 1s, interval: 100ms");
    assert_ne!(small, h.yaml);
    h.yaml = small;
    let mut walle = h.start().await;

    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let writer = tokio::spawn({
        let (src, stop) = (h.src.clone(), Arc::clone(&stop));
        async move {
            let mut last = OLD;
            while !stop.load(Ordering::SeqCst) {
                let insert = format!(
                    "insert into items select g, 0 from generate_series({}, {}) g",
                    last + 1,
                    last + EACH
                );
                exec(&src, &insert).await;
                last += EACH;
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            last
        }
    });
    let start = async |partition| h.log.oldest(partition).await.expect("the log").start;
    let group = h.get(&id).await.group();
    let mut trimmed: BTreeSet<Offset> = BTreeSet::new();
    let deadline = Instant::now() + END;
    'runs: loop {
        assert!(Instant::now() < deadline, "the replay does not end");
        for partition in 0..PARTITIONS {
            // The start first: the cursor only moves on meanwhile.
            let start = start(partition).await;
            let cursor = h.log.committed(&group, partition).await;
            let Some(cursor) = cursor.expect("the log") else {
                break 'runs;
            };
            assert!(start <= cursor, "trimmed to {start:?}, it is at {cursor:?}");
            trimmed.insert(start);
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let replay = h.completed(&id, &mut walle).await;
    assert!(
        trimmed.len() > 2,
        "nothing was trimmed meanwhile: {trimmed:?}"
    );
    assert!(!h.held(&replay).await);
    assert_eq!(once_each(&h.side.got()), (1..=OLD).collect::<Vec<_>>());
    assert_eq!(replay.counters.delivered, OLD as u64);
    for range in &replay.ranges {
        let deadline = Instant::now() + WAIT;
        while start(range.partition).await <= range.to {
            assert!(Instant::now() < deadline, "still held: {range:?}");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
    stop.store(true, Ordering::SeqCst);
    let last = writer.await.expect("the writer");
    until("live delivers everything", || {
        once_each(&h.live.got()).len() as i64 == last
    })
    .await;
    walle.terminate().await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn e2e_retention_waits_for_a_replay_under_load() {
    retention_waits_for_a_replay(Mode::Single).await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn e2e_retention_waits_for_a_replay_under_load_sqlite() {
    retention_waits_for_a_replay(Mode::Sqlite).await;
}

/// A cancel is no failure, also when a partition commits before the runner has seen it.
#[tokio::test]
#[ignore = "needs Docker"]
async fn e2e_replay_cancel_is_not_logged_as_a_failure() {
    let _slot = heavy_slot();
    let gate = Gate::start().await;
    let h = Harness::with(Setup {
        targets: vec![format!(
            "gate: {{ kind: webhook, config: {} }}",
            gate.config()
        )],
        ..Setup::new(Mode::Single)
    })
    .await;
    let mut walle = h.start().await;
    h.insert(1..=100).await;
    until("live delivers", || h.live.got().len() == 100).await;
    gate.hold_after(None, 0);
    let id = h.replay(Some("gate"), h.everything().await, 1000).await;
    until("a call of every partition waits", || {
        gate.held().len() == PARTITIONS as usize
    })
    .await;
    h.replays.cancel(&id).await.expect("a cancel");
    // Answered within the second before the runner looks at the replay again.
    gate.open();
    until("the runner is done", || says(&walle, &id, "replay ended")).await;
    assert_eq!(h.get(&id).await.state, ReplayState::Cancelled);
    assert!(!says(&walle, &id, "replay failed"), "it was cancelled");
    walle.terminate().await;
}
