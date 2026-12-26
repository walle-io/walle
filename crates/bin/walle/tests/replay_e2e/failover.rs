//! Two members of a cluster; the one that runs a replay is killed, or frozen past its lease and
//! woken again. The other one goes on where the replay had committed (plan 17, Review Focus 4).

use super::*;
use gate::Gate;

/// What happens to the member that runs the replay.
#[derive(Clone, Copy, PartialEq)]
pub enum Fault {
    /// `SIGKILL`.
    Kill,
    /// `SIGSTOP` until the other one has taken over, then `SIGCONT`.
    Freeze,
}

/// How long the other member may take to run the replay and to deliver live: the lease of the dead
/// one expires after [`LEASE_TTL`], then its places are given away. Far more, for a slow host.
pub const TAKEOVER: Duration = Duration::from_secs(90);

/// Longer than in the other tests: a member that is merely slow must not lose the replay here.
pub const LEASE_TTL: &str = "10s";

/// Of `members`, the one that runs replay `id`, and the one that does not.
pub fn runner([a, b]: [Proc; 2], id: &ReplayId) -> (Proc, Proc) {
    match (runs_of(&a, id).len(), runs_of(&b, id).len()) {
        (1, 0) => (a, b),
        (0, 1) => (b, a),
        runs => panic!("not one run of the replay before the fault: {runs:?}"),
    }
}

impl Harness {
    /// Waits until the replay is run at a newer epoch than `epoch`.
    pub async fn taken_over(&self, id: &ReplayId, epoch: u64) -> Replay {
        let deadline = Instant::now() + TAKEOVER;
        loop {
            let replay = self.get(id).await;
            if replay.epoch > epoch {
                return replay;
            }
            assert!(Instant::now() < deadline, "nobody takes over: {replay:?}");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
}

/// The receiver keeps the runner's call of every partition waiting, so at the fault each partition
/// has exactly one batch that was received and not committed. That batch is what the next run may
/// repeat, and it must.
///
/// A frozen runner wakes when the next run's calls wait in the same way: nothing but the frozen
/// one could move a cursor then. Its own calls have been answered meanwhile, so it has every
/// reason to commit them, and more changes to send.
async fn fails_over(fault: Fault) {
    const ROWS: i64 = 400;
    const RATE: usize = 100;
    let _slot = heavy_slot();
    let gate = Gate::start().await;
    let h = Harness::with(Setup {
        targets: vec![format!(
            "gate: {{ kind: webhook, config: {} }}",
            gate.config()
        )],
        lease_ttl: LEASE_TTL,
        ..Setup::new(Mode::Distributed)
    })
    .await;
    let mut first = h.start().await;
    let second = h.join(&mut first).await;
    let members = [first, second];
    // Two changes per key, so that there is an order to keep.
    h.insert(1..=ROWS).await;
    exec(&h.src, "update items set v = 1").await;
    let all = 2 * usize::try_from(ROWS).unwrap();
    until("live delivers", || h.live.got().len() >= all).await;
    h.live_settled().await;
    let lived = h.live.got().len();

    gate.hold_after(None, RATE);
    let id = h
        .replay(Some("gate"), h.everything().await, RATE as u32)
        .await;
    let partitions = PARTITIONS as usize;
    until("a call of every partition waits", || {
        gate.held().len() == partitions
    })
    .await;
    let before = h.get(&id).await;
    assert_eq!(before.state, ReplayState::Running);
    let cursors = h.cursors(&before).await;
    assert!(cursors.values().sum::<u64>() > 0, "it has committed some");
    let held: BTreeSet<_> = gate
        .held()
        .iter()
        .flat_map(|c| c.changes.iter().map(Got::at).collect::<Vec<_>>())
        .collect();

    let (mut runner, mut other) = runner(members, &id);
    match fault {
        Fault::Kill => {
            runner.child.kill().expect("kill -9");
            runner.child.wait().expect("it is gone");
            gate.rule(|_| gate::Answer::Accept);
        }
        Fault::Freeze => {
            runner.signal("STOP");
            // Of the next run too: it stops in the middle. One call may have the whole second's
            // allowance, so a partition that had one from each run could reach its end, and then
            // no call of it would wait: only the others get one now.
            let first_run = before.epoch;
            let had_one: BTreeSet<u64> = (cursors.iter())
                .filter(|(_, cursor)| **cursor > 0)
                .map(|(partition, _)| u64::from(*partition))
                .collect();
            let mut accepted = 0;
            gate.rule(move |call| {
                assert!(call.run() != Some(first_run), "it is frozen: {call:?}");
                let partition = call.number("walle-partition").expect("a partition");
                if accepted >= RATE || had_one.contains(&partition) {
                    return gate::Answer::Hold;
                }
                accepted += call.changes.len();
                gate::Answer::Accept
            });
        }
    }
    h.insert(ROWS + 1..=ROWS + 40).await;
    let resumed = h.taken_over(&id, before.epoch).await;
    assert_eq!(runs_of(&other, &id), [resumed.epoch]);

    if fault == Fault::Freeze {
        let of = |epoch| move |call: &gate::Call| call.run() == Some(epoch);
        until("the next run's calls wait", || {
            gate.held().into_iter().filter(of(resumed.epoch)).count() == partitions
        })
        .await;
        let asleep = h.cursors(&h.get(&id).await).await;
        assert!(asleep.values().sum::<u64>() > cursors.values().sum());
        // All of its calls but one have answers. It leaves the last one when its run ends.
        gate.release(|call| {
            call.run() == Some(before.epoch) && call.number("walle-partition") != Some(0)
        });
        runner.signal("CONT");
        until("the run that slept ends", || {
            gate.abandoned().iter().any(of(before.epoch))
        })
        .await;
        let replay = h.get(&id).await;
        assert_eq!(
            (replay.state, replay.epoch),
            (ReplayState::Running, resumed.epoch)
        );
        assert_eq!(h.cursors(&replay).await, asleep, "it committed nothing");
        gate.open();
    }

    let replay = h.completed(&id, &mut other).await;
    assert_eq!(replay.epoch, resumed.epoch, "nobody ran it after that");
    let got = gate.got();
    let runs = runs(&got);
    assert_eq!(
        runs.iter().map(|(epoch, _)| *epoch).collect::<Vec<_>>(),
        [before.epoch, resumed.epoch]
    );
    let expected: BTreeSet<_> = (replay.ranges.iter())
        .flat_map(|r| (r.from.0..r.to.0).map(|offset| (r.partition, offset)))
        .collect();
    assert_eq!(expected.len(), all);
    let delivered: BTreeSet<_> = got.iter().map(Got::at).collect();
    assert_eq!(delivered, expected, "every change, and none besides");
    assert_in_order(&got);
    let mut second = runs[1].1.clone();
    for (partition, offset) in &second {
        let cursor = cursors[partition];
        assert!(*offset >= cursor, "{offset} of {partition}, below {cursor}");
    }
    let first: BTreeSet<_> = runs[0].1.iter().copied().collect();
    let repeated: BTreeSet<_> = (second.iter().copied())
        .filter(|at| first.contains(at))
        .collect();
    assert_eq!(repeated, held, "the batch under way of each partition");
    assert_repeats_a_batch_at_most(&got, RATE);
    second.sort_unstable();
    let count = second.len();
    second.dedup();
    assert_eq!(second.len(), count, "the second run repeats nothing itself");
    assert!(!h.held(&replay).await);

    // Live: what had been delivered is not again, and what came after the fault is.
    until_within(TAKEOVER, "live goes on", || {
        once_each(&h.live.got()).len() == all + 40
    })
    .await;
    let live = h.live.got();
    let old = live.iter().filter(|g| g.id() <= ROWS).count();
    assert_eq!(old, lived, "live delivery does not repeat");
    assert!(live.iter().all(|g| g.header("walle-replay-id").is_none()));
    if fault == Fault::Freeze {
        runner.terminate().await;
    }
    other.terminate().await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn e2e_replay_failover() {
    fails_over(Fault::Kill).await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn e2e_replay_failover_of_a_frozen_runner() {
    fails_over(Fault::Freeze).await;
}

/// The runner freezes inside one of its writes to the replay's record, which it makes every second.
/// The database ends that write, so the other member takes the replay over all the same. The one
/// that slept finds its write failed and its lease gone, and ends nothing.
#[tokio::test]
#[ignore = "needs Docker"]
async fn e2e_replay_failover_of_a_runner_frozen_in_a_write() {
    let _slot = heavy_slot();
    let h = Harness::with(Setup {
        lease_ttl: LEASE_TTL,
        ..Setup::new(Mode::Distributed)
    })
    .await;
    let mut first = h.start().await;
    let second = h.join(&mut first).await;
    h.insert(1..=400).await;
    until("live delivers", || h.live.got().len() >= 400).await;
    h.live_settled().await;
    let id = h.replay(Some("side"), h.everything().await, 20).await;
    until("the replay has begun", || !h.side.got().is_empty()).await;
    let before = h.get(&id).await;
    let (mut runner, mut other) = runner([first, second], &id);

    // The runner's next write waits for the row; frozen, it gets the row and keeps it.
    let mut sys = PgConnection::connect(&h.sys).await.expect("connect");
    let mut watch = PgConnection::connect(&h.sys).await.expect("connect");
    let mut tx = sys.begin().await.expect("begin");
    sqlx::query("select 1 from walle.replays where id = $1 for update")
        .bind(&id.0)
        .execute(&mut *tx)
        .await
        .expect("the row");
    let mut count = async |sessions: &'static str| -> i64 {
        sqlx::query_scalar(sessions)
            .fetch_one(&mut watch)
            .await
            .expect("the sessions")
    };
    let deadline = Instant::now() + WAIT;
    let waiting = "select count(*) from pg_stat_activity \
                   where wait_event_type = 'Lock' and query like '%walle.replays%'";
    while count(waiting).await == 0 {
        assert!(Instant::now() < deadline, "the runner writes nothing");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    runner.signal("STOP");
    let mine = "select count(*) from pg_stat_activity \
                where state = 'idle in transaction' and query like '%walle.replays%'";
    assert_eq!(count(mine).await, 1, "this test's");
    tx.commit().await.expect("commit");
    let deadline = Instant::now() + WAIT;
    while count(mine).await == 0 {
        assert!(Instant::now() < deadline, "it did not freeze in the write");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    let live = h.live.got().len();
    h.insert(401..=410).await;
    let resumed = h.taken_over(&id, before.epoch).await;
    assert_eq!(runs_of(&other, &id), [resumed.epoch]);
    until_within(TAKEOVER, "live goes on", || h.live.got().len() >= live + 10).await;

    runner.signal("CONT");
    let replay = h.completed(&id, &mut other).await;
    assert_eq!(
        replay.epoch, resumed.epoch,
        "the one that slept ended nothing"
    );
    let expected: BTreeSet<_> = (replay.ranges.iter())
        .flat_map(|r| (r.from.0..r.to.0).map(|offset| (r.partition, offset)))
        .collect();
    let delivered: BTreeSet<_> = h.side.got().iter().map(Got::at).collect();
    assert_eq!(delivered, expected, "every change, and none besides");
    runner.terminate().await;
    other.terminate().await;
}
