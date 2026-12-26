//! Replays under `exactly_once` to Kafka, by the real program. What a run leaves behind is an open
//! transaction with records in it: the broker is told to take little from the replay's client, so
//! that one stays open for seconds, and the tests act only once they see it there.

use walle_sink_kafka::testing::{
    Received, create_topic, open_transaction_records, read_topic, read_topic_to_end,
};
use walle_testkit::kafka::KafkaContainer;

use super::failover::{Fault, LEASE_TTL, TAKEOVER, runner};
use super::*;

/// One partition, so that an open transaction is in the way of everything after it.
const TOPIC: &str = "changes";
/// The replay target's `client_id`, which the broker's limit is for.
const CLIENT: &str = "replays";
const TARGET: &str = "txn";
/// How long an abandoned transaction stays open if nobody ends it: longer than the tests wait for
/// anything.
const TRANSACTION_TIMEOUT: Duration = Duration::from_secs(600);

/// One request at a time: a producer waits for the answers of those it has sent before it ends a
/// transaction, and the broker lets each wait.
fn sink(kafka: &KafkaContainer, client: &str) -> String {
    format!(
        r#"{{ kind: kafka, delivery: exactly_once, config: {{ brokers: "{}", topic: {TOPIC}, client_id: {client}, batch_num_messages: 5, max_in_flight: 1, message_timeout_ms: 300000, transactions: {{ timeout_ms: {} }} }} }}"#,
        kafka.bootstrap(),
        TRANSACTION_TIMEOUT.as_millis(),
    )
}

async fn broker() -> KafkaContainer {
    let kafka = KafkaContainer::start().await;
    create_topic(&kafka.bootstrap(), TOPIC, 1).await;
    kafka
}

fn got(record: Received) -> Got {
    let text = |value: Vec<u8>| String::from_utf8(value).expect("UTF-8");
    Got {
        headers: (record.headers.into_iter())
            .map(|(name, value)| (name, text(value)))
            .collect(),
        change: record.value,
    }
}

/// Everything a `read_committed` consumer of the topic gets, to its end.
async fn committed(kafka: &KafkaContainer) -> Vec<Got> {
    let records = read_topic_to_end(&kafka.bootstrap(), TOPIC, TAKEOVER).await;
    records.into_iter().map(got).collect()
}

/// Returns once a transaction is open and stays open: with records in it, and first in line for
/// long enough that it is one that the broker slows down, not one about to end.
async fn in_mid_transaction(kafka: &KafkaContainer) {
    const STAYS: Duration = Duration::from_secs(2);
    let deadline = Instant::now() + TAKEOVER;
    // How much a `read_committed` consumer gets: as long as that is the same, the same
    // transaction is in its way.
    let mut front: Option<(usize, Instant)> = None;
    loop {
        let readable = committed(kafka).await.len();
        if open_transaction_records(&kafka.bootstrap(), TOPIC).await == 0 {
            front = None;
        } else {
            match front {
                Some((before, since)) if before == readable => {
                    if since.elapsed() >= STAYS {
                        return;
                    }
                }
                _ => front = Some((readable, Instant::now())),
            }
        }
        assert!(Instant::now() < deadline, "no transaction stays open");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// `got` has each change of the replay's ranges once, in order.
fn assert_each_once(replay: &Replay, got: &[Got]) {
    let mut at: Vec<_> = got.iter().map(Got::at).collect();
    at.sort_unstable();
    let selected: Vec<_> = (replay.ranges.iter())
        .flat_map(|r| (r.from.0..r.to.0).map(|offset| (r.partition, offset)))
        .collect();
    assert_eq!(at, selected, "each change once");
    assert_in_order(got);
}

/// The run of a replay ends in the middle of a transaction: with its process, which is then
/// started again (`Mode::Sqlite`), or by a [`Fault`] of the member of a cluster that has it.
async fn interrupted(mode: Mode, fault: Fault) {
    const ROWS: i64 = 200;
    const RATE: u32 = 40;
    let _slot = heavy_slot();
    let kafka = broker().await;
    let h = Harness::with(Setup {
        targets: vec![format!("{TARGET}: {}", sink(&kafka, CLIENT))],
        lease_ttl: LEASE_TTL,
        ..Setup::new(mode)
    })
    .await;
    let mut first = h.start().await;
    let second = match mode {
        Mode::Distributed => Some(h.join(&mut first).await),
        _ => None,
    };
    h.insert(1..=ROWS).await;
    exec(&h.src, "update items set v = 1").await;
    let all = 2 * usize::try_from(ROWS).unwrap();
    until("live delivers", || h.live.got().len() >= all).await;
    h.live_settled().await;
    let lived = h.live.got().len();

    // Before the replay is there: the command takes seconds. The broker lets some 25 kB pass, which
    // is a commit or two, and then makes each request wait for seconds.
    kafka.limit_producer(CLIENT, Some(2_500)).await;
    let id = h.replay(Some(TARGET), h.everything().await, RATE).await;
    let deadline = Instant::now() + TAKEOVER;
    while h.cursors(&h.get(&id).await).await.values().sum::<u64>() == 0 {
        assert!(Instant::now() < deadline, "the replay does not begin");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    in_mid_transaction(&kafka).await;
    let before = h.get(&id).await;
    assert_eq!(before.state, ReplayState::Running);

    let (mut dead, other) = match second {
        None => (first, None),
        Some(second) => {
            let (dead, other) = runner([first, second], &id);
            (dead, Some(other))
        }
    };
    match fault {
        Fault::Kill => {
            dead.child.kill().expect("kill -9");
            dead.child.wait().expect("it is gone");
        }
        Fault::Freeze => dead.signal("STOP"),
    }
    // Nobody else ends it before the lease has expired, or the process has been started again.
    let open = open_transaction_records(&kafka.bootstrap(), TOPIC).await;
    assert!(open > 0, "it was in the middle of a transaction");
    let cursors = h.cursors(&h.get(&id).await).await;
    kafka.limit_producer(CLIENT, None).await;
    let mut other = match other {
        Some(other) => other,
        None => h.start().await,
    };
    h.insert(ROWS + 1..=ROWS + 40).await;
    let resumed = h.taken_over_by(&other, &id, before.epoch).await;

    if fault == Fault::Freeze {
        // In the middle of the next run.
        let deadline = Instant::now() + TAKEOVER;
        loop {
            let replay = h.get(&id).await;
            assert_eq!(replay.state, ReplayState::Running, "it woke too late");
            if h.cursors(&replay).await.values().sum::<u64>() > cursors.values().sum() {
                break;
            }
            assert!(Instant::now() < deadline, "the next run does not go on");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        dead.signal("CONT");
        assert_eq!(h.get(&id).await.state, ReplayState::Running);
        until("the run that slept ends", || run_ended(&dead, &id)).await;
    }
    let replay = h.completed(&id, &mut other).await;
    assert_eq!(replay.epoch, resumed.epoch);
    assert!(!h.held(&replay).await);
    if fault == Fault::Freeze {
        dead.wait_ready("e2e").await;
        dead.terminate().await;
    }

    let got = committed(&kafka).await;
    assert_each_once(&replay, &got);
    let epochs: BTreeSet<u64> = runs(&got).into_iter().map(|(epoch, _)| epoch).collect();
    assert_eq!(epochs, BTreeSet::from([before.epoch, resumed.epoch]));
    // Both runs' counts, except for a transaction that walle had not heard of.
    assert!(replay.counters.delivered <= all as u64, "{replay:?}");
    assert_eq!((replay.counters.filtered, replay.counters.skipped), (0, 0));
    assert_eq!(replay.undelivered_changes(), 0);

    // Another replay of the same is stored once again, in its own right.
    let again = h.replay(Some(TARGET), replay.ranges.clone(), 10_000).await;
    let again = h.completed(&again, &mut other).await;
    let (second, first): (Vec<_>, Vec<_>) = (committed(&kafka).await.into_iter())
        .partition(|g| g.header("walle-replay-id") == Some(&again.id.0));
    assert_each_once(&again, &second);
    assert_eq!(first.len(), got.len());

    until_within(TAKEOVER, "live goes on", || {
        once_each(&h.live.got()).len() == all + 40
    })
    .await;
    let old = h.live.got().iter().filter(|g| g.id() <= ROWS).count();
    assert_eq!(old, lived, "live delivery does not repeat");
    other.terminate().await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn e2e_replay_failover_exactly_once_kafka() {
    interrupted(Mode::Distributed, Fault::Kill).await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn e2e_replay_failover_exactly_once_kafka_of_a_frozen_runner() {
    interrupted(Mode::Distributed, Fault::Freeze).await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn e2e_replay_exactly_once_kafka_survives_a_kill_sqlite() {
    interrupted(Mode::Sqlite, Fault::Kill).await;
}

/// A replay to the topic that live delivery writes to is cancelled with a transaction open. Until
/// then a `read_committed` consumer cannot read past that transaction, and gets no live change
/// after it. It goes on at once, and gets nothing of what was in the transaction.
#[tokio::test]
#[ignore = "needs Docker"]
async fn e2e_replay_cancelled_in_mid_transaction_lets_consumers_go_on() {
    const ROWS: i64 = 400;
    let _slot = heavy_slot();
    let kafka = broker().await;
    let h = Harness::with(Setup {
        sink: Some(sink(&kafka, "live")),
        targets: vec![format!("{TARGET}: {}", sink(&kafka, CLIENT))],
        ..Setup::new(Mode::Single)
    })
    .await;
    let mut walle = h.start().await;
    h.insert(1..=ROWS).await;
    let rows = usize::try_from(ROWS).unwrap();
    let live = read_topic(&kafka.bootstrap(), TOPIC, rows, TAKEOVER).await;
    assert_eq!(live.len(), rows);

    // One partition: one transaction at a time, of 8 requests, whose answers the broker holds back
    // for as long as the limit says. At 400 bytes a second a transaction takes most of a minute,
    // and what follows until the cancel some seconds of it. The limit is there before the replay
    // is: the command takes seconds.
    kafka.limit_producer(CLIENT, Some(400)).await;
    let one = h.everything().await.swap_remove(0);
    let selected = one.to.0 - one.from.0;
    let id = h.replay(Some(TARGET), vec![one], 40).await;
    in_mid_transaction(&kafka).await;
    let found = Instant::now();
    // Live has written nothing since: these are the replay's.
    let open = open_transaction_records(&kafka.bootstrap(), TOPIC).await;
    assert!(open > 0, "there are records in it");
    h.insert(ROWS + 1..=ROWS + 10).await;
    h.live_settled().await;
    let is_new = |g: &Got| g.id() > ROWS;
    let blocked = committed(&kafka).await;
    assert!(
        !blocked.iter().any(is_new),
        "live is behind the transaction"
    );
    let is_replayed = |g: &&Got| g.header("walle-replay-id").is_some();
    let stored = blocked.iter().filter(is_replayed).count();

    let cancelled = Instant::now();
    eprintln!("cancelled {:?} after it was seen open", found.elapsed());
    h.replays.cancel(&id).await.expect("a cancel");
    let deadline = cancelled + WAIT;
    let read = loop {
        let read = committed(&kafka).await;
        if read.iter().filter(|g| is_new(g)).count() == 10 {
            break read;
        }
        assert!(Instant::now() < deadline, "the consumer still waits");
    };
    eprintln!(
        "a consumer went on {:?} after the cancel",
        cancelled.elapsed()
    );
    assert_eq!(open_transaction_records(&kafka.bootstrap(), TOPIC).await, 0);

    let replay = h.get(&id).await;
    assert_eq!(replay.state, ReplayState::Cancelled);
    let (replayed, live): (Vec<_>, Vec<_>) =
        (read.into_iter()).partition(|g| g.header("walle-replay-id").is_some());
    let ids: Vec<i64> = once_each(&live);
    assert_eq!(ids, (1..=ROWS + 10).collect::<Vec<_>>());
    assert_eq!(live.len(), ids.len());
    // What it had stored before, from the start of each partition on, once.
    for range in &replay.ranges {
        let of: Vec<u64> = (replayed.iter().map(Got::at))
            .filter(|(partition, _)| *partition == range.partition)
            .map(|(_, offset)| offset)
            .collect();
        let expected: Vec<u64> = (range.from.0..).take(of.len()).collect();
        assert_eq!(of, expected);
        assert!(range.cursor.expect("a cursor").0 <= range.from.0 + of.len() as u64);
    }
    assert!((replayed.len() as u64) < selected, "it was not at its end");
    assert!(!h.held(&replay).await);
    // The transaction was discarded, not stored: neither by now nor by the time all is over.
    assert_eq!(replayed.len(), stored, "no more of the replay appears");
    until("the runner is done", || says(&walle, &id, "replay ended")).await;
    walle.terminate().await;
    let last = committed(&kafka).await;
    assert_eq!(last.iter().filter(is_replayed).count(), stored);
}
