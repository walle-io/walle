//! Worker handover across real `walle` processes in `cluster.mode: distributed` (plan 12a,
//! Task 11): one reader process leads the source, worker processes (`--roles=worker`) come,
//! leave and die, and partitions move between them.
//!
//! A change must be delivered despite every move, and per key in order: `at_least_once` as the
//! runs rule of decision D10 (see [`check_at_least_once_order`]), `exactly_once` as the exact
//! sequence. Moves are timed: a graceful stop hands its leases back at once, a `kill -9` leaves
//! them to expire (`lease_ttl`), and the survivors take them on their next renewal round.
//!
//! `handover_across_the_shared_end` (plan 12c) starts on a log written before log namespaces:
//! partitions move while the groups still drain the frozen shared range, and live changes
//! continue in the source's namespace past each partition's shared end.

mod common;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use common::*;
use sqlx::{Connection, PgConnection};
use walle_testkit::pg::PgContainer;
use wiremock::matchers::method;
use wiremock::{Mock, MockServer};

/// `cluster.lease_ttl` of every config here.
const TTL: Duration = Duration::from_secs(5);
/// `cluster.renew_interval` of every config here.
const RENEW: Duration = Duration::from_secs(1);
/// How long partitions may take to move to others after a `kill -9` (lease expiry, the next
/// renewal round, and 5 s for the new holder's start).
const MOVE_BOUND: Duration = Duration::from_secs(TTL.as_secs() + RENEW.as_secs() + 5);
/// How long a graceful stop or a join may take to move partitions.
const GRACEFUL_BOUND: Duration = Duration::from_secs(RENEW.as_secs() * 2 + 5);

const ITEMS_DDL: &str = "create table items(id int primary key, v int not null); \
                         create publication e2e_pub for table items;";

/// The distributed config: source `e2e` and pipeline `hook` (`sink` is its YAML flow mapping)
/// on `partitions` log partitions, then `extra` (more pipeline list items, or empty).
fn yaml(sys: &str, src: &str, partitions: u32, sink: &str, extra: &str) -> String {
    format!(
        r#"
system_db: "{sys}"
log: {{ partitions: {partitions}, retention: {{ keep: 1h }} }}
sources:
  - {{ id: e2e, kind: postgres, connection: "{src}", publication: e2e_pub }}
pipelines:
  - id: hook
    source: e2e
    sink: {sink}
    on_failure: {{ retry: {{ initial: 10ms, max: 200ms }} }}
{extra}
cluster: {{ mode: distributed, lease_ttl: {ttl}s, renew_interval: {renew}s, safety_margin: 1s }}
"#,
        ttl = TTL.as_secs(),
        renew = RENEW.as_secs(),
    )
}

/// A Postgres container (source DB `src`, system DB `sys`) and the processes running on it.
struct Cluster {
    _pg: PgContainer,
    src: String,
    yaml: String,
    sys: PgConnection,
    partitions: usize,
}

/// A spawned `walle` process and the instance id it registered under.
struct Member {
    proc: Proc,
    id: String,
}

impl Cluster {
    /// A cluster whose pipeline `sink` is built from the Postgres container's URLs; `sink`
    /// receives nothing from the container, so it is a plain YAML string.
    async fn new(partitions: u32, sink: &str) -> Cluster {
        Cluster::build(partitions, sink, "", &[]).await
    }

    /// Like [`new`](Self::new), with `extra` pipelines (see [`yaml`]), on a system DB holding a
    /// log written before migration 0017 from `seed` (`seed_shared_range`; nothing seeded when
    /// empty).
    async fn build(
        partitions: u32,
        sink: &str,
        extra: &str,
        seed: &[(String, u32, Vec<walle_core::Change>)],
    ) -> Cluster {
        let pg = PgContainer::start().await;
        pg.create_db("src").await;
        pg.create_db("sys").await;
        let src = pg.url("src");
        exec(&src, ITEMS_DDL).await;
        if !seed.is_empty() {
            walle_log_sql::testing::seed_shared_range(&pg.url("sys"), partitions, seed)
                .await
                .expect("seed the shared range");
        }
        let yaml = yaml(&pg.url("sys"), &src, partitions, sink, extra);
        let sys = PgConnection::connect(&pg.url("sys"))
            .await
            .expect("connect sys");
        Cluster {
            _pg: pg,
            src,
            yaml,
            sys,
            partitions: partitions as usize,
        }
    }

    /// The ids of every instance row.
    async fn instance_ids(&mut self) -> BTreeSet<String> {
        sqlx::query_scalar("select id::text from walle.instances")
            .fetch_all(&mut self.sys)
            .await
            .map(|ids: Vec<String>| ids.into_iter().collect())
            .unwrap_or_default()
    }

    /// Spawns a `walle --roles=<roles>` and waits until its instance row appears.
    async fn spawn(&mut self, roles: &str) -> Member {
        let before = self.instance_ids().await;
        let mut proc = Proc::spawn_with_args(&self.yaml, "25s", &[&format!("--roles={roles}")]);
        let deadline = Instant::now() + WAIT;
        loop {
            assert!(proc.running(), "walle exited: {}", proc.output());
            let new: Vec<String> = self
                .instance_ids()
                .await
                .difference(&before)
                .cloned()
                .collect();
            match new.as_slice() {
                [id] => {
                    return Member {
                        proc,
                        id: id.clone(),
                    };
                }
                [] => {}
                more => panic!("several new instances at once: {more:?}"),
            }
            assert!(Instant::now() < deadline, "no instance row appeared");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// The reader process, once it leads `e2e`.
    async fn spawn_reader(&mut self) -> Member {
        let mut reader = self.spawn("reader").await;
        reader.proc.wait_role("e2e", WAIT, ReaderRole::leads).await;
        reader
    }

    /// A worker process, once its `/readyz` reports `worker:hook` ready.
    async fn spawn_worker(&mut self) -> Member {
        let mut worker = self.spawn("worker").await;
        wait_worker_ready(&mut worker.proc).await;
        worker
    }

    /// The live holder of every partition lease row (`None`: released or expired).
    async fn holders(&mut self) -> BTreeMap<String, Option<String>> {
        let rows: Vec<(String, Option<String>)> = sqlx::query_as(
            "select name, case when expires_at > now() then holder::text end \
             from walle.leases where name like 'partition:hook:%'",
        )
        .fetch_all(&mut self.sys)
        .await
        .expect("read leases");
        rows.into_iter().collect()
    }

    /// Waits up to `within` until `probe` holds for the partition holders, and returns how long
    /// it took.
    async fn wait_holders(
        &mut self,
        what: &str,
        within: Duration,
        probe: impl Fn(&Holders) -> bool,
    ) -> Duration {
        let started = Instant::now();
        loop {
            let holders = Holders {
                map: self.holders().await,
                partitions: self.partitions,
            };
            if probe(&holders) {
                return started.elapsed();
            }
            assert!(
                started.elapsed() < within,
                "{what}: not within {within:?}: {:?}",
                holders.map
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// Waits until the members `ids` each hold at least one partition, partitions are all held
    /// by them, and no one holds more than one partition above the others.
    async fn wait_balanced(&mut self, ids: &[&str], within: Duration) -> Duration {
        let ids: Vec<String> = ids.iter().map(|s| (*s).to_owned()).collect();
        self.wait_holders("balanced", within, |h| {
            h.all_held() && ids.iter().all(|id| h.count(id) >= 1) && h.all_held_by(&ids) && {
                let counts: Vec<usize> = ids.iter().map(|id| h.count(id)).collect();
                counts.iter().max().unwrap() - counts.iter().min().unwrap() <= 1
            }
        })
        .await
    }

    /// Waits until every partition is held, and none by `gone`.
    async fn wait_moved_off(&mut self, gone: &str, within: Duration) -> Duration {
        self.wait_holders("partitions moved off", within, |h| {
            h.all_held() && h.count(gone) == 0
        })
        .await
    }
}

/// The holders of the partition leases at one moment.
struct Holders {
    map: BTreeMap<String, Option<String>>,
    partitions: usize,
}

impl Holders {
    fn all_held(&self) -> bool {
        self.map.len() == self.partitions && self.map.values().all(Option::is_some)
    }

    fn count(&self, id: &str) -> usize {
        self.map
            .values()
            .filter(|h| h.as_deref() == Some(id))
            .count()
    }

    fn all_held_by(&self, ids: &[String]) -> bool {
        self.map
            .values()
            .all(|h| h.as_ref().is_some_and(|h| ids.contains(h)))
    }
}

/// Waits until the worker's `/readyz` answers 200 with `worker:hook` ready.
async fn wait_worker_ready(proc: &mut Proc) {
    let deadline = Instant::now() + WAIT;
    loop {
        assert!(proc.running(), "walle exited: {}", proc.output());
        if proc.admin.is_none() {
            proc.admin = proc.admin_from_log();
        }
        if let Some((200, report)) = proc.readyz_report().await {
            let ready = report["components"]
                .as_array()
                .into_iter()
                .flatten()
                .any(|c| c["name"] == "worker:hook" && c["ready"] == true);
            if ready {
                return;
            }
        }
        assert!(
            Instant::now() < deadline,
            "worker never became ready: {}",
            proc.output()
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Stops `member` with SIGTERM and checks it exits cleanly within [`STOP_BOUND`]: a stop hands
/// its leases back at once, so a stop that waits out the coordinator's drain fails here.
async fn stop(member: &mut Member) {
    let took = member.proc.terminate().await;
    eprintln!("{} stopped {took:?} after SIGTERM", member.id);
}

/// The highest version written per key.
fn last_versions(written: &BTreeSet<(i64, i64)>) -> BTreeMap<i64, i64> {
    let mut last = BTreeMap::new();
    for (key, version) in written {
        let entry = last.entry(*key).or_insert(*version);
        *entry = (*entry).max(*version);
    }
    last
}

/// The webhook sink and its receiver.
struct Hook {
    server: MockServer,
    received: Arc<Received>,
}

impl Hook {
    async fn start() -> Hook {
        let server = MockServer::start().await;
        let received = Arc::new(Received::default());
        Mock::given(method("POST"))
            .respond_with(Recorder {
                received: Arc::clone(&received),
                outage: None,
                verdict: None,
                delay: None,
            })
            .mount(&server)
            .await;
        Hook { server, received }
    }

    fn sink(&self) -> String {
        format!(
            r#"{{ kind: webhook, config: {{ url: "{}/hook" }} }}"#,
            self.server.uri()
        )
    }

    /// Waits until every `(key, version)` in `expected` was delivered.
    async fn wait_delivered(&self, expected: &BTreeSet<(i64, i64)>) {
        let deadline = Instant::now() + Duration::from_secs(90);
        loop {
            let seen: BTreeSet<(i64, i64)> = item_versions(&self.received.snapshot())
                .into_iter()
                .collect();
            let missing: Vec<_> = expected.difference(&seen).take(5).collect();
            if missing.is_empty() {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "{} writes never delivered, e.g. {missing:?}",
                expected.difference(&seen).count()
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    /// Everything delivered is every write, and per key in the D10 order.
    fn assert_delivered_in_order(&self, written: &BTreeSet<(i64, i64)>) {
        let changes = self.received.snapshot();
        assert_per_key_order(&changes);
        let deliveries = item_versions(&changes);
        if let Err(e) = check_at_least_once_order(&deliveries, 0, &last_versions(written)) {
            panic!("{e}");
        }
        let seen: BTreeSet<(i64, i64)> = deliveries.iter().copied().collect();
        assert_eq!(&seen, written, "delivered and written differ");
        eprintln!(
            "{} deliveries of {} changes",
            deliveries.len(),
            written.len()
        );
    }
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn scale_workers_one_to_three_to_one_keeps_order_and_loses_nothing() {
    let _heavy = heavy_slot();
    let hook = Hook::start().await;
    let mut cluster = Cluster::new(6, &hook.sink()).await;
    let mut reader = cluster.spawn_reader().await;

    let mut w1 = cluster.spawn_worker().await;
    cluster.wait_balanced(&[&w1.id], GRACEFUL_BOUND).await;
    let writers = Writers::start(&cluster.src, Duration::from_millis(100)).await;
    tokio::time::sleep(Duration::from_secs(3)).await;

    // Scale out: two workers join and take their share.
    let joining = Instant::now();
    let mut w2 = cluster.spawn_worker().await;
    let mut w3 = cluster.spawn_worker().await;
    cluster
        .wait_balanced(&[&w1.id, &w2.id, &w3.id], GRACEFUL_BOUND)
        .await;
    eprintln!(
        "scale out 1 -> 3: balanced {:?} after the first join started",
        joining.elapsed()
    );
    tokio::time::sleep(Duration::from_secs(3)).await;

    // Scale in: SIGTERM two workers, one after the other.
    let stopping = Instant::now();
    stop(&mut w1).await;
    cluster.wait_moved_off(&w1.id, GRACEFUL_BOUND).await;
    eprintln!(
        "graceful stop of a worker: its partitions held by others {:?} after SIGTERM",
        stopping.elapsed()
    );
    tokio::time::sleep(Duration::from_secs(2)).await;
    let stopping = Instant::now();
    stop(&mut w2).await;
    cluster.wait_moved_off(&w2.id, GRACEFUL_BOUND).await;
    eprintln!(
        "graceful stop of a worker: its partitions held by others {:?} after SIGTERM",
        stopping.elapsed()
    );
    let holders = cluster.holders().await;
    assert!(
        holders.values().all(|h| h.as_deref() == Some(&w3.id)),
        "the last worker holds everything: {holders:?}"
    );
    tokio::time::sleep(Duration::from_secs(3)).await;

    let written = writers.stop().await;
    hook.wait_delivered(&written).await;
    hook.assert_delivered_in_order(&written);

    stop(&mut w3).await;
    stop(&mut reader).await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn kill_worker_partitions_move_after_ttl() {
    let _heavy = heavy_slot();
    let hook = Hook::start().await;
    let mut cluster = Cluster::new(6, &hook.sink()).await;
    let mut reader = cluster.spawn_reader().await;
    let mut w1 = cluster.spawn_worker().await;
    let mut w2 = cluster.spawn_worker().await;
    let mut w3 = cluster.spawn_worker().await;
    cluster
        .wait_balanced(&[&w1.id, &w2.id, &w3.id], Duration::from_secs(20))
        .await;
    let writers = Writers::start(&cluster.src, Duration::from_millis(100)).await;
    tokio::time::sleep(Duration::from_secs(3)).await;

    let held = cluster.holders().await;
    let held_by_victim = held
        .values()
        .filter(|h| h.as_deref() == Some(&w2.id))
        .count();
    assert!(held_by_victim >= 1, "the victim holds partitions: {held:?}");
    w2.proc.child.kill().expect("kill -9 a worker");
    let took = cluster.wait_moved_off(&w2.id, MOVE_BOUND).await;
    eprintln!(
        "kill -9 of a worker holding {held_by_victim} partitions: all partitions held by the \
         others after {took:?} (bound {MOVE_BOUND:?})"
    );
    tokio::time::sleep(Duration::from_secs(3)).await;

    let written = writers.stop().await;
    hook.wait_delivered(&written).await;
    hook.assert_delivered_in_order(&written);

    stop(&mut w1).await;
    stop(&mut w3).await;
    stop(&mut reader).await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn worker_beyond_partitions_stands_by() {
    let _heavy = heavy_slot();
    let hook = Hook::start().await;
    let mut cluster = Cluster::new(2, &hook.sink()).await;
    let mut reader = cluster.spawn_reader().await;
    let mut w1 = cluster.spawn_worker().await;
    let mut w2 = cluster.spawn_worker().await;
    let mut w3 = cluster.spawn_worker().await;
    cluster
        .wait_holders(
            "two holders of one partition each",
            Duration::from_secs(20),
            |h| h.all_held() && h.map.values().flatten().collect::<BTreeSet<_>>().len() == 2,
        )
        .await;
    let holders = cluster.holders().await;
    let mut workers = [&mut w1, &mut w2, &mut w3];
    let spare = workers
        .iter()
        .position(|w| holders.values().all(|h| h.as_deref() != Some(&w.id)))
        .expect("one worker holds nothing");
    // It holds nothing, yet it is ready and stays so.
    wait_worker_ready(&mut workers[spare].proc).await;
    let spare_id = workers[spare].id.clone();

    let mut expected: BTreeSet<(i64, i64)> = (1..=20).map(|id| (id, 0)).collect();
    exec(
        &cluster.src,
        "insert into items select g, 0 from generate_series(1, 20) g",
    )
    .await;
    hook.wait_delivered(&expected).await;

    // Stop a holder: the spare takes over its partition.
    let leaving = (spare + 1) % 3;
    let leaving_id = workers[leaving].id.clone();
    let stopping = Instant::now();
    stop(workers[leaving]).await;
    cluster
        .wait_holders("the spare takes over", GRACEFUL_BOUND, |h| {
            h.all_held() && h.count(&leaving_id) == 0 && h.count(&spare_id) == 1
        })
        .await;
    eprintln!(
        "a worker beyond the partitions held a partition {:?} after SIGTERM of a holder",
        stopping.elapsed()
    );

    exec(&cluster.src, "update items set v = 1 where id <= 20").await;
    expected.extend((1..=20).map(|id| (id, 1)));
    hook.wait_delivered(&expected).await;
    hook.assert_delivered_in_order(&expected);

    for (i, worker) in workers.iter_mut().enumerate() {
        if i != leaving {
            stop(worker).await;
        }
    }
    stop(&mut reader).await;
}

/// Source → three leased workers → Kafka (`exactly_once`), with kills and a join.
#[cfg(feature = "kafka")]
mod kafka {
    use super::*;
    use walle_sink_kafka::testing::{
        Received as KafkaRecord, create_topic, read_topic, read_topic_to_end,
    };
    use walle_testkit::kafka::KafkaContainer;

    const TOPIC: &str = "cdc.items";
    const KAFKA_WAIT: Duration = Duration::from_secs(120);

    /// Every change in [`TOPIC`], in read order (per key, partition order); at least `expect`
    /// unless `timeout` ends first.
    async fn read_changes(
        kafka: &KafkaContainer,
        expect: usize,
        timeout: Duration,
    ) -> Vec<walle_core::Change> {
        changes(read_topic(&kafka.bootstrap(), TOPIC, expect, timeout).await)
    }

    /// Every change in [`TOPIC`], read to the end of each partition (once nothing writes to
    /// it): a complete read, not whatever a timeout allowed.
    async fn read_all_changes(kafka: &KafkaContainer) -> Vec<walle_core::Change> {
        changes(read_topic_to_end(&kafka.bootstrap(), TOPIC, KAFKA_WAIT).await)
    }

    fn changes(records: Vec<KafkaRecord>) -> Vec<walle_core::Change> {
        records
            .into_iter()
            .map(|record| {
                let element: Element = serde_json::from_value(record.value)
                    .unwrap_or_else(|e| panic!("record is not a payload v1 change: {e}"));
                decode_element(element)
                    .unwrap_or_else(|e| panic!("record: {e}"))
                    .change
            })
            .collect()
    }

    /// Every change in [`TOPIC`], as `(key, version)` in read order (per key, partition order).
    async fn read_versions(
        kafka: &KafkaContainer,
        expect: usize,
        timeout: Duration,
    ) -> Vec<(i64, i64)> {
        item_versions(&read_changes(kafka, expect, timeout).await)
    }

    #[tokio::test]
    #[ignore = "needs Docker"]
    async fn eos_kafka_scale_and_kill_delivers_each_change_once() {
        let _heavy = heavy_slot();
        let kafka = KafkaContainer::start().await;
        create_topic(&kafka.bootstrap(), TOPIC, 8).await;
        let sink = format!(
            r#"{{ kind: kafka, delivery: exactly_once, config: {{ brokers: "{}", topic: "cdc.{{table}}" }} }}"#,
            kafka.bootstrap()
        );
        let mut cluster = Cluster::new(6, &sink).await;
        let mut reader = cluster.spawn_reader().await;
        let mut w1 = cluster.spawn_worker().await;
        let mut w2 = cluster.spawn_worker().await;
        let mut w3 = cluster.spawn_worker().await;
        cluster
            .wait_balanced(&[&w1.id, &w2.id, &w3.id], Duration::from_secs(30))
            .await;
        let writers = Writers::start(&cluster.src, Duration::from_millis(200)).await;
        tokio::time::sleep(Duration::from_secs(4)).await;

        // First kill.
        w1.proc.child.kill().expect("kill -9 a worker");
        let first = cluster.wait_moved_off(&w1.id, MOVE_BOUND).await;
        eprintln!("kill -9 #1: partitions held by others after {first:?} (bound {MOVE_BOUND:?})");
        tokio::time::sleep(Duration::from_secs(3)).await;

        // A worker joins and takes its share.
        let joining = Instant::now();
        let mut w4 = cluster.spawn_worker().await;
        cluster
            .wait_balanced(&[&w2.id, &w3.id, &w4.id], Duration::from_secs(30))
            .await;
        eprintln!("join: balanced {:?} after the spawn", joining.elapsed());
        tokio::time::sleep(Duration::from_secs(3)).await;

        // Second kill.
        w2.proc.child.kill().expect("kill -9 a worker");
        let second = cluster.wait_moved_off(&w2.id, MOVE_BOUND).await;
        eprintln!("kill -9 #2: partitions held by others after {second:?} (bound {MOVE_BOUND:?})");
        tokio::time::sleep(Duration::from_secs(4)).await;

        let written = writers.stop().await;
        // Everything arrives: the new holders abort what a killed one left open and finish.
        let deadline = Instant::now() + KAFKA_WAIT;
        loop {
            let seen: BTreeSet<(i64, i64)> =
                read_versions(&kafka, written.len(), Duration::from_secs(5))
                    .await
                    .into_iter()
                    .collect();
            if seen.is_superset(&written) {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "{} writes never reached {TOPIC}",
                written.difference(&seen).count()
            );
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        stop(&mut w3).await;
        stop(&mut w4).await;
        stop(&mut reader).await;

        // The whole topic: the loop above may have stopped at its first superset read, but the
        // order and exactly-once check needs every record.
        let delivered = item_versions(&read_all_changes(&kafka).await);
        if let Err(e) = check_exactly_once_order(&delivered, 0, &last_versions(&written)) {
            panic!("{e}");
        }
        assert_eq!(delivered.len(), written.len(), "records in {TOPIC}");
    }

    /// Seeded keys: `SEEDED_BASE + 1..=SEEDED_BASE + SEEDED_KEYS`, clear of the live writers'
    /// keys `1..=100`, each written in versions `0..SEEDED_VERSIONS`.
    const SEEDED_BASE: i64 = 1_000;
    const SEEDED_KEYS: i64 = 60;
    const SEEDED_VERSIONS: i64 = 600;
    /// Changes per seeded batch (per writer and partition).
    const SEEDED_BATCH: usize = 200;
    /// A source the config does not name, whose changes share the frozen range: no pipeline
    /// may deliver them.
    const FOREIGN: &str = "gone";
    /// The receiver holds every answer this long, so the webhook group drains the shared range
    /// for several seconds (500 changes per request per partition) while partitions move.
    const HOOK_DELAY: Duration = Duration::from_secs(1);

    /// One append of a log written before 0017: `(writer, partition, changes)`.
    type SharedAppend = (String, u32, Vec<walle_core::Change>);

    /// A seeded change of `source`: key `key` at version `v`, at lsn `lsn`.
    fn seeded(source: &str, lsn: u64, key: i64, v: i64) -> walle_core::Change {
        use walle_core::{Op, Origin, Position, Row, SourceId, Value};
        walle_core::Change {
            replay: None,
            output_index: 0,
            enriched: None,
            source_id: SourceId::from(source),
            namespace: "public".into(),
            table: "items".into(),
            op: if v == 0 { Op::Insert } else { Op::Update },
            key: Row(vec![Value::Int(key)]),
            before: None,
            after: Some(Row(vec![Value::Int(key), Value::Int(v)])),
            changed_cols: None,
            schema_version: 0,
            position: Position::postgres(lsn, 0),
            txn: None,
            origin: Origin::Stream,
            message: None,
            schema: None,
            trace: None,
            route: None,
        }
    }

    /// The appends of a log written before 0017 on `partitions` partitions: `e2e`'s reader wrote
    /// every seeded `(key, version)`, `gone`'s every fourth version of the same keys, interleaved
    /// by lsn; each change in its key's partition, in batches of [`SEEDED_BATCH`]. The seeded
    /// `(key, version)` of `e2e`.
    fn shared_appends(partitions: u32) -> (Vec<SharedAppend>, BTreeSet<(i64, i64)>) {
        // Per (writer, partition): its changes in lsn order.
        let mut per: BTreeMap<(String, u32), Vec<walle_core::Change>> = BTreeMap::new();
        let mut seeded_versions = BTreeSet::new();
        let mut lsn = 0;
        for v in 0..SEEDED_VERSIONS {
            for key in SEEDED_BASE + 1..=SEEDED_BASE + SEEDED_KEYS {
                lsn += 1;
                let mut of = vec![("e2e", seeded("e2e", lsn, key, v))];
                if v % 4 == 0 {
                    of.push((FOREIGN, seeded(FOREIGN, lsn, key, v)));
                }
                for (source, change) in of {
                    let partition = walle_core::partition_for(&change.group_key(), partitions);
                    per.entry((format!("reader:{source}"), partition))
                        .or_default()
                        .push(change);
                }
                seeded_versions.insert((key, v));
            }
        }
        let appends = per
            .into_iter()
            .flat_map(|((writer, partition), changes)| {
                changes
                    .chunks(SEEDED_BATCH)
                    .map(|chunk| (writer.clone(), partition, chunk.to_vec()))
                    .collect::<Vec<_>>()
            })
            .collect();
        (appends, seeded_versions)
    }

    /// How many seeded `(key, version)` of `e2e` the receiver has accepted.
    fn seeded_delivered(hook: &Hook, seeded: &BTreeSet<(i64, i64)>) -> usize {
        item_versions(&hook.received.snapshot())
            .into_iter()
            .filter(|kv| seeded.contains(kv))
            .collect::<BTreeSet<_>>()
            .len()
    }

    /// Partitions move between members (joins, a `kill -9`, a graceful stop) while the webhook
    /// (`at_least_once`) and Kafka (`exactly_once`) groups drain a log written before 0017, and
    /// live changes continue in the namespace past each partition's shared end: nothing is lost,
    /// the webhook keeps D10's per-key order, Kafka holds each change once in order, and no
    /// change of the other source in the shared range is delivered.
    #[tokio::test]
    #[ignore = "needs Docker"]
    async fn handover_across_the_shared_end() {
        let _heavy = heavy_slot();
        const PARTITIONS: u32 = 6;
        let kafka = KafkaContainer::start().await;
        create_topic(&kafka.bootstrap(), TOPIC, 8).await;
        let hook = {
            let server = MockServer::start().await;
            let received = Arc::new(Received::default());
            Mock::given(method("POST"))
                .respond_with(Recorder {
                    received: Arc::clone(&received),
                    outage: None,
                    verdict: None,
                    delay: Some(HOOK_DELAY),
                })
                .mount(&server)
                .await;
            Hook { server, received }
        };
        let eos = format!(
            r#"  - id: eos
    source: e2e
    sink: {{ kind: kafka, delivery: exactly_once, config: {{ brokers: "{}", topic: "cdc.{{table}}" }} }}"#,
            kafka.bootstrap()
        );
        let (appends, seeded) = shared_appends(PARTITIONS);
        let mut cluster = Cluster::build(PARTITIONS, &hook.sink(), &eos, &appends).await;
        let started = Instant::now();
        let mut reader = cluster.spawn_reader().await;
        let shared_end: i64 =
            sqlx::query_scalar("select sum(end_offset)::bigint from walle.log_legacy")
                .fetch_one(&mut cluster.sys)
                .await
                .expect("read log_legacy");
        assert_eq!(
            usize::try_from(shared_end).unwrap(),
            appends.iter().map(|(_, _, c)| c.len()).sum::<usize>(),
            "the frozen shared range holds every seeded change"
        );

        let mut w1 = cluster.spawn_worker().await;
        cluster.wait_balanced(&[&w1.id], GRACEFUL_BOUND).await;
        let writers = Writers::start(&cluster.src, Duration::from_millis(100)).await;
        let progress = |what: &str| {
            let n = seeded_delivered(&hook, &seeded);
            eprintln!(
                "{:>6.2}s {what}: webhook delivered {n} of {} seeded changes",
                started.elapsed().as_secs_f64(),
                seeded.len()
            );
            n
        };

        // Two workers join and take their share while the groups drain the shared range.
        progress("join");
        let mut w2 = cluster.spawn_worker().await;
        let mut w3 = cluster.spawn_worker().await;
        cluster
            .wait_balanced(&[&w1.id, &w2.id, &w3.id], GRACEFUL_BOUND)
            .await;
        progress("balanced over three");

        // A holder dies mid-drain; its partitions move after the lease expires.
        let at_kill = progress("kill -9");
        assert!(
            at_kill < seeded.len(),
            "the webhook group drained the shared range before the kill: no move happened mid-drain"
        );
        w1.proc.child.kill().expect("kill -9 a worker");
        let took = cluster.wait_moved_off(&w1.id, MOVE_BOUND).await;
        eprintln!("kill -9: partitions held by others after {took:?} (bound {MOVE_BOUND:?})");

        // Another joins, and one leaves gracefully.
        let mut w4 = cluster.spawn_worker().await;
        cluster
            .wait_balanced(&[&w2.id, &w3.id, &w4.id], GRACEFUL_BOUND)
            .await;
        progress("balanced after a join");
        stop(&mut w2).await;
        cluster.wait_moved_off(&w2.id, GRACEFUL_BOUND).await;
        progress("graceful stop");
        tokio::time::sleep(Duration::from_secs(2)).await;

        let written = writers.stop().await;
        let expected: BTreeSet<(i64, i64)> = seeded.union(&written).copied().collect();
        hook.wait_delivered(&expected).await;
        // Kafka: everything arrives, exactly once.
        let deadline = Instant::now() + KAFKA_WAIT;
        loop {
            let seen: BTreeSet<(i64, i64)> =
                read_versions(&kafka, expected.len(), Duration::from_secs(5))
                    .await
                    .into_iter()
                    .collect();
            if seen.is_superset(&expected) {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "{} changes never reached {TOPIC}",
                expected.difference(&seen).count()
            );
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
        stop(&mut w3).await;
        stop(&mut w4).await;
        stop(&mut reader).await;

        // The webhook: every change of `e2e`, none of the other source, D10's per-key order.
        let changes = hook.received.snapshot();
        let foreign: Vec<_> = changes
            .iter()
            .filter(|c| c.source_id.0 != "e2e")
            .take(5)
            .collect();
        assert!(
            foreign.is_empty(),
            "webhook delivered foreign changes: {foreign:?}"
        );
        hook.assert_delivered_in_order(&expected);

        // Kafka: each change once, per key in version order, none of the other source.
        let records = read_all_changes(&kafka).await;
        let foreign: Vec<_> = records
            .iter()
            .filter(|c| c.source_id.0 != "e2e")
            .take(5)
            .collect();
        assert!(
            foreign.is_empty(),
            "{TOPIC} holds foreign changes: {foreign:?}"
        );
        let delivered = item_versions(&records);
        if let Err(e) = check_exactly_once_order(&delivered, 0, &last_versions(&expected)) {
            panic!("eos: {e}");
        }
        assert_eq!(delivered.len(), expected.len(), "records in {TOPIC}");
        eprintln!(
            "handover across the shared end: {} seeded + {} live changes ({} foreign in the \
             shared range), webhook delivered {} of them {} times, {TOPIC} {} records; {:.1}s",
            seeded.len(),
            written.len(),
            appends
                .iter()
                .flat_map(|(_, _, c)| c)
                .filter(|c| c.source_id.0 == FOREIGN)
                .count(),
            expected.len(),
            changes.len(),
            delivered.len(),
            started.elapsed().as_secs_f64()
        );
    }
}
