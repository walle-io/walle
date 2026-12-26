//! Replays end to end through the `walle` binary: a Postgres source, a pipeline with a webhook sink
//! and a named replay target with a receiver of its own. Replays are created through the store,
//! as whoever starts one does.
//!
//! The other modules, in `replay_e2e/`: two members of which one dies or freezes (`failover`),
//! Kafka transactions (`kafka`), a normal stop, a fenced receiver and retention (`delivery`), how a
//! replay is started (`start`), an SQS FIFO queue (`sqs`), and Python functions (`python`, with the
//! feature of that name; the only one that needs no Docker).

mod common;
#[path = "replay_e2e/delivery.rs"]
mod delivery;
#[path = "replay_e2e/failover.rs"]
mod failover;
#[path = "replay_e2e/gate.rs"]
mod gate;
#[cfg(feature = "kafka")]
#[path = "replay_e2e/kafka.rs"]
mod kafka;
#[cfg(feature = "python")]
#[path = "replay_e2e/python.rs"]
mod python;
#[cfg(feature = "sqs")]
#[path = "replay_e2e/sqs.rs"]
mod sqs;
#[path = "replay_e2e/start.rs"]
mod start;

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use common::*;
use serde_json::Value as Json;
use sqlx::{Connection as _, PgConnection};
use walle::config::Config;
use walle::migrate::run_migrate;
use walle::system::{PoolRole, Purpose, SystemDb};
use walle_core::SourceId;
use walle_core::log::Offset;
use walle_core::replay::{
    Replay, ReplayCounters, ReplayId, ReplayRange, ReplaySpec, ReplayState, ReplayStore, Selection,
    WaitReason,
};
use walle_testkit::pg::PgContainer;
use wiremock::matchers::method;
use wiremock::{Mock, MockServer, Request, Respond, ResponseTemplate};

const PARTITIONS: u32 = 4;
const PIPELINE: &str = "hook";
/// The most a replay may take to end; each delivers at a rate that takes some seconds.
const END: Duration = Duration::from_secs(90);

/// One change as a receiver got it.
#[derive(Clone, Debug)]
struct Got {
    /// Of the request that carried it.
    headers: BTreeMap<String, String>,
    change: Json,
}

impl Got {
    fn id(&self) -> i64 {
        self.change["key"]["id"]["v"].as_i64().expect("an int key")
    }

    fn header(&self, name: &str) -> Option<&str> {
        self.headers.get(name).map(String::as_str)
    }

    fn key(&self) -> &str {
        self.change["idempotency_key"].as_str().expect("a key")
    }

    /// Where it is in the log.
    fn at(&self) -> (u32, u64) {
        let partition = self.header("walle-partition").expect("a partition");
        let offset = self.change["offset"].as_u64().expect("an offset");
        (partition.parse().expect("a number"), offset)
    }

    /// Its live key, if it was replayed.
    fn replay_of(&self) -> Option<&str> {
        self.change["replay"]["of"].as_str()
    }
}

/// Records what it accepts: everything, or only so many changes ([`Hook::accept`]).
#[derive(Clone)]
struct Hook {
    got: Arc<Mutex<Vec<Got>>>,
    limit: Arc<AtomicUsize>,
}

impl Hook {
    async fn start() -> (MockServer, Hook) {
        let hook = Hook {
            got: Arc::default(),
            limit: Arc::new(AtomicUsize::new(usize::MAX)),
        };
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(hook.clone())
            .mount(&server)
            .await;
        (server, hook)
    }

    fn got(&self) -> Vec<Got> {
        self.got.lock().unwrap().clone()
    }

    /// Answer 503 to what would make it more than `changes` in all, until the next call. However
    /// slow the host is, a replay that needs more cannot end meanwhile.
    fn accept(&self, changes: usize) {
        self.limit.store(changes, Ordering::SeqCst);
    }

    /// Those of replay `id`.
    fn replayed(&self, id: &ReplayId) -> Vec<Got> {
        let mut got = self.got();
        got.retain(|g| g.header("walle-replay-id") == Some(&id.0));
        got
    }
}

impl Respond for Hook {
    fn respond(&self, request: &Request) -> ResponseTemplate {
        let body: Json = serde_json::from_slice(&request.body).expect("a JSON body");
        let header =
            |(name, value): (&wiremock::http::HeaderName, &wiremock::http::HeaderValue)| {
                let value = value.to_str().expect("a text header");
                (name.as_str().to_owned(), value.to_owned())
            };
        let headers: BTreeMap<_, _> = request.headers.iter().map(header).collect();
        let changes = body["changes"].as_array().expect("changes");
        let got = changes.iter().map(|change| Got {
            headers: headers.clone(),
            change: change.clone(),
        });
        let mut accepted = self.got.lock().unwrap();
        if accepted.len() + changes.len() > self.limit.load(Ordering::SeqCst) {
            return ResponseTemplate::new(503);
        }
        accepted.extend(got);
        ResponseTemplate::new(200)
    }
}

/// How walle runs.
#[derive(Clone, Copy, PartialEq)]
enum Mode {
    /// On Postgres, `cluster.mode: single`.
    Single,
    /// On Postgres, as the only member of a cluster.
    Distributed,
    /// Single-container mode, on a SQLite file.
    Sqlite,
}

/// What a test sets up besides the usual.
struct Setup {
    mode: Mode,
    /// The pipeline's sink (a YAML flow mapping); `None`: the webhook `live`.
    sink: Option<String>,
    /// More replay targets, each `name: { .. }`.
    targets: Vec<String>,
    /// `log.retention`, a YAML flow mapping.
    retention: &'static str,
    /// More top-level sections.
    more: &'static str,
    /// `cluster.lease_ttl` ([`Mode::Distributed`]).
    lease_ttl: &'static str,
    /// walle's environment besides this process's.
    env: &'static [(&'static str, &'static str)],
    /// The arguments of the walle that [`Harness::start`] starts.
    args: &'static [&'static str],
}

impl Setup {
    fn new(mode: Mode) -> Self {
        Self {
            mode,
            sink: None,
            targets: vec![],
            retention: "{ keep: 1h }",
            more: "",
            lease_ttl: "6s",
            env: &[],
            args: &[],
        }
    }
}

struct Harness {
    _pg: PgContainer,
    _dir: tempfile::TempDir,
    _servers: [MockServer; 2],
    src: String,
    /// The system DB's URL.
    sys: String,
    yaml: String,
    env: &'static [(&'static str, &'static str)],
    args: &'static [&'static str],
    live: Hook,
    side: Hook,
    log: Arc<dyn walle_core::log::LogStore>,
    replays: Arc<dyn ReplayStore>,
}

impl Harness {
    async fn new(mode: Mode) -> Self {
        Self::with(Setup::new(mode)).await
    }

    async fn with(setup: Setup) -> Self {
        let mode = setup.mode;
        init_tracing();
        let pg = PgContainer::start().await;
        pg.create_db("src").await;
        let src = pg.url("src");
        exec(
            &src,
            "create table items(id int primary key, v int not null); \
             create publication e2e_pub for table items;",
        )
        .await;
        let dir = tempfile::tempdir().expect("tempdir");
        let sys = if mode == Mode::Sqlite {
            format!("sqlite://{}", dir.path().join("walle.db").display())
        } else {
            pg.create_db("sys").await;
            pg.url("sys")
        };
        let (live_server, live) = Hook::start().await;
        let (side_server, side) = Hook::start().await;
        let cluster = match mode {
            Mode::Distributed => format!(
                "cluster: {{ mode: distributed, lease_ttl: {}, renew_interval: 1s }}",
                setup.lease_ttl
            ),
            _ => String::new(),
        };
        let sink = setup.sink.unwrap_or_else(|| {
            format!(
                r#"{{ kind: webhook, config: {{ url: "{}/hook" }} }}"#,
                live_server.uri()
            )
        });
        let targets: String = (setup.targets.iter())
            .map(|target| format!("        {target}\n"))
            .collect();
        let yaml = format!(
            r#"
system_db: "{sys}"
log: {{ partitions: {PARTITIONS}, retention: {retention} }}
{cluster}
{more}
sources:
  - {{ id: e2e, kind: postgres, connection: "{src}", publication: e2e_pub }}
pipelines:
  - id: {PIPELINE}
    source: e2e
    sink: {sink}
    on_failure: {{ retry: {{ initial: 50ms, max: 500ms }} }}
    replay:
      targets:
        side: {{ kind: webhook, delivery: at_least_once, config: {{ url: "{side}/side" }} }}
        away: {{ kind: webhook, delivery: at_most_once, config: {{ url: "http://127.0.0.1:9/" }} }}
{targets}"#,
            side = side_server.uri(),
            retention = setup.retention,
            more = setup.more,
        );
        let config = Config::parse_with_env(&yaml, |_| None).expect("a valid config");
        let mut out = Vec::new();
        run_migrate(&config, false, false, false, &mut out)
            .await
            .expect("walle migrate");
        let system = SystemDb::connect(&config, Purpose::Cli)
            .await
            .expect("the system DB");
        let namespaces = system.log_namespaces(PoolRole::Api).await.expect("the log");
        Self {
            log: namespaces
                .open(&SourceId::from("e2e"))
                .await
                .expect("a namespace"),
            replays: system.replays(PoolRole::Api).await.expect("the replays"),
            _pg: pg,
            _dir: dir,
            _servers: [live_server, side_server],
            src,
            sys,
            yaml,
            env: setup.env,
            args: setup.args,
            live,
            side,
        }
    }

    /// Starts walle and waits until it streams: a change made before the slot exists is not
    /// captured.
    async fn start(&self) -> Proc {
        let walle = env!("CARGO_BIN_EXE_walle").as_ref();
        let mut walle = Proc::spawn_bin(walle, &self.yaml, "10s", self.args, self.env);
        walle.wait_ready("e2e").await;
        let mut conn = PgConnection::connect(&self.src).await.expect("connect");
        let deadline = Instant::now() + WAIT;
        loop {
            let active = "select count(*) from pg_replication_slots \
                          where database = current_database() and active";
            let active: i64 = sqlx::query_scalar(active)
                .fetch_one(&mut conn)
                .await
                .expect("the slots");
            if active > 0 {
                return walle;
            }
            assert!(Instant::now() < deadline, "no active replication slot");
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    /// Another member beside `first`, once both are known to the cluster as able to run replays.
    async fn join(&self, first: &mut Proc) -> Proc {
        let mut second = Proc::spawn(&self.yaml, "10s");
        let mut sys = PgConnection::connect(&self.sys).await.expect("connect");
        let deadline = Instant::now() + WAIT;
        loop {
            assert!(first.running() && second.running(), "walle exited");
            let members = "select count(*) from walle.members \
                           where scope = $1 and expires_at > now()";
            let members: i64 = sqlx::query_scalar(members)
                .bind(walle_core::replay::REPLAYS_SCOPE)
                .fetch_one(&mut sys)
                .await
                .expect("the members");
            if members == 2 {
                return second;
            }
            assert!(Instant::now() < deadline, "{members} members, not 2");
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    /// Returns once the pipeline has delivered and committed everything in the log.
    async fn live_settled(&self) {
        let group = walle_core::log::ConsumerGroup(PIPELINE.into());
        let deadline = Instant::now() + WAIT;
        for partition in 0..PARTITIONS {
            loop {
                let end = self.log.end(partition).await.expect("the end");
                let committed = self.log.committed(&group, partition).await;
                if committed.expect("the log").unwrap_or(Offset(0)) >= end {
                    break;
                }
                assert!(Instant::now() < deadline, "live does not settle");
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }
    }

    async fn insert(&self, ids: std::ops::RangeInclusive<i64>) {
        let (first, last) = ids.into_inner();
        let insert =
            format!("insert into items select g, 0 from generate_series({first}, {last}) g");
        exec(&self.src, &insert).await;
    }

    /// The whole of every partition that has entries, as it is now.
    async fn everything(&self) -> Vec<ReplayRange> {
        let mut ranges = Vec::new();
        for partition in 0..PARTITIONS {
            let to = self.log.end(partition).await.expect("the end");
            if to > Offset(0) {
                ranges.push(ReplayRange {
                    partition,
                    from: Offset(0),
                    to,
                    cursor: None,
                });
            }
        }
        ranges
    }

    async fn replay(&self, target: Option<&str>, ranges: Vec<ReplayRange>, rate: u32) -> ReplayId {
        let spec = ReplaySpec {
            pipeline: PIPELINE.into(),
            target: target.map(str::to_owned),
            selection: Selection::Offsets,
            ranges,
            tables: vec![],
            keys: vec![],
            rate: Some(rate),
            from_log_start: false,
        };
        let created = self
            .replays
            .create(&SourceId::from("e2e"), spec, None)
            .await;
        created.expect("a replay").id
    }

    async fn get(&self, id: &ReplayId) -> Replay {
        let found = self.replays.get(id).await.expect("the store");
        found.expect("the replay")
    }

    async fn completed(&self, id: &ReplayId, walle: &mut Proc) -> Replay {
        let replay = self.ended(id, walle).await;
        assert_eq!(replay.state, ReplayState::Completed, "{replay:?}");
        replay
    }

    async fn ended(&self, id: &ReplayId, walle: &mut Proc) -> Replay {
        let mut replay = self.get(id).await;
        let deadline = Instant::now() + END;
        while !replay.state.is_terminal() {
            assert!(walle.running(), "walle exited");
            assert!(
                Instant::now() < deadline,
                "the replay does not end: {replay:?}"
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
            replay = self.get(id).await;
        }
        replay
    }

    /// The committed cursor of each partition of a replay that has not ended.
    async fn cursors(&self, replay: &Replay) -> BTreeMap<u32, u64> {
        let mut cursors = BTreeMap::new();
        for range in &replay.ranges {
            let committed = self.log.committed(&replay.group(), range.partition).await;
            let cursor = committed.expect("the log").expect("it holds the log");
            cursors.insert(range.partition, cursor.0);
        }
        cursors
    }

    /// Returns once the target has got `changes` in all and the replay has committed more than
    /// `before`: what a run does before it is stopped here.
    async fn until_under_way(&self, id: &ReplayId, changes: usize, before: u64) {
        let deadline = Instant::now() + WAIT;
        loop {
            let committed: u64 = self.cursors(&self.get(id).await).await.values().sum();
            if self.side.got().len() >= changes && committed > before {
                return;
            }
            assert!(Instant::now() < deadline, "the replay does not go on");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    /// Whether any replay still holds the log.
    async fn held(&self, replay: &Replay) -> bool {
        for range in &replay.ranges {
            let committed = self.log.committed(&replay.group(), range.partition).await;
            if committed.expect("the log").is_some() {
                return true;
            }
        }
        false
    }
}

/// The epochs of the runs of replay `id` that `walle` has started, by its log.
fn runs_of(walle: &Proc, id: &ReplayId) -> Vec<u64> {
    let entry = |line: &str| serde_json::from_str::<Json>(line).ok();
    let started = |entry: &Json| {
        let message = &entry["fields"]["message"];
        entry["fields"]["replay"] == id.0.as_str()
            && (message == "replay started" || message == "replay resumed")
    };
    (walle.output().lines().filter_map(entry))
        .filter(started)
        .map(|entry| entry["fields"]["epoch"].as_u64().expect("an epoch"))
        .collect()
}

/// Whether the log of `walle` has `message` about replay `id`.
fn says(walle: &Proc, id: &ReplayId, message: &str) -> bool {
    let entry = |line: &str| serde_json::from_str::<Json>(line).ok();
    (walle.output().lines().filter_map(entry)).any(|entry| {
        entry["fields"]["replay"] == id.0.as_str() && entry["fields"]["message"] == message
    })
}

/// Whether a run of replay `id` in `walle` was stopped or done, by its log.
fn run_ended(walle: &Proc, id: &ReplayId) -> bool {
    says(walle, id, "replay run ended")
}

async fn until(what: &str, done: impl FnMut() -> bool) {
    until_within(WAIT, what, done).await;
}

async fn until_within(limit: Duration, what: &str, mut done: impl FnMut() -> bool) {
    let deadline = Instant::now() + limit;
    while !done() {
        assert!(Instant::now() < deadline, "{what}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// Each partition's changes in the order they arrived, by offset; a change that came twice counts
/// where it came first.
fn assert_in_order(got: &[Got]) {
    let mut last: HashMap<i64, u64> = HashMap::new();
    let mut seen = BTreeSet::new();
    for g in got.iter().filter(|g| seen.insert(g.at())) {
        let (_, offset) = g.at();
        let before = last.insert(g.id(), offset);
        assert!(before.is_none_or(|b| b < offset), "{g:?}");
    }
}

/// The deliveries of a replay to `got` by run, oldest first: the epoch, and the changes.
fn runs(got: &[Got]) -> Vec<(u64, Vec<(u32, u64)>)> {
    let mut runs: BTreeMap<u64, Vec<(u32, u64)>> = BTreeMap::new();
    for g in got {
        let epoch = g.header("walle-replay-epoch").expect("a replay's epoch");
        let epoch = epoch.parse().expect("a number");
        runs.entry(epoch).or_default().push(g.at());
    }
    runs.into_iter().collect()
}

/// A run repeats at most one batch of each partition, the one that was under way when the run
/// before it ended: no more than `batch` changes that the target had got from earlier runs.
fn assert_repeats_a_batch_at_most(got: &[Got], batch: usize) {
    let mut before: BTreeSet<(u32, u64)> = BTreeSet::new();
    for (epoch, changes) in runs(got) {
        for partition in 0..PARTITIONS {
            let again = |at: &&(u32, u64)| at.0 == partition && before.contains(*at);
            let again = changes.iter().filter(again).count();
            assert!(
                again <= batch,
                "run {epoch} repeats {again} changes of partition {partition}, a batch has {batch}"
            );
        }
        before.extend(changes);
    }
}

/// Each change once, by its place in the log, in ascending order of the rows.
fn once_each(got: &[Got]) -> Vec<i64> {
    let mut seen = BTreeSet::new();
    let first = got.iter().filter(|g| seen.insert(g.at()));
    let mut ids: Vec<i64> = first.map(Got::id).collect();
    ids.sort_unstable();
    ids
}

/// A replay to the target runs beside live delivery, also while the target is down: each receiver
/// gets exactly its own, with the headers and marks that tell which is which. Then one to the
/// pipeline's own sink.
///
/// In a cluster a lease can expire on a slow host, and whoever takes it over may repeat what was
/// under way. So there a change may come again, within the bound of a takeover; elsewhere each
/// comes once.
async fn replay_beside_live(mode: Mode) {
    const OLD: i64 = 40;
    const ALL: i64 = 80;
    const RATE: u32 = 10;
    let once = mode != Mode::Distributed;
    let _slot = heavy_slot();
    let h = Harness::new(mode).await;
    let mut walle = h.start().await;
    h.insert(1..=OLD).await;
    until("live delivers the first rows", || {
        once_each(&h.live.got()).len() == OLD as usize
    })
    .await;

    let ranges = h.everything().await;
    h.side.accept(OLD as usize / 2);
    let id = h.replay(Some("side"), ranges.clone(), RATE).await;
    until("the replay has begun", || !h.side.got().is_empty()).await;
    h.insert(OLD + 1..=ALL).await;
    until("live delivers beside it", || {
        once_each(&h.live.got()).len() >= ALL as usize
    })
    .await;
    assert_eq!(
        h.get(&id).await.state,
        ReplayState::Running,
        "it waits for its target"
    );
    let deadline = Instant::now() + WAIT;
    let waiting = loop {
        if let Some(waiting) = h.get(&id).await.waiting {
            break waiting;
        }
        assert!(Instant::now() < deadline, "it does not say why it waits");
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    assert_eq!(waiting.reason, WaitReason::Sink, "{waiting:?}");
    assert!(waiting.attempts > Some(0), "{waiting:?}");
    let detail = waiting.detail.as_deref();
    assert_eq!(detail, Some("webhook, retryable, status 503"));
    h.side.accept(usize::MAX);
    let replay = h.completed(&id, &mut walle).await;
    assert_eq!(replay.waiting, None);
    assert_eq!(replay.undelivered, []);

    let (live, side) = (h.live.got(), h.side.got());
    assert_eq!(once_each(&live), (1..=ALL).collect::<Vec<_>>());
    assert_eq!(once_each(&side), (1..=OLD).collect::<Vec<_>>());
    assert!(!once || live.len() == ALL as usize, "{}", live.len());
    assert!(!once || side.len() == OLD as usize, "{}", side.len());
    assert_repeats_a_batch_at_most(&side, RATE as usize);
    let by_offset: BTreeMap<_, _> = live.iter().map(|g| (g.at(), g.key())).collect();
    for g in &live {
        assert_eq!(g.change.get("replay"), None);
        assert!(g.header("walle-epoch").is_some());
        assert_eq!(g.header("walle-replay-id"), None);
    }
    let epochs: Vec<u64> = runs(&side).into_iter().map(|(epoch, _)| epoch).collect();
    assert!(!once || epochs == [replay.epoch], "{epochs:?}");
    assert!(epochs.iter().all(|epoch| *epoch <= replay.epoch));
    for g in &side {
        assert_eq!(g.header("walle-pipeline"), Some(PIPELINE));
        assert_eq!(g.header("walle-replay-id"), Some(id.0.as_str()));
        assert_eq!(g.header("walle-epoch"), None, "it would fence live");
        assert_eq!(g.change["replay"]["id"], id.0.as_str());
        assert_eq!(
            g.replay_of(),
            Some(by_offset[&g.at()]),
            "the live change's key"
        );
        assert_ne!(Some(g.key()), g.replay_of());
    }
    let keys: BTreeSet<_> = side.iter().map(Got::key).collect();
    assert_eq!(
        keys.len(),
        OLD as usize,
        "a key per change, also when it comes again"
    );
    let ReplayCounters {
        delivered,
        filtered,
        skipped,
    } = replay.counters;
    assert_eq!((filtered, skipped), (0, 0));
    // A run that loses its lease does not store what it counted last.
    assert!(delivered <= OLD as u64, "{delivered}");
    assert!(epochs.len() > 1 || delivered == OLD as u64, "{delivered}");
    for range in &replay.ranges {
        assert_eq!(range.cursor, Some(range.to));
    }
    assert!(!h.held(&replay).await);

    // To its own sink: the live receiver gets them again, marked, and live delivery's epoch and
    // position are what they were.
    let id = h.replay(None, ranges, 1000).await;
    h.completed(&id, &mut walle).await;
    let again = h.live.replayed(&id);
    assert_eq!(once_each(&again), (1..=OLD).collect::<Vec<_>>());
    assert!(!once || again.len() == OLD as usize, "{}", again.len());
    assert_eq!(h.side.got().len(), side.len(), "nothing more to the target");
    h.insert(ALL + 1..=ALL + 1).await;
    until("live goes on", || {
        h.live.got().iter().any(|g| g.id() == ALL + 1)
    })
    .await;
    walle.terminate().await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn e2e_replay_to_webhook_target_while_live_continues() {
    replay_beside_live(Mode::Single).await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn e2e_replay_to_webhook_target_distributed() {
    replay_beside_live(Mode::Distributed).await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn e2e_replay_to_webhook_target_sqlite() {
    replay_beside_live(Mode::Sqlite).await;
}

/// The process is stopped in the middle of a replay, then killed in the middle of what is left:
/// each time the next one goes on, and every selected change is delivered, in order per key.
async fn replay_across_restarts(mode: Mode) {
    const ROWS: i64 = 80;
    let _slot = heavy_slot();
    let h = Harness::new(mode).await;
    let mut walle = h.start().await;
    // Two changes per key, so that there is an order to keep.
    exec(
        &h.src,
        &format!("insert into items select g, 0 from generate_series(1, {ROWS}) g"),
    )
    .await;
    exec(&h.src, "update items set v = 1").await;
    let all = 2 * ROWS as usize;
    until("live delivers", || h.live.got().len() == all).await;
    // Until the last run the target takes less than all, so neither the stop nor the kill can come
    // after the end. A call carries at most one second's allowance.
    const RATE: u32 = 20;
    const MORE: usize = 30;
    h.side.accept(MORE + RATE as usize);
    let id = h.replay(Some("side"), h.everything().await, RATE).await;

    h.until_under_way(&id, MORE, 0).await;
    walle.terminate().await;
    let stopped = h.get(&id).await;
    assert_eq!(
        stopped.state,
        ReplayState::Running,
        "a stop does not end it"
    );
    let at_stop = h.cursors(&stopped).await;
    let first = h.side.got().len();
    assert!(first < all, "stopped before its end");

    h.side.accept(first + MORE + RATE as usize);
    let mut walle = h.start().await;
    let committed = at_stop.values().sum();
    h.until_under_way(&id, first + MORE, committed).await;
    walle.child.kill().expect("kill -9");
    walle.child.wait().expect("it is gone");
    let killed = h.get(&id).await;
    assert_eq!(killed.state, ReplayState::Running);
    assert!(killed.epoch > stopped.epoch);
    let at_kill = h.cursors(&killed).await;
    assert!(h.side.got().len() < all, "killed before its end");
    h.side.accept(usize::MAX);

    let mut walle = h.start().await;
    let replay = h.completed(&id, &mut walle).await;
    assert!(replay.epoch > killed.epoch);
    let side = h.side.replayed(&id);
    let expected: BTreeSet<_> = h.live.got().iter().map(Got::at).collect();
    let delivered: BTreeSet<_> = side.iter().map(Got::at).collect();
    assert_eq!(delivered, expected, "every change, and none besides");
    assert_in_order(&side);
    // Each run goes on where the one before it committed, and repeats at most the batch that was
    // under way in each partition. A batch is at most one second's allowance.
    let runs = runs(&side);
    let epochs: Vec<u64> = runs.iter().map(|(epoch, _)| *epoch).collect();
    assert_eq!(epochs, [stopped.epoch, killed.epoch, replay.epoch]);
    for ((epoch, changes), cursors) in runs[1..].iter().zip([&at_stop, &at_kill]) {
        for (partition, offset) in changes {
            let cursor = cursors[partition];
            assert!(
                *offset >= cursor,
                "run {epoch} delivers {offset} of partition {partition} again, committed up to \
                 {cursor}"
            );
        }
    }
    assert_repeats_a_batch_at_most(&side, RATE as usize);
    assert!(!h.held(&replay).await);
    assert_eq!(h.live.got().len(), all, "live delivery does not repeat");
    walle.terminate().await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn e2e_replay_survives_a_stop_and_a_kill() {
    replay_across_restarts(Mode::Single).await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn e2e_replay_survives_a_stop_and_a_kill_sqlite() {
    replay_across_restarts(Mode::Sqlite).await;
}

/// Nobody listens at an `at_most_once` target. The replay fails, and says of every partition what
/// it had committed by then, all of it lost; a new replay of just that delivers it.
async fn at_most_once_to_a_target_that_is_away(mode: Mode) {
    const ROWS: i64 = 40;
    let _slot = heavy_slot();
    let h = Harness::new(mode).await;
    let mut walle = h.start().await;
    h.insert(1..=ROWS).await;
    until("live delivers", || h.live.got().len() == ROWS as usize).await;
    let id = h.replay(Some("away"), h.everything().await, 1000).await;
    let replay = h.ended(&id, &mut walle).await;
    assert_eq!(replay.state, ReplayState::Failed, "{replay:?}");
    assert_eq!(replay.counters, ReplayCounters::default());
    // A partition that had not committed anything when another failed lost nothing.
    let committed: Vec<_> = (replay.ranges.iter())
        .filter(|r| r.cursor > Some(r.from))
        .map(|r| (r.partition, r.from, r.cursor.expect("a cursor")))
        .collect();
    assert!(!committed.is_empty());
    // One that was still sending is counted once its call has ended, after the failure.
    let expected: u64 = committed.iter().map(|(_, from, to)| to.0 - from.0).sum();
    let deadline = Instant::now() + WAIT;
    let replay = loop {
        let replay = h.get(&id).await;
        if replay.undelivered_changes() == expected {
            break replay;
        }
        assert!(Instant::now() < deadline, "{replay:?}");
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    let undelivered = replay.undelivered.iter();
    let lost: Vec<_> = undelivered.map(|u| (u.partition, u.from, u.to)).collect();
    assert_eq!(lost, committed);
    let warning = replay.warning().expect("a warning");
    assert!(
        warning.starts_with(&format!("{expected} change")),
        "{warning}"
    );

    let ranges = lost.iter().map(|&(partition, from, to)| ReplayRange {
        partition,
        from,
        to,
        cursor: None,
    });
    let again = h.replay(Some("side"), ranges.collect(), 1000).await;
    h.completed(&again, &mut walle).await;
    assert_eq!(h.side.got().len() as u64, expected);
    walle.terminate().await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn e2e_replay_counts_what_an_absent_target_lost() {
    at_most_once_to_a_target_that_is_away(Mode::Single).await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn e2e_replay_counts_what_an_absent_target_lost_sqlite() {
    at_most_once_to_a_target_that_is_away(Mode::Sqlite).await;
}
