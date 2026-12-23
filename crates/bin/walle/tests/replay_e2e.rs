//! Replays end to end through the `walle` binary: a Postgres source, a pipeline with a webhook sink
//! and a named replay target with a receiver of its own. Replays are created through the store,
//! as whoever starts one does.

mod common;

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

struct Harness {
    _pg: PgContainer,
    _dir: tempfile::TempDir,
    _servers: [MockServer; 2],
    src: String,
    yaml: String,
    live: Hook,
    side: Hook,
    log: Arc<dyn walle_core::log::LogStore>,
    replays: Arc<dyn ReplayStore>,
}

impl Harness {
    async fn new(mode: Mode) -> Self {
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
            Mode::Distributed => {
                "cluster: { mode: distributed, lease_ttl: 6s, renew_interval: 1s }"
            }
            _ => "",
        };
        let yaml = format!(
            r#"
system_db: "{sys}"
log: {{ partitions: {PARTITIONS}, retention: {{ keep: 1h }} }}
{cluster}
sources:
  - {{ id: e2e, kind: postgres, connection: "{src}", publication: e2e_pub }}
pipelines:
  - id: {PIPELINE}
    source: e2e
    sink: {{ kind: webhook, config: {{ url: "{live}/hook" }} }}
    on_failure: {{ retry: {{ initial: 50ms, max: 500ms }} }}
    replay:
      targets:
        side: {{ kind: webhook, config: {{ url: "{side}/side" }} }}
"#,
            live = live_server.uri(),
            side = side_server.uri(),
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
            yaml,
            live,
            side,
        }
    }

    /// Starts walle and waits until it streams: a change made before the slot exists is not
    /// captured.
    async fn start(&self) -> Proc {
        let mut walle = Proc::spawn(&self.yaml, "10s");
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
        assert_eq!(replay.state, ReplayState::Completed, "{replay:?}");
        replay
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

async fn until(what: &str, mut done: impl FnMut() -> bool) {
    let deadline = Instant::now() + WAIT;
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

/// A replay to the target runs beside live delivery, also while the target is down: each receiver gets exactly its own, with the
/// headers and marks that tell which is which. Then one to the pipeline's own sink.
async fn replay_beside_live(mode: Mode) {
    const OLD: i64 = 40;
    const ALL: i64 = 80;
    let h = Harness::new(mode).await;
    let mut walle = h.start().await;
    h.insert(1..=OLD).await;
    until("live delivers the first rows", || {
        h.live.got().len() == OLD as usize
    })
    .await;

    let ranges = h.everything().await;
    h.side.accept(OLD as usize / 2);
    let id = h.replay(Some("side"), ranges.clone(), 10).await;
    until("the replay has begun", || !h.side.got().is_empty()).await;
    h.insert(OLD + 1..=ALL).await;
    until("live delivers beside it", || {
        h.live.got().len() >= ALL as usize
    })
    .await;
    assert_eq!(
        h.get(&id).await.state,
        ReplayState::Running,
        "it waits for its target"
    );
    h.side.accept(usize::MAX);
    let replay = h.completed(&id, &mut walle).await;

    let (live, side) = (h.live.got(), h.side.got());
    let ids = |got: &[Got]| {
        let mut ids: Vec<i64> = got.iter().map(Got::id).collect();
        ids.sort_unstable();
        ids
    };
    assert_eq!(ids(&live), (1..=ALL).collect::<Vec<_>>());
    assert_eq!(ids(&side), (1..=OLD).collect::<Vec<_>>());
    let by_offset: BTreeMap<_, _> = live.iter().map(|g| (g.at(), g.key())).collect();
    for g in &live {
        assert_eq!(g.change.get("replay"), None);
        assert!(g.header("walle-epoch").is_some());
        assert_eq!(g.header("walle-replay-id"), None);
    }
    let epoch = replay.epoch.to_string();
    for g in &side {
        assert_eq!(g.header("walle-pipeline"), Some(PIPELINE));
        assert_eq!(g.header("walle-replay-id"), Some(id.0.as_str()));
        assert_eq!(g.header("walle-replay-epoch"), Some(epoch.as_str()));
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
    assert_eq!(keys.len(), side.len());
    assert_eq!(
        replay.counters,
        ReplayCounters {
            delivered: OLD as u64,
            filtered: 0,
            skipped: 0
        }
    );
    for range in &replay.ranges {
        assert_eq!(range.cursor, Some(range.to));
    }
    assert!(!h.held(&replay).await);

    // To its own sink: the live receiver gets them again, marked, and live delivery's epoch and
    // position are what they were.
    let id = h.replay(None, ranges, 1000).await;
    h.completed(&id, &mut walle).await;
    let again = h.live.replayed(&id);
    assert_eq!(ids(&again), (1..=OLD).collect::<Vec<_>>());
    assert_eq!(h.side.got().len(), OLD as usize);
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

    until("the replay is under way", || h.side.got().len() >= MORE).await;
    walle.terminate().await;
    let stopped = h.get(&id).await;
    assert_eq!(
        stopped.state,
        ReplayState::Running,
        "a stop does not end it"
    );
    assert!(h.held(&stopped).await);
    let first = h.side.got().len();
    assert!(first < all, "stopped before its end");

    h.side.accept(first + MORE + RATE as usize);
    let mut walle = h.start().await;
    until("it is resumed", || h.side.got().len() >= first + MORE).await;
    walle.child.kill().expect("kill -9");
    walle.child.wait().expect("it is gone");
    let killed = h.get(&id).await;
    assert_eq!(killed.state, ReplayState::Running);
    assert!(killed.epoch > stopped.epoch);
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
    // Each run starts at the committed cursors: at most what was under way comes twice.
    let runs: BTreeSet<_> = side
        .iter()
        .map(|g| g.header("walle-replay-epoch"))
        .collect();
    assert_eq!(runs.len(), 3);
    assert!(side.len() < 2 * all, "{} deliveries", side.len());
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
