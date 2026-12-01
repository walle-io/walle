//! Chaos across real `walle` processes in `cluster.mode: distributed` (plan 12a, Task 12): two
//! readers, three workers and an api process share one source and one system DB; eight writers
//! update their own keys for two minutes while, every 5 to 10 s, a reader or worker is killed
//! (`kill -9`, restarted 1 to 3 s later) or stalled (`SIGSTOP` for longer than the lease, then
//! `SIGCONT`), or a worker joins or leaves (`SIGTERM`).
//!
//! Two pipelines read the log: `hooks` (webhook, `at_least_once`, a receiver failing 2 % of its
//! calls) and `eos` (Kafka, `exactly_once`). Once every change arrived, the test checks: (1) no
//! change was lost; (2) `eos` holds each change once, per key in version order; (3) `hooks` keeps
//! decision D10's per-key order (runs of consecutive versions, each starting at or below the
//! highest delivered so far, the last delivery the key's last version); (4) the log holds every
//! source change once; (5) no process exited other than by our hand; (6) `walle cluster status`
//! shows every partition and the source held by a live instance.
//!
//! The schedule comes from a seed, printed at the start; `WALLE_CHAOS_SEED` fixes it. Every
//! process's log is kept in the directory printed at the start. Run with
//! `cargo test -p walle --test distributed_chaos -- --ignored --nocapture`.
#![cfg(feature = "kafka")]

mod common;

use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use common::*;
use sqlx::{Connection, PgConnection};
use walle_sink_kafka::testing::{create_topic, read_topic};
use walle_testkit::kafka::KafkaContainer;
use walle_testkit::pg::PgContainer;
use wiremock::matchers::method;
use wiremock::{Mock, MockServer, Request, Respond, ResponseTemplate};

/// `cluster.lease_ttl`.
const TTL: Duration = Duration::from_secs(6);
/// `cluster.renew_interval`.
const RENEW: Duration = Duration::from_secs(1);
/// `log.partitions`.
const PARTITIONS: u32 = 8;
/// A stall lasts longer than the lease: the member's guards expire and others take over.
const STALL: Duration = Duration::from_secs(TTL.as_secs() + 3);
/// Writers, keys per writer, and the pause between a writer's rounds.
const WRITERS: i64 = 8;
const KEYS: i64 = 8;
const WRITE_PAUSE: Duration = Duration::from_millis(200);
/// How long the writers and the chaos run (longer if the minimum events are not reached).
const LOAD: Duration = Duration::from_secs(120);
/// How long every pipeline gets to deliver everything once the writers stop.
const DRAIN: Duration = Duration::from_secs(120);
/// Chaos events per run, at least, and of each kind.
const MIN_EVENTS: usize = 12;
const MIN_PER_KIND: usize = 2;
/// The receiver fails this many calls in 100 with a 500.
const FLAKY_PERCENT: u64 = 2;
/// Workers left after a leave, at least.
const MIN_WORKERS: usize = 2;

const TOPIC: &str = "cdc.items";
const ITEMS_DDL: &str = "create table items(id int primary key, v int not null); \
                         create publication e2e_pub for table items;";
/// The header naming the process (and incarnation) that sent a webhook request.
const SENDER_HEADER: &str = "x-chaos-proc";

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

    /// A duration in `[lo, hi]`, in milliseconds.
    fn between(&mut self, lo: Duration, hi: Duration) -> Duration {
        let (lo, hi) = (lo.as_millis() as u64, hi.as_millis() as u64);
        Duration::from_millis(lo + self.below(hi - lo + 1))
    }

    fn pick<T: Copy>(&mut self, items: &[T]) -> Option<T> {
        (!items.is_empty()).then(|| items[self.below(items.len() as u64) as usize])
    }
}

/// The chaos seed: `WALLE_CHAOS_SEED`, or the clock.
fn seed() -> u64 {
    match std::env::var("WALLE_CHAOS_SEED") {
        Ok(seed) => seed.parse().expect("WALLE_CHAOS_SEED is a u64"),
        Err(_) => SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos() as u64)
            .unwrap_or(1),
    }
}

// ---- The webhook receiver ----

/// One accepted webhook request.
struct Delivery {
    /// Since the test started.
    at: Duration,
    /// The [`SENDER_HEADER`] of the request: which process incarnation sent it.
    sender: String,
    /// `(key, version)` of its changes, in order.
    versions: Vec<(i64, i64)>,
}

/// What the receiver saw.
struct HookLog {
    t0: Instant,
    rng: Mutex<Rng>,
    accepted: Mutex<Vec<Delivery>>,
    calls: AtomicUsize,
    rejected: AtomicUsize,
}

impl HookLog {
    /// Every accepted `(key, version)` in arrival order.
    fn versions(&self) -> Vec<(i64, i64)> {
        self.accepted
            .lock()
            .unwrap()
            .iter()
            .flat_map(|d| d.versions.iter().copied())
            .collect()
    }
}

/// Fails [`FLAKY_PERCENT`] of the calls with a 500 (nothing recorded), records the rest.
struct Flaky(Arc<HookLog>);

impl Respond for Flaky {
    fn respond(&self, request: &Request) -> ResponseTemplate {
        self.0.calls.fetch_add(1, Ordering::SeqCst);
        let decoded: Result<Vec<Decoded>, String> = serde_json::from_slice::<Body>(&request.body)
            .map_err(|e| e.to_string())
            .and_then(|body| {
                if body.version != 1 {
                    return Err(format!("payload version {}", body.version));
                }
                body.changes.into_iter().map(decode_element).collect()
            });
        let decoded = match decoded {
            Ok(decoded) => decoded,
            // A 4xx is fatal to the sink: the change is parked as dead and the drain fails.
            Err(e) => {
                return ResponseTemplate::new(400).set_body_string(format!("undecodable: {e}"));
            }
        };
        if self.0.rng.lock().unwrap().below(100) < FLAKY_PERCENT {
            self.0.rejected.fetch_add(1, Ordering::SeqCst);
            return ResponseTemplate::new(500);
        }
        let sender = request
            .headers
            .get(SENDER_HEADER)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("?")
            .to_owned();
        let changes: Vec<_> = decoded.into_iter().map(|d| d.change).collect();
        self.0.accepted.lock().unwrap().push(Delivery {
            at: self.0.t0.elapsed(),
            sender,
            versions: item_versions(&changes),
        });
        ResponseTemplate::new(200)
    }
}

// ---- Processes ----

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    Reader,
    Worker,
    Api,
}

impl Kind {
    fn roles(self) -> &'static str {
        match self {
            Kind::Reader => "--roles=reader",
            Kind::Worker => "--roles=worker",
            Kind::Api => "--roles=api",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum State {
    Running,
    /// `SIGSTOP`ped; `SIGCONT` at `until`.
    Stopped {
        until: Instant,
    },
    /// Killed; restarted at `restart_at`.
    Dead {
        restart_at: Instant,
    },
    /// Stopped with `SIGTERM` for good.
    Left,
}

/// One process slot: a reader, worker or api process, restarted after a kill.
struct Node {
    slot: String,
    kind: Kind,
    incarnation: u32,
    proc: Option<Proc>,
    state: State,
}

impl Node {
    /// `<slot>.<incarnation>`: the sender name of its current process.
    fn label(&self) -> String {
        format!("{}.{}", self.slot, self.incarnation)
    }
}

/// The chaos events.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Event {
    Kill,
    Stall,
    Join,
    Leave,
}

const EVENTS: [Event; 4] = [Event::Kill, Event::Stall, Event::Join, Event::Leave];

/// The containers, the receiver and every process.
struct Chaos {
    _src_pg: PgContainer,
    _sys_pg: PgContainer,
    kafka: KafkaContainer,
    _server: MockServer,
    hook_url: String,
    src: String,
    sys: String,
    logs: PathBuf,
    t0: Instant,
    nodes: Vec<Node>,
    rng: Rng,
}

impl Chaos {
    /// The config of a process sending webhook requests as `label`.
    fn yaml(&self, label: &str) -> String {
        format!(
            r#"
system_db: "{sys}"
log: {{ partitions: {PARTITIONS}, retention: {{ keep: 1h }} }}
sources:
  - {{ id: e2e, kind: postgres, connection: "{src}", publication: e2e_pub }}
pipelines:
  - id: hooks
    source: e2e
    sink: {{ kind: webhook, config: {{ url: "{hook}/hook", headers: {{ {SENDER_HEADER}: "{label}" }} }} }}
    on_failure: {{ retry: {{ initial: 10ms, max: 200ms }} }}
  - id: eos
    source: e2e
    sink: {{ kind: kafka, delivery: exactly_once, config: {{ brokers: "{kafka}", topic: "cdc.{{table}}" }} }}
api: {{ listen: "127.0.0.1:0" }}
cluster: {{ mode: distributed, lease_ttl: {ttl}s, renew_interval: {renew}s }}
"#,
            sys = self.sys,
            src = self.src,
            hook = self.hook_url,
            kafka = self.kafka.bootstrap(),
            ttl = TTL.as_secs(),
            renew = RENEW.as_secs(),
        )
    }

    fn note(&self, what: impl AsRef<str>) {
        eprintln!(
            "[{:>7.2}s] {}",
            self.t0.elapsed().as_secs_f64(),
            what.as_ref()
        );
    }

    /// Adds a node of `kind` and starts its process; its index.
    fn add(&mut self, kind: Kind) -> usize {
        let n = self.nodes.iter().filter(|n| n.kind == kind).count() + 1;
        let slot = match kind {
            Kind::Reader => format!("reader-{n}"),
            Kind::Worker => format!("worker-{n}"),
            Kind::Api => format!("api-{n}"),
        };
        self.nodes.push(Node {
            slot,
            kind,
            incarnation: 0,
            proc: None,
            state: State::Running,
        });
        let i = self.nodes.len() - 1;
        self.start(i);
        i
    }

    /// Starts a new process for node `i`; its log is kept in [`Chaos::logs`] as `<label>.log`.
    fn start(&mut self, i: usize) {
        self.nodes[i].incarnation += 1;
        let label = self.nodes[i].label();
        let proc = Proc::spawn_with_args(&self.yaml(&label), "25s", &[self.nodes[i].kind.roles()]);
        // A hard link outlives the file `Proc` removes when dropped.
        let kept = self.logs.join(format!("{label}.log"));
        std::fs::hard_link(&proc.log_path, &kept).expect("keep the process log");
        self.note(format!("start {label} (pid {})", proc.child.id()));
        self.nodes[i].proc = Some(proc);
        self.nodes[i].state = State::Running;
    }

    fn proc(&mut self, i: usize) -> &mut Proc {
        self.nodes[i].proc.as_mut().expect("a process")
    }

    /// Fails if a process we did not kill or stop has exited.
    fn check_alive(&mut self) {
        for node in &mut self.nodes {
            if !matches!(node.state, State::Running | State::Stopped { .. }) {
                continue;
            }
            let proc = node.proc.as_mut().expect("a process");
            if let Some(status) = proc.child.try_wait().expect("try_wait") {
                let output = proc.output();
                let tail: Vec<&str> = output.lines().rev().take(40).collect();
                panic!(
                    "{} exited on its own ({status}); last lines:\n{}",
                    node.label(),
                    tail.into_iter().rev().collect::<Vec<_>>().join("\n")
                );
            }
        }
    }

    /// Resumes stalled processes and restarts killed ones whose time came.
    fn settle_due(&mut self) {
        let now = Instant::now();
        for i in 0..self.nodes.len() {
            match self.nodes[i].state {
                State::Stopped { until } if until <= now => {
                    self.proc(i).signal("CONT");
                    self.nodes[i].state = State::Running;
                    self.note(format!("SIGCONT {}", self.nodes[i].label()));
                }
                State::Dead { restart_at } if restart_at <= now => self.start(i),
                _ => {}
            }
        }
    }

    /// Whether a stall is pending or a killed process waits for its restart.
    fn pending(&self) -> bool {
        self.nodes
            .iter()
            .any(|n| matches!(n.state, State::Stopped { .. } | State::Dead { .. }))
    }

    /// Running readers and workers.
    fn running_targets(&self, kinds: &[Kind]) -> Vec<usize> {
        (0..self.nodes.len())
            .filter(|&i| {
                kinds.contains(&self.nodes[i].kind) && self.nodes[i].state == State::Running
            })
            .collect()
    }

    /// Workers not stopped for good.
    fn workers(&self) -> usize {
        self.nodes
            .iter()
            .filter(|n| n.kind == Kind::Worker && n.state != State::Left)
            .count()
    }

    /// Runs `event`; `false` when it cannot run now (no target, or too few workers to leave).
    async fn act(&mut self, event: Event) -> bool {
        match event {
            Event::Kill => {
                let Some(i) = self.pick(&[Kind::Reader, Kind::Worker]) else {
                    return false;
                };
                let label = self.nodes[i].label();
                let proc = self.proc(i);
                proc.child.kill().expect("kill -9");
                let _ = proc.child.wait();
                let restart_in = self
                    .rng
                    .between(Duration::from_secs(1), Duration::from_secs(3));
                self.nodes[i].proc = None;
                self.nodes[i].state = State::Dead {
                    restart_at: Instant::now() + restart_in,
                };
                self.note(format!("kill -9 {label}; restart in {restart_in:?}"));
            }
            Event::Stall => {
                let Some(i) = self.pick(&[Kind::Reader, Kind::Worker]) else {
                    return false;
                };
                self.proc(i).signal("STOP");
                self.nodes[i].state = State::Stopped {
                    until: Instant::now() + STALL,
                };
                self.note(format!("SIGSTOP {} for {STALL:?}", self.nodes[i].label()));
            }
            Event::Join => {
                let i = self.add(Kind::Worker);
                self.note(format!("join {}", self.nodes[i].label()));
            }
            Event::Leave => {
                if self.workers() <= MIN_WORKERS {
                    return false;
                }
                let Some(i) = self.pick(&[Kind::Worker]) else {
                    return false;
                };
                let label = self.nodes[i].label();
                let took = self.proc(i).terminate().await;
                self.nodes[i].state = State::Left;
                self.nodes[i].proc = None;
                self.note(format!("SIGTERM {label}: exited 0 after {took:?}"));
            }
        }
        true
    }

    fn pick(&mut self, kinds: &[Kind]) -> Option<usize> {
        let targets = self.running_targets(kinds);
        self.rng.pick(&targets)
    }

    /// Live (unexpired) lease names and holders.
    async fn held(&self) -> BTreeMap<String, String> {
        let mut sys = PgConnection::connect(&self.sys).await.expect("connect sys");
        let rows: Vec<(String, String)> = sqlx::query_as(
            "select name, holder::text from walle.leases \
             where holder is not null and expires_at > clock_timestamp()",
        )
        .fetch_all(&mut sys)
        .await
        .expect("read leases");
        rows.into_iter().collect()
    }

    /// Waits until the source and every partition of both pipelines are held.
    async fn wait_all_held(&self, within: Duration) {
        let expected = expected_leases();
        let deadline = Instant::now() + within;
        loop {
            let held: BTreeSet<String> = self.held().await.into_keys().collect();
            if expected.is_subset(&held) {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "not every lease held within {within:?}: missing {:?}",
                expected.difference(&held).collect::<Vec<_>>()
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
}

/// The names of every lease the cluster must hold.
fn expected_leases() -> BTreeSet<String> {
    let mut names = BTreeSet::from(["reader:e2e".to_owned()]);
    for pipeline in ["hooks", "eos"] {
        names.extend((0..PARTITIONS).map(|p| format!("partition:{pipeline}:{p}")));
    }
    names
}

/// Waits until the worker reports both pipelines ready on `/readyz`.
async fn wait_worker_ready(proc: &mut Proc) {
    let deadline = Instant::now() + WAIT;
    loop {
        assert!(proc.running(), "walle exited: {}", proc.output());
        if proc.admin.is_none() {
            proc.admin = proc.admin_from_log();
        }
        if let Some((200, report)) = proc.readyz_report().await {
            let ready = |name: &str| {
                report["components"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .any(|c| c["name"] == name && c["ready"] == true)
            };
            if ready("worker:hooks") && ready("worker:eos") {
                return;
            }
        }
        assert!(Instant::now() < deadline, "worker never became ready");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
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

/// Every delivery breaking decision D10's rule, with the deliveries of its key just before it
/// (time, sender, versions), so a late request of a stalled holder (the D4 residual) can be told
/// from a bug.
fn describe_order_violations(accepted: &[Delivery], last: &BTreeMap<i64, i64>) -> Vec<String> {
    // Per key: (at, sender, version) in arrival order.
    let mut keys: BTreeMap<i64, Vec<(Duration, &str, i64)>> = BTreeMap::new();
    for d in accepted {
        for (key, version) in &d.versions {
            keys.entry(*key)
                .or_default()
                .push((d.at, d.sender.as_str(), *version));
        }
    }
    let mut found = Vec::new();
    for (key, seen) in &keys {
        let mut highest = -1;
        for (i, (at, sender, version)) in seen.iter().enumerate() {
            let previous = i.checked_sub(1).map(|p| seen[p].2);
            let bad = match previous {
                None => *version != 0,
                Some(p) => *version != p + 1 && (*version > highest || *version < 0),
            };
            if bad {
                let context: Vec<String> = seen[i.saturating_sub(6)..=i]
                    .iter()
                    .map(|(at, sender, v)| format!("{:.2}s {sender} v{v}", at.as_secs_f64()))
                    .collect();
                found.push(format!(
                    "key {key}: v{version} from {sender} at {:.2}s after v{previous:?} (highest \
                     {highest}); recent: [{}]",
                    at.as_secs_f64(),
                    context.join(", ")
                ));
            }
            highest = highest.max(*version);
        }
        if seen.last().map(|s| s.2) != last.get(key).copied() {
            found.push(format!(
                "key {key}: last delivery v{:?}, expected v{:?}",
                seen.last().map(|s| s.2),
                last.get(key)
            ));
        }
    }
    found
}

/// Every record of [`TOPIC`] as `(key, version)`, in read order (per key, partition order).
async fn read_versions(
    kafka: &KafkaContainer,
    expect: usize,
    timeout: Duration,
) -> Vec<(i64, i64)> {
    let changes: Vec<walle_core::Change> = read_topic(&kafka.bootstrap(), TOPIC, expect, timeout)
        .await
        .into_iter()
        .map(|record| {
            let element: Element = serde_json::from_value(record.value)
                .unwrap_or_else(|e| panic!("record is not a payload v1 change: {e}"));
            decode_element(element)
                .unwrap_or_else(|e| panic!("record: {e}"))
                .change
        })
        .collect();
    item_versions(&changes)
}

/// `walle cluster status --json` on `config`.
fn cluster_status(config: &Path) -> serde_json::Value {
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_walle"))
        .arg("--config")
        .arg(config)
        .args(["cluster", "status", "--json"])
        .output()
        .expect("run walle cluster status");
    assert!(
        output.status.success(),
        "walle cluster status failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    serde_json::from_slice(&output.stdout).expect("cluster status JSON")
}

/// The leases of `status` the cluster must hold that are not held by a live instance.
fn unheld_in_status(status: &serde_json::Value) -> Vec<String> {
    let live: BTreeSet<&str> = status["instances"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|i| i["stale"] == false)
        .filter_map(|i| i["id"].as_str())
        .collect();
    let held: BTreeSet<String> = status["leases"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|l| {
            l["expires_in_secs"].as_f64().is_some_and(|s| s > 0.0)
                && l["holder"].as_str().is_some_and(|h| live.contains(h))
        })
        .filter_map(|l| l["name"].as_str().map(str::to_owned))
        .collect();
    expected_leases().difference(&held).cloned().collect()
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn distributed_chaos_loses_nothing_and_keeps_order() {
    let seed = seed();
    let t0 = Instant::now();
    let logs = std::env::temp_dir().join(format!("walle-chaos-{seed}-{}", std::process::id()));
    std::fs::create_dir_all(&logs).expect("create the log directory");
    eprintln!(
        "chaos seed {seed} (WALLE_CHAOS_SEED={seed} replays the schedule); process logs in {}",
        logs.display()
    );
    let mut rng = Rng::new(seed);

    let (src_pg, sys_pg, kafka) = tokio::join!(
        PgContainer::start(),
        // Up to seven walle processes with pools sized by `log.partitions` (a worker's is
        // partitions + 8), plus the connections a stalled process keeps: more than the
        // default 100.
        PgContainer::start_with(&[("max_connections", "400")]),
        KafkaContainer::start()
    );
    src_pg.create_db("src").await;
    sys_pg.create_db("sys").await;
    let src = src_pg.url("src");
    exec(&src, ITEMS_DDL).await;
    create_topic(&kafka.bootstrap(), TOPIC, PARTITIONS as i32).await;

    let hook_log = Arc::new(HookLog {
        t0,
        rng: Mutex::new(Rng::new(seed ^ 0x5eed)),
        accepted: Mutex::default(),
        calls: AtomicUsize::new(0),
        rejected: AtomicUsize::new(0),
    });
    // Request recording off: the receiver keeps what it needs itself.
    let server = MockServer::builder()
        .disable_request_recording()
        .start()
        .await;
    Mock::given(method("POST"))
        .respond_with(Flaky(Arc::clone(&hook_log)))
        .mount(&server)
        .await;

    let mut chaos = Chaos {
        hook_url: server.uri(),
        sys: sys_pg.url("sys"),
        src: src.clone(),
        _src_pg: src_pg,
        _sys_pg: sys_pg,
        kafka,
        _server: server,
        logs: logs.clone(),
        t0,
        nodes: Vec::new(),
        rng: Rng::new(rng.next()),
    };

    // One reader leads, the other stands by; three workers and the api join.
    let r1 = chaos.add(Kind::Reader);
    chaos
        .proc(r1)
        .wait_role("e2e", WAIT, ReaderRole::leads)
        .await;
    let r2 = chaos.add(Kind::Reader);
    chaos
        .proc(r2)
        .wait_role("e2e", WAIT, |r| {
            r.ready && r.role.as_deref() == Some("standby")
        })
        .await;
    for _ in 0..3 {
        let w = chaos.add(Kind::Worker);
        wait_worker_ready(chaos.proc(w)).await;
    }
    let api = chaos.add(Kind::Api);
    chaos.wait_all_held(Duration::from_secs(60)).await;
    chaos.note("cluster up: every lease held");

    // Load and chaos.
    let writers = Writers::start_with(&src, WRITERS, KEYS, WRITE_PAUSE).await;
    let load_started = Instant::now();
    let mut queue: VecDeque<Event> = {
        let mut bag: Vec<Event> = EVENTS
            .iter()
            .flat_map(|e| std::iter::repeat_n(*e, MIN_PER_KIND))
            .collect();
        for i in (1..bag.len()).rev() {
            bag.swap(i, rng.below(i as u64 + 1) as usize);
        }
        bag.into()
    };
    let mut done: BTreeMap<Event, usize> = EVENTS.iter().map(|e| (*e, 0)).collect();
    let mut next_event =
        Instant::now() + rng.between(Duration::from_secs(5), Duration::from_secs(10));
    loop {
        chaos.settle_due();
        chaos.check_alive();
        let total: usize = done.values().sum();
        let enough = total >= MIN_EVENTS && done.values().all(|n| *n >= MIN_PER_KIND);
        if load_started.elapsed() >= LOAD && enough {
            break;
        }
        if Instant::now() >= next_event {
            let event = queue
                .pop_front()
                .unwrap_or_else(|| EVENTS[rng.below(EVENTS.len() as u64) as usize]);
            if chaos.act(event).await {
                *done.get_mut(&event).unwrap() += 1;
                next_event =
                    Instant::now() + rng.between(Duration::from_secs(5), Duration::from_secs(10));
            } else if event == Event::Leave {
                // Too few workers to leave: one joins now, the leave comes later.
                queue.push_front(Event::Leave);
                chaos.act(Event::Join).await;
                *done.get_mut(&Event::Join).unwrap() += 1;
                next_event =
                    Instant::now() + rng.between(Duration::from_secs(5), Duration::from_secs(10));
            } else {
                // Nothing to kill or stall right now: retry shortly.
                queue.push_front(event);
                next_event = Instant::now() + Duration::from_secs(1);
            }
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let written = writers.stop().await;
    let load_took = load_started.elapsed();
    chaos.note(format!(
        "writers stopped after {load_took:?}: {} changes; events {done:?}",
        written.len()
    ));

    // Drain: stalls end, killed processes come back, every change arrives.
    let drain_started = Instant::now();
    let deadline = drain_started + DRAIN;
    while chaos.pending() {
        chaos.settle_due();
        chaos.check_alive();
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    loop {
        chaos.check_alive();
        let seen: BTreeSet<(i64, i64)> = hook_log.versions().into_iter().collect();
        let missing = written.difference(&seen).count();
        if missing == 0 {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "hooks: {missing} changes not delivered within the {DRAIN:?} drain, e.g. {:?}",
            written.difference(&seen).take(5).collect::<Vec<_>>()
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    chaos.note(format!(
        "hooks delivered everything after {:?} of drain",
        drain_started.elapsed()
    ));
    loop {
        chaos.check_alive();
        let remaining = deadline.saturating_duration_since(Instant::now());
        let seen: BTreeSet<(i64, i64)> = read_versions(
            &chaos.kafka,
            written.len(),
            remaining.min(Duration::from_secs(30)),
        )
        .await
        .into_iter()
        .collect();
        let missing = written.difference(&seen).count();
        if missing == 0 {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "eos: {missing} changes not in {TOPIC} within the {DRAIN:?} drain"
        );
    }
    let drain_took = drain_started.elapsed();
    chaos.note(format!(
        "eos delivered everything after {drain_took:?} of drain"
    ));

    // (5) Every process we did not stop for good still runs.
    chaos.check_alive();

    // (6) The source and every partition are held by live instances.
    let status_config = logs.join("status.yaml");
    std::fs::write(&status_config, chaos.yaml("status")).expect("write the status config");
    let held_deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let status = cluster_status(&status_config);
        let unheld = unheld_in_status(&status);
        if unheld.is_empty() {
            break;
        }
        assert!(
            Instant::now() < held_deadline,
            "walle cluster status: not held by a live instance: {unheld:?}\n{status:#}"
        );
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    // The api process serves the same view.
    let api_addr = {
        let deadline = Instant::now() + WAIT;
        loop {
            let found = chaos
                .proc(api)
                .output()
                .lines()
                .filter_map(|l| serde_json::from_str::<serde_json::Value>(l).ok())
                .find(|e| e["fields"]["message"] == "api listener up")
                .and_then(|e| e["fields"]["addr"].as_str().map(str::to_owned));
            if let Some(addr) = found {
                break addr;
            }
            assert!(Instant::now() < deadline, "the api never listened");
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    };
    let cluster: serde_json::Value = reqwest::Client::builder()
        .no_proxy()
        .build()
        .expect("client")
        .get(format!("http://{api_addr}/api/v1/cluster"))
        .send()
        .await
        .expect("GET /api/v1/cluster")
        .error_for_status()
        .expect("GET /api/v1/cluster succeeds")
        .json()
        .await
        .expect("cluster JSON");
    assert!(
        cluster.is_object(),
        "GET /api/v1/cluster is an object: {cluster}"
    );

    let last = last_versions(&written);

    // (1) + (3) `hooks`: everything, in D10's per-key order.
    let accepted = std::mem::take(&mut *hook_log.accepted.lock().unwrap());
    let hook_versions: Vec<(i64, i64)> = accepted
        .iter()
        .flat_map(|d| d.versions.iter().copied())
        .collect();
    let hook_seen: BTreeSet<(i64, i64)> = hook_versions.iter().copied().collect();
    assert_eq!(hook_seen, written, "hooks: delivered and written differ");
    if let Err(e) = check_at_least_once_order(&hook_versions, 0, &last) {
        let violations = describe_order_violations(&accepted, &last);
        panic!(
            "hooks: {e}\n{} violation(s):\n{}",
            violations.len(),
            violations.join("\n")
        );
    }

    // (1) + (2) `eos`: each change exactly once, per key in version order.
    tokio::time::sleep(Duration::from_secs(2)).await;
    let eos = read_versions(&chaos.kafka, usize::MAX, Duration::from_secs(10)).await;
    if let Err(e) = check_exactly_once_order(&eos, 0, &last) {
        panic!("eos: {e}");
    }
    assert_eq!(eos.len(), written.len(), "eos: records in {TOPIC}");

    // (4) The log holds each source change once.
    let mut sys = PgConnection::connect(&chaos.sys)
        .await
        .expect("connect sys");
    let entries = read_log_entries(&mut sys).await;
    let mut by_position: HashMap<(walle_core::SourceId, (u64, u64)), usize> = HashMap::new();
    for (_, _, change) in &entries {
        let position = change.position.as_postgres().expect("postgres position");
        *by_position
            .entry((change.source_id.clone(), position))
            .or_default() += 1;
    }
    let twice: Vec<_> = by_position
        .iter()
        .filter(|(_, n)| **n > 1)
        .take(5)
        .collect();
    assert!(
        twice.is_empty(),
        "the log holds a change more than once: {twice:?}"
    );
    let changes: Vec<walle_core::Change> = entries.into_iter().map(|(_, _, c)| c).collect();
    let mut logged = item_versions(&changes);
    logged.sort_unstable();
    let expected: Vec<(i64, i64)> = written.iter().copied().collect();
    assert_eq!(logged.len(), expected.len(), "changes in the log");
    assert_eq!(logged, expected, "the log holds every source change once");

    // (5) Every process stops cleanly; none panicked.
    for i in 0..chaos.nodes.len() {
        if chaos.nodes[i].state == State::Running {
            chaos.proc(i).terminate().await;
            chaos.nodes[i].state = State::Left;
        }
    }
    let mut panicked = Vec::new();
    for entry in std::fs::read_dir(&logs).expect("read the log directory") {
        let path = entry.expect("log entry").path();
        if path.extension().is_some_and(|e| e == "log")
            && std::fs::read_to_string(&path)
                .unwrap_or_default()
                .contains("panicked at")
        {
            panicked.push(path);
        }
    }
    assert!(panicked.is_empty(), "processes panicked: {panicked:?}");

    let processes: usize = chaos.nodes.iter().map(|n| n.incarnation as usize).sum();
    eprintln!(
        "chaos summary: seed {seed}, PG {pg}, total {total:?} (load {load_took:?}, drain \
         {drain_took:?}), events {events} {done:?}, processes started {processes}, changes \
         {changes}, hooks deliveries {deliveries} in {requests} accepted requests ({calls} calls, \
         {rejected} failed by the receiver), eos records {eos_records}",
        pg = std::env::var("WALLE_TEST_PG").unwrap_or_else(|_| "17".into()),
        total = t0.elapsed(),
        events = done.values().sum::<usize>(),
        changes = written.len(),
        deliveries = hook_versions.len(),
        requests = accepted.len(),
        calls = hook_log.calls.load(Ordering::SeqCst),
        rejected = hook_log.rejected.load(Ordering::SeqCst),
        eos_records = eos.len(),
    );
}
