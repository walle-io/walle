//! Chaos for parallel backfill ranges with reader failover (plan 4b, Task B5), across real `walle`
//! processes in `cluster.mode: distributed`: two readers, two workers and one system DB, and a
//! source table `big` of 300,000 rows (an int primary key, a `version` and a 4 KiB `doc` stored
//! out of line, so TOASTed). Six writers run full updates, partial updates (the TOASTed `doc`
//! unchanged), inserts and deletes for at least 90 s, and on until the backfill has evicted 100 rows,
//! while a backfill of `big` reads it in four key ranges
//! at once (`parallelism: 4`, `max_connections: 4`, `chunk_bytes: 1MiB`). Every 5 to 10 s the
//! reader leader is killed (`kill -9`, restarted 1 to 3 s later) or stalled (`SIGSTOP` for
//! `lease_ttl + 3 s`, then `SIGCONT`), or a worker is stopped (`SIGTERM`, restarted 1 to 3 s
//! later). The chaos goes on until the writers have stopped and the backfill completed.
//!
//! One webhook pipeline (`at_least_once`) delivers to a receiver that keeps every change with
//! `doc` replaced by a digest (its first 32 characters and its length). The test checks:
//! (1) the backfill `Completed`; (2) every source row's final state is delivered; (3) per key, the
//! backfill order of 12a's D10 checker ([`assert_backfill_order`]: a `read` row after the stream
//! changes its snapshot saw and before those it did not, stream versions increasing, every `read`
//! row a full image); (4) the log holds no change twice per writer position (source, position);
//! (5) read from `walle.backfill_ranges` every 200 ms, the range plan never changes and its
//! ranges tile the key space, and every range's cursor only moves forward across leaders and stays
//! inside the range's own `[lo, hi)`: no range reads a key of another, so no key is read by two
//! ranges in one pass (re-reads after a takeover are re-copies within the same range); (6) every
//! key's last delivered `doc` is the source's, except keys the backfill reports `gave_up`; (7) no
//! process exited or panicked other than by our hand; (8) every key a writer deleted was last
//! delivered as a delete. Half of the writers' updates and deletes aim just past a range's
//! cursor (sampled), so chunks in flight are evicted, and while the backfill runs a reader event
//! waits up to 3 s for a sample showing follow-ups pending, so the new leader inherits them; the
//! test requires at least 100 evictions, a takeover with follow-ups pending, and read rows from
//! at least three leaders (the faults land while the backfill runs).
//!
//! The schedule (and the writers' choices) come from a seed, printed at the start;
//! `WALLE_CHAOS_SEED` fixes it. Every process's log is kept in the directory printed at the start.
//! Run with `cargo test -p walle --test backfill_chaos -- --ignored --nocapture`.

mod common;

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use common::order::{OrderCheck, assert_backfill_order};
use common::*;
use sqlx::{Connection, PgConnection};
use tokio::task::JoinHandle;
use walle::backfill::{BackfillAction, run_backfill};
use walle::config::Config;
use walle_core::backfill::{Backfill, BackfillState, BackfillStore};
use walle_core::{Change, Op, Value};
use walle_log_sql::PgBackfills;
use walle_testkit::pg::PgContainer;
use wiremock::matchers::method;
use wiremock::{Mock, MockServer, Request, Respond, ResponseTemplate};

/// `cluster.lease_ttl`.
const TTL: Duration = Duration::from_secs(6);
/// `cluster.renew_interval`.
const RENEW: Duration = Duration::from_secs(1);
/// `log.partitions`.
const PARTITIONS: u32 = 4;
/// A stall lasts longer than the lease: the leader's lease expires and the standby takes over.
const STALL: Duration = Duration::from_secs(TTL.as_secs() + 3);
/// Rows of `big` before the load, keys `1..=ROWS`.
const ROWS: i64 = 300_000;
/// `doc` is `md5(..)` (32 characters) repeated this many times: 4 KiB.
const DOC_REPEAT: i64 = 128;
/// Writers, and the pause after each of a writer's single-row transactions.
const WRITERS: u64 = 6;
const WRITE_PAUSE: Duration = Duration::from_millis(10);
/// Keys a writer inserts start at `INSERT_BASE + writer * INSERT_STRIDE` (never deleted).
const INSERT_BASE: i64 = 1_000_000;
const INSERT_STRIDE: i64 = 1_000_000;
/// Percent of updates and deletes aimed just past a range's frontier, and how far past it: about six
/// 1 MiB chunks of 4 KiB rows (250 each), since the chunks in flight run ahead of the durable
/// cursor the watch samples.
const FRONTIER_PERCENT: u64 = 50;
const FRONTIER_SPAN: u64 = 1_500;
/// How long the writers run, at least: longer until the minimum events are reached and the
/// backfill has evicted [`MIN_EVICTED`] rows. Evictions need writes landing on chunks in flight,
/// and how far the backfill gets in a fixed time varies widely: on a slow runner, under the
/// chaos, it read about 10 % of `big` in 90 s.
const LOAD: Duration = Duration::from_secs(90);
/// After the writers stop, chaos goes on while the backfill runs, until this long after the
/// backfill started (and the writers stop by then as well).
const CHAOS: Duration = Duration::from_secs(390);
/// How long the backfill gets to complete once the chaos ended.
const COMPLETE: Duration = Duration::from_secs(600);
/// How long the pipeline gets to deliver every row's final state once the backfill completed.
const DRAIN: Duration = Duration::from_secs(300);
/// Chaos events per run, at least, and of each kind.
const MIN_EVENTS: usize = 9;
const MIN_PER_KIND: usize = 2;
/// The backfill's ranges: `parallelism 4` over 300,000 estimated rows with
/// `min_rows_per_range: 10000`.
const RANGES: usize = 4;
/// How often the range state is sampled.
const SAMPLE_EVERY: Duration = Duration::from_millis(200);
/// Evicted rows per run, at least: the writers aimed at the frontiers must reach chunks in flight.
const MIN_EVICTED: u64 = 100;
/// Leaders that wrote read rows, at least: the faults land while the backfill runs.
const MIN_READ_EPOCHS: usize = 3;

const SOURCE: &str = "e2e";
const PIPELINE: &str = "hook";
const TABLE: &str = "big";
/// Columns of `big`.
const VERSION: usize = 1;
const DOC: usize = 2;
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

/// `big`, filled, published and analyzed (the range plan needs its statistics).
fn table_ddl() -> String {
    format!(
        "create table {TABLE}(id int primary key, version int not null, doc text not null); \
         alter table {TABLE} alter column doc set storage external; \
         insert into {TABLE} select g, 0, repeat(md5(g::text), {DOC_REPEAT}) \
           from generate_series(1, {ROWS}) g; \
         create publication e2e_pub for table {TABLE}; \
         analyze {TABLE};"
    )
}

/// What the receiver keeps of a `doc`: its first 32 characters and its length.
fn digest(doc: &str) -> String {
    format!("{}:{}", &doc[..doc.len().min(32)], doc.len())
}

/// `change` with its `doc` values replaced by their [`digest`], so 300,000 of them fit in memory.
fn compact(mut change: Change) -> Change {
    for row in [change.before.as_mut(), change.after.as_mut()]
        .into_iter()
        .flatten()
    {
        if let Some(Value::Text(doc)) = row.0.get_mut(DOC) {
            *doc = digest(doc);
        }
    }
    change
}

// ---- The webhook receiver ----

/// What the receiver saw, in arrival order.
#[derive(Default)]
struct Seen {
    /// Every delivered change (`doc` digested), duplicates included.
    changes: Vec<Change>,
    /// The idempotency keys delivered so far.
    ids: HashSet<[u8; 16]>,
    /// Per key, the version of its last first-delivered change (`None` for a delete).
    last: HashMap<i64, Option<i64>>,
    requests: usize,
    /// Requests per sender (`<slot>.<incarnation>`).
    senders: BTreeMap<String, usize>,
}

/// Accepts every decodable request and records it.
struct Receiver(Arc<Mutex<Seen>>);

impl Respond for Receiver {
    fn respond(&self, request: &Request) -> ResponseTemplate {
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
        let sender = request
            .headers
            .get(SENDER_HEADER)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("?")
            .to_owned();
        let mut seen = self.0.lock().unwrap();
        seen.requests += 1;
        *seen.senders.entry(sender).or_default() += 1;
        for d in decoded {
            let change = compact(d.change);
            if change.table == TABLE && seen.ids.insert(change.idempotency_key()) {
                let version = change.after.as_ref().map(|row| match row.0.get(VERSION) {
                    Some(Value::Int(v)) => *v,
                    other => panic!("version column: unexpected value {other:?}"),
                });
                seen.last.insert(int_key(&change), version);
            }
            seen.changes.push(change);
        }
        ResponseTemplate::new(200)
    }
}

// ---- The writers ----

/// What the writers committed, by kind: only statements that changed a row (an update or delete
/// of a key deleted earlier changes none and is counted in `noop`).
#[derive(Debug, Default, Clone, Copy)]
struct OpCounts {
    partial: u64,
    full: u64,
    insert: u64,
    delete: u64,
    noop: u64,
    /// Statements (of any kind but inserts) aimed just past a range's cursor.
    at_frontier: u64,
}

impl OpCounts {
    fn total(&self) -> u64 {
        self.partial + self.full + self.insert + self.delete
    }

    fn add(&mut self, other: OpCounts) {
        self.partial += other.partial;
        self.full += other.full;
        self.insert += other.insert;
        self.delete += other.delete;
        self.noop += other.noop;
        self.at_frontier += other.at_frontier;
    }
}

/// Where each range not yet exhausted reads next (its cursor, or its `lo` before its first chunk),
/// as the range watch last sampled it: the writers aim [`FRONTIER_PERCENT`] of their statements
/// just past these keys, so rows of chunks in flight are changed and evicted.
type Frontier = Arc<Mutex<Vec<i64>>>;

/// Writers each running single-row transactions on `big` until stopped: 40 % partial updates
/// (`version + 1`, `doc` unchanged), 25 % full updates (`version + 1` and a new `doc`), 20 %
/// inserts of fresh keys (version 0) and 15 % deletes. An update or delete picks, with
/// [`FRONTIER_PERCENT`] % chance, a key within [`FRONTIER_SPAN`] past a random range's frontier
/// (about six 1 MiB chunks of rows), else a random key of `1..=ROWS`. Every write moves a key's
/// `version` forward by one, so per key the version orders its states; deleted keys are never
/// inserted again.
struct Load {
    stop: Arc<AtomicBool>,
    tasks: Vec<JoinHandle<(OpCounts, BTreeSet<i64>)>>,
}

impl Load {
    fn start(src: &str, seed: u64, frontier: &Frontier) -> Load {
        let stop = Arc::new(AtomicBool::new(false));
        let tasks = (0..WRITERS)
            .map(|w| {
                let (src, stop, frontier) =
                    (src.to_owned(), Arc::clone(&stop), Arc::clone(frontier));
                let mut rng = Rng::new(seed ^ (w + 1).wrapping_mul(0x9E37_79B9_7F4A_7C15));
                tokio::spawn(async move {
                    let mut conn = PgConnection::connect(&src).await.expect("connect writer");
                    let mut counts = OpCounts::default();
                    let mut deleted = BTreeSet::new();
                    let mut next_insert = INSERT_BASE + i64::try_from(w).unwrap() * INSERT_STRIDE;
                    let partial = format!("update {TABLE} set version = version + 1 where id = $1");
                    let full = format!(
                        "update {TABLE} set version = version + 1, \
                         doc = repeat(md5(id::text || ':' || (version + 1)::text), {DOC_REPEAT}) \
                         where id = $1"
                    );
                    let insert = format!(
                        "insert into {TABLE} values ($1, 0, repeat(md5($1::text), {DOC_REPEAT}))"
                    );
                    let delete = format!("delete from {TABLE} where id = $1");
                    while !stop.load(Ordering::SeqCst) {
                        let roll = rng.below(100);
                        let aimed = rng.below(100) < FRONTIER_PERCENT;
                        let base = if aimed {
                            let targets = frontier.lock().unwrap().clone();
                            rng.pick(&targets)
                        } else {
                            None
                        };
                        let key = match base {
                            Some(f) => f + 1 + i64::try_from(rng.below(FRONTIER_SPAN)).unwrap(),
                            None => 1 + i64::try_from(rng.below(ROWS as u64)).unwrap(),
                        };
                        let key = if (65..85).contains(&roll) {
                            next_insert += 1;
                            next_insert
                        } else {
                            if base.is_some() {
                                counts.at_frontier += 1;
                            }
                            key
                        };
                        let sql = match roll {
                            0..40 => &partial,
                            40..65 => &full,
                            65..85 => &insert,
                            _ => &delete,
                        };
                        let changed = sqlx::query(sqlx::AssertSqlSafe(sql.clone()))
                            .bind(i32::try_from(key).unwrap())
                            .execute(&mut conn)
                            .await
                            .unwrap_or_else(|e| panic!("writer {w}: {sql}: {e}"))
                            .rows_affected();
                        match (roll, changed) {
                            (_, 0) => counts.noop += 1,
                            (0..40, _) => counts.partial += 1,
                            (40..65, _) => counts.full += 1,
                            (65..85, _) => counts.insert += 1,
                            _ => {
                                counts.delete += 1;
                                deleted.insert(key);
                            }
                        }
                        tokio::time::sleep(WRITE_PAUSE).await;
                    }
                    (counts, deleted)
                })
            })
            .collect();
        Load { stop, tasks }
    }

    /// Stops every writer; what they committed, and the keys they deleted.
    async fn stop(self) -> (OpCounts, BTreeSet<i64>) {
        self.stop.store(true, Ordering::SeqCst);
        let mut total = OpCounts::default();
        let mut deleted = BTreeSet::new();
        for task in self.tasks {
            let (counts, keys) = task.await.expect("writer task");
            total.add(counts);
            deleted.extend(keys);
        }
        (total, deleted)
    }
}

// ---- Processes ----

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    Reader,
    Worker,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum State {
    Running,
    /// `SIGSTOP`ped; `SIGCONT` at `until`.
    Stopped {
        until: Instant,
    },
    /// Killed or stopped; restarted at `restart_at`.
    Dead {
        restart_at: Instant,
    },
}

/// One process slot: a reader or worker, restarted after a kill or stop.
struct Node {
    slot: String,
    kind: Kind,
    incarnation: u32,
    proc: Option<Proc>,
    state: State,
}

impl Node {
    fn label(&self) -> String {
        format!("{}.{}", self.slot, self.incarnation)
    }
}

/// The chaos events.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Event {
    /// `kill -9` the reader leader.
    KillLeader,
    /// `SIGSTOP` the reader leader for [`STALL`].
    StallLeader,
    /// `SIGTERM` a worker.
    TermWorker,
}

const EVENTS: [Event; 3] = [Event::KillLeader, Event::StallLeader, Event::TermWorker];
/// The events picked once each kind ran [`MIN_PER_KIND`] times: reader events twice as often, so
/// more takeovers land while the backfill runs.
const LATER_EVENTS: [Event; 5] = [
    Event::KillLeader,
    Event::KillLeader,
    Event::StallLeader,
    Event::StallLeader,
    Event::TermWorker,
];
/// While the backfill runs, a reader event waits up to this long for a sample showing follow-ups
/// pending, so takeovers leave follow-ups for the new leader.
const FOLLOWUP_WAIT: Duration = Duration::from_secs(3);

struct Chaos {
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
  - id: {SOURCE}
    kind: postgres
    connection: "{src}"
    publication: e2e_pub
    backfill: {{ parallelism: {RANGES}, max_connections: 4, chunk_bytes: 1MiB, min_rows_per_range: 10000 }}
pipelines:
  - id: {PIPELINE}
    source: {SOURCE}
    sink: {{ kind: webhook, delivery: at_least_once, config: {{ url: "{hook}/hook", headers: {{ {SENDER_HEADER}: "{label}" }} }} }}
    on_failure: {{ retry: {{ initial: 10ms, max: 200ms }} }}
cluster: {{ mode: distributed, lease_ttl: {ttl}s, renew_interval: {renew}s }}
"#,
            sys = self.sys,
            src = self.src,
            hook = self.hook_url,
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

    fn add(&mut self, kind: Kind) -> usize {
        let n = self.nodes.iter().filter(|n| n.kind == kind).count() + 1;
        let slot = match kind {
            Kind::Reader => format!("reader-{n}"),
            Kind::Worker => format!("worker-{n}"),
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
        let roles = match self.nodes[i].kind {
            Kind::Reader => "--roles=reader",
            Kind::Worker => "--roles=worker",
        };
        let proc = Proc::spawn_with_args(&self.yaml(&label), "25s", &[roles]);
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

    /// Resumes stalled processes and restarts stopped ones whose time came.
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

    /// Whether a stall is pending or a stopped process waits for its restart.
    fn pending(&self) -> bool {
        self.nodes
            .iter()
            .any(|n| matches!(n.state, State::Stopped { .. } | State::Dead { .. }))
    }

    /// The running reader that leads the source, if one does.
    async fn leader(&mut self) -> Option<usize> {
        for i in 0..self.nodes.len() {
            if self.nodes[i].kind != Kind::Reader || self.nodes[i].state != State::Running {
                continue;
            }
            if self
                .proc(i)
                .reader_role(SOURCE)
                .await
                .is_some_and(|r| r.leads())
            {
                return Some(i);
            }
        }
        None
    }

    /// Runs `event`; `false` when it cannot run now (no leader, or no running worker).
    async fn act(&mut self, event: Event) -> bool {
        match event {
            Event::KillLeader => {
                let Some(i) = self.leader().await else {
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
                self.note(format!("kill -9 leader {label}; restart in {restart_in:?}"));
            }
            Event::StallLeader => {
                let Some(i) = self.leader().await else {
                    return false;
                };
                self.proc(i).signal("STOP");
                self.nodes[i].state = State::Stopped {
                    until: Instant::now() + STALL,
                };
                self.note(format!(
                    "SIGSTOP leader {} for {STALL:?}",
                    self.nodes[i].label()
                ));
            }
            Event::TermWorker => {
                let workers: Vec<usize> = (0..self.nodes.len())
                    .filter(|&i| {
                        self.nodes[i].kind == Kind::Worker && self.nodes[i].state == State::Running
                    })
                    .collect();
                let Some(i) = self.rng.pick(&workers) else {
                    return false;
                };
                let label = self.nodes[i].label();
                let took = self.proc(i).terminate().await;
                let restart_in = self
                    .rng
                    .between(Duration::from_secs(1), Duration::from_secs(3));
                self.nodes[i].proc = None;
                self.nodes[i].state = State::Dead {
                    restart_at: Instant::now() + restart_in,
                };
                self.note(format!(
                    "SIGTERM {label}: exited 0 after {took:?}; restart in {restart_in:?}"
                ));
            }
        }
        true
    }

    /// Live (unexpired) lease names.
    async fn held(&self) -> BTreeSet<String> {
        let mut sys = PgConnection::connect(&self.sys).await.expect("connect sys");
        sqlx::query_scalar(
            "select name from walle.leases \
             where holder is not null and expires_at > clock_timestamp()",
        )
        .fetch_all(&mut sys)
        .await
        .expect("read leases")
        .into_iter()
        .collect()
    }

    /// Waits until the source and every partition of the pipeline are held.
    async fn wait_all_held(&self, within: Duration) {
        let mut expected: BTreeSet<String> = BTreeSet::from([format!("reader:{SOURCE}")]);
        expected.extend((0..PARTITIONS).map(|p| format!("partition:{PIPELINE}:{p}")));
        let deadline = Instant::now() + within;
        loop {
            let held = self.held().await;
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

/// Waits until the worker reports the pipeline ready on `/readyz`.
async fn wait_worker_ready(proc: &mut Proc) {
    let deadline = Instant::now() + WAIT;
    let name = format!("worker:{PIPELINE}");
    loop {
        assert!(proc.running(), "walle exited: {}", proc.output());
        if proc.admin.is_none() {
            proc.admin = proc.admin_from_log();
        }
        if let Some((200, report)) = proc.readyz_report().await
            && report["components"]
                .as_array()
                .into_iter()
                .flatten()
                .any(|c| c["name"] == name.as_str() && c["ready"] == true)
        {
            return;
        }
        assert!(Instant::now() < deadline, "worker never became ready");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

// ---- The range watch ----

/// An int key as the store keeps it (output text per key column): its first column.
fn int_text(text: &[Option<String>]) -> i64 {
    match text.first() {
        Some(Some(v)) => v.parse().unwrap_or_else(|_| panic!("an int key: {text:?}")),
        _ => panic!("an int key: {text:?}"),
    }
}

fn bound(text: &Option<String>) -> Option<i64> {
    text.as_ref()
        .map(|v| v.parse().unwrap_or_else(|_| panic!("an int bound: {v}")))
}

/// A planned range: `(range_no, lo, hi)`, `None` for an open end.
type PlannedRange = (u32, Option<i64>, Option<i64>);

/// What `walle.backfill_ranges` showed, sampled every [`SAMPLE_EVERY`], and every breach of the range
/// guarantees: a plan that changed or does not tile the key space, a cursor or exhausted flag that
/// moved back, and a cursor outside its range's `[lo, hi)`.
#[derive(Default)]
struct RangeWatch {
    /// `(range_no, lo, hi)`, in range order, once recorded.
    plan: Option<Vec<PlannedRange>>,
    /// Per range: the last cursor (first key column) and exhausted flag seen.
    last: BTreeMap<u32, (Option<i64>, bool)>,
    violations: Vec<String>,
    samples: usize,
    /// Cursor moves seen (a sample with a cursor further than the previous one).
    moves: usize,
    /// The reader lease epochs seen, in order.
    epochs: Vec<i64>,
    /// The backfill as last sampled.
    backfill: Option<Backfill>,
    /// The most follow-up keys pending over all ranges in one sample.
    max_followups: usize,
    /// Follow-up keys pending over all ranges in the last sample.
    pending: usize,
    /// Reader lease epoch changes seen while the backfill ran, and those with follow-ups pending
    /// in the sample before the change (persisted before the epoch changed, so the new leader
    /// must read them; follow-ups first seen after the change may be the new leader's own).
    takeovers: usize,
    takeovers_with_pending: usize,
    /// Where the writers aim: see [`Frontier`].
    frontier: Frontier,
}

impl RangeWatch {
    fn observe(&mut self, at: Duration, b: Backfill, lease: Option<(i64, String)>) {
        self.samples += 1;
        let when = format!(
            "at {:.2}s (reader lease epoch {:?}, holder {:?})",
            at.as_secs_f64(),
            lease.as_ref().map(|l| l.0),
            lease.as_ref().map(|l| l.1.as_str())
        );
        let pending: usize = b.ranges.iter().map(|r| r.followups.len()).sum();
        self.max_followups = self.max_followups.max(pending);
        if let Some((epoch, _)) = &lease
            && self.epochs.last() != Some(epoch)
        {
            let was_running = self
                .backfill
                .as_ref()
                .is_some_and(|p| p.state == BackfillState::Running);
            if !self.epochs.is_empty() && (was_running || b.state == BackfillState::Running) {
                self.takeovers += 1;
                if self.pending > 0 {
                    self.takeovers_with_pending += 1;
                }
            }
            self.epochs.push(*epoch);
        }
        self.pending = pending;
        *self.frontier.lock().unwrap() = b
            .ranges
            .iter()
            .filter(|r| !r.exhausted)
            .map(|r| {
                r.cursor
                    .as_deref()
                    .map(int_text)
                    .or_else(|| bound(&r.spec.lo))
                    .unwrap_or(0)
            })
            .collect();
        if !b.ranges.is_empty() {
            let plan: Vec<PlannedRange> = b
                .ranges
                .iter()
                .map(|r| (r.spec.no, bound(&r.spec.lo), bound(&r.spec.hi)))
                .collect();
            match &self.plan {
                None => {
                    // The ranges tile the key space: open at both ends, each `lo` the previous
                    // `hi`, the bounds strictly increasing.
                    let tiles = plan.first().is_some_and(|r| r.1.is_none())
                        && plan.last().is_some_and(|r| r.2.is_none())
                        && plan.iter().enumerate().all(|(i, r)| {
                            r.0 == i as u32 && r.1.zip(r.2).is_none_or(|(l, h)| l < h)
                        })
                        && plan
                            .windows(2)
                            .all(|w| w[0].2.is_some() && w[0].2 == w[1].1);
                    if !tiles {
                        self.violations.push(format!(
                            "{when}: the ranges do not tile the key space: {plan:?}"
                        ));
                    }
                    self.plan = Some(plan);
                }
                Some(recorded) if *recorded != plan => self.violations.push(format!(
                    "{when}: the range plan changed from {recorded:?} to {plan:?}"
                )),
                Some(_) => {}
            }
        }
        for r in &b.ranges {
            let no = r.spec.no;
            let cursor = r.cursor.as_deref().map(int_text);
            let (lo, hi) = (bound(&r.spec.lo), bound(&r.spec.hi));
            if let Some(c) = cursor
                && (lo.is_some_and(|lo| c < lo) || hi.is_some_and(|hi| c >= hi))
            {
                self.violations.push(format!(
                    "{when}: range {no} [{lo:?}, {hi:?}) has cursor {c}, outside the range: it \
                     read a key of another range"
                ));
            }
            if let Some(&(previous, was_exhausted)) = self.last.get(&no) {
                let back = match (previous, cursor) {
                    (Some(p), Some(c)) => c < p,
                    (Some(_), None) => true,
                    _ => false,
                };
                if back {
                    self.violations.push(format!(
                        "{when}: range {no} cursor moved back from {previous:?} to {cursor:?} \
                         (rows {}, chunks {}, exhausted {})",
                        r.rows, r.chunks, r.exhausted
                    ));
                }
                if was_exhausted && !r.exhausted {
                    self.violations.push(format!(
                        "{when}: range {no} was exhausted and is not any more (cursor {cursor:?})"
                    ));
                }
                if previous != cursor && !back {
                    self.moves += 1;
                }
            }
            self.last.insert(no, (cursor, r.exhausted));
        }
        self.backfill = Some(b);
    }

    fn state(&self) -> Option<BackfillState> {
        self.backfill.as_ref().map(|b| b.state)
    }
}

/// The reader lease of the source: its epoch and holder.
async fn reader_lease(sys: &mut PgConnection) -> Option<(i64, String)> {
    sqlx::query_as("select epoch, coalesce(holder::text, '-') from walle.leases where name = $1")
        .bind(format!("reader:{SOURCE}"))
        .fetch_optional(sys)
        .await
        .expect("read the reader lease")
}

/// Samples backfill `id` into `watch`; fails if it failed or was cancelled.
async fn sample(
    watch: &mut RangeWatch,
    store: &PgBackfills,
    sys: &mut PgConnection,
    id: &str,
    t0: Instant,
) {
    let b = store.get(id).await.expect("get backfill").expect("exists");
    assert!(
        !matches!(b.state, BackfillState::Failed | BackfillState::Cancelled),
        "backfill {id} ended {:?}: {:?}",
        b.state,
        b.error
    );
    let lease = reader_lease(sys).await;
    watch.observe(t0.elapsed(), b, lease);
}

// ---- The log ----

/// What the log holds of the source.
struct LogSummary {
    entries: usize,
    reads: usize,
    /// Changes held more than once at one (source, position), with their count.
    twice: Vec<(String, usize)>,
    /// The backfill epochs (positions `bf/<epoch>:<counter>`) and the read rows of each.
    read_epochs: BTreeMap<u64, usize>,
}

/// Reads the whole log page by page, keeping only positions.
async fn log_summary(sys: &mut PgConnection) -> LogSummary {
    let mut by_position: HashMap<(String, Vec<u8>), usize> = HashMap::new();
    let mut read_epochs: BTreeMap<u64, usize> = BTreeMap::new();
    let (mut entries, mut reads) = (0, 0);
    let mut after: (i32, i64) = (-1, -1);
    loop {
        let rows: Vec<(i32, i64, Vec<u8>)> = sqlx::query_as(
            "select partition, start_offset, payload from walle.log_batches \
             where (partition, start_offset) > ($1, $2) \
             order by partition, start_offset limit 200",
        )
        .bind(after.0)
        .bind(after.1)
        .fetch_all(&mut *sys)
        .await
        .expect("read the log");
        let Some(last) = rows.last() else {
            break;
        };
        after = (last.0, last.1);
        for (_, _, payload) in rows {
            let changes: Vec<Change> = serde_json::from_slice(&payload).expect("decode batch");
            for change in changes {
                entries += 1;
                if change.op == Op::Read {
                    reads += 1;
                    let (epoch, _) = change.position.as_backfill().expect("a backfill position");
                    *read_epochs.entry(epoch).or_default() += 1;
                }
                *by_position
                    .entry((change.source_id.0, change.position.as_bytes().to_vec()))
                    .or_default() += 1;
            }
        }
    }
    let twice = by_position
        .into_iter()
        .filter(|(_, n)| *n > 1)
        .take(10)
        .map(|((source, position), n)| (format!("{source} {position:02x?}"), n))
        .collect();
    LogSummary {
        entries,
        reads,
        twice,
        read_epochs,
    }
}

// ---- Source and delivered state ----

/// The source's rows of `big`: `id → (version, doc digest)`.
async fn source_rows(src: &str) -> HashMap<i64, (i64, String)> {
    let mut conn = PgConnection::connect(src).await.expect("connect src");
    let rows: Vec<(i32, i32, String)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "select id, version, left(doc, 32) || ':' || length(doc)::text from {TABLE}"
    )))
    .fetch_all(&mut conn)
    .await
    .expect("read the source rows");
    rows.into_iter()
        .map(|(id, v, doc)| (i64::from(id), (i64::from(v), doc)))
        .collect()
}

/// The last `doc` digest delivered per key: from `read` rows and from stream changes that carry it
/// (an insert, or an update naming it in `changed`). An update whose `changed` leaves `doc` out had
/// it unchanged (a partial update), so it says nothing about `doc`.
fn delivered_docs(changes: &[Change]) -> HashMap<i64, String> {
    let mut docs = HashMap::new();
    for change in distinct(changes) {
        if change.table != TABLE {
            continue;
        }
        let carries = match change.op {
            Op::Read | Op::Insert => true,
            Op::Update => change
                .changed_cols
                .as_ref()
                .is_none_or(|cols| cols.contains(&u16::try_from(DOC).unwrap())),
            _ => false,
        };
        if !carries {
            continue;
        }
        if let Some(Value::Text(doc)) = change.after.as_ref().and_then(|row| row.0.get(DOC)) {
            docs.insert(int_key(change), doc.clone());
        }
    }
    docs
}

/// Whether every source row's version is the last delivered one of its key, and every delivered
/// key missing from the source was last delivered as a delete, and so was every key a writer
/// deleted (`deleted`; never inserted again): a key deleted before its range's snapshot gets no
/// read row, so only its delete says it is gone.
fn converged(
    seen: &Seen,
    source: &HashMap<i64, (i64, String)>,
    deleted: &BTreeSet<i64>,
) -> Result<(), String> {
    let mut lost = deleted
        .iter()
        .filter(|k| source.contains_key(*k) || seen.last.get(*k) != Some(&None));
    if let Some(k) = lost.next() {
        return Err(format!(
            "key {k}: deleted by a writer, last delivered {:?}, in the source {:?} ({} more)",
            seen.last.get(k),
            source.get(k).map(|(v, _)| v),
            lost.count()
        ));
    }
    let mut missing = source
        .iter()
        .filter(|(k, (v, _))| seen.last.get(*k) != Some(&Some(*v)));
    if let Some((k, (v, _))) = missing.next() {
        return Err(format!(
            "key {k}: source version {v}, last delivered {:?} ({} more keys behind)",
            seen.last.get(k),
            missing.count()
        ));
    }
    let mut undeleted = seen
        .last
        .iter()
        .filter(|(k, v)| !source.contains_key(*k) && v.is_some());
    if let Some((k, v)) = undeleted.next() {
        return Err(format!(
            "key {k}: deleted in the source, last delivered version {v:?} ({} more)",
            undeleted.count()
        ));
    }
    Ok(())
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn backfill_chaos_parallel_ranges_with_reader_failover() {
    let _heavy = heavy_slot();
    let seed = seed();
    let t0 = Instant::now();
    let logs = std::env::temp_dir().join(format!(
        "walle-backfill-chaos-{seed}-{}",
        std::process::id()
    ));
    std::fs::create_dir_all(&logs).expect("create the log directory");
    eprintln!(
        "backfill chaos seed {seed} (WALLE_CHAOS_SEED={seed} replays the schedule); process logs \
         in {}",
        logs.display()
    );
    let mut rng = Rng::new(seed);

    // A stalled reader keeps its connections while the new leader opens its own: room for both.
    let (src_pg, sys_pg) = tokio::join!(
        PgContainer::start_with(&[("max_connections", "200")]),
        PgContainer::start_with(&[("max_connections", "400")]),
    );
    src_pg.create_db("src").await;
    sys_pg.create_db("sys").await;
    let (src, sys) = (src_pg.url("src"), sys_pg.url("sys"));
    let loading = Instant::now();
    exec(&src, &table_ddl()).await;
    eprintln!(
        "[{:>7.2}s] {TABLE}: {ROWS} rows of a 4 KiB TOASTed doc loaded and analyzed in {:?}",
        t0.elapsed().as_secs_f64(),
        loading.elapsed()
    );

    let seen = Arc::new(Mutex::new(Seen::default()));
    let server = MockServer::builder()
        .disable_request_recording()
        .start()
        .await;
    Mock::given(method("POST"))
        .respond_with(Receiver(Arc::clone(&seen)))
        .mount(&server)
        .await;

    let mut chaos = Chaos {
        hook_url: server.uri(),
        src: src.clone(),
        sys: sys.clone(),
        logs: logs.clone(),
        t0,
        nodes: Vec::new(),
        rng: Rng::new(rng.next()),
    };

    // One reader leads, the other stands by; two workers.
    let r1 = chaos.add(Kind::Reader);
    chaos
        .proc(r1)
        .wait_role(SOURCE, WAIT, ReaderRole::leads)
        .await;
    let r2 = chaos.add(Kind::Reader);
    chaos
        .proc(r2)
        .wait_role(SOURCE, WAIT, |r| {
            r.ready && r.role.as_deref() == Some("standby")
        })
        .await;
    for _ in 0..2 {
        let w = chaos.add(Kind::Worker);
        wait_worker_ready(chaos.proc(w)).await;
    }
    chaos.wait_all_held(Duration::from_secs(60)).await;
    chaos.note("cluster up: every lease held");

    // The load, then the backfill a moment later (the stream is flowing by then).
    let frontier: Frontier = Arc::default();
    let load = Load::start(&src, rng.next(), &frontier);
    let load_started = Instant::now();
    tokio::time::sleep(Duration::from_secs(3)).await;
    let config = Config::parse_with_env(&chaos.yaml("cli"), |_| None).expect("a valid config");
    let store = PgBackfills::connect(&sys).await.expect("connect the store");
    let id = {
        let mut out = Vec::new();
        run_backfill(
            &store,
            &walle::backfill::source_infos(&config),
            BackfillAction::Start {
                source: SOURCE.into(),
                table: vec![format!("public.{TABLE}")],
                filter: None,
                pipeline: vec![],
                key: None,
                parallelism: Some(RANGES as u32),
            },
            &mut out,
        )
        .await
        .expect("walle backfill start");
        let out = String::from_utf8(out).expect("utf-8 output");
        out.split('\t').next().expect("an id").trim().to_owned()
    };
    let backfill_started = Instant::now();
    chaos.note(format!("backfill {id} started (parallelism {RANGES})"));

    let mut sys_conn = PgConnection::connect(&sys).await.expect("connect sys");
    let mut watch = RangeWatch {
        frontier,
        ..RangeWatch::default()
    };
    let mut next_sample = Instant::now();

    // Chaos: while the writers run, then while the backfill does (up to CHAOS after its start).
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
    let mut load = Some(load);
    let mut ops = OpCounts::default();
    let mut deleted = BTreeSet::new();
    let mut load_took = Duration::ZERO;
    let mut load_ended = false;
    let mut completed_at = None;
    let mut waiting_since: Option<Instant> = None;
    // The backfill's rows and evictions when the writers stopped.
    let mut under_load = (0, 0);
    loop {
        chaos.settle_due();
        chaos.check_alive();
        if Instant::now() >= next_sample {
            sample(&mut watch, &store, &mut sys_conn, &id, t0).await;
            next_sample = Instant::now() + SAMPLE_EVERY;
            if completed_at.is_none() && watch.state() == Some(BackfillState::Completed) {
                completed_at = Some(backfill_started.elapsed());
                chaos.note(format!("backfill {id} completed"));
            }
        }
        let total: usize = done.values().sum();
        let enough = total >= MIN_EVENTS && done.values().all(|n| *n >= MIN_PER_KIND);
        // The writers go on until the backfill evicted enough rows: it may have read little
        // so far. Past the chaos deadline or once the backfill completed they stop anyway (the
        // eviction check below then fails).
        let evicted = watch.backfill.as_ref().map_or(0, |b| b.evicted);
        let exercised =
            evicted >= MIN_EVICTED || completed_at.is_some() || backfill_started.elapsed() >= CHAOS;
        if load.is_some() && load_started.elapsed() >= LOAD && enough && exercised {
            (ops, deleted) = load.take().expect("running").stop().await;
            under_load = watch
                .backfill
                .as_ref()
                .map_or((0, 0), |b| (b.rows, b.evicted));
            load_took = load_started.elapsed();
            load_ended = true;
            chaos.note(format!(
                "writers stopped after {load_took:?}: {ops:?} ({} changes); events {done:?}; \
                 the backfill read {} rows and evicted {} meanwhile",
                ops.total(),
                under_load.0,
                under_load.1
            ));
        }
        if load_ended && (completed_at.is_some() || backfill_started.elapsed() >= CHAOS) {
            break;
        }
        if Instant::now() >= next_event {
            let event = queue
                .pop_front()
                .unwrap_or_else(|| LATER_EVENTS[rng.below(LATER_EVENTS.len() as u64) as usize]);
            let waiting = *waiting_since.get_or_insert_with(Instant::now);
            if event != Event::TermWorker
                && watch.state() == Some(BackfillState::Running)
                && watch.pending == 0
                && waiting.elapsed() < FOLLOWUP_WAIT
            {
                // Aim the reader event at a moment with follow-ups pending: check again after
                // the next sample.
                queue.push_front(event);
                next_event = next_sample;
            } else if chaos.act(event).await {
                waiting_since = None;
                *done.get_mut(&event).unwrap() += 1;
                if event != Event::TermWorker {
                    chaos.note(format!(
                        "  (follow-ups pending at the last sample: {}, backfill {:?})",
                        watch.pending,
                        watch.state()
                    ));
                }
                next_event =
                    Instant::now() + rng.between(Duration::from_secs(5), Duration::from_secs(10));
            } else {
                waiting_since = None;
                // No leader (a takeover in progress) or no running worker: retry shortly.
                queue.push_front(event);
                next_event = Instant::now() + Duration::from_secs(1);
            }
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    chaos.note(format!("chaos ended: events {done:?}"));

    // Stalls end and stopped processes come back; the backfill completes.
    while chaos.pending() {
        chaos.settle_due();
        chaos.check_alive();
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let deadline = Instant::now() + COMPLETE;
    while completed_at.is_none() {
        chaos.check_alive();
        sample(&mut watch, &store, &mut sys_conn, &id, t0).await;
        if watch.state() == Some(BackfillState::Completed) {
            completed_at = Some(backfill_started.elapsed());
            chaos.note(format!("backfill {id} completed"));
            break;
        }
        assert!(
            Instant::now() < deadline,
            "(1) backfill {id} not completed within {COMPLETE:?} after the chaos: {:?}",
            watch.backfill
        );
        tokio::time::sleep(SAMPLE_EVERY).await;
    }
    // One more sample: the final cursors.
    sample(&mut watch, &store, &mut sys_conn, &id, t0).await;
    let backfill_took = completed_at.expect("completed");

    // Every row's final state arrives.
    let source = source_rows(&src).await;
    let drain_started = Instant::now();
    loop {
        chaos.check_alive();
        let result = converged(&seen.lock().unwrap(), &source, &deleted);
        match result {
            Ok(()) => break,
            Err(e) => assert!(
                drain_started.elapsed() < DRAIN,
                "(2) not every final state delivered within {DRAIN:?}: {e}"
            ),
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    let drain_took = drain_started.elapsed();
    chaos.note(format!(
        "every final state delivered after {drain_took:?} of drain"
    ));

    // (7) Every process stops cleanly; none panicked.
    chaos.check_alive();
    for i in 0..chaos.nodes.len() {
        if chaos.nodes[i].state == State::Running {
            chaos.proc(i).terminate().await;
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

    let log = log_summary(&mut sys_conn).await;
    let seen = std::mem::take(&mut *seen.lock().unwrap());
    let backfill = watch.backfill.clone().expect("sampled");

    // (6) TOAST: every key's last delivered doc is the source's, except keys given up.
    let delivered = delivered_docs(&seen.changes);
    let mut lacking: Vec<i64> = source
        .iter()
        .filter(|(k, (_, doc))| delivered.get(*k) != Some(doc))
        .map(|(k, _)| *k)
        .collect();
    lacking.sort_unstable();
    let gave_up_keys: BTreeSet<i64> = backfill.gave_up_keys.iter().map(|k| int_text(k)).collect();

    let reads = distinct(&seen.changes)
        .iter()
        .filter(|c| c.op == Op::Read)
        .count();
    let processes: usize = chaos.nodes.iter().map(|n| n.incarnation as usize).sum();
    eprintln!(
        "backfill chaos summary: seed {seed}, PG {pg}, total {total:?} (load {load_took:?}, \
         backfill {backfill_took:?}, drain {drain_took:?}), events {events} {done:?}, processes \
         started {processes}, reader lease epochs {epochs:?}; writes {writes} {ops:?}, meanwhile \
         the backfill read {rows_under_load} rows and evicted {evicted_under_load}; backfill \
         rows {rows}, chunks {chunks}, evicted {evicted}, gave_up {gave_up}, ranges {ranges:?}; \
         range samples {samples} ({moves} cursor moves), follow-ups pending at most {max_followups}, \
         takeovers while running {takeovers} ({with_pending} with follow-ups pending); deleted \
         keys {deleted_n}; delivered {delivered_n} changes in \
         {requests} requests ({reads} distinct read rows), senders {senders:?}; log {entries} \
         entries ({log_reads} read rows over backfill epochs {read_epochs:?}); keys lacking \
         their doc {lacking_n}",
        pg = std::env::var("WALLE_TEST_PG").unwrap_or_else(|_| "17".into()),
        total = t0.elapsed(),
        events = done.values().sum::<usize>(),
        epochs = watch.epochs,
        writes = ops.total(),
        rows_under_load = under_load.0,
        evicted_under_load = under_load.1,
        rows = backfill.rows,
        chunks = backfill.chunks,
        evicted = backfill.evicted,
        gave_up = backfill.gave_up,
        ranges = watch.plan,
        samples = watch.samples,
        moves = watch.moves,
        delivered_n = seen.changes.len(),
        requests = seen.requests,
        senders = seen.senders,
        entries = log.entries,
        log_reads = log.reads,
        read_epochs = log.read_epochs,
        lacking_n = lacking.len(),
        max_followups = watch.max_followups,
        takeovers = watch.takeovers,
        with_pending = watch.takeovers_with_pending,
        deleted_n = deleted.len(),
    );

    assert!(panicked.is_empty(), "(7) processes panicked: {panicked:?}");
    // The faults landed while the backfill ran, and the follow-up path ran across takeovers.
    assert!(
        log.read_epochs.len() >= MIN_READ_EPOCHS,
        "read rows from {} leaders, expected at least {MIN_READ_EPOCHS}: {:?}",
        log.read_epochs.len(),
        log.read_epochs
    );
    assert!(
        backfill.evicted >= MIN_EVICTED,
        "only {} rows evicted, expected at least {MIN_EVICTED} (the writers ran {load_took:?} \
         and stopped with {} rows read and {} evicted)",
        backfill.evicted,
        under_load.0,
        under_load.1
    );
    assert!(
        watch.takeovers_with_pending >= 1,
        "no takeover had follow-ups pending ({} takeovers while running, at most {} follow-ups \
         pending)",
        watch.takeovers,
        watch.max_followups
    );
    // (5) The range plan and every range's cursor.
    assert!(
        watch.violations.is_empty(),
        "(5) {} range violation(s):\n{}",
        watch.violations.len(),
        watch.violations.join("\n")
    );
    assert_eq!(
        watch.plan.as_ref().map(Vec::len),
        Some(RANGES),
        "(5) the backfill was read in {RANGES} ranges"
    );
    assert!(
        backfill.ranges.iter().all(|r| r.exhausted),
        "(1) a completed backfill has every range exhausted: {:?}",
        backfill.ranges
    );
    // (4) The log holds each change once per writer position.
    assert!(
        log.twice.is_empty(),
        "(4) the log holds changes more than once: {:?}",
        log.twice
    );
    // (6) TOAST complete except keys given up.
    assert!(
        lacking.len() as u64 <= backfill.gave_up,
        "(6) {} keys lack the source's doc but {} were given up: {:?}",
        lacking.len(),
        backfill.gave_up,
        lacking.iter().take(20).collect::<Vec<_>>()
    );
    if backfill.gave_up <= backfill.gave_up_keys.len() as u64 {
        let unreported: Vec<&i64> = lacking
            .iter()
            .filter(|k| !gave_up_keys.contains(k))
            .collect();
        assert!(
            unreported.is_empty(),
            "(6) keys lack the source's doc but were not reported gave_up: {unreported:?}"
        );
    }
    // (2) + (3) Every final state delivered, in the backfill order per key, every read row a full
    // image.
    let final_versions: HashMap<i64, i64> = source.iter().map(|(k, (v, _))| (*k, *v)).collect();
    assert_backfill_order(
        &seen.changes,
        &OrderCheck {
            table: TABLE,
            key: &int_key,
            version_col: VERSION,
            full_image: &[DOC],
        },
        &final_versions,
    );
    drop(server);
}
