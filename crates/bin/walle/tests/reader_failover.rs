//! Reader failover in `cluster.mode: distributed` (D6): two walle instances on one source, one
//! leading it and one standing by.
//!
//! The tests that need a hook run two in-process instances (`run_with_hooks`, each with its own
//! instance id, readiness and cancellation token). "Killing" one of them aborts its task: that
//! models a crash of the process's tasks, without the socket-level effects of a real kill (its
//! open connections close as their owners are dropped). The other tests spawn two `walle
//! --roles=reader,worker` binaries and use real signals (`kill -9`, `kill -STOP`, `kill -CONT`,
//! `kill -TERM`).

mod common;

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use common::*;
use sqlx::{Connection, PgConnection};
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use walle::cli::Role;
use walle::config::Config;
use walle::run::{LeaseLayer, LogLayer, RunError, RunHooks, run_with_hooks};
use walle_core::cluster::{
    ChangeToken, ClusterView, Grant, LeaseError, LeaseName, LeaseStore, MemberId, Membership,
    Renewal,
};
use walle_core::health::{Readiness, RoleState};
use walle_core::log::{
    ConsumerGroup, ConsumerLease, Floor, LogEntry, LogError, LogStore, Offset, OffsetRange,
    OldestRetained, WriterLease,
};
use walle_core::{Change, Op, Value};
use walle_telemetry::Telemetry;
use walle_testkit::pg::PgContainer;
use wiremock::matchers::method;
use wiremock::{Mock, MockServer};

/// `cluster.lease_ttl` of every config here.
const TTL: Duration = Duration::from_secs(5);
/// `cluster.renew_interval` of every config here.
const RENEW: Duration = Duration::from_secs(1);
/// The source's slot wait under `takeover_terminate`: the stale walsender is terminated after
/// it held the slot for `lease_ttl` of our lease, plus 5 s for polls and its exit.
const SLOT_WAIT: Duration = Duration::from_secs(TTL.as_secs() + 5);
/// Busy-slot retries a start may need before the slot is free: 1 + 2 + 4 + 8 s.
const BUSY_RETRIES: Duration = Duration::from_secs(15);
/// How long a standby may take to lead after the leader died: the lease expires (`lease_ttl`),
/// the next renewal round sees it (`renew_interval`), 10 s for etl's start, plus the slot wait
/// and the busy retries.
const FAILOVER_BOUND: Duration =
    Duration::from_secs(TTL.as_secs() + RENEW.as_secs() + 10 + SLOT_WAIT.as_secs())
        .saturating_add(BUSY_RETRIES);

const ITEMS_DDL: &str = "create table items(id int primary key, v int not null); \
                         create publication e2e_pub for table items;";

/// A Postgres container (source DB `src`, system DB `sys`), a webhook receiver and a
/// distributed config with one source `e2e` and one pipeline `hook` on 4 partitions.
struct Fixture {
    _pg: PgContainer,
    src: String,
    sys: String,
    yaml: String,
    received: Arc<Received>,
    _server: MockServer,
}

impl Fixture {
    async fn new() -> Fixture {
        let pg = PgContainer::start_with(&[]).await;
        pg.create_db("src").await;
        pg.create_db("sys").await;
        let src = pg.url("src");
        exec(&src, ITEMS_DDL).await;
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
        let yaml = format!(
            r#"
system_db: "{sys}"
log: {{ partitions: 4 }}
sources:
  - {{ id: e2e, kind: postgres, connection: "{src}", publication: e2e_pub }}
pipelines:
  - id: hook
    source: e2e
    sink: {{ kind: webhook, config: {{ url: "{url}/hook" }} }}
    on_failure: {{ retry: {{ initial: 10ms, max: 200ms }} }}
cluster: {{ mode: distributed, lease_ttl: {ttl}s, renew_interval: {renew}s, safety_margin: 1s }}
"#,
            sys = pg.url("sys"),
            url = server.uri(),
            ttl = TTL.as_secs(),
            renew = RENEW.as_secs(),
        );
        Fixture {
            sys: pg.url("sys"),
            _pg: pg,
            src,
            yaml,
            received,
            _server: server,
        }
    }

    /// A `walle --roles=reader,worker` binary on this config.
    fn spawn(&self) -> Proc {
        Proc::spawn_with_args(&self.yaml, "25s", &["--roles=reader,worker"])
    }

    /// Waits until every `(key, v)` in `expected` was delivered.
    async fn wait_delivered(&self, expected: &BTreeSet<(i64, i64)>) {
        let deadline = Instant::now() + Duration::from_secs(60);
        loop {
            let seen = delivered_values(&self.received.snapshot());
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
}

/// `(key, v)` of every insert and update delivered.
fn delivered_values(changes: &[Change]) -> BTreeSet<(i64, i64)> {
    changes
        .iter()
        .filter_map(|c| match c.after.as_ref()?.0.as_slice() {
            [Value::Int(id), Value::Int(v)] => Some((*id, *v)),
            _ => None,
        })
        .collect()
}

/// Inserts `ids` with `v = 0`; their expected `(key, v)`.
async fn insert(src: &str, ids: std::ops::RangeInclusive<i64>) -> BTreeSet<(i64, i64)> {
    exec(
        src,
        &format!(
            "insert into items select g, 0 from generate_series({}, {}) g",
            ids.start(),
            ids.end()
        ),
    )
    .await;
    ids.map(|id| (id, 0)).collect()
}

/// Starts `a`, waits for it to lead, then starts `b` and waits for it to stand by.
async fn leader_and_standby(f: &Fixture) -> (Proc, Proc) {
    let mut a = f.spawn();
    a.wait_role("e2e", WAIT, ReaderRole::leads).await;
    let mut b = f.spawn();
    b.wait_role("e2e", WAIT, |r| {
        r.ready && r.role.as_deref() == Some("standby")
    })
    .await;
    (a, b)
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn reader_failover_after_kill_resumes_within_bound() {
    let _heavy = heavy_slot();
    let f = Fixture::new().await;
    let (mut a, mut b) = leader_and_standby(&f).await;
    let writers = Writers::start(&f.src, Duration::from_millis(50)).await;
    tokio::time::sleep(Duration::from_secs(2)).await;

    a.child.kill().expect("kill -9 the leader");
    let took = b.wait_role("e2e", FAILOVER_BOUND, ReaderRole::leads).await;
    eprintln!("failover after kill -9: the standby led after {took:?} (bound {FAILOVER_BOUND:?})");
    tokio::time::sleep(Duration::from_secs(2)).await;
    let written = writers.stop().await;

    f.wait_delivered(&written).await;
    let changes = f.received.snapshot();
    assert_per_key_order(&changes);
    // Per key, values arrive in the order they were written (duplicates allowed).
    let mut last: HashMap<i64, i64> = HashMap::new();
    for change in distinct(&changes) {
        if let Some([Value::Int(id), Value::Int(v)]) = change.after.as_ref().map(|r| r.0.as_slice())
            && let Some(previous) = last.insert(*id, *v)
        {
            assert!(*v > previous, "key {id}: {v} after {previous}");
        }
    }
    b.terminate().await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn graceful_handover_is_fast() {
    let _heavy = heavy_slot();
    let f = Fixture::new().await;
    let (mut a, mut b) = leader_and_standby(&f).await;
    let mut expected = insert(&f.src, 1..=20).await;
    f.wait_delivered(&expected).await;

    a.signal("TERM");
    let took = b
        .wait_role("e2e", Duration::from_secs(5), ReaderRole::leads)
        .await;
    eprintln!("graceful handover: the standby led {took:?} after SIGTERM");
    // Well under the coordinator's drain (4/5 of 25 s): nothing waited for a lease. (SIGTERM was
    // sent above; the bound is the same as `terminate`'s.)
    assert_eq!(a.exit_code(STOP_BOUND).await, Some(0));

    expected.extend(insert(&f.src, 21..=40).await);
    f.wait_delivered(&expected).await;
    assert_per_key_order(&f.received.snapshot());
    b.terminate().await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn stalled_leader_walsender_is_terminated() {
    let _heavy = heavy_slot();
    let f = Fixture::new().await;
    let (mut a, mut b) = leader_and_standby(&f).await;
    let mut expected = insert(&f.src, 1..=20).await;
    f.wait_delivered(&expected).await;

    // A stopped process keeps its connections, so its walsender holds the slot until the new
    // leader terminates it (long before `wal_sender_timeout`, 60 s).
    a.signal("STOP");
    let bound = TTL + RENEW + SLOT_WAIT + Duration::from_secs(15);
    let took = b.wait_role("e2e", bound, ReaderRole::leads).await;
    eprintln!("stalled leader: the standby led {took:?} after SIGSTOP (bound {bound:?})");
    assert!(
        b.output()
            .contains("terminated the walsender holding the replication slot"),
        "the standby never terminated the stale walsender: {}",
        b.output()
    );
    expected.extend(insert(&f.src, 21..=40).await);
    f.wait_delivered(&expected).await;

    // Resumed, the old leader finds its guard invalid, appends nothing and stands by.
    a.signal("CONT");
    a.wait_role("e2e", WAIT, |r| {
        r.ready && r.role.as_deref() == Some("standby")
    })
    .await;
    expected.extend(insert(&f.src, 41..=60).await);
    f.wait_delivered(&expected).await;
    assert!(b.reader_role("e2e").await.is_some_and(|r| r.leads()));
    // What retention has not trimmed yet holds no change twice: a stale append would show here.
    let mut sys = PgConnection::connect(&f.sys).await.expect("connect sys");
    let logged = read_log(&mut sys).await;
    let keys: BTreeSet<[u8; 16]> = logged.iter().map(Change::idempotency_key).collect();
    assert_eq!(logged.len(), keys.len(), "the log holds a duplicate change");
    assert_per_key_order(&f.received.snapshot());

    a.terminate().await;
    b.terminate().await;
}

// ---- In-process: an append in flight across a takeover ----

/// Where the leader's held append waits.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Hold {
    /// After the emitter's guard check, before the append reaches the store.
    BeforeStore,
    /// After the append committed, before it returns (its positions are not confirmed).
    AfterCommit,
}

/// Holds the next non-empty reader append once armed, until released.
#[derive(Default)]
struct HoldControl {
    armed: Mutex<Option<Hold>>,
    held: watch::Sender<bool>,
    released: watch::Sender<bool>,
    /// What the held append returned once released (`BeforeStore`), as `{:?}`.
    outcome: Mutex<Option<String>>,
}

impl HoldControl {
    fn arm(&self, hold: Hold) {
        *self.armed.lock().unwrap() = Some(hold);
    }

    async fn wait_held(&self) {
        let mut held = self.held.subscribe();
        tokio::time::timeout(WAIT, held.wait_for(|h| *h))
            .await
            .expect("an append was held")
            .expect("hold control alive");
    }

    fn release(&self) {
        self.released.send_replace(true);
    }

    async fn wait_released(&self) {
        let mut released = self.released.subscribe();
        let _ = released.wait_for(|r| *r).await;
    }
}

struct HoldLog {
    inner: Arc<dyn LogStore>,
    control: Arc<HoldControl>,
}

#[async_trait]
impl LogStore for HoldLog {
    fn partitions(&self) -> u32 {
        self.inner.partitions()
    }

    async fn identity(
        &self,
        group: &walle_core::log::ConsumerGroup,
    ) -> Result<walle_core::log::LogIdentity, walle_core::log::LogError> {
        self.inner.identity(group).await
    }

    async fn shared_end(
        &self,
        partition: u32,
    ) -> Result<walle_core::log::Offset, walle_core::log::LogError> {
        self.inner.shared_end(partition).await
    }

    async fn append(
        &self,
        lease: &WriterLease,
        partition: u32,
        batch: Vec<Change>,
    ) -> Result<OffsetRange, LogError> {
        let hold = if batch.is_empty() || !lease.writer.starts_with("reader:") {
            None
        } else {
            self.control.armed.lock().unwrap().take()
        };
        match hold {
            None => self.inner.append(lease, partition, batch).await,
            Some(Hold::BeforeStore) => {
                self.control.held.send_replace(true);
                self.control.wait_released().await;
                let result = self.inner.append(lease, partition, batch).await;
                *self.control.outcome.lock().unwrap() = Some(format!("{result:?}"));
                result
            }
            Some(Hold::AfterCommit) => {
                let result = self.inner.append(lease, partition, batch).await;
                assert!(result.is_ok(), "the held append failed: {result:?}");
                self.control.held.send_replace(true);
                self.control.wait_released().await;
                result
            }
        }
    }

    async fn read(
        &self,
        partition: u32,
        from: Offset,
        max: usize,
    ) -> Result<Vec<LogEntry>, LogError> {
        self.inner.read(partition, from, max).await
    }

    async fn end(&self, partition: u32) -> Result<Offset, LogError> {
        self.inner.end(partition).await
    }

    async fn wait_for(
        &self,
        partition: u32,
        after: Offset,
        timeout: Duration,
    ) -> Result<bool, LogError> {
        self.inner.wait_for(partition, after, timeout).await
    }

    async fn commit(
        &self,
        group: &ConsumerGroup,
        lease: &ConsumerLease,
        partition: u32,
        next: Offset,
    ) -> Result<(), LogError> {
        self.inner.commit(group, lease, partition, next).await
    }

    async fn committed(
        &self,
        group: &ConsumerGroup,
        partition: u32,
    ) -> Result<Option<Offset>, LogError> {
        self.inner.committed(group, partition).await
    }

    async fn join(
        &self,
        group: &ConsumerGroup,
        lease: &ConsumerLease,
        partition: u32,
    ) -> Result<Offset, LogError> {
        self.inner.join(group, lease, partition).await
    }

    async fn claim(
        &self,
        group: &ConsumerGroup,
        lease: &ConsumerLease,
        partition: u32,
    ) -> Result<Offset, LogError> {
        self.inner.claim(group, lease, partition).await
    }

    async fn join_at(
        &self,
        group: &ConsumerGroup,
        lease: &ConsumerLease,
        partition: u32,
        at: Offset,
    ) -> Result<Offset, LogError> {
        self.inner.join_at(group, lease, partition, at).await
    }

    async fn claim_existing(
        &self,
        group: &ConsumerGroup,
        lease: &ConsumerLease,
        partition: u32,
    ) -> Result<Option<Offset>, LogError> {
        self.inner.claim_existing(group, lease, partition).await
    }

    async fn commit_existing(
        &self,
        group: &ConsumerGroup,
        lease: &ConsumerLease,
        partition: u32,
        next: Offset,
    ) -> Result<(), LogError> {
        self.inner
            .commit_existing(group, lease, partition, next)
            .await
    }

    async fn first_offset_at(&self, partition: u32, at_us: i64) -> Result<Offset, LogError> {
        self.inner.first_offset_at(partition, at_us).await
    }

    async fn oldest(&self, partition: u32) -> Result<OldestRetained, LogError> {
        self.inner.oldest(partition).await
    }

    async fn floor(
        &self,
        group: &ConsumerGroup,
        partition: u32,
    ) -> Result<Option<Floor>, LogError> {
        self.inner.floor(group, partition).await
    }
}

/// A lease store whose renewals and acquisitions fail once `cut` is set: the member is cut off
/// from the system DB's leases, so its guards run out and another member takes over.
struct CutLeases {
    inner: Arc<dyn LeaseStore>,
    cut: Arc<AtomicBool>,
}

impl CutLeases {
    fn check(&self) -> Result<(), LeaseError> {
        match self.cut.load(Ordering::SeqCst) {
            true => Err(LeaseError::Backend("cut off by the test".into())),
            false => Ok(()),
        }
    }
}

#[async_trait]
impl LeaseStore for CutLeases {
    async fn try_acquire(
        &self,
        member: &MemberId,
        name: &LeaseName,
        ttl: Duration,
    ) -> Result<Option<Grant>, LeaseError> {
        self.check()?;
        self.inner.try_acquire(member, name, ttl).await
    }

    async fn renew(
        &self,
        member: &MemberId,
        held: &[(LeaseName, u64)],
        memberships: &[Membership],
        ttl: Duration,
    ) -> Result<Renewal, LeaseError> {
        self.check()?;
        self.inner.renew(member, held, memberships, ttl).await
    }

    async fn release(
        &self,
        member: &MemberId,
        name: &LeaseName,
        epoch: u64,
    ) -> Result<(), LeaseError> {
        self.check()?;
        self.inner.release(member, name, epoch).await
    }

    async fn withdraw(&self, member: &MemberId) -> Result<(), LeaseError> {
        self.check()?;
        self.inner.withdraw(member).await
    }

    async fn leave(&self, member: &MemberId) -> Result<(), LeaseError> {
        self.check()?;
        self.inner.leave(member).await
    }

    async fn list(&self) -> Result<ClusterView, LeaseError> {
        self.inner.list().await
    }

    fn change_token(&self) -> ChangeToken {
        self.inner.change_token()
    }

    async fn wait_change(&self, since: ChangeToken, timeout: Duration) -> Result<bool, LeaseError> {
        self.inner.wait_change(since, timeout).await
    }
}

/// An in-process instance with the reader role.
struct Instance {
    task: JoinHandle<Result<(), RunError>>,
    shutdown: CancellationToken,
    readiness: Readiness,
}

impl Instance {
    fn start(config: Config, hooks: RunHooks) -> Instance {
        init_tracing();
        let shutdown = CancellationToken::new();
        let token = shutdown.clone();
        let readiness = Readiness::new();
        let shared = readiness.clone();
        let task = tokio::spawn(async move {
            let telemetry = Telemetry::start(None).await.expect("no-op telemetry");
            let readiness = shared;
            let roles = BTreeSet::from([Role::Reader]);
            let result =
                run_with_hooks(config, roles, None, token, &telemetry, &readiness, hooks).await;
            telemetry.shutdown().await;
            result
        });
        Instance {
            task,
            shutdown,
            readiness,
        }
    }

    /// Waits until this instance leads `reader:e2e` and its source streams (ready, role
    /// `leader`): the reader lease is taken before the slot exists, so a change made earlier
    /// may never reach the slot.
    async fn wait_streaming(&self) {
        let deadline = Instant::now() + WAIT;
        loop {
            let streams = self.readiness.report().components.iter().any(|c| {
                c.name == "reader:e2e" && c.ready && c.role_state == Some(RoleState::Leader)
            });
            if streams {
                return;
            }
            assert!(Instant::now() < deadline, "reader:e2e never streamed");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// Aborts the instance's task: a crash of its tasks (no clean stop, no handback).
    fn kill(self) {
        self.task.abort();
    }

    async fn stop(self) {
        self.shutdown.cancel();
        tokio::time::timeout(WAIT, self.task)
            .await
            .expect("instance stops")
            .expect("instance task")
            .expect("instance returns Ok");
    }
}

/// The holder of `reader:e2e`, once someone holds it and `accept` agrees.
async fn reader_holder(sys: &str, within: Duration, accept: impl Fn(&str) -> bool) -> String {
    let deadline = Instant::now() + within;
    let mut conn = PgConnection::connect(sys).await.expect("connect sys");
    loop {
        let holder: Option<Option<String>> = sqlx::query_scalar(
            "SELECT holder::text FROM walle.leases WHERE name = 'reader:e2e' \
             AND expires_at > clock_timestamp()",
        )
        .fetch_optional(&mut conn)
        .await
        .unwrap_or(None);
        if let Some(Some(holder)) = holder
            && accept(&holder)
        {
            return holder;
        }
        assert!(Instant::now() < deadline, "reader:e2e not taken over");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Waits until `walle.members` lists `n` members of the `readers` scope.
async fn wait_readers(sys: &str, n: i64) {
    let deadline = Instant::now() + WAIT;
    let mut conn = PgConnection::connect(sys).await.expect("connect sys");
    loop {
        let count: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM walle.members WHERE scope = 'readers' \
             AND expires_at > clock_timestamp()",
        )
        .fetch_one(&mut conn)
        .await
        .unwrap_or(0);
        if count >= n {
            return;
        }
        assert!(Instant::now() < deadline, "{n} readers never joined");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// The inserted ids in the log, once all of `ids` are there.
async fn wait_logged(sys: &str, ids: std::ops::RangeInclusive<i64>) -> Vec<(u32, u64, Change)> {
    let deadline = Instant::now() + Duration::from_secs(60);
    let mut conn = PgConnection::connect(sys).await.expect("connect sys");
    loop {
        let entries = read_log_entries(&mut conn).await;
        let seen: BTreeSet<i64> = entries
            .iter()
            .filter(|(_, _, c)| c.op == Op::Insert)
            .map(|(_, _, c)| int_key(c))
            .collect();
        if ids.clone().all(|id| seen.contains(&id)) {
            return entries;
        }
        assert!(
            Instant::now() < deadline,
            "the log never held ids {ids:?}: {seen:?}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// One takeover while the leader's append is held at `hold`; the log must hold every source row
/// exactly once, in position order per partition.
async fn takeover_with_held_append(hold: Hold) {
    let f = Fixture::new().await;
    let config = Config::parse_with_env(&f.yaml, |_| None).expect("valid config");
    let control = Arc::new(HoldControl::default());
    let cut = Arc::new(AtomicBool::new(false));
    let layer_control = Arc::clone(&control);
    let layer_cut = Arc::clone(&cut);
    let a = Instance::start(
        config.clone(),
        RunHooks {
            log_layer: Some(LogLayer(Arc::new(move |_, inner| {
                Arc::new(HoldLog {
                    inner,
                    control: Arc::clone(&layer_control),
                })
            }))),
            lease_layer: Some(LeaseLayer(Arc::new(move |inner| {
                Arc::new(CutLeases {
                    inner,
                    cut: Arc::clone(&layer_cut),
                })
            }))),
            ..RunHooks::default()
        },
    );
    let leader = reader_holder(&f.sys, WAIT, |_| true).await;
    a.wait_streaming().await;
    let b = Instance::start(config, RunHooks::default());
    wait_readers(&f.sys, 2).await;
    // A streams: an insert reaches the log through it.
    insert(&f.src, 1..=1).await;
    wait_logged(&f.sys, 1..=1).await;

    control.arm(hold);
    insert(&f.src, 2..=11).await;
    control.wait_held().await;
    // A is cut off from the leases: its guard runs out and B takes the source over.
    cut.store(true, Ordering::SeqCst);
    let cut_at = Instant::now();
    let standby = reader_holder(&f.sys, FAILOVER_BOUND, |h| h != leader).await;
    eprintln!(
        "{hold:?}: {standby} took reader:e2e over {:?} after the leader was cut off",
        cut_at.elapsed()
    );
    insert(&f.src, 12..=21).await;
    wait_logged(&f.sys, 1..=21).await;

    // The held append now lands: fenced (before the store) or already committed (after).
    control.release();
    insert(&f.src, 22..=31).await;
    let entries = wait_logged(&f.sys, 1..=31).await;
    // Give a stale append time to land if it could.
    tokio::time::sleep(Duration::from_secs(2)).await;
    if hold == Hold::BeforeStore {
        // The held append reached the store after the standby fenced the old epoch.
        let outcome = control.outcome.lock().unwrap().clone();
        assert!(
            outcome
                .as_deref()
                .is_some_and(|o| o.starts_with("Err(Fenced {")),
            "the released append was not fenced: {outcome:?}"
        );
    }
    let mut conn = PgConnection::connect(&f.sys).await.expect("connect sys");
    let entries_after = read_log_entries(&mut conn).await;
    assert_eq!(entries.len(), entries_after.len(), "a late append landed");

    let mut count: BTreeMap<i64, usize> = BTreeMap::new();
    let mut last: HashMap<u32, (u64, u64)> = HashMap::new();
    for (partition, _, change) in &entries_after {
        *count.entry(int_key(change)).or_default() += 1;
        let position = change.position.as_postgres().expect("postgres position");
        if let Some(previous) = last.insert(*partition, position) {
            assert!(
                position > previous,
                "{hold:?}: partition {partition}: position {position:?} after {previous:?}"
            );
        }
    }
    assert_eq!(
        count,
        (1..=31).map(|id| (id, 1)).collect::<BTreeMap<_, _>>(),
        "{hold:?}: every source row exactly once"
    );
    a.kill();
    b.stop().await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn reader_takeover_with_append_in_flight_loses_and_duplicates_nothing() {
    let _heavy = heavy_slot();
    takeover_with_held_append(Hold::BeforeStore).await;
    takeover_with_held_append(Hold::AfterCommit).await;
}

/// A run future that is dropped (its task aborted) takes its coordinator with it: renewals stop,
/// so the lease expires and the other instance takes the source within about a `lease_ttl`.
#[tokio::test]
#[ignore = "needs Docker"]
async fn dropped_run_stops_renewing_and_the_standby_takes_over() {
    let _heavy = heavy_slot();
    let f = Fixture::new().await;
    let config = Config::parse_with_env(&f.yaml, |_| None).expect("valid config");
    let a = Instance::start(config.clone(), RunHooks::default());
    let leader = reader_holder(&f.sys, WAIT, |_| true).await;
    let b = Instance::start(config, RunHooks::default());
    wait_readers(&f.sys, 2).await;

    a.kill();
    let killed = Instant::now();
    let standby = reader_holder(&f.sys, TTL + RENEW * 3, |h| h != leader).await;
    eprintln!(
        "dropped run: {standby} took reader:e2e {:?} after the run was dropped",
        killed.elapsed()
    );
    // A may have died before it created the slot; then B creates it after taking the lease.
    b.wait_streaming().await;
    insert(&f.src, 1..=10).await;
    wait_logged(&f.sys, 1..=10).await;
    b.stop().await;
}
