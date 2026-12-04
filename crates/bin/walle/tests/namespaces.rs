//! Per-source log namespaces end to end (plan 12c): two Postgres sources, one webhook pipeline
//! each, through `walle::run` in `single` mode. Each source's reader appends to its namespace
//! and each pipeline's workers read their source's view; a log written before 0017 drains from
//! the shared range first, then continues in the namespaces.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use sqlx::{Connection, PgConnection};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use walle::cli::Role;
use walle::config::Config;
use walle::run::{LogLayer, RunError, RunHooks, run_with_hooks};
use walle_core::health::Readiness;
use walle_core::log::{
    ConsumerGroup, ConsumerLease, Floor, LogEntry, LogError, LogStore, Offset, OffsetRange,
    WriterLease,
};
use walle_core::{Change, Op, Origin, Position, Row, SourceId, Value, partition_for};
use walle_telemetry::Telemetry;
use walle_testkit::pg::PgContainer;
use wiremock::matchers::method;
use wiremock::{Mock, MockServer, Request, Respond, ResponseTemplate};

mod common;
use common::*;

/// `log.partitions` of every config here.
const PARTITIONS: u32 = 4;
const DDL: &str = "create table items(id int primary key, v int not null); \
                   create publication ns_pub for table items;";

/// What one pipeline's receiver accepted, in arrival order: each change with its log offset.
#[derive(Default)]
struct Deliveries(Mutex<Vec<(Change, u64)>>);

impl Deliveries {
    fn snapshot(&self) -> Vec<(Change, u64)> {
        self.0.lock().unwrap().clone()
    }

    /// First delivery of each change (by idempotency key), in arrival order.
    fn distinct(&self) -> Vec<(Change, u64)> {
        let mut seen = HashSet::new();
        self.snapshot()
            .into_iter()
            .filter(|(c, _)| seen.insert(c.idempotency_key()))
            .collect()
    }
}

/// A receiver recording into its [`Deliveries`].
struct Receiver(Arc<Deliveries>);

impl Respond for Receiver {
    fn respond(&self, request: &Request) -> ResponseTemplate {
        let body: Body = match serde_json::from_slice(&request.body) {
            Ok(body) => body,
            Err(e) => return ResponseTemplate::new(400).set_body_string(e.to_string()),
        };
        let mut decoded = Vec::new();
        for element in body.changes {
            let Some(offset) = element.offset else {
                return ResponseTemplate::new(400).set_body_string("no offset");
            };
            match decode_element(element) {
                Ok(d) => decoded.push((d.change, offset)),
                Err(e) => return ResponseTemplate::new(400).set_body_string(e),
            }
        }
        self.0.0.lock().unwrap().extend(decoded);
        ResponseTemplate::new(200)
    }
}

/// A Postgres container with source DBs `srca` and `srcb` and the system DB, and a config with
/// sources `a`, `b` and pipelines `pa`, `pb` delivering to their own receivers.
struct Harness {
    _pg: PgContainer,
    src_a: String,
    src_b: String,
    sys: String,
    config: Config,
    a: Arc<Deliveries>,
    b: Arc<Deliveries>,
    _servers: Vec<MockServer>,
}

impl Harness {
    async fn new() -> Harness {
        let pg = PgContainer::start().await;
        for db in ["srca", "srcb", "sys"] {
            pg.create_db(db).await;
        }
        let (src_a, src_b) = (pg.url("srca"), pg.url("srcb"));
        exec(&src_a, DDL).await;
        exec(&src_b, DDL).await;
        let (a, b) = (
            Arc::new(Deliveries::default()),
            Arc::new(Deliveries::default()),
        );
        let (server_a, server_b) = (MockServer::start().await, MockServer::start().await);
        Mock::given(method("POST"))
            .respond_with(Receiver(Arc::clone(&a)))
            .mount(&server_a)
            .await;
        Mock::given(method("POST"))
            .respond_with(Receiver(Arc::clone(&b)))
            .mount(&server_b)
            .await;
        let yaml = format!(
            r#"
system_db: "{sys}"
log: {{ partitions: {PARTITIONS} }}
sources:
  - {{ id: a, kind: postgres, connection: "{src_a}", publication: ns_pub }}
  - {{ id: b, kind: postgres, connection: "{src_b}", publication: ns_pub }}
pipelines:
  - {{ id: pa, source: a, sink: {{ kind: webhook, config: {{ url: "{url_a}/hook" }} }} }}
  - {{ id: pb, source: b, sink: {{ kind: webhook, config: {{ url: "{url_b}/hook" }} }} }}
"#,
            sys = pg.url("sys"),
            url_a = server_a.uri(),
            url_b = server_b.uri(),
        );
        let config = Config::parse_with_env(&yaml, |_| None).expect("valid config");
        Harness {
            sys: pg.url("sys"),
            _pg: pg,
            src_a,
            src_b,
            config,
            a,
            b,
            _servers: vec![server_a, server_b],
        }
    }

    /// `run` with reader and worker roles and `hooks`, once both slots stream.
    async fn start(&self, hooks: RunHooks) -> Running {
        init_tracing();
        let telemetry = Telemetry::start(None).await.expect("no-op telemetry");
        let (config, shutdown) = (self.config.clone(), CancellationToken::new());
        let token = shutdown.clone();
        let task = tokio::spawn(async move {
            let roles = BTreeSet::from([Role::Reader, Role::Worker]);
            let readiness = Readiness::new();
            let result =
                run_with_hooks(config, roles, None, token, &telemetry, &readiness, hooks).await;
            telemetry.shutdown().await;
            result
        });
        let running = Running { task, shutdown };
        for src in [&self.src_a, &self.src_b] {
            wait_for_active_slot(src, &running).await;
        }
        running
    }
}

struct Running {
    task: JoinHandle<Result<(), RunError>>,
    shutdown: CancellationToken,
}

impl Running {
    /// Poll `done` until it holds, failing on the deadline or if `run` exits.
    async fn wait(&mut self, what: &str, mut done: impl FnMut() -> bool) {
        let deadline = Instant::now() + WAIT;
        while !done() {
            if self.task.is_finished() {
                let result = (&mut self.task).await;
                panic!("run exited while waiting for {what}: {result:?}");
            }
            assert!(Instant::now() < deadline, "timed out waiting for {what}");
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    async fn stop(self) {
        self.shutdown.cancel();
        tokio::time::timeout(WAIT, self.task)
            .await
            .expect("run stops after shutdown")
            .expect("run task")
            .expect("run returns Ok after shutdown");
    }
}

/// Wait until a replication slot of the source DB at `src` is streaming.
async fn wait_for_active_slot(src: &str, running: &Running) {
    let deadline = Instant::now() + WAIT;
    let mut conn = PgConnection::connect(src).await.expect("connect");
    loop {
        let active: i64 = sqlx::query_scalar(
            "select count(*) from pg_replication_slots \
             where database = current_database() and active",
        )
        .fetch_one(&mut conn)
        .await
        .expect("query slots");
        if active > 0 {
            return;
        }
        assert!(!running.task.is_finished(), "run exited before streaming");
        assert!(Instant::now() < deadline, "no active replication slot");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// A source's view, counting the entries its reads return and those of another source.
struct Foreign {
    inner: Arc<dyn LogStore>,
    namespace: SourceId,
    read: Arc<AtomicU64>,
    foreign: Arc<AtomicU64>,
}

#[async_trait]
impl LogStore for Foreign {
    fn partitions(&self) -> u32 {
        self.inner.partitions()
    }

    async fn shared_end(&self, partition: u32) -> Result<Offset, LogError> {
        self.inner.shared_end(partition).await
    }

    async fn append(
        &self,
        lease: &WriterLease,
        partition: u32,
        batch: Vec<Change>,
    ) -> Result<OffsetRange, LogError> {
        self.inner.append(lease, partition, batch).await
    }

    async fn read(
        &self,
        partition: u32,
        from: Offset,
        max: usize,
    ) -> Result<Vec<LogEntry>, LogError> {
        let entries = self.inner.read(partition, from, max).await?;
        let foreign = entries
            .iter()
            .filter(|e| e.change.source_id != self.namespace)
            .count();
        self.read.fetch_add(entries.len() as u64, Ordering::SeqCst);
        self.foreign.fetch_add(foreign as u64, Ordering::SeqCst);
        Ok(entries)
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

    async fn floor(
        &self,
        group: &ConsumerGroup,
        partition: u32,
    ) -> Result<Option<Floor>, LogError> {
        self.inner.floor(group, partition).await
    }
}

/// The source ids of `deliveries`.
fn sources_of(deliveries: &[(Change, u64)]) -> BTreeSet<String> {
    deliveries
        .iter()
        .map(|(c, _)| c.source_id.0.clone())
        .collect()
}

/// Per key, the log offsets of `deliveries` strictly increase in arrival order.
fn assert_offsets_increase_per_key(deliveries: &[(Change, u64)]) {
    let mut last: HashMap<_, u64> = HashMap::new();
    for (change, offset) in deliveries {
        if let Some(previous) = last.insert(change.group_key(), *offset) {
            assert!(
                *offset > previous,
                "key {:?}: offset {offset} delivered after {previous}",
                change.key
            );
        }
    }
}

/// On a fresh install each pipeline's workers read only their source's entries, through their
/// source's view (the log layer wraps each view).
#[tokio::test]
#[ignore = "needs Docker"]
async fn pipeline_never_reads_foreign_entries() {
    let h = Harness::new().await;
    let (read, foreign) = (Arc::new(AtomicU64::new(0)), Arc::new(AtomicU64::new(0)));
    let wrapped = Arc::new(Mutex::new(Vec::new()));
    let layer = {
        let (read, foreign, wrapped) = (read.clone(), foreign.clone(), wrapped.clone());
        LogLayer(Arc::new(move |source: &SourceId, inner| {
            wrapped.lock().unwrap().push(source.0.clone());
            Arc::new(Foreign {
                inner,
                namespace: source.clone(),
                read: read.clone(),
                foreign: foreign.clone(),
            }) as Arc<dyn LogStore>
        }))
    };
    let mut running = h
        .start(RunHooks {
            log_layer: Some(layer),
            ..RunHooks::default()
        })
        .await;
    assert_eq!(
        *wrapped.lock().unwrap(),
        vec!["a", "b"],
        "one view per source"
    );
    for src in [&h.src_a, &h.src_b] {
        exec(
            src,
            "insert into items select g, 0 from generate_series(1, 1000) g",
        )
        .await;
    }
    let (a, b) = (h.a.clone(), h.b.clone());
    running
        .wait("1,000 changes on each pipeline", || {
            a.distinct().len() >= 1_000 && b.distinct().len() >= 1_000
        })
        .await;
    running.stop().await;

    assert_eq!(foreign.load(Ordering::SeqCst), 0, "foreign entries read");
    assert!(
        read.load(Ordering::SeqCst) >= 2_000,
        "the workers read through the views"
    );
    for (deliveries, source) in [(h.a.snapshot(), "a"), (h.b.snapshot(), "b")] {
        assert_eq!(sources_of(&deliveries), BTreeSet::from([source.to_owned()]));
        let changes: Vec<Change> = deliveries.iter().map(|(c, _)| c.clone()).collect();
        assert_eq!(distinct(&changes).len(), 1_000);
        assert_eq!(ids_seen(&changes), (1..=1_000).collect::<HashSet<i64>>());
    }
}

/// A fresh install in `single` mode: the shared range and one namespace per source, no lease
/// rows, deliveries as before.
#[tokio::test]
#[ignore = "needs Docker"]
async fn single_mode_fresh_install_has_three_namespaces() {
    let h = Harness::new().await;
    let mut running = h.start(RunHooks::default()).await;
    for src in [&h.src_a, &h.src_b] {
        exec(
            src,
            "insert into items select g, 0 from generate_series(1, 10) g",
        )
        .await;
        exec(src, "update items set v = 1").await;
    }
    let (a, b) = (h.a.clone(), h.b.clone());
    running
        .wait("20 changes on each pipeline", || {
            a.distinct().len() >= 20 && b.distinct().len() >= 20
        })
        .await;

    let mut sys = PgConnection::connect(&h.sys).await.expect("connect sys");
    let namespaces: Vec<(String, i32, i32, i32)> = sqlx::query_as(
        "select namespace, slot, base, partitions from walle.log_namespaces order by slot",
    )
    .fetch_all(&mut sys)
    .await
    .expect("namespaces");
    let p = i32::try_from(PARTITIONS).unwrap();
    assert_eq!(
        namespaces,
        vec![
            (String::new(), 0, 0, p),
            ("a".into(), 1, p, p),
            ("b".into(), 2, 2 * p, p),
        ]
    );
    let leases: i64 = sqlx::query_scalar("select count(*) from walle.leases")
        .fetch_one(&mut sys)
        .await
        .expect("leases");
    let members: i64 = sqlx::query_scalar("select count(*) from walle.members")
        .fetch_one(&mut sys)
        .await
        .expect("members");
    assert_eq!((leases, members), (0, 0), "single mode leases nothing");
    // Every consumer row records its pipeline's source.
    let groups: Vec<(String, Option<String>)> =
        sqlx::query_as("select distinct grp, namespace from walle.consumer_offsets order by grp")
            .fetch_all(&mut sys)
            .await
            .expect("consumer rows");
    assert_eq!(
        groups,
        vec![
            ("pa".into(), Some("a".into())),
            ("pb".into(), Some("b".into()))
        ]
    );
    running.stop().await;

    for (deliveries, source) in [(h.a.snapshot(), "a"), (h.b.snapshot(), "b")] {
        assert_eq!(sources_of(&deliveries), BTreeSet::from([source.to_owned()]));
        let changes: Vec<Change> = deliveries.iter().map(|(c, _)| c.clone()).collect();
        assert_eq!(distinct(&changes).len(), 20, "{source}: each change once");
        assert_per_key_order(&changes);
    }
}

/// Seeded changes per source: 50 keys, 10 versions each (500 changes).
const SEEDED_KEYS: i64 = 50;
const SEEDED_VERSIONS: i64 = 10;

/// A seeded change of `source`: key `key` at version `v`, at lsn `lsn` (below any real slot's
/// start, so the live reader's replay dedupe keeps its own changes). Schema version 0: the
/// workers deliver it with positional column names.
fn seeded(source: &str, lsn: u64, key: i64, v: i64) -> Change {
    Change {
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

/// The appends of a pre-0017 log: each source's reader wrote 500 changes, interleaved, one
/// batch per change, each in its key's partition.
fn shared_appends() -> Vec<(String, u32, Vec<Change>)> {
    let mut appends = Vec::new();
    let mut lsn = 0;
    for v in 0..SEEDED_VERSIONS {
        for key in 1..=SEEDED_KEYS {
            lsn += 1;
            for source in ["a", "b"] {
                let change = seeded(source, lsn, key, v);
                let partition = partition_for(&change.group_key(), PARTITIONS);
                appends.push((format!("reader:{source}"), partition, vec![change]));
            }
        }
    }
    appends
}

/// The frozen shared ends `E_i`, by partition.
async fn shared_ends(sys: &str) -> BTreeMap<u32, u64> {
    let mut conn = PgConnection::connect(sys).await.expect("connect sys");
    let rows: Vec<(i32, i64)> =
        sqlx::query_as("select partition, end_offset from walle.log_legacy order by partition")
            .fetch_all(&mut conn)
            .await
            .expect("log_legacy");
    rows.into_iter()
        .map(|(p, e)| (u32::try_from(p).unwrap(), u64::try_from(e).unwrap()))
        .collect()
}

/// A log written before 0017 (the shared range, both sources interleaved), then walle starts
/// (`auto` applies 0017): each pipeline delivers its source's 500 seeded changes from the
/// shared range, then its live ones from the namespace, per key in order, offsets increasing
/// per key across `E_i`.
#[tokio::test]
#[ignore = "needs Docker"]
async fn seeded_shared_range_drains_then_switches() {
    let h = Harness::new().await;
    walle_log_sql::testing::seed_shared_range(&h.sys, PARTITIONS, &shared_appends())
        .await
        .expect("seed the shared range");
    let mut running = h.start(RunHooks::default()).await;
    let ends = shared_ends(&h.sys).await;
    assert_eq!(ends.values().sum::<u64>(), 1_000, "the frozen shared range");

    let seeded_count = usize::try_from(SEEDED_KEYS * SEEDED_VERSIONS).unwrap();
    let (a, b) = (h.a.clone(), h.b.clone());
    running
        .wait("the seeded changes", || {
            a.distinct().len() >= seeded_count && b.distinct().len() >= seeded_count
        })
        .await;
    // Live changes of the same keys.
    let live = format!(
        "insert into items select g, 100 from generate_series(1, {SEEDED_KEYS}) g; \
         update items set v = 101;"
    );
    for src in [&h.src_a, &h.src_b] {
        exec(src, &live).await;
    }
    let total = seeded_count + 2 * usize::try_from(SEEDED_KEYS).unwrap();
    running
        .wait("the live changes", || {
            a.distinct().len() >= total && b.distinct().len() >= total
        })
        .await;
    // A moment for any duplicate to arrive.
    tokio::time::sleep(Duration::from_secs(1)).await;
    running.stop().await;

    let seeded_lsns = u64::try_from(SEEDED_KEYS * SEEDED_VERSIONS).unwrap();
    for (receiver, source) in [(&h.a, "a"), (&h.b, "b")] {
        let deliveries = receiver.snapshot();
        assert_eq!(sources_of(&deliveries), BTreeSet::from([source.to_owned()]));
        let first = receiver.distinct();
        assert_eq!(first.len(), total, "{source}: every change, none foreign");
        assert_eq!(deliveries.len(), total, "{source}: each change once");
        for (change, offset) in &first {
            let lsn = change.position.as_postgres().unwrap().0;
            let partition = partition_for(&change.group_key(), PARTITIONS);
            let end = ends[&partition];
            if lsn <= seeded_lsns {
                assert!(
                    *offset < end,
                    "{source}: seeded {lsn} at {offset} past E = {end}"
                );
            } else {
                assert!(
                    *offset >= end,
                    "{source}: live {lsn} at {offset} below E = {end}"
                );
            }
        }
        let seeded_delivered = first
            .iter()
            .filter(|(c, _)| c.position.as_postgres().unwrap().0 <= seeded_lsns)
            .count();
        assert_eq!(
            seeded_delivered, seeded_count,
            "{source}: the seeded changes"
        );
        let changes: Vec<Change> = first.iter().map(|(c, _)| c.clone()).collect();
        assert_per_key_order(&changes);
        assert_offsets_increase_per_key(&first);
    }
}
