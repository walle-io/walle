//! End to end through `walle::run::run`: a Postgres publication streams through the reader, the
//! log and a worker into a webhook receiver.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde::Deserialize;
use serde_json::json;
use sqlx::{AssertSqlSafe, Connection, PgConnection};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use walle::cli::Role;
use walle::config::Config;
use walle::dlq::{DlqAction, DlqCommand, connect_and_run_dlq};
use walle::run::{RunError, run};
use walle_core::parking::{Parked, ParkedFilter, ParkedStatus, ParkingStore, Tombstone};
use walle_core::{Change, Op, Row, Value};
use walle_log_sql::PgParking;
use walle_testkit::pg::PgContainer;
use wiremock::matchers::method;
use wiremock::{Mock, MockServer, Request, Respond, ResponseTemplate};

/// Upper bound for any single wait in these tests.
const WAIT: Duration = Duration::from_secs(30);
const SOURCE_DB: &str = "src";

#[derive(Deserialize)]
struct Body {
    changes: Vec<serde_json::Map<String, serde_json::Value>>,
}

/// A webhook body element: the change's fields plus its hex `idempotency_key`, which must match
/// the key computed from the change.
fn decode_element(
    mut element: serde_json::Map<String, serde_json::Value>,
) -> Result<Change, String> {
    let key = element
        .remove("idempotency_key")
        .ok_or("element without idempotency_key")?;
    let change: Change = serde_json::from_value(element.into()).map_err(|e| e.to_string())?;
    let expected: String = change
        .idempotency_key()
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect();
    if key != expected.as_str() {
        return Err(format!("idempotency_key {key} != {expected}"));
    }
    Ok(change)
}

/// What the receiver has seen, in arrival order.
#[derive(Default)]
struct Received {
    /// Changes of accepted batches.
    changes: Mutex<Vec<Change>>,
    /// Changes of every decodable batch, accepted or rejected by the [`Verdict`].
    attempted: Mutex<Vec<Change>>,
    /// Requests answered with 503 because of the simulated outage.
    rejected: AtomicUsize,
    /// When the first request arrived (the outage window starts there).
    first_request: Mutex<Option<Instant>>,
}

impl Received {
    fn snapshot(&self) -> Vec<Change> {
        self.changes.lock().unwrap().clone()
    }

    fn attempted(&self) -> Vec<Change> {
        self.attempted.lock().unwrap().clone()
    }
}

/// How the receiver answers a decoded batch: `None` accepts it, `Some(status)` rejects the whole
/// batch with that status.
type Verdict = Arc<dyn Fn(&[Change]) -> Option<u16> + Send + Sync>;

/// A verdict rejecting, with `status`, every batch holding a change of int key `key` while
/// `failing` is set.
fn reject_key(key: i64, status: u16, failing: &Arc<AtomicBool>) -> Verdict {
    let failing = Arc::clone(failing);
    Arc::new(move |changes| {
        (failing.load(Ordering::SeqCst) && changes.iter().any(|c| int_key(c) == key))
            .then_some(status)
    })
}

/// Records every accepted batch; during the outage window answers 503 without recording, and
/// rejects the batches its verdict refuses (recording them as attempted only).
struct Recorder {
    received: Arc<Received>,
    outage: Option<Duration>,
    verdict: Option<Verdict>,
}

impl Respond for Recorder {
    fn respond(&self, request: &Request) -> ResponseTemplate {
        if let Some(outage) = self.outage {
            let first = *self
                .received
                .first_request
                .lock()
                .unwrap()
                .get_or_insert_with(Instant::now);
            if first.elapsed() < outage {
                self.received.rejected.fetch_add(1, Ordering::SeqCst);
                return ResponseTemplate::new(503);
            }
        }
        let decoded: Result<Vec<Change>, String> = serde_json::from_slice::<Body>(&request.body)
            .map_err(|e| e.to_string())
            .and_then(|body| body.changes.into_iter().map(decode_element).collect());
        match decoded {
            Ok(changes) => {
                self.received
                    .attempted
                    .lock()
                    .unwrap()
                    .extend(changes.iter().cloned());
                if let Some(status) = self.verdict.as_ref().and_then(|v| v(&changes)) {
                    return ResponseTemplate::new(status);
                }
                self.received.changes.lock().unwrap().extend(changes);
                ResponseTemplate::new(200)
            }
            // A 4xx is fatal to the sink: the worker parks the change as dead, so the test never
            // sees it and fails waiting for it.
            Err(e) => ResponseTemplate::new(400).set_body_string(format!("undecodable body: {e}")),
        }
    }
}

/// Pipeline id in every harness config.
const PIPELINE: &str = "hook";

/// Receiver behaviour and pipeline settings of a [`Harness`].
#[derive(Default)]
struct Setup {
    /// Answer 503 to everything for this long after the first request.
    outage: Option<Duration>,
    verdict: Option<Verdict>,
    /// `sink.delivery`; omitted when `None`.
    delivery: Option<&'static str>,
    /// The pipeline's `on_failure` value (a YAML flow mapping); omitted when `None`.
    on_failure: Option<&'static str>,
}

/// Fast retries, so parked changes are redelivered within a test's time budget.
const FAST_RETRY: &str = "{ retry: { initial: 10ms, max: 200ms } }";

/// A Postgres container (source DB and system DB), a receiver and a config wiring them.
struct Harness {
    _pg: PgContainer,
    src: String,
    sys: String,
    config: Config,
    received: Arc<Received>,
    _server: MockServer,
}

impl Harness {
    /// `ddl` runs in the source DB and must create publication `e2e_pub`.
    async fn new(ddl: &str, outage: Option<Duration>) -> Harness {
        Harness::with(
            ddl,
            Setup {
                outage,
                ..Setup::default()
            },
        )
        .await
    }

    async fn with(ddl: &str, setup: Setup) -> Harness {
        let pg = PgContainer::start().await;
        pg.create_db(SOURCE_DB).await;
        pg.create_db("sys").await;
        let src = pg.url(SOURCE_DB);
        exec(&src, ddl).await;

        let server = MockServer::start().await;
        let received = Arc::new(Received::default());
        Mock::given(method("POST"))
            .respond_with(Recorder {
                received: Arc::clone(&received),
                outage: setup.outage,
                verdict: setup.verdict,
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
  - id: {PIPELINE}
    source: e2e
    sink: {{ kind: webhook,{delivery} config: {{ url: "{url}/hook" }} }}
{on_failure}
"#,
            sys = pg.url("sys"),
            url = server.uri(),
            delivery = setup
                .delivery
                .map(|d| format!(" delivery: {d},"))
                .unwrap_or_default(),
            on_failure = setup
                .on_failure
                .map(|f| format!("    on_failure: {f}"))
                .unwrap_or_default(),
        );
        let config = Config::parse_with_env(&yaml, |_| None).expect("valid config");
        Harness {
            sys: pg.url("sys"),
            _pg: pg,
            src,
            config,
            received,
            _server: server,
        }
    }

    /// Start `run` and wait until the replication slot is streaming, so later writes are
    /// captured.
    async fn start(&self) -> Running {
        let running = Running::start(self.config.clone());
        self.wait_for_active_slot(&running).await;
        running
    }

    async fn wait_for_active_slot(&self, running: &Running) {
        let deadline = Instant::now() + WAIT;
        let mut conn = PgConnection::connect(&self.src).await.expect("connect");
        loop {
            let active: i64 = sqlx::query_scalar(
                "select count(*) from pg_replication_slots where database = 'src' and active",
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

    /// Wait until no replication slot of the source DB is in use.
    async fn wait_for_inactive_slot(&self) {
        let deadline = Instant::now() + WAIT;
        let mut conn = PgConnection::connect(&self.src).await.expect("connect");
        loop {
            let active: i64 = sqlx::query_scalar(
                "select count(*) from pg_replication_slots where database = 'src' and active",
            )
            .fetch_one(&mut conn)
            .await
            .expect("query slots");
            if active == 0 {
                return;
            }
            assert!(Instant::now() < deadline, "replication slot still active");
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    /// Poll the receiver until `done` holds for what it has seen (in arrival order).
    async fn wait_until(
        &self,
        running: &mut Running,
        what: &str,
        done: impl Fn(&[Change]) -> bool,
    ) {
        let deadline = Instant::now() + WAIT;
        loop {
            let changes = self.received.snapshot();
            if done(&changes) {
                return;
            }
            if running.task.is_finished() {
                let result = (&mut running.task).await;
                panic!("run exited while waiting for {what}: {result:?}");
            }
            assert!(
                Instant::now() < deadline,
                "timed out waiting for {what}; received {} changes ({} distinct)",
                changes.len(),
                distinct(&changes).len()
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
}

impl Harness {
    /// The pipeline's parking store in the system DB, as `walle dlq` opens it.
    async fn parking(&self) -> PgParking {
        PgParking::connect(&self.sys)
            .await
            .expect("connect parking store")
    }

    /// Run `walle dlq <action> --pipeline hook` against the system DB; returns its output.
    async fn dlq(&self, action: DlqAction) -> String {
        let cmd = DlqCommand {
            pipeline: PIPELINE.into(),
            action,
        };
        let mut out = Vec::new();
        connect_and_run_dlq(&self.config, cmd, &mut out)
            .await
            .expect("walle dlq");
        String::from_utf8(out).expect("utf-8 output")
    }
}

/// Every parked entry of the pipeline, in id order.
async fn parked(store: &PgParking) -> Vec<Parked> {
    let filter = ParkedFilter {
        status: None,
        partition: None,
        limit: usize::MAX,
    };
    store.list(PIPELINE, filter).await.expect("list parked")
}

/// Every tombstone of the pipeline, oldest first.
async fn tombstones(store: &PgParking) -> Vec<Tombstone> {
    let mut stones = store
        .tombstones(PIPELINE, 10_000)
        .await
        .expect("list tombstones");
    stones.reverse();
    stones
}

/// Poll `probe` until it returns `Some`, failing on the deadline or if `run` exits.
async fn poll<T>(
    running: &mut Running,
    what: &str,
    mut probe: impl AsyncFnMut() -> Option<T>,
) -> T {
    let deadline = Instant::now() + WAIT;
    loop {
        if let Some(value) = probe().await {
            return value;
        }
        if running.task.is_finished() {
            let result = (&mut running.task).await;
            panic!("run exited while waiting for {what}: {result:?}");
        }
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// The `v` column of a change on `items(id, v)` (`None` for a delete).
fn int_value(change: &Change) -> Option<i64> {
    match change.after.as_ref()?.0.as_slice() {
        [_, Value::Int(v)] => Some(*v),
        other => panic!("unexpected row {other:?}"),
    }
}

/// An in-process `run` with reader and worker roles.
struct Running {
    task: JoinHandle<Result<(), RunError>>,
    shutdown: CancellationToken,
}

impl Running {
    fn start(config: Config) -> Running {
        init_tracing();
        let shutdown = CancellationToken::new();
        let roles = BTreeSet::from([Role::Reader, Role::Worker]);
        let task = tokio::spawn(run(config, roles, shutdown.clone()));
        Running { task, shutdown }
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

/// Logs from `run` when `WALLE_LOG` is set (tracing EnvFilter syntax), e.g. `WALLE_LOG=debug`.
fn init_tracing() {
    if let Ok(filter) = std::env::var("WALLE_LOG") {
        let _ = tracing_subscriber::fmt()
            .with_env_filter(tracing_subscriber::EnvFilter::new(filter))
            .with_test_writer()
            .try_init();
    }
}

async fn exec(url: &str, sql: &str) {
    let mut conn = PgConnection::connect(url).await.expect("connect");
    sqlx::raw_sql(AssertSqlSafe(sql.to_owned()))
        .execute(&mut conn)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
}

/// First delivery of each change (by idempotency key), in arrival order.
fn distinct(changes: &[Change]) -> Vec<&Change> {
    let mut seen = HashSet::new();
    changes
        .iter()
        .filter(|c| seen.insert(c.idempotency_key()))
        .collect()
}

/// Per group key, positions strictly increase in arrival order once duplicates are dropped.
fn assert_per_key_order(changes: &[Change]) {
    let mut last: HashMap<_, (u64, u64)> = HashMap::new();
    for change in distinct(changes) {
        let position = change.position.as_postgres().expect("postgres position");
        if let Some(previous) = last.insert(change.group_key(), position) {
            assert!(
                position > previous,
                "key {:?}: position {position:?} delivered after {previous:?}",
                change.key
            );
        }
    }
}

/// The integer primary key of a change on a single-int-key table.
fn int_key(change: &Change) -> i64 {
    match change.key.0.as_slice() {
        [Value::Int(id)] => *id,
        other => panic!("unexpected key {other:?}"),
    }
}

fn ids_seen(changes: &[Change]) -> HashSet<i64> {
    changes.iter().map(int_key).collect()
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn e2e_insert_update_delete_in_order() {
    const KEYS: i64 = 50;
    const ROUNDS: i64 = 20;
    let h = Harness::new(
        "create table items(id int primary key, v int not null); \
         create publication e2e_pub for table items;",
        None,
    )
    .await;
    let mut running = h.start().await;

    // Each round inserts all 50 keys, updates them and deletes them: 1,000 inserts in all.
    for round in 0..ROUNDS {
        exec(
            &h.src,
            &format!(
                "insert into items select g, {round} from generate_series(1, {KEYS}) g; \
                 update items set v = v + 1000; \
                 delete from items;"
            ),
        )
        .await;
    }
    let total = usize::try_from(KEYS * ROUNDS * 3).unwrap();
    h.wait_until(&mut running, "every change", |c| distinct(c).len() >= total)
        .await;
    running.stop().await;

    let changes = h.received.snapshot();
    let distinct = distinct(&changes);
    assert_eq!(distinct.len(), total, "unexpected extra changes");
    assert_per_key_order(&changes);

    let mut per_key: HashMap<i64, Vec<(Op, Option<Row>)>> = HashMap::new();
    for change in &distinct {
        assert_eq!(
            (change.namespace.as_str(), change.table.as_str()),
            ("public", "items")
        );
        per_key
            .entry(int_key(change))
            .or_default()
            .push((change.op, change.after.clone()));
    }
    assert_eq!(per_key.len(), usize::try_from(KEYS).unwrap());
    for (id, history) in per_key {
        let expected: Vec<(Op, Option<Row>)> = (0..ROUNDS)
            .flat_map(|round| {
                let row = |v| Some(Row(vec![Value::Int(id), Value::Int(v)]));
                [
                    (Op::Insert, row(round)),
                    (Op::Update, row(round + 1000)),
                    (Op::Delete, None),
                ]
            })
            .collect();
        assert_eq!(history, expected, "history of key {id}");
    }
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn e2e_hard_kill_restart_loses_nothing_and_keeps_order() {
    const KEYS: i64 = 200;
    const ROUNDS: i64 = 15;
    let h = Harness::new(
        "create table events(id int primary key, v int not null); \
         create publication e2e_pub for table events;",
        None,
    )
    .await;
    let mut running = h.start().await;

    // Every key: an insert, then one update per round, each round its own transaction. Rounds
    // 1-4 before the kill, 5-9 while it happens, 10-15 after the restart.
    exec(
        &h.src,
        &format!("insert into events select g, 0 from generate_series(1, {KEYS}) g"),
    )
    .await;
    for _ in 1..=4 {
        exec(&h.src, "update events set v = v + 1").await;
    }
    h.wait_until(&mut running, "the first deliveries", |c| !c.is_empty())
        .await;
    let src = h.src.clone();
    let writer = tokio::spawn(async move {
        for _ in 5..=9 {
            exec(&src, "update events set v = v + 1").await;
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    });

    // Hard kill: drop `run` mid-flight, without shutdown or drain.
    let delivered_at_kill = distinct(&h.received.snapshot()).len();
    running.task.abort();
    let killed = (&mut running.task).await;
    assert!(
        killed.as_ref().is_err_and(|e| e.is_cancelled()),
        "{killed:?}"
    );
    let total = usize::try_from(KEYS * (ROUNDS + 1)).unwrap();
    assert!(
        delivered_at_kill < total,
        "everything was delivered before the kill"
    );
    writer.await.expect("writer");

    // The killed reader's walsender lingers until Postgres notices the closed connection.
    h.wait_for_inactive_slot().await;
    // The next run's reader and worker epochs come from the clock and must be greater.
    tokio::time::sleep(Duration::from_millis(5)).await;
    let mut running = h.start().await;
    for _ in 10..=ROUNDS {
        exec(&h.src, "update events set v = v + 1").await;
    }
    h.wait_until(&mut running, "every change", |c| distinct(c).len() >= total)
        .await;
    running.stop().await;

    let changes = h.received.snapshot();
    assert_eq!(distinct(&changes).len(), total, "unexpected extra changes");
    assert_per_key_order(&changes);
    assert_histories(&changes, KEYS, ROUNDS);
}

/// Every key of `1..=keys` was inserted with `v = 0` and then updated `rounds` times by
/// `v = v + 1`: after dropping duplicates, its deliveries are exactly that, in that order.
fn assert_histories(changes: &[Change], keys: i64, rounds: i64) {
    let mut per_key: HashMap<i64, Vec<(Op, Option<Row>)>> = HashMap::new();
    for change in distinct(changes) {
        per_key
            .entry(int_key(change))
            .or_default()
            .push((change.op, change.after.clone()));
    }
    assert_eq!(per_key.len(), usize::try_from(keys).unwrap());
    for (id, history) in per_key {
        let row = |v| Some(Row(vec![Value::Int(id), Value::Int(v)]));
        let expected: Vec<(Op, Option<Row>)> = std::iter::once((Op::Insert, row(0)))
            .chain((1..=rounds).map(|v| (Op::Update, row(v))))
            .collect();
        assert_eq!(history, expected, "history of key {id}");
    }
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn e2e_postgres_edge_values() {
    let h = Harness::new(
        "create table edge(id int primary key, n numeric, tstz timestamptz, ts timestamp, \
           d date, t time, ttz timetz, b bytea, ia int[], j jsonb); \
         create publication e2e_pub for table edge;",
        None,
    )
    .await;
    let mut running = h.start().await;
    exec(
        &h.src,
        r#"insert into edge values
             (1, 'NaN', 'infinity', '-infinity', 'infinity', '00:00:00', '12:00:00-05',
              '\x00ff', '{1,NULL,3}', '{"a": [1, null], "b": "x"}'),
             (2, 'Infinity', '-infinity', 'infinity', '-infinity', '24:00:00', '00:30:00+05:30',
              '\x', '{}', 'null'),
             (3, '-Infinity', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL),
             (4, '12345678901234567890.123456789', '2024-01-02 03:04:05.123456+00',
              '2024-01-02 03:04:05.123456', '2024-01-02', '23:59:59.999999', '03:04:05.5-03:30',
              '\xdeadbeef', '{-2147483648,2147483647}', '[1.5, "s", true]');"#,
    )
    .await;
    h.wait_until(&mut running, "4 rows", |c| distinct(c).len() >= 4)
        .await;
    running.stop().await;

    const DAY_MICROS: i64 = 86_400_000_000;
    const HOUR_MICROS: i64 = 3_600_000_000;
    // 2024-01-02 is day 19,724 since the Unix epoch.
    let ts_2024 = 19_724 * DAY_MICROS + (3 * 3600 + 4 * 60 + 5) * 1_000_000 + 123_456;
    let bytes = |b: &'static [u8]| Value::Bytes(b.into());
    let ints = |v: &[i64]| Value::Array(v.iter().map(|i| Value::Int(*i)).collect());
    let expected: HashMap<i64, Vec<Value>> = HashMap::from([
        (
            1,
            vec![
                Value::Decimal("NaN".into()),
                Value::TimestampTz(i64::MAX),
                Value::Timestamp(i64::MIN),
                Value::Date(i32::MAX),
                Value::Time(0),
                Value::TimeTz {
                    micros: 12 * HOUR_MICROS,
                    offset_secs: -5 * 3600,
                },
                bytes(b"\x00\xff"),
                Value::Array(vec![Value::Int(1), Value::Null, Value::Int(3)]),
                Value::Json(json!({"a": [1, null], "b": "x"})),
            ],
        ),
        (
            2,
            vec![
                Value::Decimal("Infinity".into()),
                Value::TimestampTz(i64::MIN),
                Value::Timestamp(i64::MAX),
                Value::Date(i32::MIN),
                Value::Time(24 * HOUR_MICROS),
                Value::TimeTz {
                    micros: 30 * 60 * 1_000_000,
                    offset_secs: 5 * 3600 + 30 * 60,
                },
                bytes(b""),
                ints(&[]),
                Value::Json(serde_json::Value::Null),
            ],
        ),
        (
            3,
            std::iter::once(Value::Decimal("-Infinity".into()))
                .chain(std::iter::repeat_n(Value::Null, 8))
                .collect(),
        ),
        (
            4,
            vec![
                Value::Decimal("12345678901234567890.123456789".into()),
                Value::TimestampTz(ts_2024),
                Value::Timestamp(ts_2024),
                Value::Date(19_724),
                Value::Time(DAY_MICROS - 1),
                Value::TimeTz {
                    micros: (3 * 3600 + 4 * 60 + 5) * 1_000_000 + 500_000,
                    offset_secs: -(3 * 3600 + 30 * 60),
                },
                bytes(b"\xde\xad\xbe\xef"),
                ints(&[-2_147_483_648, 2_147_483_647]),
                Value::Json(json!([1.5, "s", true])),
            ],
        ),
    ]);

    let changes = h.received.snapshot();
    let distinct = distinct(&changes);
    assert_eq!(distinct.len(), 4, "{distinct:?}");
    for change in distinct {
        let id = int_key(change);
        assert_eq!(change.op, Op::Insert);
        let mut want = vec![Value::Int(id)];
        want.extend(expected[&id].iter().cloned());
        assert_eq!(change.after, Some(Row(want)), "row {id}");
    }
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn e2e_webhook_outage_recovers() {
    const KEYS: i64 = 100;
    const ROUNDS: i64 = 4;
    let h = Harness::new(
        "create table items(id int primary key, v int not null); \
         create publication e2e_pub for table items;",
        Some(Duration::from_secs(2)),
    )
    .await;
    let mut running = h.start().await;
    exec(
        &h.src,
        &format!("insert into items select g, 0 from generate_series(1, {KEYS}) g"),
    )
    .await;
    for _ in 1..=ROUNDS {
        exec(&h.src, "update items set v = v + 1").await;
    }
    let total = usize::try_from(KEYS * (ROUNDS + 1)).unwrap();
    h.wait_until(&mut running, "every change after the outage", |c| {
        distinct(c).len() >= total
    })
    .await;
    running.stop().await;

    assert!(
        h.received.rejected.load(Ordering::SeqCst) > 0,
        "the outage never rejected a request"
    );
    let changes = h.received.snapshot();
    assert_eq!(distinct(&changes).len(), total, "unexpected extra changes");
    assert_per_key_order(&changes);
    assert_histories(&changes, KEYS, ROUNDS);
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn e2e_add_column_then_restart_recovers() {
    let h = Harness::new(
        "create table items(id int primary key, v int not null); \
         create publication e2e_pub for table items;",
        None,
    )
    .await;
    let mut running = h.start().await;
    exec(
        &h.src,
        "insert into items select g, g from generate_series(1, 10) g",
    )
    .await;
    h.wait_until(&mut running, "the rows before the ALTER", |c| {
        distinct(c).len() >= 10
    })
    .await;

    exec(
        &h.src,
        "alter table items add column extra text; \
         insert into items select g, g, 'x' || g from generate_series(11, 20) g;",
    )
    .await;

    // walle's stored schema predates the ALTER, so etl rejects the new RELATION message and the
    // reader fails; `run` must exit (for the restart policy), never stall silently.
    let result = tokio::time::timeout(WAIT, &mut running.task)
        .await
        .expect("run exits after the ALTER")
        .expect("run task");
    match result {
        Err(e) => assert!(e.to_string().contains("extra"), "{e}"),
        Ok(()) => panic!("run exited Ok without a shutdown"),
    }

    // The restart re-reads the table's schema from the catalogs and resumes from the slot.
    tokio::time::sleep(Duration::from_millis(5)).await;
    let all: HashSet<i64> = (1..=20).collect();
    let mut running = Running::start(h.config.clone());
    h.wait_until(&mut running, "all 20 rows after the restart", |c| {
        ids_seen(c).is_superset(&all)
    })
    .await;
    running.stop().await;

    let changes = h.received.snapshot();
    let distinct = distinct(&changes);
    assert_eq!(distinct.len(), 20, "{distinct:?}");
    for change in distinct {
        let id = int_key(change);
        let mut want = vec![Value::Int(id), Value::Int(id)];
        if id > 10 {
            want.push(Value::Text(format!("x{id}")));
        }
        assert_eq!(change.after, Some(Row(want)), "row {id}");
    }
}

const ITEMS_DDL: &str = "create table items(id int primary key, v int not null); \
                         create publication e2e_pub for table items;";

/// Insert keys `1..=keys` with `v = 0`, then `rounds` updates `v = v + 1`, each its own
/// transaction.
async fn write_rounds(h: &Harness, keys: i64, rounds: i64) {
    exec(
        &h.src,
        &format!("insert into items select g, 0 from generate_series(1, {keys}) g"),
    )
    .await;
    for _ in 1..=rounds {
        exec(&h.src, "update items set v = v + 1").await;
    }
}

/// `entries` are key `key`'s changes `v = 0..n` (insert, then updates) in log order.
fn assert_parked_history(entries: &[Parked], key: i64) {
    let mut offsets: Vec<u64> = entries.iter().map(|e| e.log_offset.0).collect();
    offsets.sort_unstable();
    assert_eq!(
        entries.iter().map(|e| e.log_offset.0).collect::<Vec<_>>(),
        offsets,
        "parked out of log order"
    );
    let values: Vec<Option<i64>> = entries.iter().map(|e| int_value(&e.change)).collect();
    let expected: Vec<Option<i64>> = (0..).take(entries.len()).map(Some).collect();
    assert_eq!(values, expected, "parked history of key {key}");
    assert!(entries.iter().all(|e| int_key(&e.change) == key));
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn e2e_failing_key_does_not_block_others() {
    const KEYS: i64 = 50;
    const ROUNDS: i64 = 9;
    const FAILING: i64 = 7;
    let failing = Arc::new(AtomicBool::new(true));
    let h = Harness::with(
        ITEMS_DDL,
        Setup {
            verdict: Some(reject_key(FAILING, 500, &failing)),
            on_failure: Some(FAST_RETRY),
            ..Setup::default()
        },
    )
    .await;
    let store = h.parking().await;
    let mut running = h.start().await;
    write_rounds(&h, KEYS, ROUNDS).await;

    // 500 changes: every key but 7 gets through while 7's ten changes are parked.
    let per_key = usize::try_from(ROUNDS + 1).unwrap();
    let total = usize::try_from(KEYS).unwrap() * per_key;
    h.wait_until(&mut running, "every key but 7", |c| {
        distinct(c).len() >= total - per_key
    })
    .await;
    let entries = poll(&mut running, "key 7 parked", async || {
        let entries = parked(&store).await;
        (entries.len() == per_key).then_some(entries)
    })
    .await;
    assert!(
        !ids_seen(&h.received.snapshot()).contains(&FAILING),
        "key {FAILING} delivered while failing"
    );
    assert_parked_history(&entries, FAILING);
    assert!(entries.iter().all(|e| e.status == ParkedStatus::Retrying));

    let listed: Vec<serde_json::Value> = serde_json::from_str(
        &h.dlq(DlqAction::List {
            status: None,
            partition: None,
            limit: 50,
            json: true,
        })
        .await,
    )
    .expect("dlq list --json");
    let listed_ids: Vec<i64> = listed.iter().map(|e| e["id"].as_i64().unwrap()).collect();
    assert_eq!(
        listed_ids,
        entries.iter().map(|e| e.id).collect::<Vec<_>>(),
        "dlq list"
    );

    // The receiver recovers: key 7 is redelivered in order and leaves the parked store.
    failing.store(false, Ordering::SeqCst);
    h.wait_until(&mut running, "every change", |c| distinct(c).len() >= total)
        .await;
    poll(&mut running, "an empty parked store", async || {
        parked(&store).await.is_empty().then_some(())
    })
    .await;
    running.stop().await;

    let changes = h.received.snapshot();
    assert_eq!(distinct(&changes).len(), total, "unexpected extra changes");
    assert_per_key_order(&changes);
    assert_histories(&changes, KEYS, ROUNDS);
    assert!(tombstones(&store).await.is_empty());
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn e2e_fatal_goes_to_dlq_and_operator_retry_delivers() {
    const KEYS: i64 = 20;
    const ROUNDS: i64 = 4;
    const FAILING: i64 = 3;
    let failing = Arc::new(AtomicBool::new(true));
    let h = Harness::with(
        ITEMS_DDL,
        Setup {
            verdict: Some(reject_key(FAILING, 400, &failing)),
            on_failure: Some(FAST_RETRY),
            ..Setup::default()
        },
    )
    .await;
    let store = h.parking().await;
    let mut running = h.start().await;
    write_rounds(&h, KEYS, ROUNDS).await;

    let per_key = usize::try_from(ROUNDS + 1).unwrap();
    let total = usize::try_from(KEYS).unwrap() * per_key;
    h.wait_until(&mut running, "every key but 3", |c| {
        distinct(c).len() >= total - per_key
    })
    .await;
    // A 400 is fatal: the head goes dead and, under `exhausted: block`, holds the key's later
    // changes behind it.
    let entries = poll(&mut running, "key 3 parked", async || {
        let entries = parked(&store).await;
        (entries.len() == per_key).then_some(entries)
    })
    .await;
    assert_parked_history(&entries, FAILING);
    assert_eq!(entries[0].status, ParkedStatus::Dead, "{:?}", entries[0]);
    assert!(
        entries[0]
            .last_error
            .as_deref()
            .is_some_and(|e| e.contains("400")),
        "{:?}",
        entries[0].last_error
    );

    // Fixing the receiver alone delivers nothing: dead entries wait for the operator. Several
    // retry periods (max 200ms) pass without key 3 moving.
    failing.store(false, Ordering::SeqCst);
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(
        parked(&store).await,
        entries,
        "parked entries changed without the operator"
    );
    assert!(!ids_seen(&h.received.snapshot()).contains(&FAILING));
    let dead = entries
        .iter()
        .filter(|e| e.status == ParkedStatus::Dead)
        .count();
    let out = h
        .dlq(DlqAction::Retry {
            id: Vec::new(),
            all_dead: true,
        })
        .await;
    assert_eq!(out.trim(), format!("retried {dead}"));
    h.wait_until(&mut running, "every change", |c| distinct(c).len() >= total)
        .await;
    poll(&mut running, "an empty parked store", async || {
        parked(&store).await.is_empty().then_some(())
    })
    .await;
    running.stop().await;

    let changes = h.received.snapshot();
    assert_eq!(distinct(&changes).len(), total, "unexpected extra changes");
    assert_per_key_order(&changes);
    assert_histories(&changes, KEYS, ROUNDS);
    assert!(tombstones(&store).await.is_empty());
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn e2e_reader_replay_does_not_duplicate_log() {
    const KEYS: i64 = 200;
    const ROUNDS: i64 = 12;
    let h = Harness::new(
        "create table events(id int primary key, v int not null); \
         create publication e2e_pub for table events;",
        None,
    )
    .await;
    let mut running = h.start().await;
    // etl confirms each flush to the slot and checkpoints it (etl.replication_progress) within
    // milliseconds, too narrow a window for a kill to hit reliably. A copy of the slot taken
    // before any change lets the test rewind both resume frontiers after the kill, as if neither
    // had been persisted: the restarted reader is then sent every change the log already holds.
    let mut src = PgConnection::connect(&h.src).await.expect("connect src");
    let slot: String = sqlx::query_scalar(
        "select slot_name::text from pg_replication_slots where database = 'src'",
    )
    .fetch_one(&mut src)
    .await
    .expect("slot name");
    sqlx::query("select pg_copy_logical_replication_slot($1, 'e2e_rewind')")
        .bind(&slot)
        .execute(&mut src)
        .await
        .expect("copy slot");
    let src_url = h.src.clone();
    let writer = tokio::spawn(async move {
        exec(
            &src_url,
            &format!("insert into events select g, 0 from generate_series(1, {KEYS}) g"),
        )
        .await;
        for _ in 1..=8 {
            exec(&src_url, "update events set v = v + 1").await;
        }
    });

    // Hard kill as soon as a few transactions are in the log, while the writer is still going.
    let mut sys = PgConnection::connect(&h.sys).await.expect("connect sys");
    let threshold = 3 * KEYS;
    poll(&mut running, "the first appends", async || {
        let logged: i64 = sqlx::query_scalar(
            "select coalesce(sum(end_offset - start_offset), 0)::bigint from walle.log_batches",
        )
        .fetch_one(&mut sys)
        .await
        .expect("count log");
        (logged >= threshold).then_some(())
    })
    .await;
    running.task.abort();
    let killed = (&mut running.task).await;
    assert!(
        killed.as_ref().is_err_and(|e| e.is_cancelled()),
        "{killed:?}"
    );
    writer.await.expect("writer");
    h.wait_for_inactive_slot().await;
    // Replace the slot by the copy, under the slot's own name.
    for (sql, name) in [
        ("select pg_drop_replication_slot($1)", slot.as_str()),
        (
            "select pg_copy_logical_replication_slot('e2e_rewind', $1)",
            slot.as_str(),
        ),
        ("select pg_drop_replication_slot($1)", "e2e_rewind"),
    ] {
        sqlx::query(sql)
            .bind(name)
            .execute(&mut src)
            .await
            .unwrap_or_else(|e| panic!("rewind slot: {sql}: {e}"));
    }
    sqlx::query("delete from etl.replication_progress")
        .execute(&mut sys)
        .await
        .expect("drop etl checkpoint");

    // Precondition: logged transactions are not confirmed to the slot, so the restarted reader
    // is sent changes the log already holds.
    let confirmed: i64 = sqlx::query_scalar(
        "select (confirmed_flush_lsn - '0/0'::pg_lsn)::bigint from pg_replication_slots \
         where database = 'src'",
    )
    .fetch_one(&mut src)
    .await
    .expect("read slot");
    let last_logged = read_log(&mut sys)
        .await
        .iter()
        .map(|c| c.position.as_postgres().expect("postgres position").0)
        .max()
        .expect("a non-empty log");
    assert!(
        u64::try_from(confirmed).unwrap() <= last_logged,
        "the kill left nothing to replay: slot confirmed {confirmed:#x}, last logged commit \
         {last_logged:#x}"
    );

    tokio::time::sleep(Duration::from_millis(5)).await;
    let mut running = h.start().await;
    for _ in 9..=ROUNDS {
        exec(&h.src, "update events set v = v + 1").await;
    }
    let total = usize::try_from(KEYS * (ROUNDS + 1)).unwrap();
    h.wait_until(&mut running, "every change", |c| distinct(c).len() >= total)
        .await;
    running.stop().await;
    assert_histories(&h.received.snapshot(), KEYS, ROUNDS);

    // The log itself, across every partition, holds each change exactly once (and, read in
    // partition order, each key's changes in order).
    let logged = read_log(&mut sys).await;
    let keys: HashSet<[u8; 16]> = logged.iter().map(Change::idempotency_key).collect();
    assert_eq!(
        logged.len(),
        keys.len(),
        "the log holds {} duplicate changes",
        logged.len() - keys.len()
    );
    assert_eq!(logged.len(), total, "the log is missing changes");
    assert_histories(&logged, KEYS, ROUNDS);
}

/// Every change in the log, partition by partition, in offset order.
async fn read_log(sys: &mut PgConnection) -> Vec<Change> {
    let payloads: Vec<Vec<u8>> = sqlx::query_scalar(
        "select payload from walle.log_batches order by partition, start_offset",
    )
    .fetch_all(sys)
    .await
    .expect("read log");
    payloads
        .iter()
        .flat_map(|p| serde_json::from_slice::<Vec<Change>>(p).expect("decode log batch"))
        .collect()
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn e2e_discard_old_tombstones() {
    const FAILING: i64 = 9;
    const CHANGES: usize = 10;
    const LIMIT: usize = 5;
    let always = Arc::new(AtomicBool::new(true));
    let h = Harness::with(
        ITEMS_DDL,
        Setup {
            verdict: Some(reject_key(FAILING, 500, &always)),
            on_failure: Some(
                "{ retry: { initial: 10ms, max: 200ms }, limits: { max_messages: 5 }, \
                 discard: old }",
            ),
            ..Setup::default()
        },
    )
    .await;
    let store = h.parking().await;
    let mut running = h.start().await;

    // One change per log batch: wait for each to be parked (or purged) before the next, so every
    // change goes through the limit check on its own.
    for n in 1..=CHANGES {
        let sql = if n == 1 {
            format!("insert into items values ({FAILING}, 0)")
        } else {
            format!("update items set v = v + 1 where id = {FAILING}")
        };
        exec(&h.src, &sql).await;
        poll(
            &mut running,
            &format!("change {n} accounted for"),
            async || {
                let accounted = parked(&store).await.len() + tombstones(&store).await.len();
                assert!(accounted <= n, "{accounted} entries for {n} changes");
                (accounted == n).then_some(())
            },
        )
        .await;
    }

    let entries = parked(&store).await;
    let stones = tombstones(&store).await;
    assert_eq!(entries.len(), LIMIT, "{entries:?}");
    assert_eq!(stones.len(), CHANGES - LIMIT, "{stones:?}");
    // The newest five are parked, in order; the oldest five were purged.
    let values: Vec<Option<i64>> = entries.iter().map(|e| int_value(&e.change)).collect();
    assert_eq!(values, (5..10).map(Some).collect::<Vec<_>>());
    assert!(entries.iter().all(|e| int_key(&e.change) == FAILING));
    assert!(
        stones.iter().all(|t| t.reason == "discarded_old"),
        "{stones:?}"
    );
    assert!(stones.iter().all(|t| t.group_key == entries[0].group_key));
    let oldest_parked = entries.iter().map(|e| e.log_offset).min().unwrap();
    assert!(stones.iter().all(|t| t.log_offset < oldest_parked));
    let purged: HashSet<_> = stones.iter().map(|t| t.log_offset).collect();
    assert_eq!(purged.len(), CHANGES - LIMIT, "a change tombstoned twice");

    let listed: Vec<serde_json::Value> = serde_json::from_str(
        &h.dlq(DlqAction::Tombstones {
            limit: 50,
            json: true,
        })
        .await,
    )
    .expect("dlq tombstones --json");
    assert_eq!(listed.len(), CHANGES - LIMIT);
    assert!(listed.iter().all(|t| t["reason"] == "discarded_old"));

    running.stop().await;
    assert!(
        !ids_seen(&h.received.snapshot()).contains(&FAILING),
        "key {FAILING} was delivered"
    );
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn e2e_at_most_once_never_redelivers() {
    let rejected = Arc::new(AtomicBool::new(false));
    let verdict: Verdict = {
        let rejected = Arc::clone(&rejected);
        // Only the first request fails.
        Arc::new(move |_| (!rejected.swap(true, Ordering::SeqCst)).then_some(500))
    };
    let h = Harness::with(
        ITEMS_DDL,
        Setup {
            verdict: Some(verdict),
            delivery: Some("at_most_once"),
            on_failure: Some(FAST_RETRY),
            ..Setup::default()
        },
    )
    .await;
    let store = h.parking().await;
    let mut running = h.start().await;

    exec(&h.src, "insert into items values (1, 0)").await;
    let stones = poll(&mut running, "the failed change's tombstone", async || {
        let stones = tombstones(&store).await;
        (!stones.is_empty()).then_some(stones)
    })
    .await;
    assert_eq!(stones.len(), 1, "{stones:?}");
    assert_eq!(stones[0].reason, "at_most_once_failed");

    exec(
        &h.src,
        "insert into items select g, 0 from generate_series(2, 10) g",
    )
    .await;
    let later: HashSet<i64> = (2..=10).collect();
    h.wait_until(&mut running, "keys 2..=10", |c| {
        ids_seen(c).is_superset(&later)
    })
    .await;

    // A restart resumes from the committed offset, past the failed change.
    running.stop().await;
    h.wait_for_inactive_slot().await;
    tokio::time::sleep(Duration::from_millis(5)).await;
    let mut running = h.start().await;
    exec(&h.src, "insert into items values (11, 0)").await;
    h.wait_until(&mut running, "key 11", |c| ids_seen(c).contains(&11))
        .await;
    running.stop().await;

    let attempts = h
        .received
        .attempted()
        .iter()
        .filter(|c| int_key(c) == 1)
        .count();
    assert_eq!(attempts, 1, "key 1 was sent {attempts} times");
    assert!(!ids_seen(&h.received.snapshot()).contains(&1));
    assert!(parked(&store).await.is_empty(), "at_most_once parked");
    assert_eq!(tombstones(&store).await.len(), 1);
}
