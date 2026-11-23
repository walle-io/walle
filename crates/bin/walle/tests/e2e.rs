//! End to end through `walle::run::run`: a Postgres publication streams through the reader, the
//! log and a worker into a webhook receiver.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde::Deserialize;
use serde_json::json;
use sqlx::{AssertSqlSafe, Connection, PgConnection};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use walle::cli::Role;
use walle::config::Config;
use walle::run::{RunError, run};
use walle_core::{Change, Op, Row, Value};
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
    changes: Mutex<Vec<Change>>,
    /// Requests answered with 503 because of the simulated outage.
    rejected: AtomicUsize,
    /// When the first request arrived (the outage window starts there).
    first_request: Mutex<Option<Instant>>,
}

impl Received {
    fn snapshot(&self) -> Vec<Change> {
        self.changes.lock().unwrap().clone()
    }
}

/// Records every accepted batch; during the outage window answers 503 without recording.
struct Recorder {
    received: Arc<Received>,
    outage: Option<Duration>,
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
                self.received.changes.lock().unwrap().extend(changes);
                ResponseTemplate::new(200)
            }
            // A 4xx is fatal to the sink, so `run` fails and the test reports it.
            Err(e) => ResponseTemplate::new(400).set_body_string(format!("undecodable body: {e}")),
        }
    }
}

/// A Postgres container (source DB and system DB), a receiver and a config wiring them.
struct Harness {
    _pg: PgContainer,
    src: String,
    config: Config,
    received: Arc<Received>,
    _server: MockServer,
}

impl Harness {
    /// `ddl` runs in the source DB and must create publication `e2e_pub`.
    async fn new(ddl: &str, outage: Option<Duration>) -> Harness {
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
                outage,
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
"#,
            sys = pg.url("sys"),
            url = server.uri(),
        );
        let config = Config::parse_with_env(&yaml, |_| None).expect("valid config");
        Harness {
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
