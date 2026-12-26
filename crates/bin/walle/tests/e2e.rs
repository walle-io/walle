//! End to end through `walle::run::run`: a Postgres publication streams through the reader, the
//! log and a worker into a webhook receiver, or (module `kafka`, feature `kafka`) a Kafka broker, or (module `nats`, feature `nats`) a NATS server, or (modules `sqs`, `sns`, `redis`) moto or a Redis server.

// Helpers shared by the sink modules are unused without any sink feature.
#![cfg_attr(
    not(any(
        feature = "kafka",
        feature = "nats",
        feature = "sqs",
        feature = "sns",
        feature = "redis"
    )),
    allow(dead_code)
)]

use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde_json::json;
use sqlx::{AssertSqlSafe, Connection, PgConnection};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use walle::admin::{self, AdminServer, AdminState};
use walle::backfill::{BackfillAction, run_backfill};
use walle::cli::Role;
use walle::config::{Config, SystemDbMigrations};
use walle::dlq::{DlqAction, DlqCommand, connect_and_run_dlq};
use walle::migrate::{run_migrate, status_all};
use walle::run::{RunError, RunHooks, run_with_hooks};
use walle::schemas::{SchemasAction, connect_and_run_schemas};
use walle::system::{PoolRole, Purpose, SystemDb};
use walle_api::server::ApiBound;
use walle_core::backfill::{Backfill, BackfillState, BackfillStore};
use walle_core::emit::{AppendGate, BlockMap, Blocked};
use walle_core::health::Readiness;
use walle_core::parking::{
    ErrorInfo, ErrorKind, Parked, ParkedFilter, ParkedStatus, ParkingStore, Tombstone,
};
use walle_core::retention::{LimitKind, LogRetention, LogUsage};
use walle_core::schema::SchemaRegistry;
use walle_core::sink::ErrorClass;
use walle_core::{Change, Op, Row, SourceId, Value};
// The sink modules' harnesses open the parking store directly.
#[cfg(any(feature = "kafka", feature = "nats", feature = "sqs", feature = "sns"))]
use walle_log_sql::PgParking;
use walle_telemetry::testing::{MetricsCapture, Snapshot};
use walle_telemetry::{MetricsEncoder, Telemetry};
use walle_testkit::pg::PgContainer;
use wiremock::matchers::method;
use wiremock::{Mock, MockServer};

mod common;
use common::*;

const SOURCE_DB: &str = "src";

/// Pipeline id in every harness config.
const PIPELINE: &str = "hook";

/// The system DB backend of a [`Harness`]: a database `sys` in the container, or a SQLite file
/// in a temporary directory (single-container mode).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum TestSystem {
    #[default]
    Postgres,
    Sqlite,
}

/// Receiver behaviour and pipeline settings of a [`Harness`].
#[derive(Default)]
struct Setup {
    /// The system DB backend; Postgres by default.
    system: TestSystem,
    /// Answer 503 to everything for this long after the first request.
    outage: Option<Duration>,
    verdict: Option<Verdict>,
    /// `sink.delivery`; omitted when `None`.
    delivery: Option<&'static str>,
    /// The pipeline's `on_failure` value (a YAML flow mapping); omitted when `None`.
    on_failure: Option<&'static str>,
    /// A top-level `telemetry:` block, appended to the config as given; omitted when `None`.
    telemetry: Option<String>,
    /// Extra server settings of the container (`-c name=value`).
    pg_settings: &'static [(&'static str, &'static str)],
    /// Extra entries of the source's flow mapping, e.g. `initial_snapshot: true`.
    source_extra: Option<&'static str>,
    /// Extra entries of the pipeline's mapping, as YAML lines indented by four spaces.
    pipeline_extra: Option<&'static str>,
    /// A second pipeline `hook2` on the same source, with its own receiver; its extra entries.
    second_pipeline: Option<&'static str>,
    /// The receiver holds each accepted answer this long.
    delay: Option<Duration>,
    /// The webhook's `timeout_ms`; omitted when `None`.
    webhook_timeout_ms: Option<u64>,
    /// An `api` section listening on a free loopback port (auth `none`, unless `api_auth`).
    api: bool,
    /// The `api` section's `auth` value (a YAML flow mapping); auth `none` when `None`.
    api_auth: Option<String>,
    /// The entries of the `log` flow mapping; `partitions: 4` when `None`.
    log: Option<&'static str>,
    /// Put `hook2` (see [`Setup::second_pipeline`]) on a second source `e2e2`, reading database
    /// `src2` (created with the same DDL) of the same container.
    second_source: bool,
}

/// Fast retries, so parked changes are redelivered within a test's time budget.
const FAST_RETRY: &str = "{ retry: { initial: 10ms, max: 200ms } }";

/// A Postgres container (source DB, and system DB unless it is SQLite), a receiver and a config
/// wiring them.
struct Harness {
    _pg: PgContainer,
    src: String,
    /// The system DB URL: `postgres://…/sys` or `sqlite://<file>` ([`Harness::sys_url`]).
    sys: String,
    system: TestSystem,
    /// The SQLite system DB's directory, removed with the harness.
    _dir: Option<tempfile::TempDir>,
    config: Config,
    /// The config text `config` was parsed from, for the binary tests.
    yaml: String,
    /// The receiver's base URL.
    url: String,
    /// The second source's database (empty without [`Setup::second_source`]).
    src2: String,
    received: Arc<Received>,
    /// What pipeline `hook2` received (empty without [`Setup::second_pipeline`]).
    received2: Arc<Received>,
    _servers: Vec<MockServer>,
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

    /// [`Harness::new`] on `system`.
    async fn new_on(ddl: &str, outage: Option<Duration>, system: TestSystem) -> Harness {
        Harness::with(
            ddl,
            Setup {
                outage,
                system,
                ..Setup::default()
            },
        )
        .await
    }

    async fn with(ddl: &str, setup: Setup) -> Harness {
        let pg = PgContainer::start_with(setup.pg_settings).await;
        pg.create_db(SOURCE_DB).await;
        let (sys, dir) = match setup.system {
            TestSystem::Postgres => {
                pg.create_db("sys").await;
                (pg.url("sys"), None)
            }
            TestSystem::Sqlite => {
                let dir = tempfile::tempdir().expect("tempdir");
                let sys = format!("sqlite://{}", dir.path().join("walle.db").display());
                (sys, Some(dir))
            }
        };
        let src = pg.url(SOURCE_DB);
        exec(&src, ddl).await;
        let src2 = if setup.second_source {
            pg.create_db("src2").await;
            let src2 = pg.url("src2");
            exec(&src2, ddl).await;
            src2
        } else {
            String::new()
        };

        let server = MockServer::start().await;
        let received = Arc::new(Received::default());
        Mock::given(method("POST"))
            .respond_with(Recorder {
                received: Arc::clone(&received),
                outage: setup.outage,
                verdict: setup.verdict,
                delay: setup.delay,
            })
            .mount(&server)
            .await;
        let received2 = Arc::new(Received::default());
        let mut servers = vec![];
        let second = match setup.second_pipeline {
            Some(extra) => {
                let server2 = MockServer::start().await;
                Mock::given(method("POST"))
                    .respond_with(Recorder {
                        received: Arc::clone(&received2),
                        outage: None,
                        verdict: None,
                        delay: None,
                    })
                    .mount(&server2)
                    .await;
                let source = if setup.second_source { "e2e2" } else { "e2e" };
                let yaml = format!(
                    "  - id: hook2\n    source: {source}\n    sink: {{ kind: webhook, config: {{ url: \"{}/hook\" }} }}\n{extra}\n",
                    server2.uri()
                );
                servers.push(server2);
                yaml
            }
            None => String::new(),
        };

        let yaml = format!(
            r#"
system_db: "{sys}"
log: {{ {log} }}
sources:
  - {{ id: e2e, kind: postgres, connection: "{src}", publication: e2e_pub{source_extra} }}
{source2}
pipelines:
  - id: {PIPELINE}
    source: e2e
    sink: {{ kind: webhook,{delivery} config: {{ url: "{url}/hook"{timeout} }} }}
{on_failure}
{pipeline_extra}
{second}
{telemetry}
{api}
"#,
            source_extra = setup
                .source_extra
                .map(|e| format!(", {e}"))
                .unwrap_or_default(),
            pipeline_extra = setup.pipeline_extra.unwrap_or_default(),
            log = setup.log.unwrap_or("partitions: 4"),
            source2 = if setup.second_source {
                format!(
                    "  - {{ id: e2e2, kind: postgres, connection: \"{src2}\", publication: e2e_pub }}"
                )
            } else {
                String::new()
            },
            url = server.uri(),
            timeout = setup
                .webhook_timeout_ms
                .map(|t| format!(", timeout_ms: {t}"))
                .unwrap_or_default(),
            delivery = setup
                .delivery
                .map(|d| format!(" delivery: {d},"))
                .unwrap_or_default(),
            on_failure = setup
                .on_failure
                .map(|f| format!("    on_failure: {f}"))
                .unwrap_or_default(),
            telemetry = setup.telemetry.unwrap_or_default(),
            api = match (setup.api, setup.api_auth) {
                (true, Some(auth)) => format!("api: {{ listen: \"127.0.0.1:0\", auth: {auth} }}"),
                (true, None) => "api: { listen: \"127.0.0.1:0\" }".to_owned(),
                (false, _) => String::new(),
            },
        );
        let config = Config::parse_with_env(&yaml, |_| None).expect("valid config");
        if setup.system == TestSystem::Sqlite {
            // The file exists before the test opens a store on it (`walle migrate`); `run`
            // then finds nothing pending.
            let mut out = Vec::new();
            let current = run_migrate(&config, false, false, false, &mut out)
                .await
                .expect("walle migrate");
            assert!(current, "{}", String::from_utf8_lossy(&out));
        }
        Harness {
            yaml,
            url: server.uri(),
            sys,
            system: setup.system,
            _dir: dir,
            _pg: pg,
            src,
            src2,
            config,
            received,
            received2,
            _servers: {
                servers.push(server);
                servers
            },
        }
    }

    /// Start `run` and wait until the replication slot is streaming, so later writes are
    /// captured.
    async fn start(&self) -> Running {
        let running = Running::start(self.config.clone()).await;
        self.wait_for_active_slot(&running).await;
        running
    }

    async fn wait_for_active_slot(&self, running: &Running) {
        wait_for_active_slot(&self.src, running).await;
        if !self.src2.is_empty() {
            wait_for_active_slot(&self.src2, running).await;
        }
    }

    /// Wait until no replication slot of the source DB is in use.
    async fn wait_for_inactive_slot(&self) {
        wait_for_inactive_slot(&self.src).await;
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
    /// Like [`Harness::start`] with the `api` role too (the config needs [`Setup::api`]); the
    /// API's base URL, which answers once the system DB is prepared.
    async fn start_with_api(&self) -> (Running, String) {
        let listen = self.config.api.as_ref().expect("an api section").listen;
        let bound = walle_api::server::bind(listen).await.expect("bind the api");
        let base = format!("http://{}", bound.addr());
        let telemetry = Telemetry::start(None).await.expect("no-op telemetry");
        let roles = BTreeSet::from([Role::Reader, Role::Worker, Role::Api]);
        let running = Running::start_roles(self.config.clone(), telemetry, roles, Some(bound));
        self.wait_for_active_slot(&running).await;
        (running, base)
    }

    /// The system DB URL, of either backend.
    fn sys_url(&self) -> &str {
        &self.sys
    }

    /// The system DB as an operator command opens it, on either backend.
    async fn system_db(&self) -> SystemDb {
        SystemDb::connect(&self.config, Purpose::Cli)
            .await
            .expect("open the system DB")
    }

    /// Delete etl's replication checkpoints in the system DB (`run` must be stopped): the next
    /// reader resumes from the slot alone.
    async fn drop_etl_checkpoint(&self) {
        match self.system {
            TestSystem::Postgres => {
                exec(self.sys_url(), "delete from etl.replication_progress").await
            }
            TestSystem::Sqlite => {
                let db = self.system_db().await;
                let SystemDb::Sqlite { db, .. } = &db else {
                    unreachable!("a SQLite harness")
                };
                sqlx::query("DELETE FROM etl_replication_checkpoint")
                    .execute(db.writer())
                    .await
                    .expect("drop etl checkpoint");
                db.writer().close().await;
                db.reader().close().await;
            }
        }
    }

    /// The pipeline's parking store in the system DB, as `walle dlq` opens it.
    async fn parking(&self) -> Arc<dyn ParkingStore> {
        self.system_db()
            .await
            .parking(PoolRole::Api)
            .await
            .expect("connect parking store")
    }

    /// Run `walle dlq <action> --pipeline hook` against the system DB; returns its output.
    async fn dlq(&self, action: DlqAction) -> String {
        dlq(&self.config, action).await
    }
}

/// Run `walle dlq <action> --pipeline hook` with `config`; returns its output.
async fn dlq(config: &Config, action: DlqAction) -> String {
    let cmd = DlqCommand {
        pipeline: PIPELINE.into(),
        action,
    };
    let mut out = Vec::new();
    connect_and_run_dlq(config, cmd, &mut out)
        .await
        .expect("walle dlq");
    String::from_utf8(out).expect("utf-8 output")
}

/// Wait until a replication slot of the source DB at `src` (its database) is streaming.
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

/// Every parked entry of the pipeline, in id order.
async fn parked(store: &dyn ParkingStore) -> Vec<Parked> {
    let filter = ParkedFilter {
        status: None,
        partition: None,
        after: None,
        limit: usize::MAX,
    };
    store.list(PIPELINE, filter).await.expect("list parked")
}

/// Every tombstone of the pipeline, oldest first.
async fn tombstones(store: &dyn ParkingStore) -> Vec<Tombstone> {
    let mut stones = store
        .tombstones(PIPELINE, 10_000)
        .await
        .expect("list tombstones");
    stones.reverse();
    stones
}

/// Poll `probe` until it returns `Some`, failing on the deadline or if `run` exits.
async fn poll<T>(running: &mut Running, what: &str, probe: impl AsyncFnMut() -> Option<T>) -> T {
    poll_for(running, what, WAIT, probe).await
}

/// [`poll`] with its own deadline.
async fn poll_for<T>(
    running: &mut Running,
    what: &str,
    timeout: Duration,
    mut probe: impl AsyncFnMut() -> Option<T>,
) -> T {
    let deadline = Instant::now() + timeout;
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
    /// The registry `run` reports into.
    readiness: Readiness,
}

impl Running {
    async fn start(config: Config) -> Running {
        let telemetry = Telemetry::start(None).await.expect("no-op telemetry");
        Running::start_with(config, telemetry)
    }

    /// Like [`Running::start`] with the telemetry `run` records into; shut down when `run`
    /// returns, as the binary does.
    fn start_with(config: Config, telemetry: Telemetry) -> Running {
        let roles = BTreeSet::from([Role::Reader, Role::Worker]);
        Running::start_roles(config, telemetry, roles, None)
    }

    /// `run` with `roles`, serving the API on `api` when given.
    fn start_roles(
        config: Config,
        telemetry: Telemetry,
        roles: BTreeSet<Role>,
        api: Option<ApiBound>,
    ) -> Running {
        Running::start_hooked(config, telemetry, roles, api, RunHooks::default())
    }

    /// [`Running::start_roles`] with `hooks`.
    fn start_hooked(
        config: Config,
        telemetry: Telemetry,
        roles: BTreeSet<Role>,
        api: Option<ApiBound>,
        hooks: RunHooks,
    ) -> Running {
        init_tracing();
        let shutdown = CancellationToken::new();
        let token = shutdown.clone();
        let readiness = Readiness::new();
        let reported = readiness.clone();
        let task = tokio::spawn(async move {
            let result =
                run_with_hooks(config, roles, api, token, &telemetry, &reported, hooks).await;
            telemetry.shutdown().await;
            result
        });
        Running {
            task,
            shutdown,
            readiness,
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

#[tokio::test]
#[ignore = "needs Docker"]
async fn e2e_insert_update_delete_in_order() {
    e2e_insert_update_delete_in_order_on(TestSystem::Postgres).await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn e2e_insert_update_delete_in_order_sqlite() {
    e2e_insert_update_delete_in_order_on(TestSystem::Sqlite).await;
}

async fn e2e_insert_update_delete_in_order_on(system: TestSystem) {
    const KEYS: i64 = 50;
    const ROUNDS: i64 = 20;
    let h = Harness::new_on(
        "create table items(id int primary key, v int not null); \
         create publication e2e_pub for table items;",
        None,
        system,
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

    // The heartbeat reports the delivered total and the reader's active slot, without a
    // telemetry section (D14, D15).
    let instances = h
        .system_db()
        .await
        .instances(PoolRole::Api)
        .await
        .expect("open the instance registry");
    let report: serde_json::Value = poll(&mut running, "the heartbeat totals", async || {
        let listing = instances.list().await.expect("read instances");
        let report = listing
            .instances
            .first()
            .map(|i| serde_json::to_value(&i.report).expect("a report"));
        report.filter(|r| {
            r["totals"]["pipelines"][PIPELINE]["delivered"].as_u64() >= Some(total as u64)
                && r["slots"][0]["active"] == true
        })
    })
    .await;
    assert_eq!(report["slots"][0]["source"], "e2e", "{report}");
    assert!(report["slots"][0]["lag_bytes"].is_u64(), "{report}");
    assert!(
        report["totals"]["sources"]["e2e"].as_u64() >= Some(total as u64),
        "{report}"
    );
    running.stop().await;
    let rows = instances
        .list()
        .await
        .expect("count instances")
        .instances
        .len();
    assert_eq!(rows, 0, "a clean stop removes the row");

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

/// The schemas `walle` and `etl` in the system DB at `sys` (sorted).
async fn system_schemas(sys: &str) -> Vec<String> {
    let mut conn = PgConnection::connect(sys).await.expect("connect");
    sqlx::query_scalar(
        "select nspname::text from pg_namespace where nspname in ('walle', 'etl') order by 1",
    )
    .fetch_all(&mut conn)
    .await
    .expect("query schemas")
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn e2e_verify_refuses_then_starts_after_migrate() {
    let mut h = Harness::new(
        "create table items(id int primary key, v int not null); \
         create publication e2e_pub for table items;",
        None,
    )
    .await;
    h.config.system_db_migrations = SystemDbMigrations::Verify;

    let refused = Running::start(h.config.clone()).await;
    let result = tokio::time::timeout(WAIT, refused.task)
        .await
        .expect("run returns")
        .expect("run task");
    match result {
        Err(RunError::Config(message)) => {
            assert!(
                message.starts_with("system DB has pending migrations: walle 0001 log, "),
                "{message}"
            );
            assert!(message.contains(", etl 20250827000000 base, "), "{message}");
            assert!(
                message.ends_with(
                    "; run `walle migrate` with this version, or set system_db_migrations: auto"
                ),
                "{message}"
            );
        }
        other => panic!("verify started on a fresh system DB: {other:?}"),
    }
    assert!(system_schemas(&h.sys).await.is_empty(), "verify migrated");

    let mut out = Vec::new();
    let current = run_migrate(&h.config, false, false, false, &mut out)
        .await
        .expect("walle migrate");
    let out = String::from_utf8(out).expect("utf-8 output");
    assert!(current, "{out}");
    assert!(out.starts_with("walle: applied 0001 log, 0002 "), "{out}");
    assert!(
        out.contains("\netl: applied 20250827000000 base, "),
        "{out}"
    );

    let mut running = h.start().await;
    exec(&h.src, "insert into items values (1, 1)").await;
    h.wait_until(&mut running, "the insert", |c| !c.is_empty())
        .await;
    running.stop().await;
    assert_eq!(h.received.snapshot()[0].op, Op::Insert);
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn e2e_auto_migrates_on_start() {
    let h = Harness::new(
        "create table items(id int primary key, v int not null); \
         create publication e2e_pub for table items;",
        None,
    )
    .await;
    assert_eq!(h.config.system_db_migrations, SystemDbMigrations::Auto);
    let before = status_all(&h.sys).await.expect("status");
    assert!(
        before
            .iter()
            .all(|s| s.applied == 0 && !s.pending.is_empty())
    );

    let running = h.start().await;
    let after = status_all(&h.sys).await.expect("status");
    assert_eq!(
        after.iter().map(|s| s.set).collect::<Vec<_>>(),
        ["walle", "etl"]
    );
    assert!(after.iter().all(|s| s.is_current()), "{after:?}");
    running.stop().await;

    // `walle migrate` then finds nothing to do.
    let mut out = Vec::new();
    assert!(
        run_migrate(&h.config, true, false, false, &mut out)
            .await
            .expect("walle migrate --dry-run")
    );
    let out = String::from_utf8(out).expect("utf-8 output");
    // The newest walle migration, as applied above (not a literal: each new migration moves it).
    let walle = after[0].applied;
    assert!(
        out.starts_with(&format!("walle: up to date ({walle})\netl: up to date (")),
        "{out}"
    );
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn e2e_hard_kill_restart_loses_nothing_and_keeps_order() {
    e2e_hard_kill_restart_loses_nothing_and_keeps_order_on(TestSystem::Postgres).await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn e2e_hard_kill_restart_loses_nothing_and_keeps_order_sqlite() {
    e2e_hard_kill_restart_loses_nothing_and_keeps_order_on(TestSystem::Sqlite).await;
}

async fn e2e_hard_kill_restart_loses_nothing_and_keeps_order_on(system: TestSystem) {
    const KEYS: i64 = 200;
    const ROUNDS: i64 = 15;
    let h = Harness::new_on(
        "create table events(id int primary key, v int not null); \
         create publication e2e_pub for table events;",
        None,
        system,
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
    e2e_webhook_outage_recovers_on(TestSystem::Postgres).await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn e2e_webhook_outage_recovers_sqlite() {
    e2e_webhook_outage_recovers_on(TestSystem::Sqlite).await;
}

async fn e2e_webhook_outage_recovers_on(system: TestSystem) {
    const KEYS: i64 = 100;
    const ROUNDS: i64 = 4;
    let h = Harness::new_on(
        "create table items(id int primary key, v int not null); \
         create publication e2e_pub for table items;",
        Some(Duration::from_secs(2)),
        system,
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

/// The system DB's schema registry; one per test.
async fn registry(h: &Harness) -> Arc<dyn SchemaRegistry> {
    h.system_db()
        .await
        .schemas(PoolRole::Api)
        .await
        .expect("connect schema registry")
}

/// The column names of the schema version `change` was stamped with, resolved through the
/// registry in the system DB (the decoded rows are positional).
async fn column_names(registry: &dyn SchemaRegistry, change: &Change) -> Vec<String> {
    let schema = registry
        .get(
            &change.source_id,
            &change.namespace,
            &change.table,
            change.schema_version,
        )
        .await
        .expect("read schema")
        .unwrap_or_else(|| panic!("schema version {} not registered", change.schema_version));
    schema.columns.iter().map(|c| c.name.clone()).collect()
}

/// `items(id, a, b)`, where `b` is the column the DDL tests drop or rename.
const ABC_DDL: &str = "create table items(id int primary key, a int not null, b text); \
                       create publication e2e_pub for table items;";

/// Deliver one row (so the slot exists and a schema version is registered), stop walle, then
/// with walle down insert rows 1..=50, run `ddl`, and insert rows 51..=100 with `insert_new`.
/// Restart and wait for every row; returns the first delivery of rows 1..=100 in position order.
async fn ddl_while_stopped(h: &Harness, ddl: &str, insert_new: &str) -> Vec<Change> {
    let mut running = h.start().await;
    exec(&h.src, "insert into items values (0, 0, 'zero')").await;
    h.wait_until(&mut running, "the first row", |c| ids_seen(c).contains(&0))
        .await;
    running.stop().await;
    h.wait_for_inactive_slot().await;

    exec(
        &h.src,
        "insert into items select g, g, 'b' || g from generate_series(1, 50) g",
    )
    .await;
    exec(&h.src, ddl).await;
    exec(&h.src, insert_new).await;

    let all: HashSet<i64> = (0..=100).collect();
    let mut running = h.start().await;
    h.wait_until(&mut running, "all 100 rows after the restart", |c| {
        ids_seen(c).is_superset(&all)
    })
    .await;
    running.stop().await;

    let changes = h.received.snapshot();
    assert_per_key_order(&changes);
    let mut rows: Vec<Change> = distinct(&changes)
        .into_iter()
        .filter(|c| int_key(c) > 0)
        .cloned()
        .collect();
    assert_eq!(rows.len(), 100, "unexpected extra changes");
    rows.sort_by_key(|c| c.position.clone());
    let ids: Vec<i64> = rows.iter().map(int_key).collect();
    assert_eq!(ids, (1..=100).collect::<Vec<_>>(), "rows out of order");
    rows
}

/// Rows 1..=50 were written before the DDL and decode with `old`'s columns; rows 51..=100 with
/// `new`'s. Each group has one schema version, and the two differ.
async fn assert_versions(
    h: &Harness,
    rows: &[Change],
    old: &[&str],
    new: &[&str],
    after: impl Fn(i64) -> Row,
) {
    let registry = registry(h).await;
    for change in rows {
        let id = int_key(change);
        let want = if id <= 50 { old } else { new };
        assert_eq!(column_names(&*registry, change).await, want, "row {id}");
        assert_eq!(
            h.received.names_of(change),
            want,
            "row {id} names on the wire"
        );
        assert_eq!(change.after, Some(after(id)), "row {id}");
    }
    let version = |range: std::ops::RangeInclusive<i64>| -> BTreeSet<u32> {
        rows.iter()
            .filter(|c| range.contains(&int_key(c)))
            .map(|c| c.schema_version)
            .collect()
    };
    let (before, after) = (version(1..=50), version(51..=100));
    assert_eq!(before.len(), 1, "{before:?}");
    assert_eq!(after.len(), 1, "{after:?}");
    assert_ne!(before, after);
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn e2e_drop_column_with_unacked_changes_survives_restart() {
    let h = Harness::new(ABC_DDL, None).await;
    let rows = ddl_while_stopped(
        &h,
        "alter table items drop column b",
        "insert into items select g, g from generate_series(51, 100) g",
    )
    .await;
    assert_versions(&h, &rows, &["id", "a", "b"], &["id", "a"], |id| {
        let mut row = vec![Value::Int(id), Value::Int(id)];
        if id <= 50 {
            row.push(Value::Text(format!("b{id}")));
        }
        Row(row)
    })
    .await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn e2e_rename_column_with_unacked_changes_survives_restart() {
    let h = Harness::new(ABC_DDL, None).await;
    let rows = ddl_while_stopped(
        &h,
        "alter table items rename column b to c",
        "insert into items select g, g, 'c' || g from generate_series(51, 100) g",
    )
    .await;
    assert_versions(&h, &rows, &["id", "a", "b"], &["id", "a", "c"], |id| {
        let text = if id <= 50 { "b" } else { "c" };
        Row(vec![
            Value::Int(id),
            Value::Int(id),
            Value::Text(format!("{text}{id}")),
        ])
    })
    .await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn e2e_live_add_column_restarts_reader_in_process() {
    e2e_live_add_column_restarts_reader_in_process_on(TestSystem::Postgres).await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn e2e_live_add_column_restarts_reader_in_process_sqlite() {
    e2e_live_add_column_restarts_reader_in_process_on(TestSystem::Sqlite).await;
}

async fn e2e_live_add_column_restarts_reader_in_process_on(system: TestSystem) {
    let h = Harness::new_on(ITEMS_DDL, None, system).await;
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

    // walle's stored schema predates the ALTER, so etl rejects the next RELATION message; the
    // reader re-seeds and restarts inside the same `run` (which `wait_until` checks is still
    // running).
    exec(
        &h.src,
        "alter table items add column extra text; \
         insert into items select g, g, 'x' || g from generate_series(11, 20) g;",
    )
    .await;
    let all: HashSet<i64> = (1..=20).collect();
    h.wait_until(&mut running, "all 20 rows", |c| {
        ids_seen(c).is_superset(&all)
    })
    .await;
    assert!(!running.task.is_finished(), "run exited");
    running.stop().await;

    let changes = h.received.snapshot();
    let distinct = distinct(&changes);
    assert_eq!(distinct.len(), 20, "{distinct:?}");
    let registry = registry(&h).await;
    for change in distinct {
        let id = int_key(change);
        let mut want = vec![Value::Int(id), Value::Int(id)];
        let mut names = vec!["id", "v"];
        if id > 10 {
            want.push(Value::Text(format!("x{id}")));
            names.push("extra");
        }
        assert_eq!(change.after, Some(Row(want)), "row {id}");
        assert_eq!(column_names(&*registry, change).await, names, "row {id}");
    }
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn e2e_drop_and_readd_column_is_refused_until_forgotten() {
    let h = Harness::new(ABC_DDL, None).await;
    let mut running = h.start().await;
    exec(&h.src, "insert into items values (0, 0, 'zero')").await;
    h.wait_until(&mut running, "the first row", |c| ids_seen(c).contains(&0))
        .await;
    running.stop().await;
    h.wait_for_inactive_slot().await;

    // `b` comes back at a new attnum. The DDL's own WAL is unconfirmed on the slot, so the
    // reader cannot tell the registered `b` will never replay, and refuses to start.
    exec(
        &h.src,
        "alter table items drop column b; alter table items add column b text; \
         insert into items values (1, 1, 'new');",
    )
    .await;
    let running = Running::start(h.config.clone()).await;
    let result = tokio::time::timeout(WAIT, running.task)
        .await
        .expect("run exits on the refusal")
        .expect("run task");
    let err = result.expect_err("start refused").to_string();
    assert!(
        err.contains("walle schemas forget --source e2e --table public.items"),
        "{err}"
    );

    let mut out = Vec::new();
    connect_and_run_schemas(
        &h.config,
        SchemasAction::Forget {
            source: "e2e".into(),
            table: "public.items".into(),
        },
        &mut out,
    )
    .await
    .expect("walle schemas forget");
    assert_eq!(
        String::from_utf8(out).unwrap(),
        "forgot 1 schema version(s) of public.items (source e2e)\n"
    );

    let mut running = h.start().await;
    h.wait_until(&mut running, "the row after the DDL", |c| {
        ids_seen(c).contains(&1)
    })
    .await;
    running.stop().await;
    let changes = h.received.snapshot();
    let row = distinct(&changes)
        .into_iter()
        .find(|c| int_key(c) == 1)
        .expect("row 1")
        .clone();
    assert_eq!(
        row.after,
        Some(Row(vec![
            Value::Int(1),
            Value::Int(1),
            Value::Text("new".into())
        ]))
    );
    assert_eq!(
        column_names(&*registry(&h).await, &row).await,
        ["id", "a", "b"]
    );
}

/// A column added, written to and dropped again while walle is stopped is in neither the registry
/// nor the catalog: the re-seed after etl rejects it seeds the same schemas, so `run` stops at
/// once with an error naming the column and the remedy, instead of restarting.
#[tokio::test]
#[ignore = "needs Docker"]
async fn e2e_unknown_replayed_column_stops_the_reader_with_the_remedy() {
    let h = Harness::new(ABC_DDL, None).await;
    let mut running = h.start().await;
    exec(&h.src, "insert into items values (0, 0, 'zero')").await;
    h.wait_until(&mut running, "the first row", |c| ids_seen(c).contains(&0))
        .await;
    running.stop().await;
    h.wait_for_inactive_slot().await;

    exec(
        &h.src,
        "alter table items add column gone text; \
         insert into items values (1, 1, 'b1', 'g1'); \
         alter table items drop column gone;",
    )
    .await;
    let running = Running::start(h.config.clone()).await;
    let result = tokio::time::timeout(WAIT, running.task)
        .await
        .expect("run exits on the unreconstructable schema")
        .expect("run task");
    let err = result.expect_err("reader stops").to_string();
    for part in [
        "columns (gone)",
        "cannot reconstruct",
        "drop the replication slot",
    ] {
        assert!(err.contains(part), "{part:?} in {err}");
    }
}

const ITEMS_DDL: &str = "create table items(id int primary key, v int not null); \
                         create publication e2e_pub for table items;";

/// Insert keys `1..=keys` with `v = 0`, then `rounds` updates `v = v + 1`, each its own
/// transaction.
async fn write_rounds(h: &Harness, keys: i64, rounds: i64) {
    write_rounds_on(&h.src, keys, rounds).await;
}

/// [`write_rounds`] on the source DB at `src`.
async fn write_rounds_on(src: &str, keys: i64, rounds: i64) {
    exec(
        src,
        &format!("insert into items select g, 0 from generate_series(1, {keys}) g"),
    )
    .await;
    for _ in 1..=rounds {
        exec(src, "update items set v = v + 1").await;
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

/// Counts the WARN and ERROR events of the code under test, with when each happened.
#[derive(Clone, Default)]
struct WarnCapture {
    events: Arc<Mutex<Vec<(Instant, String)>>>,
}

struct MessageOf(String);

impl tracing::field::Visit for MessageOf {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        if field.name() == "message" {
            self.0 = format!("{value:?}");
        }
    }
}

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for WarnCapture {
    fn on_event(&self, event: &tracing::Event<'_>, _: tracing_subscriber::layer::Context<'_, S>) {
        let level = *event.metadata().level();
        if level > tracing::Level::WARN {
            return;
        }
        let mut message = MessageOf(String::new());
        event.record(&mut message);
        self.events.lock().unwrap().push((
            Instant::now(),
            format!("{level} {}: {}", event.metadata().target(), message.0),
        ));
    }
}

/// The last [`LogTail::KEEP`] INFO, WARN and ERROR events of the code under test, with their
/// fields, for failure messages.
#[derive(Clone)]
struct LogTail {
    started: Instant,
    lines: Arc<Mutex<std::collections::VecDeque<String>>>,
}

impl LogTail {
    const KEEP: usize = 200;

    fn new() -> LogTail {
        LogTail {
            started: Instant::now(),
            lines: Arc::default(),
        }
    }

    /// Records this thread's events until the guard drops: a `#[tokio::test]` runtime runs on
    /// one thread, so this covers every task of an in-process `run`.
    fn install(&self) -> tracing::subscriber::DefaultGuard {
        use tracing_subscriber::layer::SubscriberExt as _;
        tracing::subscriber::set_default(tracing_subscriber::registry().with(self.clone()))
    }

    fn render(&self) -> String {
        let lines = self.lines.lock().unwrap();
        lines.iter().cloned().collect::<Vec<_>>().join("\n")
    }
}

/// An event's message and its other fields as ` name=value`.
struct FieldsOf(String, String);

impl tracing::field::Visit for FieldsOf {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        if field.name() == "message" {
            self.0 = format!("{value:?}");
        } else {
            self.1.push_str(&format!(" {}={value:?}", field.name()));
        }
    }
}

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for LogTail {
    fn on_event(&self, event: &tracing::Event<'_>, _: tracing_subscriber::layer::Context<'_, S>) {
        let level = *event.metadata().level();
        if level > tracing::Level::INFO {
            return;
        }
        let mut fields = FieldsOf(String::new(), String::new());
        event.record(&mut fields);
        let line = format!(
            "[{:>7.2}s] {level} {}: {}{}",
            self.started.elapsed().as_secs_f64(),
            event.metadata().target(),
            fields.0,
            fields.1
        );
        let mut lines = self.lines.lock().unwrap();
        if lines.len() == Self::KEEP {
            lines.pop_front();
        }
        lines.push_back(line);
    }
}

/// The risk probe of `discard: block` (D7): holding the log append for minutes stops the reader's
/// destination from acknowledging, so the replication connection sits idle against a source whose
/// `wal_sender_timeout` is 10 s. The slot must not advance while blocked, the reader must not
/// crash-loop, and once released every row must arrive once and in order.
#[tokio::test]
#[ignore = "needs Docker; runs about five minutes"]
async fn e2e_reader_blocked_for_three_minutes_resumes_without_loss() {
    use tracing_subscriber::layer::SubscriberExt as _;

    const FIRST: i64 = 1_000;
    const BLOCKED: i64 = 5_000;
    const BLOCK_FOR: Duration = Duration::from_secs(180);
    const SAMPLE_EVERY: Duration = Duration::from_secs(1);
    const SETTLE: Duration = Duration::from_secs(300);

    let capture = WarnCapture::default();
    let _logs =
        tracing::subscriber::set_default(tracing_subscriber::registry().with(capture.clone()));

    let h = Harness::with(
        ITEMS_DDL,
        Setup {
            pg_settings: &[("wal_sender_timeout", "10s")],
            ..Setup::default()
        },
    )
    .await;
    let (gate_tx, gate) = AppendGate::channel();
    let telemetry = Telemetry::start(None).await.expect("no-op telemetry");
    let mut running = Running::start_hooked(
        h.config.clone(),
        telemetry,
        BTreeSet::from([Role::Reader, Role::Worker]),
        None,
        RunHooks {
            append_gate: Some(gate),
            ..RunHooks::default()
        },
    );
    h.wait_for_active_slot(&running).await;

    // Rows before the block flow through.
    exec(
        &h.src,
        &format!("insert into items select g, 0 from generate_series(1, {FIRST}) g"),
    )
    .await;
    let deadline = Instant::now() + SETTLE;
    loop {
        if distinct(&h.received.snapshot()).len() >= usize::try_from(FIRST).unwrap() {
            break;
        }
        assert!(!running.task.is_finished(), "run exited before the block");
        assert!(
            Instant::now() < deadline,
            "the first rows were not delivered"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    // Let the slot's confirmation catch up with them before measuring.
    tokio::time::sleep(Duration::from_secs(3)).await;

    let mut src = PgConnection::connect(&h.src).await.expect("connect");
    let mut writer = PgConnection::connect(&h.src).await.expect("connect");
    let slot_state = "select coalesce((confirmed_flush_lsn - '0/0'::pg_lsn)::bigint, 0), \
                      coalesce(active_pid, 0) from pg_replication_slots where database = 'src'";
    let (confirmed_before, pid_before): (i64, i32) = sqlx::query_as(slot_state)
        .fetch_one(&mut src)
        .await
        .expect("read slot");
    let warnings_before = capture.events.lock().unwrap().len();

    // Close the gate and keep writing for three minutes.
    gate_tx
        .send(BlockMap::from([(
            SourceId::from("e2e"),
            Blocked {
                pipelines: vec![PIPELINE.to_owned()],
                reasons: vec![LimitKind::Messages],
            },
        )]))
        .expect("gate has a receiver");
    let blocked_at = Instant::now();
    let mut max_confirmed = confirmed_before;
    let mut pids = vec![pid_before];
    let mut written: i64 = 0;
    let mut next_sample = Instant::now();
    let per_row = BLOCK_FOR / u32::try_from(BLOCKED).unwrap();
    let mut tick = tokio::time::interval(per_row);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Burst);
    while written < BLOCKED {
        tick.tick().await;
        written += 1;
        sqlx::query("insert into items values ($1, 1)")
            .bind(i32::try_from(FIRST + written).unwrap())
            .execute(&mut writer)
            .await
            .expect("insert");
        if Instant::now() >= next_sample {
            next_sample = Instant::now() + SAMPLE_EVERY;
            assert!(
                !running.task.is_finished(),
                "run exited while blocked: {:?}",
                (&mut running.task).await
            );
            let (confirmed, pid): (i64, i32) = sqlx::query_as(slot_state)
                .fetch_one(&mut src)
                .await
                .expect("read slot");
            max_confirmed = max_confirmed.max(confirmed);
            if pid != 0 && pids.last() != Some(&pid) {
                eprintln!("probe: walsender pid {pid} at +{:?}", blocked_at.elapsed());
                pids.push(pid);
            }
        }
    }
    let blocked_for = blocked_at.elapsed();
    assert_eq!(
        distinct(&h.received.snapshot()).len(),
        usize::try_from(FIRST).unwrap(),
        "rows were delivered while the gate was closed"
    );
    let events: Vec<(Duration, String)> = capture.events.lock().unwrap()[warnings_before..]
        .iter()
        .map(|(at, text)| (at.saturating_duration_since(blocked_at), text.clone()))
        .collect();
    eprintln!(
        "probe: blocked for {blocked_for:?}; walsender pids {pids:?}; confirmed_flush_lsn \
         {confirmed_before:#x} -> max {max_confirmed:#x}; {} warn/error events",
        events.len()
    );
    for (at, text) in &events {
        eprintln!("probe: +{at:?} {text}");
    }

    // Release the gate; everything must arrive.
    gate_tx.send(BlockMap::new()).expect("gate has a receiver");
    let total = usize::try_from(FIRST + BLOCKED).unwrap();
    let deadline = Instant::now() + SETTLE;
    loop {
        if distinct(&h.received.snapshot()).len() >= total {
            break;
        }
        assert!(
            !running.task.is_finished(),
            "run exited after the release: {:?}",
            (&mut running.task).await
        );
        assert!(
            Instant::now() < deadline,
            "after the release {} of {total} rows arrived",
            distinct(&h.received.snapshot()).len()
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }

    let received = h.received.snapshot();
    assert_eq!(received.len(), total, "a row was delivered twice");
    assert_eq!(
        ids_seen(&received),
        (1..=FIRST + BLOCKED).collect::<HashSet<_>>(),
        "a row is missing"
    );
    assert_per_key_order(&received);
    // Rows of one partition arrive in commit order, so their ids ascend.
    let mut last_id = HashMap::new();
    for change in &received {
        let id = int_key(change);
        let partition = walle_core::partition_for(&change.group_key(), 4);
        let previous = last_id.insert(partition, id);
        assert!(
            previous.is_none_or(|p| p < id),
            "partition {partition}: row {id} arrived after row {previous:?}"
        );
    }
    // While closed, the slot did not pass the first blocked row.
    let first_blocked = received
        .iter()
        .find(|c| int_key(c) == FIRST + 1)
        .and_then(|c| c.position.as_postgres())
        .expect("first blocked row")
        .0;
    assert!(
        u64::try_from(max_confirmed).unwrap() <= first_blocked,
        "confirmed_flush_lsn {max_confirmed:#x} passed the first blocked row at {first_blocked:#x}"
    );
    // A walsender timeout and reconnect is allowed; a crash loop is not.
    let restarts = pids.len() - 1;
    let allowed = usize::try_from(blocked_for.as_secs() / 60).unwrap() + 1;
    assert!(
        restarts <= allowed,
        "{restarts} walsender restarts in {blocked_for:?}: {pids:?}"
    );
    running.stop().await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn e2e_failing_key_does_not_block_others() {
    e2e_failing_key_does_not_block_others_on(TestSystem::Postgres).await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn e2e_failing_key_does_not_block_others_sqlite() {
    e2e_failing_key_does_not_block_others_on(TestSystem::Sqlite).await;
}

async fn e2e_failing_key_does_not_block_others_on(system: TestSystem) {
    const KEYS: i64 = 50;
    const ROUNDS: i64 = 9;
    const FAILING: i64 = 7;
    let failing = Arc::new(AtomicBool::new(true));
    let h = Harness::with(
        ITEMS_DDL,
        Setup {
            system,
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
        let entries = parked(&*store).await;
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
        parked(&*store).await.is_empty().then_some(())
    })
    .await;
    running.stop().await;

    let changes = h.received.snapshot();
    assert_eq!(distinct(&changes).len(), total, "unexpected extra changes");
    assert_per_key_order(&changes);
    assert_histories(&changes, KEYS, ROUNDS);
    assert!(tombstones(&*store).await.is_empty());
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn e2e_fatal_goes_to_dlq_and_operator_retry_delivers() {
    e2e_fatal_goes_to_dlq_and_operator_retry_delivers_on(TestSystem::Postgres).await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn e2e_fatal_goes_to_dlq_and_operator_retry_delivers_sqlite() {
    e2e_fatal_goes_to_dlq_and_operator_retry_delivers_on(TestSystem::Sqlite).await;
}

async fn e2e_fatal_goes_to_dlq_and_operator_retry_delivers_on(system: TestSystem) {
    const KEYS: i64 = 20;
    const ROUNDS: i64 = 4;
    const FAILING: i64 = 3;
    let failing = Arc::new(AtomicBool::new(true));
    let h = Harness::with(
        ITEMS_DDL,
        Setup {
            system,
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
        let entries = parked(&*store).await;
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
    // The kind and HTTP status are stored beside the message (D9).
    assert_eq!(
        entries[0].error_info,
        ErrorInfo {
            kind: ErrorKind::Fatal,
            status: Some(400)
        }
    );

    // Fixing the receiver alone delivers nothing: dead entries wait for the operator. Several
    // retry periods (max 200ms) pass without key 3 moving.
    failing.store(false, Ordering::SeqCst);
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(
        parked(&*store).await,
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
        parked(&*store).await.is_empty().then_some(())
    })
    .await;
    running.stop().await;

    let changes = h.received.snapshot();
    assert_eq!(distinct(&changes).len(), total, "unexpected extra changes");
    assert_per_key_order(&changes);
    assert_histories(&changes, KEYS, ROUNDS);
    assert!(tombstones(&*store).await.is_empty());
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn e2e_reader_replay_does_not_duplicate_log() {
    e2e_reader_replay_does_not_duplicate_log_on(TestSystem::Postgres).await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn e2e_reader_replay_does_not_duplicate_log_sqlite() {
    e2e_reader_replay_does_not_duplicate_log_on(TestSystem::Sqlite).await;
}

async fn e2e_reader_replay_does_not_duplicate_log_on(system: TestSystem) {
    const KEYS: i64 = 200;
    const ROUNDS: i64 = 12;
    let mut h = Harness::new_on(
        "create table events(id int primary key, v int not null); \
         create publication e2e_pub for table events;",
        None,
        system,
    )
    .await;
    // The test reads the whole log at the end: the janitor must not trim delivered entries.
    h.config.log.retention.keep = Duration::from_secs(3600);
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
    let threshold = usize::try_from(3 * KEYS).unwrap();
    let config = h.config.clone();
    poll(&mut running, "the first appends", async || {
        let logged = read_log_entries_of(&config).await.len();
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
    h.drop_etl_checkpoint().await;

    // Precondition: logged transactions are not confirmed to the slot, so the restarted reader
    // is sent changes the log already holds.
    let confirmed: i64 = sqlx::query_scalar(
        "select (confirmed_flush_lsn - '0/0'::pg_lsn)::bigint from pg_replication_slots \
         where database = 'src'",
    )
    .fetch_one(&mut src)
    .await
    .expect("read slot");
    let last_logged = read_log_of(&h.config)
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
    let logged = read_log_of(&h.config).await;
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
    //
    // The parked list and the tombstones are two reads, so a purge landing between them counts
    // its victim twice: once still parked, once tombstoned. The worker purges before it parks,
    // so that double count can reach `n` while change `n` is not parked yet. Change `n` (value
    // `n - 1`) is the newest and is never purged, so waiting until the parked read holds it
    // means its purge, if any, is already visible to the tombstone read that follows.
    for n in 1..=CHANGES {
        let sql = if n == 1 {
            format!("insert into items values ({FAILING}, 0)")
        } else {
            format!("update items set v = v + 1 where id = {FAILING}")
        };
        exec(&h.src, &sql).await;
        let newest = Some(i64::try_from(n - 1).expect("small"));
        poll(
            &mut running,
            &format!("change {n} accounted for"),
            async || {
                let entries = parked(&*store).await;
                let accounted = entries.len() + tombstones(&*store).await.len();
                let newest_parked = entries.iter().any(|e| int_value(&e.change) == newest);
                (newest_parked && accounted == n).then_some(())
            },
        )
        .await;
    }

    let entries = parked(&*store).await;
    let stones = tombstones(&*store).await;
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
    e2e_at_most_once_never_redelivers_on(TestSystem::Postgres).await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn e2e_at_most_once_never_redelivers_sqlite() {
    e2e_at_most_once_never_redelivers_on(TestSystem::Sqlite).await;
}

async fn e2e_at_most_once_never_redelivers_on(system: TestSystem) {
    let rejected = Arc::new(AtomicBool::new(false));
    let verdict: Verdict = {
        let rejected = Arc::clone(&rejected);
        // Only the first request fails.
        Arc::new(move |_| (!rejected.swap(true, Ordering::SeqCst)).then_some(500))
    };
    let h = Harness::with(
        ITEMS_DDL,
        Setup {
            system,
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
        let stones = tombstones(&*store).await;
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
    assert!(parked(&*store).await.is_empty(), "at_most_once parked");
    assert_eq!(tombstones(&*store).await.len(), 1);
}

/// The sample value of the first line of `body` that starts with `prefix` and holds every
/// `contains` fragment.
fn metric_value(body: &str, prefix: &str, contains: &[&str]) -> Option<f64> {
    body.lines()
        .filter(|line| line.starts_with(prefix) && contains.iter().all(|c| line.contains(c)))
        .find_map(|line| line.rsplit(' ').next()?.parse().ok())
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn e2e_prometheus_exposes_pipeline_metrics() {
    const CHANGES: i64 = 100;
    let h = Harness::with(
        "create table items(id int primary key, v int not null); \
         create publication e2e_pub for table items;",
        Setup {
            telemetry: Some("telemetry:\n  prometheus: true\n  sample_interval: 200ms\n".into()),
            ..Setup::default()
        },
    )
    .await;
    let telemetry = Telemetry::start(h.config.telemetry.as_ref())
        .await
        .expect("telemetry starts");
    let encoder = telemetry.metrics_encoder().expect("prometheus is on");
    let mut running = Running::start_with(h.config.clone(), telemetry);
    let admin = serve_admin(&running, Some(encoder)).await;
    let address = admin.addr();
    h.wait_for_active_slot(&running).await;

    exec(
        &h.src,
        &format!("insert into items select g, 0 from generate_series(1, {CHANGES}) g"),
    )
    .await;
    h.wait_until(&mut running, "every change", |c| {
        distinct(c).len() >= usize::try_from(CHANGES).unwrap()
    })
    .await;

    // Counters are recorded synchronously; the gauges follow the sampler's next tick.
    let url = format!("http://{address}/metrics");
    let deadline = Instant::now() + WAIT;
    let body = loop {
        let body = reqwest::get(&url)
            .await
            .expect("scrape")
            .text()
            .await
            .expect("scrape body");
        let ready = metric_value(&body, "walle_deliveries_total", &["outcome=\"ok\""])
            == Some(CHANGES as f64)
            && body.contains("walle_source_slot_lag_bytes")
            && body.contains("walle_log_lag");
        if ready {
            break body;
        }
        assert!(
            Instant::now() < deadline,
            "metrics never became complete:\n{body}"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    };
    assert!(
        body.contains("walle_delivery_latency_seconds_bucket"),
        "{body}"
    );
    running.stop().await;
    admin.stop().await;
}

/// The admin listener on an ephemeral loopback port, over `running`'s readiness registry.
async fn serve_admin(running: &Running, metrics: Option<MetricsEncoder>) -> AdminServer {
    let bound = admin::bind("127.0.0.1:0".parse().unwrap())
        .await
        .expect("admin binds");
    admin::serve(
        bound,
        AdminState {
            readiness: running.readiness.clone(),
            metrics,
        },
    )
}

/// `POST` `body` to the API at `url`; the status and the JSON body.
async fn api_post(url: &str, body: &str) -> (u16, serde_json::Value) {
    let response = reqwest::Client::new()
        .post(url)
        .header("content-type", "application/json")
        .body(body.to_owned())
        .send()
        .await
        .expect("api request");
    let status = response.status().as_u16();
    (status, response.json().await.expect("a json body"))
}

async fn api_get(url: &str) -> serde_json::Value {
    let response = reqwest::get(url).await.expect("api request");
    assert_eq!(response.status(), 200, "GET {url}");
    response.json().await.expect("a json body")
}

/// The source slot's confirmed flush position and the source's current WAL position.
async fn slot_positions(src: &mut PgConnection) -> (i64, i64) {
    sqlx::query_as(
        "select (confirmed_flush_lsn - '0/0'::pg_lsn)::bigint, \
                (pg_current_wal_lsn() - '0/0'::pg_lsn)::bigint \
         from pg_replication_slots where database = 'src'",
    )
    .fetch_one(src)
    .await
    .expect("read the slot")
}

/// D19 and Review Focus 5: a pause stops delivery while the reader keeps the slot advancing and
/// the log fills; the resume delivers the backlog once, in per-key order.
#[tokio::test]
#[ignore = "needs Docker"]
async fn e2e_pause_resume_delivers_backlog_once() {
    e2e_pause_resume_delivers_backlog_once_on(TestSystem::Postgres).await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn e2e_pause_resume_delivers_backlog_once_sqlite() {
    e2e_pause_resume_delivers_backlog_once_on(TestSystem::Sqlite).await;
}

async fn e2e_pause_resume_delivers_backlog_once_on(system: TestSystem) {
    const WARNING: &str = "while paused the backlog grows by the source's change rate; at 10 GiB \
                           (backlog.max_bytes) its source stops reading and the WAL is retained on \
                           it (discard: block)";
    let h = Harness::with(
        ITEMS_DDL,
        Setup {
            system,
            api: true,
            ..Setup::default()
        },
    )
    .await;
    let (mut running, api) = h.start_with_api().await;
    let pipeline_url = format!("{api}/api/v1/pipelines/{PIPELINE}");

    exec(
        &h.src,
        "insert into items select g, 0 from generate_series(1, 100) g",
    )
    .await;
    h.wait_until(&mut running, "the first 100 rows", |c| {
        distinct(c).len() >= 100
    })
    .await;

    let paused_at = Instant::now();
    let (status, body) = api_post(&format!("{pipeline_url}/pause"), r#"{"reason":"e2e"}"#).await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["requested"], true, "{body}");
    assert_eq!(body["reason"], "e2e");
    assert_eq!(body["warnings"], json!([WARNING]));
    // Every worker applies it and the heartbeat reports it within 5 s.
    loop {
        let status = api_get(&pipeline_url).await;
        if status["state"] == "paused" {
            assert_eq!(status["paused"]["observed"][0]["paused"], true, "{status}");
            break;
        }
        assert!(
            paused_at.elapsed() < Duration::from_secs(5),
            "not paused after 5 s: {status}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let delivered = h.received.snapshot().len();
    assert_eq!(delivered, 100, "nothing beyond the first 100 was sent");

    let mut src = PgConnection::connect(&h.src).await.expect("connect");
    let (_, wal_before) = slot_positions(&mut src).await;
    for chunk in 0..10 {
        let from = 101 + chunk * 100;
        exec(
            &h.src,
            &format!(
                "insert into items select g, 1 from generate_series({from}, {}) g",
                from + 99
            ),
        )
        .await;
    }
    let inserted_at = Instant::now();
    let (_, wal_after) = slot_positions(&mut src).await;
    let written = wal_after - wal_before;

    // While paused: nothing is delivered for 3 s and more, the log lag reaches 1,000, the
    // reader confirms the slot past the inserts, and the reported slot lag stays under the WAL
    // the inserts wrote.
    let (mut lagged, mut confirmed, mut slot_ok) = (false, false, false);
    while !(lagged && confirmed && slot_ok && inserted_at.elapsed() >= Duration::from_secs(3)) {
        assert_eq!(
            h.received.snapshot().len(),
            delivered,
            "delivered while paused"
        );
        assert!(!running.task.is_finished(), "run exited while paused");
        assert!(
            inserted_at.elapsed() < WAIT,
            "lagged {lagged}, slot confirmed {confirmed}, slot lag under {written}: {slot_ok}"
        );
        let status = api_get(&pipeline_url).await;
        assert_eq!(status["state"], "paused", "{status}");
        lagged = status["lag"]["changes"] == 1_000;
        if lagged {
            assert_eq!(status["paused"]["backlog"]["changes"], 1_000, "{status}");
            assert_eq!(status["paused"]["warnings"], json!([WARNING]));
        }
        let (flushed, _) = slot_positions(&mut src).await;
        confirmed = confirmed || flushed >= wal_after;
        let source = api_get(&format!("{api}/api/v1/sources/e2e")).await;
        slot_ok = confirmed
            && source["slot_stats"]["lag_bytes"]
                .as_i64()
                .is_some_and(|lag| lag < written);
        tokio::time::sleep(Duration::from_millis(200)).await;
    }

    let (status, body) = api_post(&format!("{pipeline_url}/resume"), "{}").await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["requested"], false, "{body}");
    assert_eq!(body["warnings"], json!([]));
    h.wait_until(&mut running, "the backlog", |c| distinct(c).len() >= 1_100)
        .await;
    // A moment for any duplicate to arrive.
    tokio::time::sleep(Duration::from_secs(1)).await;
    let changes = h.received.snapshot();
    assert_eq!(changes.len(), 1_100, "exactly 1,000 more, no duplicates");
    assert_eq!(ids_seen(&changes), (1..=1_100).collect::<HashSet<i64>>());
    assert_per_key_order(&changes);
    loop {
        let status = api_get(&pipeline_url).await;
        if status["state"] == "running" && status["lag"]["changes"] == 0 {
            break;
        }
        assert!(paused_at.elapsed() < WAIT * 2, "not running: {status}");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    running.stop().await;
}

/// Pause `pipeline` through the API at `api` and wait until its workers have.
async fn pause_pipeline(api: &str, pipeline: &str) {
    let url = format!("{api}/api/v1/pipelines/{pipeline}");
    let (status, body) = api_post(&format!("{url}/pause"), r#"{"reason":"e2e"}"#).await;
    assert_eq!(status, 200, "{body}");
    let deadline = Instant::now() + WAIT;
    while api_get(&url).await["state"] != "paused" {
        assert!(Instant::now() < deadline, "{pipeline} not paused");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// Resume `pipeline` through the API at `api`.
async fn resume_pipeline(api: &str, pipeline: &str) {
    let url = format!("{api}/api/v1/pipelines/{pipeline}/resume");
    let (status, body) = api_post(&url, "{}").await;
    assert_eq!(status, 200, "{body}");
}

/// [`PIPELINE`]'s discards of `kind`: `(partition, from, to, entries)`, in record order.
async fn log_discards(retention: &dyn LogRetention, kind: &str) -> Vec<(u32, u64, u64, u64)> {
    retention
        .discards(PIPELINE, None, u32::MAX)
        .await
        .expect("read discards")
        .into_iter()
        .filter(|(_, d)| d.kind.as_str() == kind)
        .map(|(_, d)| (d.partition, d.from.0, d.to.0, d.entries))
        .collect()
}

/// For each partition [`PIPELINE`] has committed in: its namespace's log start there and the
/// pipeline's floor, if any.
async fn starts_and_floors(retention: &dyn LogRetention) -> Vec<(u64, Option<u64>)> {
    let usage = retention.usage().await.expect("read log usage");
    usage
        .groups
        .iter()
        .filter(|g| g.group == PIPELINE)
        .filter_map(|g| {
            let start = usage
                .partitions
                .iter()
                .find(|p| Some(&p.namespace) == g.namespace.as_ref() && p.partition == g.partition)?
                .start;
            Some((start.0, g.floor.map(|f| f.0)))
        })
        .collect()
}

/// [`PIPELINE`]'s committed offset in logical partition `p` (0 if none).
fn committed_of(usage: &LogUsage, p: u32) -> u64 {
    usage
        .groups
        .iter()
        .find(|g| g.group == PIPELINE && g.partition == p)
        .map_or(0, |g| g.committed.0)
}

/// The end of logical partition `p` of the (one) source's namespace.
fn end_of(usage: &LogUsage, p: u32) -> u64 {
    usage
        .partitions
        .iter()
        .find(|u| u.namespace != walle_core::log::SHARED_NAMESPACE && u.partition == p)
        .expect("the source's partition")
        .end
        .0
}

/// D9, D10: a paused pipeline with `discard: old` over `max_messages: 500` loses its oldest
/// entries to floors and trims, the rest is delivered on resume, and what it delivered plus the
/// `skipped` ranges it recorded are every log entry of its partitions exactly once. The other
/// pipeline on the source gets everything.
#[tokio::test]
#[ignore = "needs Docker"]
async fn e2e_discard_old_records_and_delivers_the_rest() {
    e2e_discard_old_records_and_delivers_the_rest_on(TestSystem::Postgres).await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn e2e_discard_old_records_and_delivers_the_rest_sqlite() {
    e2e_discard_old_records_and_delivers_the_rest_on(TestSystem::Sqlite).await;
}

async fn e2e_discard_old_records_and_delivers_the_rest_on(system: TestSystem) {
    const ROWS: usize = 3_000;
    let h = Harness::with(
        ITEMS_DDL,
        Setup {
            system,
            api: true,
            // Trims wait 30 s, so the whole log can be read before the floors' trims run.
            log: Some("partitions: 4, retention: { keep: 30s }"),
            pipeline_extra: Some("    backlog: { max_messages: 500, discard: old }"),
            second_pipeline: Some(""),
            ..Setup::default()
        },
    )
    .await;
    let (mut running, api) = h.start_with_api().await;
    pause_pipeline(&api, PIPELINE).await;

    exec(
        &h.src,
        &format!("insert into items select g, 0 from generate_series(1, {ROWS}) g"),
    )
    .await;
    let config = h.config.clone();
    let logged = poll(&mut running, "the whole log", async || {
        let entries = read_log_entries_of(&config).await;
        (entries.len() == ROWS).then_some(entries)
    })
    .await;

    // The janitor raises the paused pipeline's floors and, after `keep`, trims up to them.
    let retention = h
        .system_db()
        .await
        .retention(PoolRole::Api)
        .await
        .expect("open the log retention");
    poll_for(
        &mut running,
        "trims up to the floors",
        Duration::from_secs(180),
        async || {
            // The pipeline's partitions: the log starts of its namespace's partitions.
            let rows = starts_and_floors(retention.as_ref()).await;
            let raised = rows.iter().any(|(_, floor)| floor.is_some());
            let trimmed = rows
                .iter()
                .all(|(start, floor)| floor.is_none_or(|f| *start >= f));
            (raised && trimmed).then_some(())
        },
    )
    .await;
    assert!(
        !log_discards(retention.as_ref(), "floor_raised")
            .await
            .is_empty()
    );
    assert!(h.received.snapshot().is_empty(), "delivered while paused");

    resume_pipeline(&api, PIPELINE).await;
    poll(&mut running, "the paused pipeline caught up", async || {
        let usage = retention.usage().await.expect("read log usage");
        for p in 0..4 {
            if committed_of(&usage, p) != end_of(&usage, p) {
                return None;
            }
        }
        Some(())
    })
    .await;
    let received2 = Arc::clone(&h.received2);
    poll(
        &mut running,
        "the other pipeline got everything",
        async || (distinct(&received2.snapshot()).len() >= ROWS).then_some(()),
    )
    .await;
    // A moment for any duplicate to arrive.
    tokio::time::sleep(Duration::from_secs(1)).await;
    running.stop().await;

    let other = h.received2.snapshot();
    assert_eq!(other.len(), ROWS, "the other pipeline: each change once");
    assert_eq!(ids_seen(&other).len(), ROWS);

    let at: HashMap<[u8; 16], (u32, u64)> = logged
        .iter()
        .map(|(p, o, c)| (c.idempotency_key(), (*p, *o)))
        .collect();
    let delivered = h.received.snapshot();
    let delivered_at: Vec<(u32, u64)> = delivered
        .iter()
        .map(|c| {
            *at.get(&c.idempotency_key())
                .expect("a delivered change is a log entry")
        })
        .collect();
    let delivered_set: HashSet<(u32, u64)> = delivered_at.iter().copied().collect();
    assert_eq!(
        delivered_set.len(),
        delivered_at.len(),
        "a change delivered twice"
    );
    let skipped_ranges = log_discards(retention.as_ref(), "skipped").await;
    assert!(!skipped_ranges.is_empty(), "nothing was skipped");
    let mut skipped = HashSet::new();
    for (p, from, to, entries) in &skipped_ranges {
        assert_eq!(to - from, *entries, "{skipped_ranges:?}");
        for o in *from..*to {
            assert!(skipped.insert((*p, o)), "skipped twice: {p}/{o}");
        }
    }
    assert!(
        delivered_set.is_disjoint(&skipped),
        "a skipped entry was delivered"
    );
    let all: HashSet<(u32, u64)> = logged.iter().map(|(p, o, _)| (*p, *o)).collect();
    let covered: HashSet<(u32, u64)> = delivered_set.union(&skipped).copied().collect();
    assert_eq!(covered, all, "delivered ∪ skipped vs the log");
    assert_per_key_order(&delivered);
    eprintln!(
        "discard old: {} delivered, {} skipped in {} ranges",
        delivered_set.len(),
        skipped.len(),
        skipped_ranges.len()
    );
}

/// Decision N7: pipeline `hook` (source `e2e`) paused over `max_messages: 500` with `discard:
/// block` holds only source `e2e`'s reader: its changes stay out of the log while the block,
/// which names `hook`, lasts, and source `e2e2`'s changes are appended and delivered to `hook2`
/// meanwhile. The resume drains `hook`, lifts the block, and both pipelines get everything once,
/// in per-key order.
#[tokio::test]
#[ignore = "needs Docker"]
async fn e2e_block_stops_only_its_source_and_resumes() {
    let h = Harness::with(
        ITEMS_DDL,
        Setup {
            api: true,
            pipeline_extra: Some("    backlog: { max_messages: 500 }"),
            second_pipeline: Some(""),
            second_source: true,
            ..Setup::default()
        },
    )
    .await;
    let (mut running, api) = h.start_with_api().await;
    pause_pipeline(&api, PIPELINE).await;

    exec(
        &h.src,
        "insert into items select g, 0 from generate_series(1, 1000) g",
    )
    .await;
    let readiness = running.readiness.clone();
    let blocked = poll(&mut running, "the block", async || {
        Blocked::merge(readiness.report().blocked.values())
    })
    .await;
    assert_eq!(blocked.pipelines, vec![PIPELINE.to_owned()]);
    assert_eq!(blocked.reasons, vec![LimitKind::Messages]);
    // Only e2e is held.
    assert_eq!(
        readiness.report().blocked,
        BlockMap::from([(SourceId::from("e2e"), blocked.clone())])
    );
    // Let appends that passed the gate before the block land.
    tokio::time::sleep(Duration::from_secs(1)).await;
    let held = namespace_total(&h.sys, "e2e").await;

    // e2e2 is not held: its rows reach the log and hook2 while e2e waits.
    exec(
        &h.src2,
        "insert into items select g, 0 from generate_series(1, 200) g",
    )
    .await;
    let received2 = Arc::clone(&h.received2);
    poll(&mut running, "e2e2's rows while e2e is held", async || {
        (distinct(&received2.snapshot()).len() >= 200).then_some(())
    })
    .await;
    exec(&h.src, "update items set v = 1 where id <= 100").await;
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert_eq!(
        namespace_total(&h.sys, "e2e").await,
        held,
        "e2e's reader appended while blocked"
    );
    assert_eq!(
        Blocked::merge(readiness.report().blocked.values()),
        Some(blocked)
    );
    assert!(!running.task.is_finished(), "run exited while blocked");

    resume_pipeline(&api, PIPELINE).await;
    h.wait_until(&mut running, "hook's backlog", |c| c.len() >= 1_100)
        .await;
    assert!(readiness.report().blocked.is_empty());
    // A moment for any duplicate to arrive.
    tokio::time::sleep(Duration::from_secs(1)).await;
    running.stop().await;

    let a = h.received.snapshot();
    assert_eq!(a.len(), 1_100, "hook: each change once");
    assert_eq!(ids_seen(&a), (1..=1_000).collect::<HashSet<i64>>());
    assert_per_key_order(&a);
    let b = h.received2.snapshot();
    assert_eq!(b.len(), 200, "hook2: each change once");
    assert_eq!(ids_seen(&b), (1..=200).collect::<HashSet<i64>>());
    assert_per_key_order(&b);
}

/// The entries namespace `namespace` holds, start to head, over its partitions.
async fn namespace_total(sys: &str, namespace: &str) -> u64 {
    let mut conn = PgConnection::connect(sys).await.expect("connect sys");
    let total: i64 = sqlx::query_scalar(
        "select coalesce(sum(h.next_offset), 0)::int8 from walle.log_heads h \
         join walle.log_namespaces n \
             on h.partition >= n.base and h.partition < n.base + n.partitions \
         where n.namespace = $1",
    )
    .bind(namespace)
    .fetch_one(&mut conn)
    .await
    .expect("read namespace heads");
    u64::try_from(total).unwrap()
}

/// Review Focus 5: a backfill started while its source's reader is blocked waits (it stays
/// running and never fails), and completes after the resume with the backfill order guarantees
/// intact.
#[tokio::test]
#[ignore = "needs Docker"]
async fn backfill_waits_while_blocked_and_completes_in_order() {
    const ROWS: i64 = 2_000;
    let h = Harness::with(
        &versioned_ddl(ROWS),
        Setup {
            api: true,
            source_extra: Some("backfill: { chunk_size: 500 }"),
            pipeline_extra: Some("    backlog: { max_messages: 500 }"),
            ..Setup::default()
        },
    )
    .await;
    let (mut running, api) = h.start_with_api().await;
    pause_pipeline(&api, PIPELINE).await;
    exec(
        &h.src,
        "update versioned set version = version + 1 where id <= 600",
    )
    .await;
    let readiness = running.readiness.clone();
    poll(&mut running, "the block", async || {
        Blocked::merge(readiness.report().blocked.values())
    })
    .await;

    let store = h.backfills().await;
    let id = h.start_backfill(VERSIONED, None).await;
    poll(&mut running, "the backfill running", async || {
        let b = store.get(&id).await.expect("get backfill").expect("exists");
        assert!(!b.state.is_terminal(), "{:?}: {:?}", b.state, b.error);
        (b.state == BackfillState::Running).then_some(())
    })
    .await;
    let waited = Instant::now();
    while waited.elapsed() < Duration::from_secs(5) {
        let b = store.get(&id).await.expect("get backfill").expect("exists");
        assert_eq!(b.state, BackfillState::Running, "{:?}", b.error);
        assert!(!readiness.report().blocked.is_empty(), "the block lifted");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }

    resume_pipeline(&api, PIPELINE).await;
    wait_completed(&mut running, &*store, &id, Duration::from_secs(180)).await;
    let final_rows = h
        .wait_converged(&mut running, Duration::from_secs(120))
        .await;
    running.stop().await;
    assert_versioned_order(&h.received.snapshot(), &final_rows);
}

/// The next `change` event of the live tail `response`, skipping comments, or `None` once
/// `deadline` has passed.
async fn next_tail_change(
    response: &mut reqwest::Response,
    buffer: &mut String,
    deadline: Instant,
) -> Option<(String, serde_json::Value)> {
    loop {
        while let Some(end) = buffer.find("\n\n") {
            let block: String = buffer.drain(..end + 2).collect();
            let (mut event, mut id, mut data) = (None, None, String::new());
            for line in block.lines() {
                if let Some(v) = line.strip_prefix("event: ") {
                    event = Some(v.to_owned());
                } else if let Some(v) = line.strip_prefix("id: ") {
                    id = Some(v.to_owned());
                } else if let Some(v) = line.strip_prefix("data: ") {
                    data.push_str(v);
                }
            }
            if event.as_deref() == Some("change") {
                let id = id.expect("a change event has an id");
                return Some((id, serde_json::from_str(&data).expect("payload v1")));
            }
            assert!(event.is_none(), "unexpected event {event:?}: {data}");
        }
        let left = deadline.checked_duration_since(Instant::now())?;
        let chunk = tokio::time::timeout(left, response.chunk()).await.ok()?;
        let bytes = chunk
            .expect("the stream reads")
            .expect("the stream stays open");
        buffer.push_str(std::str::from_utf8(&bytes).expect("utf-8"));
    }
}

/// D20: a token with `data:read` tails the pipeline, and sees exactly what its filter lets
/// through, as the sink gets it.
#[tokio::test]
#[ignore = "needs Docker"]
async fn e2e_tail_streams_transformed_changes() {
    e2e_tail_streams_transformed_changes_on(TestSystem::Postgres).await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn e2e_tail_streams_transformed_changes_sqlite() {
    e2e_tail_streams_transformed_changes_on(TestSystem::Sqlite).await;
}

async fn e2e_tail_streams_transformed_changes_on(system: TestSystem) {
    let (token, hash) = walle_api::auth::tokens::generate("e2e").expect("a token");
    let h = Harness::with(
        ITEMS_DDL,
        Setup {
            system,
            api: true,
            api_auth: Some(format!(
                "{{ methods: [tokens], tokens: [{{ id: e2e, hash: \"{hash}\", role: viewer, \
                 permissions: [\"data:read\"] }}] }}"
            )),
            pipeline_extra: Some("    filter: \"after.v == 1\""),
            ..Setup::default()
        },
    )
    .await;
    let (mut running, api) = h.start_with_api().await;
    let mut response = reqwest::Client::new()
        .get(format!("{api}/api/v1/pipelines/{PIPELINE}/tail"))
        .header("authorization", format!("Bearer {token}"))
        .send()
        .await
        .expect("open the tail");
    assert_eq!(response.status(), 200);
    assert_eq!(response.headers()["content-type"], "text/event-stream");

    // Odd ids match the filter. The keys can land on different log partitions, so the order
    // they arrive in across keys is not checked.
    for id in 1..=10 {
        exec(
            &h.src,
            &format!("insert into items values ({id}, {})", id % 2),
        )
        .await;
    }
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut buffer = String::new();
    let mut seen = Vec::new();
    while seen.len() < 5 {
        let Some((id, change)) = next_tail_change(&mut response, &mut buffer, deadline).await
        else {
            panic!("{} of 5 changes within 5 s: {seen:?}", seen.len());
        };
        let (partition, offset) = id.split_once('-').expect("<partition>-<offset>");
        partition.parse::<u32>().expect("a partition");
        offset.parse::<u64>().expect("an offset");
        assert_eq!(change["op"], "insert", "{change}");
        assert_eq!(change["table"], "items", "{change}");
        assert_eq!(change["after"]["v"]["v"], 1, "{change}");
        seen.push(change["after"]["id"]["v"].as_i64().expect("an int id"));
    }
    // Every matching row once, and nothing else arrives.
    let mut ids = seen.clone();
    ids.sort_unstable();
    assert_eq!(ids, [1, 3, 5, 7, 9], "{seen:?}");
    let quiet = Instant::now() + Duration::from_secs(1);
    let extra = next_tail_change(&mut response, &mut buffer, quiet).await;
    assert!(extra.is_none(), "a sixth change: {extra:?}");
    // The sink got the same five.
    h.wait_until(&mut running, "the delivered changes", |c| {
        distinct(c).len() >= 5
    })
    .await;
    assert_eq!(
        ids_seen(&h.received.snapshot()),
        HashSet::from([1, 3, 5, 7, 9])
    );
    drop(response);
    running.stop().await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn e2e_admin_endpoints() {
    e2e_admin_endpoints_on(TestSystem::Postgres).await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn e2e_admin_endpoints_sqlite() {
    e2e_admin_endpoints_on(TestSystem::Sqlite).await;
}

async fn e2e_admin_endpoints_on(system: TestSystem) {
    let h = Harness::with(
        "create table items(id int primary key, v int not null); \
         create publication e2e_pub for table items;",
        Setup {
            system,
            ..Setup::default()
        },
    )
    .await;
    let running = Running::start(h.config.clone()).await;
    let admin = serve_admin(&running, None).await;
    let base = format!("http://{}", admin.addr());

    let live = reqwest::get(format!("{base}/livez")).await.expect("livez");
    assert_eq!(live.status(), 200);

    // Ready once the reader streams and the worker polls, with both components reported.
    let deadline = Instant::now() + WAIT;
    let report = loop {
        let response = reqwest::get(format!("{base}/readyz"))
            .await
            .expect("readyz");
        let status = response.status();
        let body: serde_json::Value = response.json().await.expect("readyz json");
        if status == 200 {
            break body;
        }
        // While `run` is still starting the answer is 503 and not ready, never an early 200.
        assert_eq!(status, 503, "{body}");
        assert_eq!(body["ready"], false, "{body}");
        assert!(Instant::now() < deadline, "never became ready: {body}");
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    assert_eq!(report["ready"], true, "{report}");
    assert_eq!(report["starting"], false, "{report}");
    let names: Vec<&str> = report["components"]
        .as_array()
        .expect("components")
        .iter()
        .map(|c| c["name"].as_str().expect("name"))
        .collect();
    assert!(names.contains(&"reader:e2e"), "{names:?}");
    assert!(
        names.contains(&format!("worker:{PIPELINE}").as_str()),
        "{names:?}"
    );

    running.readiness.set_shutting_down();
    let response = reqwest::get(format!("{base}/readyz"))
        .await
        .expect("readyz");
    assert_eq!(response.status(), 503);
    let body: serde_json::Value = response.json().await.expect("readyz json");
    assert_eq!(body["shutting_down"], true, "{body}");

    running.stop().await;
    admin.stop().await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn e2e_telemetry_endpoint_down_does_not_affect_delivery() {
    const CHANGES: i64 = 100;
    // A port that was just free and now refuses connections.
    let closed = std::net::TcpListener::bind("127.0.0.1:0")
        .expect("bind")
        .local_addr()
        .expect("local addr")
        .port();
    let h = Harness::with(
        "create table items(id int primary key, v int not null); \
         create publication e2e_pub for table items;",
        Setup {
            telemetry: Some(format!(
                "telemetry:\n  otlp: {{ endpoint: \"http://127.0.0.1:{closed}\", export_interval: 200ms }}\n  \
                 traces: {{ sample_ratio: 1.0 }}\n  sample_interval: 200ms\n"
            )),
            ..Setup::default()
        },
    )
    .await;
    let telemetry = Telemetry::start(h.config.telemetry.as_ref())
        .await
        .expect("an unreachable collector does not fail startup");
    // Export spans too. `#[tokio::test]` runs on one thread, so a thread-scoped default covers
    // every task `run` spawns, without touching the global subscriber.
    let _traces = tracing::subscriber::set_default(tracing_subscriber::layer::SubscriberExt::with(
        tracing_subscriber::registry(),
        telemetry.tracing_layer().expect("traces are enabled"),
    ));
    let mut running = Running::start_with(h.config.clone(), telemetry);
    h.wait_for_active_slot(&running).await;

    exec(
        &h.src,
        &format!("insert into items select g, 0 from generate_series(1, {CHANGES}) g"),
    )
    .await;
    h.wait_until(&mut running, "every change", |c| {
        distinct(c).len() >= usize::try_from(CHANGES).unwrap()
    })
    .await;
    // Shutdown flushes against the dead collector; it is capped, never hangs.
    running.stop().await;
    assert_eq!(distinct(&h.received.snapshot()).len(), 100);
}

// ---------------------------------------------------------------------------------------------
// Backfills: the ordering argument of the backfill design, end to end against real Postgres.
// ---------------------------------------------------------------------------------------------

/// The `version` of a change on `versioned` (`None` for a delete).
fn version_of(change: &Change) -> Option<i64> {
    int_value(change)
}

/// [`common::order::assert_backfill_order`] on `versioned` (`id` key, `version` in column 1).
fn assert_versioned_order(changes: &[Change], final_rows: &HashMap<i64, i64>) {
    common::order::assert_backfill_order(
        changes,
        &common::order::OrderCheck {
            table: VERSIONED,
            key: &int_key,
            version_col: 1,
            full_image: &[],
        },
        final_rows,
    );
}

/// Keys of the `Read` rows (first deliveries) of `table`.
fn read_keys(changes: &[Change], table: &str) -> Vec<i64> {
    distinct(changes)
        .into_iter()
        .filter(|c| c.op == Op::Read && c.table == table)
        .map(int_key)
        .collect()
}

impl Harness {
    async fn backfills(&self) -> Arc<dyn BackfillStore> {
        self.system_db()
            .await
            .backfills(PoolRole::Api)
            .await
            .expect("connect backfill store")
    }

    /// `walle backfill start --source e2e --table public.<table> [--filter ..]`; returns the id.
    async fn start_backfill(&self, table: &str, filter: Option<&str>) -> String {
        let store = self.backfills().await;
        let mut out = Vec::new();
        run_backfill(
            &*store,
            &walle::backfill::source_infos(&self.config),
            BackfillAction::Start {
                source: "e2e".into(),
                table: vec![format!("public.{table}")],
                filter: filter.map(str::to_owned),
                pipeline: vec![],
                key: None,
                parallelism: None,
            },
            &mut out,
        )
        .await
        .expect("walle backfill start");
        let out = String::from_utf8(out).expect("utf-8 output");
        out.split('\t').next().expect("an id").to_owned()
    }

    /// Start `run` recording metrics into a fresh capture.
    async fn start_captured(&self) -> (Running, MetricsCapture) {
        let capture = MetricsCapture::new();
        let running = Running::start_with(self.config.clone(), capture.telemetry());
        self.wait_for_active_slot(&running).await;
        (running, capture)
    }

    /// Poll until the source's `versioned` rows and the last delivered states agree for every
    /// key (the source is read once, when this is called: writers must have stopped).
    async fn wait_converged(&self, running: &mut Running, timeout: Duration) -> HashMap<i64, i64> {
        let source = source_versions(&self.src).await;
        let received = Arc::clone(&self.received);
        poll_for(
            running,
            "delivered states equal the source",
            timeout,
            async || {
                let delivered = delivered_versions(&received.snapshot());
                source
                    .iter()
                    .all(|(k, v)| delivered.get(k) == Some(&Some(*v)))
                    .then_some(())
            },
        )
        .await;
        source
    }
}

/// Poll until backfill `id` is Completed (failing if it fails or is cancelled).
async fn wait_completed(
    running: &mut Running,
    store: &dyn BackfillStore,
    id: &str,
    timeout: Duration,
) -> Backfill {
    poll_for(
        running,
        &format!("backfill {id} completed"),
        timeout,
        async || {
            let b = store.get(id).await.expect("get backfill").expect("exists");
            assert!(
                !matches!(b.state, BackfillState::Failed | BackfillState::Cancelled),
                "backfill {id} ended {:?}: {:?}",
                b.state,
                b.error
            );
            (b.state == BackfillState::Completed).then_some(b)
        },
    )
    .await
}

/// Poll until backfill `id` has at least `chunks` durable chunks.
async fn wait_chunks(running: &mut Running, store: &dyn BackfillStore, id: &str, chunks: u64) {
    poll(running, &format!("{chunks} chunks of {id}"), async || {
        let b = store.get(id).await.expect("get backfill").expect("exists");
        assert_ne!(b.state, BackfillState::Failed, "{:?}", b.error);
        (b.chunks >= chunks).then_some(())
    })
    .await;
}

/// `walle.backfill.chunks` for `outcome` (and `reason`, when given).
fn chunks_metric(snapshot: &Snapshot, outcome: &str, reason: Option<&str>) -> f64 {
    chunks_metric_of(snapshot, None, outcome, reason)
}

/// [`chunks_metric`] of one table only, when `table` is given.
fn chunks_metric_of(
    snapshot: &Snapshot,
    table: Option<&str>,
    outcome: &str,
    reason: Option<&str>,
) -> f64 {
    let mut attributes = vec![("outcome", outcome)];
    attributes.extend(table.map(|t| ("table", t)));
    attributes.extend(reason.map(|r| ("reason", r)));
    snapshot
        .counter("walle.backfill.chunks", &attributes)
        .unwrap_or(0.0)
}

/// Installs, in the system DB, a trigger on `walle.writer_positions` that fails the append of a
/// writer on one partition (or any) when armed: the whole append transaction rolls back, as if
/// the log backend failed it. Every append of a non-empty batch writes that table.
async fn install_append_fault(sys: &str) {
    exec(
        sys,
        r"create sequence public.e2e_fault_hits;
          create table public.e2e_fault(writer text not null, part int, times int not null,
                                        sleep_ms int not null);
          create function public.e2e_fault() returns trigger language plpgsql as $$
          declare f record;
          begin
            select * into f from public.e2e_fault
              where writer = new.writer and (part is null or part = new.partition);
            -- A sequence survives the rollback the failure causes; a counter in a table would not.
            if found and nextval('public.e2e_fault_hits') <= f.times then
              perform pg_sleep(f.sleep_ms / 1000.0);
              raise exception 'e2e: injected append failure (writer %, partition %)',
                new.writer, new.partition;
            end if;
            return new;
          end $$;
          create trigger e2e_fault before insert on walle.writer_positions
            for each row execute function public.e2e_fault();",
    )
    .await;
}

/// Fail the next `times` appends of `writer` (on `partition`, or on any when `None`), each after
/// sleeping `sleep_ms` inside the append transaction.
async fn arm_append_fault(
    sys: &str,
    writer: &str,
    partition: Option<u32>,
    times: i32,
    sleep_ms: i32,
) {
    let part = partition.map_or_else(|| "null".to_owned(), |p| p.to_string());
    exec(
        sys,
        &format!("insert into public.e2e_fault values ('{writer}', {part}, {times}, {sleep_ms})"),
    )
    .await;
}

/// How many appends matched an armed fault: the first `times` of them failed.
async fn append_fault_hits(sys: &str) -> i64 {
    let mut conn = PgConnection::connect(sys).await.expect("connect sys");
    sqlx::query_scalar(
        "select case when is_called then last_value else 0 end from public.e2e_fault_hits",
    )
    .fetch_one(&mut conn)
    .await
    .expect("read fault hits")
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn e2e_backfill_under_concurrent_writes_keeps_per_key_order() {
    e2e_backfill_under_concurrent_writes_keeps_per_key_order_on(TestSystem::Postgres).await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn e2e_backfill_under_concurrent_writes_keeps_per_key_order_sqlite() {
    e2e_backfill_under_concurrent_writes_keeps_per_key_order_on(TestSystem::Sqlite).await;
}

async fn e2e_backfill_under_concurrent_writes_keeps_per_key_order_on(system: TestSystem) {
    const ROWS: i64 = 20_000;
    let h = Harness::with(
        &versioned_ddl(ROWS),
        Setup {
            system,
            source_extra: Some("backfill: { chunk_size: 500 }"),
            ..Setup::default()
        },
    )
    .await;
    let store = h.backfills().await;
    let (mut running, capture) = h.start_captured().await;

    let writers = VersionedWriters::spawn_paced(&h.src, 4, ROWS);
    let id = h.start_backfill(VERSIONED, None).await;
    let started = Instant::now();
    let backfill = wait_completed(&mut running, &*store, &id, Duration::from_secs(180)).await;
    let backfill_took = started.elapsed();
    let updates = writers.stop().await;
    let final_rows = h
        .wait_converged(&mut running, Duration::from_secs(120))
        .await;
    let metrics = capture.collect().await;
    running.stop().await;

    let changes = h.received.snapshot();
    assert_versioned_order(&changes, &final_rows);
    let evicted = metrics
        .counter("walle.backfill.evicted", &[])
        .unwrap_or(0.0);
    eprintln!(
        "concurrent writes: {updates} updates, backfill {:?} in {backfill_took:?}, {} chunks, \
         {} rows, {evicted} evicted ({} in the store), abandoned {}",
        backfill.state,
        backfill.chunks,
        backfill.rows,
        backfill.evicted,
        chunks_metric(&metrics, "abandoned", None)
    );
    assert!(
        evicted > 0.0,
        "no chunk row was evicted ({updates} updates)"
    );
    assert_eq!(
        backfill.rows + backfill.evicted,
        u64::try_from(ROWS).unwrap()
    );
}

/// The tables of the tests that need the backfill manager active (its xid history's floor set)
/// before a source transaction starts: a throttled backfill of `other` keeps it active. A
/// transaction that is already running when the manager activates is below the floor, and every
/// chunk whose snapshot it is in abandons itself (`history_gap`) until it ends: see the docs
/// site's Known limitations (Backfills).
fn activator_ddl(versioned_rows: i64) -> String {
    format!(
        "create table versioned(id int primary key, version int not null); \
         insert into versioned select g, 0 from generate_series(1, {versioned_rows}) g; \
         create table other(id int primary key, v int not null); \
         insert into other select g, 0 from generate_series(1, 2000) g; \
         create publication e2e_pub for table versioned, other;"
    )
}

/// Paces `other` (2,000 rows) over about five seconds.
const ACTIVATOR_PACING: &str = "backfill: { chunk_size: 50, max_rows_per_second: 400 }";

/// One transaction updates keys of the first chunk's range and stays open while that chunk is
/// read and made durable, then commits or rolls back.
async fn open_transaction_across_chunk(commit: bool) {
    const ROWS: i64 = 200;
    const TOUCHED: i64 = 10;
    let h = Harness::with(
        &activator_ddl(ROWS),
        Setup {
            source_extra: Some(ACTIVATOR_PACING),
            ..Setup::default()
        },
    )
    .await;
    let store = h.backfills().await;
    let (mut running, capture) = h.start_captured().await;
    let other = h.start_backfill("other", None).await;
    wait_chunks(&mut running, &*store, &other, 1).await;

    let mut open = PgConnection::connect(&h.src).await.expect("connect");
    sqlx::raw_sql(AssertSqlSafe(format!(
        "begin; update versioned set version = version + 1 where id <= {TOUCHED}"
    )))
    .execute(&mut open)
    .await
    .expect("open transaction");
    let id = h.start_backfill(VERSIONED, None).await;
    wait_chunks(&mut running, &*store, &id, 1).await;
    let end = if commit { "commit" } else { "rollback" };
    sqlx::raw_sql(AssertSqlSafe(end.to_owned()))
        .execute(&mut open)
        .await
        .expect("end transaction");
    for id in [&other, &id] {
        wait_completed(&mut running, &*store, id, Duration::from_secs(120)).await;
    }
    let final_rows = h
        .wait_converged(&mut running, Duration::from_secs(60))
        .await;
    // Give a (wrong) late change of the rolled-back keys time to show up.
    tokio::time::sleep(Duration::from_secs(1)).await;
    let metrics = capture.collect().await;
    running.stop().await;

    let changes = h.received.snapshot();
    assert_versioned_order(&changes, &final_rows);
    for key in 1..=TOUCHED {
        let history: Vec<(Op, Option<i64>)> = distinct(&changes)
            .into_iter()
            .filter(|c| c.table == VERSIONED && int_key(c) == key)
            .map(|c| (c.op, version_of(c)))
            .collect();
        let expected = if commit {
            vec![(Op::Read, Some(0)), (Op::Update, Some(1))]
        } else {
            vec![(Op::Read, Some(0))]
        };
        assert_eq!(history, expected, "{end}: key {key}");
    }
    // The open transaction is in the chunk's xip but was never dispatched before its window, so
    // it never makes a chunk abandon itself as lingering. (A `history_gap` redo can still happen
    // under load: some transaction of walle's own system DB, on this cluster, running at
    // activation. It costs a redo, not order.)
    assert_eq!(
        chunks_metric(&metrics, "abandoned", Some("lingering")),
        0.0,
        "the open transaction made a chunk abandon itself as lingering"
    );
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn e2e_backfill_with_open_transaction_across_chunk() {
    open_transaction_across_chunk(true).await;
    open_transaction_across_chunk(false).await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn e2e_sync_rep_lingering_commit_is_not_reordered() {
    // `other` keeps the backfill manager active (see `activator_ddl`) before the lingering
    // transaction starts, so that transaction is above the floor and in the history.
    let h = Harness::with(
        &activator_ddl(10),
        Setup {
            pg_settings: &[
                ("synchronous_standby_names", "walle_never"),
                ("synchronous_commit", "local"),
            ],
            source_extra: Some(ACTIVATOR_PACING),
            ..Setup::default()
        },
    )
    .await;
    let store = h.backfills().await;
    let (mut running, capture) = h.start_captured().await;
    let other = h.start_backfill("other", None).await;
    wait_chunks(&mut running, &*store, &other, 1).await;

    // Commits locally, then waits for a standby that never comes: its commit is flushed and
    // streamed while it is still in progress for every snapshot.
    let src = h.src.clone();
    let lingering = tokio::spawn(async move {
        exec(
            &src,
            "begin; set local synchronous_commit = remote_write; \
             update versioned set version = version + 1 where id = 1; commit;",
        )
        .await;
    });
    let mut conn = PgConnection::connect(&h.src).await.expect("connect");
    let waiter: i32 = poll(&mut running, "the sync-rep waiter", async || {
        sqlx::query_scalar("select pid from pg_stat_activity where wait_event = 'SyncRep'")
            .fetch_optional(&mut conn)
            .await
            .expect("pg_stat_activity")
    })
    .await;
    let versioned = h.start_backfill(VERSIONED, None).await;
    poll_for(
        &mut running,
        "a chunk of versioned abandoned as lingering",
        Duration::from_secs(60),
        async || {
            let metrics = capture.collect().await;
            let lingering =
                chunks_metric_of(&metrics, Some(VERSIONED), "abandoned", Some("lingering"));
            (lingering >= 1.0).then_some(())
        },
    )
    .await;
    let cancelled: bool = sqlx::query_scalar("select pg_cancel_backend($1)")
        .bind(waiter)
        .fetch_one(&mut conn)
        .await
        .expect("cancel the waiter");
    assert!(cancelled);
    lingering.await.expect("lingering transaction");

    for id in [&other, &versioned] {
        wait_completed(&mut running, &*store, id, Duration::from_secs(120)).await;
    }
    let final_rows = h
        .wait_converged(&mut running, Duration::from_secs(60))
        .await;
    let metrics = capture.collect().await;
    running.stop().await;
    assert_eq!(final_rows.get(&1), Some(&1));
    assert_versioned_order(&h.received.snapshot(), &final_rows);
    eprintln!(
        "lingering: abandoned lingering {}, history_gap {}",
        chunks_metric(&metrics, "abandoned", Some("lingering")),
        chunks_metric(&metrics, "abandoned", Some("history_gap"))
    );
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn e2e_reader_crash_mid_backfill_resumes_in_order() {
    e2e_reader_crash_mid_backfill_resumes_in_order_on(TestSystem::Postgres).await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn e2e_reader_crash_mid_backfill_resumes_in_order_sqlite() {
    e2e_reader_crash_mid_backfill_resumes_in_order_on(TestSystem::Sqlite).await;
}

async fn e2e_reader_crash_mid_backfill_resumes_in_order_on(system: TestSystem) {
    const ROWS: i64 = 10_000;
    let h = Harness::with(
        &versioned_ddl(ROWS),
        Setup {
            system,
            source_extra: Some("backfill: { chunk_size: 500, max_rows_per_second: 2000 }"),
            ..Setup::default()
        },
    )
    .await;
    let store = h.backfills().await;
    let mut running = h.start().await;
    let writers = VersionedWriters::spawn(&h.src, 4, ROWS);
    let id = h.start_backfill(VERSIONED, None).await;
    wait_chunks(&mut running, &*store, &id, 2).await;

    // Hard kill: drop `run` mid-backfill, without shutdown or drain; the writers keep going.
    running.task.abort();
    let killed = (&mut running.task).await;
    assert!(
        killed.as_ref().is_err_and(|e| e.is_cancelled()),
        "{killed:?}"
    );
    let at_kill = store.get(&id).await.expect("get").expect("exists");
    assert_eq!(at_kill.state, BackfillState::Running, "{at_kill:?}");
    h.wait_for_inactive_slot().await;
    tokio::time::sleep(Duration::from_millis(5)).await;
    let mut running = h.start().await;
    let backfill = wait_completed(&mut running, &*store, &id, Duration::from_secs(180)).await;
    let updates = writers.stop().await;
    let final_rows = h
        .wait_converged(&mut running, Duration::from_secs(120))
        .await;
    running.stop().await;
    eprintln!(
        "crash: {updates} updates, {} chunks durable at the kill, {} in all",
        at_kill.chunks, backfill.chunks
    );
    assert_versioned_order(&h.received.snapshot(), &final_rows);
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn e2e_backfill_crash_mid_chunk_no_reorder() {
    const ROWS: i64 = 5_000;
    let h = Harness::with(
        &versioned_ddl(ROWS),
        Setup {
            source_extra: Some("backfill: { chunk_size: 500 }"),
            ..Setup::default()
        },
    )
    .await;
    let store = h.backfills().await;
    let (mut running, capture) = h.start_captured().await;
    install_append_fault(&h.sys).await;
    // The first chunk append on partition 0 fails; the chunk's appends on the other partitions
    // may land (a durable prefix per partition), and the stream's emitter is poisoned with it.
    arm_append_fault(&h.sys, "backfill:e2e", Some(0), 1, 0).await;
    let writers = VersionedWriters::spawn(&h.src, 4, ROWS);
    let id = h.start_backfill(VERSIONED, None).await;
    let backfill = wait_completed(&mut running, &*store, &id, Duration::from_secs(180)).await;
    let updates = writers.stop().await;
    let final_rows = h
        .wait_converged(&mut running, Duration::from_secs(120))
        .await;
    let metrics = capture.collect().await;
    running.stop().await;

    assert!(
        append_fault_hits(&h.sys).await >= 1,
        "the fault never fired"
    );
    assert!(
        chunks_metric(&metrics, "failed", None) >= 1.0,
        "no chunk emit failed"
    );
    eprintln!(
        "chunk append failure: {updates} updates, {} chunks",
        backfill.chunks
    );
    assert_versioned_order(&h.received.snapshot(), &final_rows);
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn e2e_visible_change_append_failure_while_chunk_pending_no_reorder() {
    let h = Harness::with(
        &activator_ddl(200),
        Setup {
            // A long batch fill: two transactions committed seconds apart reach the destination
            // in one batch, so the chunk can be read between them.
            source_extra: Some(
                "batch_max_fill: 4s, backfill: { chunk_size: 50, max_rows_per_second: 400 }",
            ),
            ..Setup::default()
        },
    )
    .await;
    let store = h.backfills().await;
    let (mut running, capture) = h.start_captured().await;
    install_append_fault(&h.sys).await;
    // The failing append below holds an xid of this cluster (the system DB shares it) while it
    // sleeps; it must start after the manager's history floor, or every chunk would abandon
    // itself (`history_gap`) instead of waiting.
    let other = h.start_backfill("other", None).await;
    wait_chunks(&mut running, &*store, &other, 1).await;

    // The stream's next append sleeps, then fails.
    arm_append_fault(&h.sys, "reader:e2e", None, 1, 4_000).await;
    // X: visible to the first chunk of `versioned`, which is read while X waits in etl's batch.
    exec(
        &h.src,
        "update versioned set version = version + 1 where id = 1",
    )
    .await;
    let id = h.start_backfill(VERSIONED, None).await;
    poll(&mut running, "the backfill picked up", async || {
        let b = store.get(&id).await.expect("get").expect("exists");
        (b.state == BackfillState::Running).then_some(())
    })
    .await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    // Y: committed after the chunk's snapshot, so invisible to it (key 2 is evicted), and its
    // commit ends past the chunk's insert LSN. X and Y are dispatched in one batch whose append
    // fails: the frontier passes the chunk, which is inserted behind that doomed append.
    exec(
        &h.src,
        "update versioned set version = version + 1 where id = 2",
    )
    .await;
    assert_eq!(
        append_fault_hits(&h.sys).await,
        0,
        "a stream append started before Y committed, so X and Y may not share the failing batch"
    );
    let mut sys = PgConnection::connect(&h.sys).await.expect("connect sys");
    let sleeping = async |sys: &mut PgConnection| -> bool {
        sqlx::query_scalar::<_, i64>(
            "select count(*) from pg_stat_activity where wait_event = 'PgSleep'",
        )
        .fetch_one(sys)
        .await
        .expect("pg_stat_activity")
            > 0
    };
    poll(&mut running, "the failing stream append", async || {
        sleeping(&mut sys).await.then_some(())
    })
    .await;
    // The only injected failure is that stream append, so a failed chunk emit of `versioned`
    // proves its chunk was dispatched behind it (into the chain the failure poisons).
    poll_for(
        &mut running,
        "a chunk of versioned failed behind the stream append",
        Duration::from_secs(60),
        async || {
            let metrics = capture.collect().await;
            (chunks_metric_of(&metrics, Some(VERSIONED), "failed", None) >= 1.0).then_some(())
        },
    )
    .await;
    // etl replays X and Y after its retry delay (10 s); the destination's recover pauses the
    // reconciler and rolls the frontier back before it resets the emitter.
    for id in [&other, &id] {
        wait_completed(&mut running, &*store, id, Duration::from_secs(120)).await;
    }
    let final_rows = h
        .wait_converged(&mut running, Duration::from_secs(60))
        .await;
    let metrics = capture.collect().await;
    running.stop().await;

    assert!(
        append_fault_hits(&h.sys).await >= 1,
        "the fault never fired"
    );
    eprintln!(
        "visible change append failure: versioned chunks failed {}, emitted {}, abandoned {}; \
         all tables failed {}",
        chunks_metric_of(&metrics, Some(VERSIONED), "failed", None),
        chunks_metric_of(&metrics, Some(VERSIONED), "emitted", None),
        chunks_metric_of(&metrics, Some(VERSIONED), "abandoned", None),
        chunks_metric(&metrics, "failed", None),
    );
    let changes = h.received.snapshot();
    assert_versioned_order(&changes, &final_rows);
    // Key 1: the replayed update, then the row of a chunk that saw it, and nothing else.
    let key1: Vec<(Op, Option<i64>)> = distinct(&changes)
        .into_iter()
        .filter(|c| c.table == VERSIONED && int_key(c) == 1)
        .map(|c| (c.op, version_of(c)))
        .collect();
    assert_eq!(key1.first(), Some(&(Op::Update, Some(1))), "{key1:?}");
    assert!(
        key1.len() >= 2 && key1[1..].iter().all(|e| *e == (Op::Read, Some(1))),
        "{key1:?}"
    );
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn e2e_backfill_on_idle_source_completes() {
    // Four chunks: the sizer's 100 and 400 rows, then 500 (the `chunk_size` cap) and a short last
    // one of 400 (a table of exactly 1,500 rows would take a fifth, empty chunk to see its end).
    const ROWS: i64 = 1_400;
    let h = Harness::with(
        &versioned_ddl(ROWS),
        Setup {
            source_extra: Some("backfill: { chunk_size: 500 }"),
            ..Setup::default()
        },
    )
    .await;
    let store = h.backfills().await;
    let (mut running, capture) = h.start_captured().await;
    let started = Instant::now();
    let id = h.start_backfill(VERSIONED, None).await;
    let backfill = wait_completed(&mut running, &*store, &id, Duration::from_secs(120)).await;
    let took = started.elapsed();
    let final_rows = h
        .wait_converged(&mut running, Duration::from_secs(30))
        .await;
    let metrics = capture.collect().await;
    running.stop().await;

    assert_eq!(backfill.chunks, 4, "{backfill:?}");
    assert_versioned_order(&h.received.snapshot(), &final_rows);
    let wait = [("phase", "wait")];
    let name = "walle.backfill.chunk.duration";
    let count = metrics.histogram_count(name, &wait).expect("wait recorded");
    let sum = metrics.histogram_sum(name, &wait).expect("wait sum");
    let min = metrics.histogram_min(name, &wait).expect("wait min");
    let max = metrics.histogram_max(name, &wait).expect("wait max");
    // With three observations the median is exact: the sum less the two extremes.
    let p50 = if count == 3 {
        sum - min - max
    } else {
        metrics
            .histogram_quantile(name, &wait, 0.5)
            .expect("wait p50")
    };
    eprintln!(
        "idle source: backfill of {ROWS} rows in {took:?}; chunk wait over {count} chunks: \
         p50 {p50:.3}s, min {min:.3}s, max {max:.3}s, sum {sum:.3}s"
    );
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn e2e_initial_snapshot_per_pipeline() {
    e2e_initial_snapshot_per_pipeline_on(TestSystem::Postgres).await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn e2e_initial_snapshot_per_pipeline_sqlite() {
    e2e_initial_snapshot_per_pipeline_on(TestSystem::Sqlite).await;
}

async fn e2e_initial_snapshot_per_pipeline_on(system: TestSystem) {
    const ROWS: i64 = 100;
    let h = Harness::with(
        &versioned_ddl(ROWS),
        Setup {
            system,
            pipeline_extra: Some("    initial_snapshot: true"),
            second_pipeline: Some(""),
            ..Setup::default()
        },
    )
    .await;
    let store = h.backfills().await;
    let mut running = h.start().await;
    exec(
        &h.src,
        "update versioned set version = version + 1 where id <= 5; \
         insert into versioned select g, 0 from generate_series(101, 110) g;",
    )
    .await;
    let backfill = poll(&mut running, "the initial backfill", async || {
        store
            .list(None, &[])
            .await
            .expect("list backfills")
            .into_iter()
            .next()
    })
    .await;
    assert_eq!(backfill.pipelines, Some(vec![PIPELINE.to_owned()]));
    wait_completed(&mut running, &*store, &backfill.id, Duration::from_secs(60)).await;
    let final_rows = h.wait_converged(&mut running, WAIT).await;
    let live = |c: &[Change]| {
        distinct(c)
            .iter()
            .filter(|c| c.op != Op::Read)
            .map(|c| c.idempotency_key())
            .collect::<HashSet<_>>()
    };
    let expected_live = live(&h.received.snapshot());
    assert_eq!(expected_live.len(), 15, "5 updates and 10 inserts");
    let received2 = Arc::clone(&h.received2);
    poll(&mut running, "the live changes on hook2", async || {
        (live(&received2.snapshot()) == expected_live).then_some(())
    })
    .await;
    running.stop().await;

    assert_versioned_order(&h.received.snapshot(), &final_rows);
    // Every pre-existing row the stream did not touch is copied. Keys 1..=5 are copied unless
    // their update was invisible to the chunk and evicted it (the stream carries their state);
    // the live inserts are copied too when they committed before the chunk read their range.
    let copied: HashSet<i64> = read_keys(&h.received.snapshot(), VERSIONED)
        .into_iter()
        .collect();
    assert!(copied.is_superset(&(6..=ROWS).collect()), "{copied:?}");
    assert!(copied.is_subset(&(1..=ROWS + 10).collect()), "{copied:?}");
    assert!(
        read_keys(&h.received2.snapshot(), VERSIONED).is_empty(),
        "hook2 received backfilled rows"
    );
    assert_eq!(h.received2.snapshot().len(), 15);
}

/// The initial snapshot of a source whose rows change continuously from before walle's first
/// start. etl creates the apply slot asynchronously on that start; a chunk snapshot taken before
/// the slot's consistent point would miss an update committing between the two (not in the
/// chunk, never streamed), and the key would never converge. The manager waits for the slot.
#[tokio::test]
#[ignore = "needs Docker"]
async fn e2e_initial_snapshot_with_writes_from_before_the_first_start() {
    const ROWS: i64 = 5_000;
    let h = Harness::with(
        &versioned_ddl(ROWS),
        Setup {
            source_extra: Some("initial_snapshot: true, backfill: { chunk_size: 200 }"),
            ..Setup::default()
        },
    )
    .await;
    let store = h.backfills().await;
    let writers = VersionedWriters::spawn(&h.src, 4, ROWS);
    tokio::time::sleep(Duration::from_millis(500)).await;
    // Not `h.start()`, which waits for the slot: the manager may start before etl created it.
    let mut running = Running::start(h.config.clone()).await;
    let initial = poll(&mut running, "the initial backfill", async || {
        store
            .list(None, &[])
            .await
            .expect("list backfills")
            .into_iter()
            .next()
    })
    .await;
    let backfill =
        wait_completed(&mut running, &*store, &initial.id, Duration::from_secs(180)).await;
    let updates = writers.stop().await;
    let final_rows = h
        .wait_converged(&mut running, Duration::from_secs(120))
        .await;
    running.stop().await;
    eprintln!(
        "writes from before the first start: {updates} updates, {} chunks, {} rows, {} evicted",
        backfill.chunks, backfill.rows, backfill.evicted
    );
    assert_versioned_order(&h.received.snapshot(), &final_rows);
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn e2e_filtered_backfill_emits_only_matching_rows() {
    const ROWS: i64 = 1_000;
    let h = Harness::with(
        &versioned_ddl(ROWS),
        Setup {
            source_extra: Some("backfill: { chunk_size: 100 }"),
            ..Setup::default()
        },
    )
    .await;
    let store = h.backfills().await;
    let mut running = h.start().await;
    let id = h.start_backfill(VERSIONED, Some("id % 3 = 0")).await;
    let backfill = wait_completed(&mut running, &*store, &id, Duration::from_secs(60)).await;
    let matching: Vec<i64> = (1..=ROWS).filter(|id| id % 3 == 0).collect();
    let received = Arc::clone(&h.received);
    poll(&mut running, "every matching row", async || {
        (read_keys(&received.snapshot(), VERSIONED).len() >= matching.len()).then_some(())
    })
    .await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    running.stop().await;

    let changes = h.received.snapshot();
    let mut copied = read_keys(&changes, VERSIONED);
    copied.sort_unstable();
    assert_eq!(copied, matching, "copied keys");
    assert_eq!(backfill.rows, u64::try_from(matching.len()).unwrap());
    assert!(
        distinct(&changes)
            .iter()
            .all(|c| c.op == Op::Read && version_of(c) == Some(0)),
        "only read rows at version 0"
    );
}

/// Every relation, function, sequence, event trigger, trigger, schema and publication of the
/// database, outside temporary schemas, as sorted lines.
async fn catalog(url: &str) -> Vec<String> {
    let mut conn = PgConnection::connect(url).await.expect("connect");
    sqlx::query_scalar(
        "select line from (
           select 'relation ' || n.nspname || '.' || c.relname || ' ' || c.relkind::text as line
             from pg_class c join pg_namespace n on n.oid = c.relnamespace
             where n.nspname !~ '^pg_(toast_)?temp_'
           union all
           select 'function ' || n.nspname || '.' || p.proname || '(' ||
                  pg_get_function_identity_arguments(p.oid) || ')'
             from pg_proc p join pg_namespace n on n.oid = p.pronamespace
           union all select 'event trigger ' || evtname from pg_event_trigger
           union all select 'trigger ' || tgname from pg_trigger
           union all select 'schema ' || nspname from pg_namespace
             where nspname !~ '^pg_(toast_)?temp_'
           union all select 'publication ' || pubname from pg_publication
           union all select 'type ' || n.nspname || '.' || t.typname
             from pg_type t join pg_namespace n on n.oid = t.typnamespace
             where n.nspname !~ '^pg_(toast_)?temp_'
         ) catalog order by line",
    )
    .fetch_all(&mut conn)
    .await
    .expect("read catalog")
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn e2e_source_db_untouched_by_backfill() {
    const ROWS: i64 = 2_000;
    let h = Harness::with(
        &versioned_ddl(ROWS),
        Setup {
            source_extra: Some("initial_snapshot: true, backfill: { chunk_size: 500 }"),
            ..Setup::default()
        },
    )
    .await;
    let before = catalog(&h.src).await;
    let store = h.backfills().await;
    let mut running = h.start().await;
    let initial = poll(&mut running, "the initial backfill", async || {
        store
            .list(None, &[])
            .await
            .expect("list backfills")
            .into_iter()
            .next()
    })
    .await;
    wait_completed(&mut running, &*store, &initial.id, Duration::from_secs(60)).await;
    let filtered = h.start_backfill(VERSIONED, Some("id > 1000")).await;
    wait_completed(&mut running, &*store, &filtered, Duration::from_secs(60)).await;
    running.stop().await;
    let after = catalog(&h.src).await;

    let added: Vec<&String> = after.iter().filter(|l| !before.contains(l)).collect();
    let removed: Vec<&String> = before.iter().filter(|l| !after.contains(l)).collect();
    assert!(
        added.is_empty() && removed.is_empty(),
        "the source catalog changed: added {added:?}, removed {removed:?}"
    );
}

/// How many changes the log's namespaces hold, and how many of them pipeline `group` has not
/// committed past (its log lag), over every partition.
async fn log_totals(sys: &str, group: &str) -> (u64, u64) {
    let mut conn = PgConnection::connect(sys).await.expect("connect sys");
    let (logged, lag): (i64, i64) = sqlx::query_as(
        "select coalesce(sum(h.next_offset), 0)::bigint, \
                coalesce(sum(h.next_offset - coalesce(o.next_offset, 0)), 0)::bigint \
         from walle.log_heads h \
         join walle.log_namespaces n on n.namespace <> '' \
           and h.partition >= n.base and h.partition < n.base + n.partitions \
         left join walle.consumer_offsets o \
           on o.partition = h.partition - n.base and o.grp = $1",
    )
    .bind(group)
    .fetch_one(&mut conn)
    .await
    .expect("read log heads and offsets");
    (u64::try_from(logged).unwrap(), u64::try_from(lag).unwrap())
}

/// Poll until the log holds at least `logged` changes and [`PIPELINE`] has committed past all
/// of them: every change was delivered, filtered, parked or tombstoned.
async fn wait_log_lag_zero(running: &mut Running, sys: &str, logged: u64) {
    poll(
        running,
        &format!("{logged} logged changes and log lag 0"),
        async || {
            let (total, lag) = log_totals(sys, PIPELINE).await;
            (total >= logged && lag == 0).then_some(())
        },
    )
    .await;
}

/// `items` with an `after.v > 0` filter, so a delete (whose `after` is null) fails the filter.
const FAILING_FILTER: &str = "    filter: \"after.v > 0\"";

#[tokio::test]
#[ignore = "needs Docker"]
async fn e2e_tables_columns_and_filter_on_webhook() {
    let h = Harness::with(
        "create table orders(id int primary key, status text not null, secret text, email text); \
         alter table orders replica identity full; \
         create table audit(id int primary key, note text); \
         create publication e2e_pub for table orders, audit;",
        Setup {
            pipeline_extra: Some(
                "    tables: { include: [\"public.*\"], exclude: [public.audit] }
    ops: [insert, update]
    filter: \"op == 'delete' || after.status != 'draft'\"
    columns:
      - { tables: [public.orders], exclude: [secret], rename: { email: email_address } }",
            ),
            ..Setup::default()
        },
    )
    .await;
    let (mut running, capture) = h.start_captured().await;
    exec(
        &h.src,
        "insert into orders values (1, 'paid', 's1', 'a@x'), (2, 'draft', 's2', 'b@x'), \
                                   (3, 'paid', 's3', 'c@x'); \
         insert into audit values (1, 'n'); \
         update orders set status = 'draft' where id = 3; \
         update orders set status = 'shipped', secret = 's9' where id = 1; \
         delete from orders where id = 1;",
    )
    .await;
    // 7 logged: 4 inserts, 2 updates, 1 delete. The draft insert of 2 and the update of 3 to
    // draft (filter), the audit insert (table) and the delete (ops) are filtered.
    wait_log_lag_zero(&mut running, &h.sys, 7).await;
    h.wait_until(&mut running, "the kept changes", |c| distinct(c).len() >= 3)
        .await;
    let metrics = capture.collect().await;
    running.stop().await;

    let changes = h.received.snapshot();
    let kept = distinct(&changes);
    let text = |s: &str| Value::Text(s.to_owned());
    let row = |id: i64, status: &str, email: &str| {
        Some(Row(vec![Value::Int(id), text(status), text(email)]))
    };
    /// Key, op, before, after, changed column indexes and the row's column names.
    type Seen = (
        i64,
        Op,
        Option<Row>,
        Option<Row>,
        Option<Vec<u16>>,
        Vec<String>,
    );
    let mut seen: Vec<Seen> = kept
        .iter()
        .map(|c| {
            assert_eq!(
                (c.namespace.as_str(), c.table.as_str()),
                ("public", "orders")
            );
            (
                int_key(c),
                c.op,
                c.before.clone(),
                c.after.clone(),
                c.changed_cols.clone(),
                h.received.names_of(c),
            )
        })
        .collect();
    // Per key in log order (a stable sort keeps each key's arrival order).
    seen.sort_by_key(|s| s.0);
    let names: Vec<String> = ["id", "status", "email_address"].map(String::from).to_vec();
    assert_eq!(
        seen,
        vec![
            (
                1,
                Op::Insert,
                None,
                row(1, "paid", "a@x"),
                None,
                names.clone()
            ),
            (
                1,
                Op::Update,
                row(1, "paid", "a@x"),
                row(1, "shipped", "a@x"),
                None, // `changed` is set only for updates with unchanged TOAST columns
                names.clone()
            ),
            (
                3,
                Op::Insert,
                None,
                row(3, "paid", "c@x"),
                None,
                names.clone()
            ),
        ]
    );
    assert_per_key_order(&changes);
    let filtered = |reason| {
        metrics
            .counter(
                "walle.filtered",
                &[("pipeline", PIPELINE), ("reason", reason)],
            )
            .unwrap_or(0.0)
    };
    assert_eq!(filtered("table"), 1.0, "filtered by table");
    assert_eq!(filtered("filter"), 2.0, "filtered by the filter");
    assert_eq!(filtered("op"), 1.0, "filtered by op (the delete)");
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn e2e_filter_error_dead_goes_to_dlq() {
    let h = Harness::with(
        ITEMS_DDL,
        Setup {
            pipeline_extra: Some(FAILING_FILTER),
            ..Setup::default()
        },
    )
    .await;
    let store = h.parking().await;
    let mut running = h.start().await;
    exec(
        &h.src,
        "insert into items values (1, 5), (2, 0); delete from items where id = 1;",
    )
    .await;
    let entries = poll(&mut running, "the failed delete parked", async || {
        let entries = parked(&*store).await;
        (!entries.is_empty()).then_some(entries)
    })
    .await;
    wait_log_lag_zero(&mut running, &h.sys, 3).await;
    h.wait_until(&mut running, "key 1's insert", |c| !c.is_empty())
        .await;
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
    let table = h
        .dlq(DlqAction::List {
            status: None,
            partition: None,
            limit: 50,
            json: false,
        })
        .await;
    running.stop().await;

    assert_eq!(entries.len(), 1, "{entries:?}");
    assert_eq!(entries[0].status, ParkedStatus::Dead, "{:?}", entries[0]);
    assert_eq!(entries[0].change.op, Op::Delete);
    assert_eq!(int_key(&entries[0].change), 1);
    assert_eq!(listed.len(), 1, "{listed:?}");
    assert_eq!(listed[0]["status"], "dead");
    let error = listed[0]["last_error"].as_str().expect("a last_error");
    assert!(error.starts_with("filter: "), "{error}");
    assert_eq!(listed[0]["error_kind"], "transform", "{listed:?}");
    assert_eq!(listed[0]["error_status"], serde_json::Value::Null);
    assert!(table.contains("filter: "), "{table}");
    // Only key 1's insert passed: key 2's insert was filtered (`v > 0` is false).
    let changes = h.received.snapshot();
    let kept = distinct(&changes);
    assert_eq!(kept.len(), 1, "unexpected changes delivered");
    assert_eq!((int_key(kept[0]), kept[0].op), (1, Op::Insert));
    assert!(tombstones(&*store).await.is_empty());
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn e2e_filter_error_skip_tombstones() {
    let h = Harness::with(
        ITEMS_DDL,
        Setup {
            pipeline_extra: Some("    filter: \"after.v > 0\"\n    on_transform_error: skip"),
            ..Setup::default()
        },
    )
    .await;
    let store = h.parking().await;
    let mut running = h.start().await;
    exec(
        &h.src,
        "insert into items values (1, 5), (2, 0); delete from items where id = 1; \
         insert into items values (3, 7);",
    )
    .await;
    wait_log_lag_zero(&mut running, &h.sys, 4).await;
    h.wait_until(&mut running, "keys 1 and 3", |c| distinct(c).len() >= 2)
        .await;
    let listed: Vec<serde_json::Value> = serde_json::from_str(
        &h.dlq(DlqAction::Tombstones {
            limit: 50,
            json: true,
        })
        .await,
    )
    .expect("dlq tombstones --json");
    running.stop().await;

    assert_eq!(listed.len(), 1, "{listed:?}");
    assert_eq!(listed[0]["reason"], "transform_skipped");
    let stones = tombstones(&*store).await;
    assert_eq!(stones.len(), 1, "{stones:?}");
    assert_eq!(stones[0].reason, "transform_skipped");
    assert!(parked(&*store).await.is_empty(), "skip parked a change");
    let changes = h.received.snapshot();
    let mut kept: Vec<(i64, Op)> = distinct(&changes)
        .iter()
        .map(|c| (int_key(c), c.op))
        .collect();
    kept.sort_unstable_by_key(|k| k.0);
    assert_eq!(kept, vec![(1, Op::Insert), (3, Op::Insert)]);
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn e2e_backfill_rows_pass_through_filter() {
    const ROWS: i64 = 10;
    let h = Harness::with(
        &format!(
            "create table nums(id int primary key, n int not null); \
             insert into nums select g, g from generate_series(1, {ROWS}) g; \
             create publication e2e_pub for table nums;"
        ),
        Setup {
            pipeline_extra: Some("    filter: \"op == 'read' && after.n > 5\""),
            ..Setup::default()
        },
    )
    .await;
    let store = h.backfills().await;
    let mut running = h.start().await;
    let id = h.start_backfill("nums", None).await;
    wait_completed(&mut running, &*store, &id, Duration::from_secs(60)).await;
    // A streamed insert is not a `read`: filtered.
    exec(&h.src, "insert into nums values (11, 11)").await;
    wait_log_lag_zero(&mut running, &h.sys, u64::try_from(ROWS).unwrap() + 1).await;
    h.wait_until(&mut running, "rows 6..=10", |c| distinct(c).len() >= 5)
        .await;
    running.stop().await;

    let changes = h.received.snapshot();
    let kept = distinct(&changes);
    assert!(kept.iter().all(|c| c.op == Op::Read), "a non-read passed");
    let mut ids: Vec<i64> = kept.iter().map(|c| int_key(c)).collect();
    ids.sort_unstable();
    assert_eq!(ids, (6..=ROWS).collect::<Vec<_>>());
    for c in kept {
        let id = int_key(c);
        assert_eq!(c.after, Some(Row(vec![Value::Int(id), Value::Int(id)])));
    }
}

// ---- Helpers shared by the sink modules (`kafka`, `nats`, `sqs`, `sns`, `redis`) ----

/// Per key, the records are in log order with at-least-once replays: a record is either the
/// next change after the latest one seen so far (at a greater source position), or a repeat
/// of a change already seen (a redelivery, which restarts from that change and then goes on
/// in order). Nothing skips ahead, and no change first appears before an earlier one of its
/// key.
fn assert_log_order_with_replays(changes: &[Change]) {
    /// A change's idempotency key and source position.
    type Seen = ([u8; 16], (u64, u64));
    // Per key: the changes in first-delivery order, and the index of the previous record in
    // that order.
    let mut per_key: HashMap<i64, (Vec<Seen>, usize)> = HashMap::new();
    for change in changes {
        let id = int_key(change);
        let ik = change.idempotency_key();
        let position = change.position.as_postgres().expect("postgres position");
        let (order, previous) = per_key.entry(id).or_default();
        let index = match order.iter().position(|(k, _)| *k == ik) {
            Some(seen) => seen,
            None => {
                if let Some((_, latest)) = order.last() {
                    assert!(
                        position > *latest,
                        "key {id}: position {position:?} first delivered after {latest:?}"
                    );
                    assert_eq!(
                        *previous + 1,
                        order.len(),
                        "key {id}: a new change after a replay of change {previous} \
                         without the ones between"
                    );
                }
                order.push((ik, position));
                order.len() - 1
            }
        };
        assert!(
            index <= *previous + 1,
            "key {id}: skipped from change {previous} to {index}"
        );
        *previous = index;
    }
}

/// The `items` rows of the source DB, `id → v`.
async fn source_rows(src: &str) -> HashMap<i64, i64> {
    let mut conn = PgConnection::connect(src).await.expect("connect");
    let rows: Vec<(i32, i32)> = sqlx::query_as("select id, v from items")
        .fetch_all(&mut conn)
        .await
        .expect("read items");
    rows.into_iter()
        .map(|(id, v)| (i64::from(id), i64::from(v)))
        .collect()
}

/// Per key, the last record (in offset order) holds the source's current row.
fn assert_last_is_source_row(changes: &[Change], source: &HashMap<i64, i64>) {
    let mut last: HashMap<i64, &Change> = HashMap::new();
    for change in changes {
        last.insert(int_key(change), change);
    }
    assert_eq!(last.len(), source.len(), "keys in the sink vs source");
    for (id, v) in source {
        let change = last
            .get(id)
            .unwrap_or_else(|| panic!("key {id} not in the sink"));
        assert_eq!(
            change.after,
            Some(Row(vec![Value::Int(*id), Value::Int(*v)])),
            "last record of key {id}"
        );
    }
}

/// `count` single-row transactions `v = v + 1` on pseudo-random keys of `1..=keys`.
fn spawn_updates(src: &str, seed: u64, keys: i64, count: u64) -> JoinHandle<()> {
    let src = src.to_owned();
    tokio::spawn(async move {
        let mut conn = PgConnection::connect(&src).await.expect("connect writer");
        // xorshift64*, as in `Writers`.
        let mut state = 0x9E37_79B9_7F4A_7C15_u64 ^ (seed + 1).wrapping_mul(0xA24B_AED4);
        for _ in 0..count {
            state ^= state >> 12;
            state ^= state << 25;
            state ^= state >> 27;
            let r = state.wrapping_mul(0x2545_F491_4F6C_DD1D);
            let key = i64::try_from(r % u64::try_from(keys).unwrap()).unwrap() + 1;
            sqlx::query("update items set v = v + 1 where id = $1")
                .bind(i32::try_from(key).unwrap())
                .execute(&mut conn)
                .await
                .expect("writer update");
        }
    })
}

/// Per key, the values `v` delivered (duplicates dropped) are `0, 1, 2, ...`: the source's
/// commit order for that key, since every update adds 1 under the row lock.
fn assert_contiguous_values(changes: &[Change]) {
    let mut per_key: HashMap<i64, Vec<i64>> = HashMap::new();
    for change in distinct(changes) {
        per_key
            .entry(int_key(change))
            .or_default()
            .push(int_value(change).expect("no deletes"));
    }
    for (id, values) in per_key {
        let expected: Vec<i64> = (0..).take(values.len()).collect();
        assert_eq!(values, expected, "values of key {id}");
    }
}

/// The `next_offset` walle committed for [`PIPELINE`] on log partition `p` (0 if none).
async fn walle_committed(sys: &str, p: u32) -> u64 {
    let mut conn = PgConnection::connect(sys).await.expect("connect sys");
    let next: Option<i64> = sqlx::query_scalar(
        "select next_offset from walle.consumer_offsets where grp = $1 and partition = $2",
    )
    .bind(PIPELINE)
    .bind(i32::try_from(p).unwrap())
    .fetch_optional(&mut conn)
    .await
    .expect("read walle's committed offset");
    next.map_or(0, |n| u64::try_from(n).unwrap())
}

/// The end of log partition `p` of the (one) source's namespace: the offset its next change
/// gets.
async fn log_end(sys: &str, p: u32) -> u64 {
    let mut conn = PgConnection::connect(sys).await.expect("connect sys");
    let end: i64 = sqlx::query_scalar(
        "select next_offset from walle.log_heads where partition = $1 + \
         (select base from walle.log_namespaces where namespace <> '' order by slot limit 1)",
    )
    .bind(i32::try_from(p).unwrap())
    .fetch_one(&mut conn)
    .await
    .expect("read log head");
    u64::try_from(end).unwrap()
}

/// The sink's committed offset *K* of log partition `p` (0 if none), read by opening a
/// session of the pipeline's transactional sink. Opening fences walle's session: call it only
/// while `run` is stopped.
async fn sink_committed(kind: &str, config: &Config, p: u32) -> u64 {
    let sink = walle::registry::default_sink_registry()
        .build_transactional(kind, PIPELINE, config.pipelines[0].sink.config.clone())
        .expect("build the transactional sink");
    let deadline = Instant::now() + WAIT;
    loop {
        match sink.open(p).await {
            Ok((_, committed)) => return committed.map_or(0, |c| c.next.0),
            Err(e) if e.class == ErrorClass::Retryable && Instant::now() < deadline => {
                eprintln!("open partition {p}: {}", e.message);
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
            Err(e) => panic!("open partition {p}: {e:?}"),
        }
    }
}

/// `delivered` holds each change of `logged` exactly once (by idempotency key, which
/// [`decode_record`] checked against the `walle-idempotency-key` header), and per key in
/// `logged`'s order.
fn assert_exactly_the_log(delivered: &[Change], logged: &[Change]) {
    let keys: Vec<[u8; 16]> = delivered.iter().map(Change::idempotency_key).collect();
    let unique: HashSet<[u8; 16]> = keys.iter().copied().collect();
    assert_eq!(unique.len(), keys.len(), "an idempotency key repeats");
    let expected: HashSet<[u8; 16]> = logged.iter().map(Change::idempotency_key).collect();
    assert_eq!(unique, expected, "delivered vs logged changes");
    let per_key = |changes: &[Change]| {
        let mut out: HashMap<_, Vec<[u8; 16]>> = HashMap::new();
        for c in changes {
            out.entry(c.group_key())
                .or_default()
                .push(c.idempotency_key());
        }
        out
    };
    assert_eq!(
        per_key(delivered),
        per_key(logged),
        "per-key idempotency key sequences: sink vs log"
    );
    assert_per_key_order(delivered);
}

/// Postgres source → walle → Kafka (`kind: kafka`), read back with a plain consumer.
#[cfg(feature = "kafka")]
mod kafka {
    use super::*;
    use std::sync::atomic::AtomicUsize;
    use walle_sink_kafka::testing::{
        commit_group_offset, create_topic, open_transaction_records, read_topic,
        read_topic_uncommitted,
    };
    use walle_sink_kafka::{HEADER_IDEMPOTENCY_KEY, HEADER_OP, HEADER_PAYLOAD_VERSION};
    use walle_testkit::kafka::KafkaContainer;
    use walle_worker::WorkerError;

    /// The topic `cdc.{table}` renders to for `items`.
    const TOPIC: &str = "cdc.items";
    /// Upper bound for every change reaching Kafka, outages included.
    const KAFKA_WAIT: Duration = Duration::from_secs(120);

    /// Pipeline settings of a [`KafkaHarness`].
    struct KafkaSetup {
        /// `log.partitions`.
        partitions: u32,
        /// `sink.delivery`; omitted when `None`.
        delivery: Option<&'static str>,
        /// The pipeline's `on_failure` value (a YAML flow mapping); omitted when `None`.
        on_failure: Option<&'static str>,
        /// Extra entries of `sink.config`'s flow mapping, each starting with `, `.
        sink_extra: &'static str,
        /// SQL run in the source DB after [`ITEMS_DDL`].
        extra_ddl: Option<&'static str>,
        /// Topics to create besides [`TOPIC`] (8 partitions each).
        extra_topics: &'static [&'static str],
        /// Extra entries of the pipeline's mapping, as YAML lines indented by four spaces.
        pipeline_extra: &'static str,
    }

    impl Default for KafkaSetup {
        fn default() -> Self {
            KafkaSetup {
                partitions: 4,
                delivery: None,
                on_failure: None,
                sink_extra: "",
                extra_ddl: None,
                extra_topics: &[],
                pipeline_extra: "",
            }
        }
    }

    /// A Postgres container (source and system DB with [`ITEMS_DDL`]), a Kafka broker and a
    /// config wiring them with pipeline [`PIPELINE`] and topic template `cdc.{table}`.
    struct KafkaHarness {
        _pg: PgContainer,
        kafka: KafkaContainer,
        src: String,
        sys: String,
        config: Config,
    }

    /// One record read back: its partition and the change its value decodes to.
    struct Record {
        partition: i32,
        change: Change,
    }

    impl KafkaHarness {
        async fn new(setup: KafkaSetup) -> KafkaHarness {
            let pg = PgContainer::start().await;
            pg.create_db(SOURCE_DB).await;
            pg.create_db("sys").await;
            let src = pg.url(SOURCE_DB);
            exec(&src, ITEMS_DDL).await;
            if let Some(ddl) = setup.extra_ddl {
                exec(&src, ddl).await;
            }
            let kafka = KafkaContainer::start().await;
            for topic in std::iter::once(&TOPIC).chain(setup.extra_topics) {
                create_topic(&kafka.bootstrap(), topic, 8).await;
            }
            // The tests compare the sink with the whole log after delivery: the janitor keeps
            // delivered entries for the test's life.
            let yaml = format!(
                r#"
system_db: "{sys}"
log: {{ partitions: {partitions}, retention: {{ keep: 1h }} }}
sources:
  - {{ id: e2e, kind: postgres, connection: "{src}", publication: e2e_pub }}
pipelines:
  - id: {PIPELINE}
    source: e2e
    sink: {{ kind: kafka,{delivery} config: {{ brokers: "{brokers}", topic: "cdc.{{table}}"{extra} }} }}
{on_failure}
{pipeline_extra}
"#,
                pipeline_extra = setup.pipeline_extra,
                sys = pg.url("sys"),
                partitions = setup.partitions,
                brokers = kafka.bootstrap(),
                extra = setup.sink_extra,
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
            KafkaHarness {
                sys: pg.url("sys"),
                _pg: pg,
                kafka,
                src,
                config,
            }
        }

        async fn start(&self) -> Running {
            let running = Running::start(self.config.clone()).await;
            wait_for_active_slot(&self.src, &running).await;
            running
        }

        async fn parking(&self) -> PgParking {
            PgParking::connect(&self.sys)
                .await
                .expect("connect parking store")
        }

        /// Read the topic until it holds `total` distinct changes (it may hold duplicates),
        /// failing on [`KAFKA_WAIT`] or if `run` exits.
        async fn wait_for(&self, running: &mut Running, total: usize) -> Vec<Record> {
            let deadline = Instant::now() + KAFKA_WAIT;
            let mut want = total;
            loop {
                let records = self.read(want, Duration::from_secs(5)).await;
                let changes: Vec<Change> = records.iter().map(|r| r.change.clone()).collect();
                let seen = distinct(&changes).len();
                if seen >= total {
                    return records;
                }
                if running.task.is_finished() {
                    let result = (&mut running.task).await;
                    panic!("run exited while waiting for {total} changes: {result:?}");
                }
                assert!(
                    Instant::now() < deadline,
                    "timed out waiting for {total} changes in {TOPIC}; read {} records ({seen} \
                     distinct)",
                    records.len()
                );
                // Duplicates count towards `expect`: ask for the missing ones on top.
                want = records.len() + (total - seen);
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
        }

        /// Every record of the topic: reads until nothing more arrives within `quiet`.
        async fn read_all(&self, quiet: Duration) -> Vec<Record> {
            self.read(usize::MAX, quiet).await
        }

        async fn read(&self, expect: usize, timeout: Duration) -> Vec<Record> {
            read_topic(&self.kafka.bootstrap(), TOPIC, expect, timeout)
                .await
                .into_iter()
                .map(decode_record)
                .collect()
        }
    }

    /// Decode a record's value (a payload v1 change object) and check its key and headers
    /// against the change.
    ///
    /// The consumer hands values over as a `serde_json::Value`, whose objects are sorted by
    /// name, so rows decode in column order only for tables whose columns are in name order
    /// (`items(id, v)`).
    fn decode_record(record: walle_sink_kafka::testing::Received) -> Record {
        let element: Element = serde_json::from_value(record.value.clone())
            .unwrap_or_else(|e| panic!("record value is not a payload v1 change: {e}"));
        let op = serde_json::to_value(element.op).expect("op");
        let change = decode_element(element)
            .unwrap_or_else(|e| panic!("record value: {e}"))
            .change;
        assert_eq!(
            record.key.as_slice(),
            change.group_key().as_ref(),
            "record key"
        );
        let idempotency: String = change
            .idempotency_key()
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect();
        assert_eq!(
            record.header(HEADER_IDEMPOTENCY_KEY),
            Some(idempotency.as_bytes())
        );
        assert_eq!(record.header(HEADER_PAYLOAD_VERSION), Some(b"1".as_slice()));
        assert_eq!(
            record.header(HEADER_OP),
            Some(op.as_str().expect("op string").as_bytes())
        );
        Record {
            partition: record.partition,
            change,
        }
    }

    fn changes(records: &[Record]) -> Vec<Change> {
        records.iter().map(|r| r.change.clone()).collect()
    }

    /// Every record of one key is in one Kafka partition.
    fn assert_one_partition_per_key(records: &[Record]) {
        let mut partitions: HashMap<i64, i32> = HashMap::new();
        for r in records {
            let id = int_key(&r.change);
            let first = *partitions.entry(id).or_insert(r.partition);
            assert_eq!(first, r.partition, "key {id} in two partitions");
        }
    }

    #[tokio::test]
    #[ignore = "needs Docker"]
    async fn e2e_kafka_at_least_once_keeps_per_key_order() {
        const KEYS: i64 = 50;
        const TOTAL: usize = 2_000;
        const WRITERS: u64 = 4;
        let h = KafkaHarness::new(KafkaSetup {
            partitions: 16,
            ..KafkaSetup::default()
        })
        .await;
        let mut running = h.start().await;

        exec(
            &h.src,
            &format!("insert into items select g, 0 from generate_series(1, {KEYS}) g"),
        )
        .await;
        let updates = u64::try_from(TOTAL).unwrap() - u64::try_from(KEYS).unwrap();
        let writers: Vec<_> = (0..WRITERS)
            .map(|n| {
                let count = updates / WRITERS + u64::from(n < updates % WRITERS);
                spawn_updates(&h.src, n, KEYS, count)
            })
            .collect();
        for writer in writers {
            writer.await.expect("writer");
        }
        h.wait_for(&mut running, TOTAL).await;
        running.stop().await;

        let records = h.read_all(Duration::from_secs(3)).await;
        let delivered = changes(&records);
        assert_eq!(
            distinct(&delivered).len(),
            TOTAL,
            "unexpected extra changes"
        );
        assert_one_partition_per_key(&records);
        assert_per_key_order(&delivered);
        assert_contiguous_values(&delivered);

        // Per key, the idempotency keys in Kafka are the log's, in the log's order.
        let mut sys = PgConnection::connect(&h.sys).await.expect("connect sys");
        let per_key = |changes: Vec<&Change>| {
            let mut out: HashMap<i64, Vec<[u8; 16]>> = HashMap::new();
            for c in changes {
                out.entry(int_key(c)).or_default().push(c.idempotency_key());
            }
            out
        };
        let logged = read_log(&mut sys).await;
        assert_eq!(logged.len(), TOTAL, "log length");
        assert_eq!(
            per_key(distinct(&delivered)),
            per_key(logged.iter().collect()),
            "per-key idempotency key sequences: Kafka vs log"
        );
        assert_last_is_source_row(&delivered, &source_rows(&h.src).await);
    }

    #[tokio::test]
    #[ignore = "needs Docker"]
    async fn e2e_kafka_outage_parks_and_recovers_in_order() {
        const KEYS: i64 = 100;
        let h = KafkaHarness::new(KafkaSetup {
            on_failure: Some("{ retry: { initial: 200ms, max: 2s } }"),
            sink_extra: ", message_timeout_ms: 2000",
            ..KafkaSetup::default()
        })
        .await;
        let store = h.parking().await;
        let mut running = h.start().await;

        // 500 changes delivered: inserts, then 4 rounds of updates.
        write_rounds_on(&h.src, KEYS, 4).await;
        h.wait_for(&mut running, 500).await;

        // The broker goes away; 500 more changes time out and are parked.
        h.kafka.stop().await;
        for _ in 0..5 {
            exec(&h.src, "update items set v = v + 1").await;
        }
        let entries = poll(&mut running, "parked entries", async || {
            let entries = parked(&store).await;
            (!entries.is_empty()).then_some(entries)
        })
        .await;
        assert!(
            entries.iter().all(|e| e.status == ParkedStatus::Retrying),
            "{entries:?}"
        );

        // The broker comes back: everything is redelivered and nothing stays parked.
        h.kafka.restart().await;
        h.wait_for(&mut running, 1_000).await;
        poll_for(
            &mut running,
            "an empty parked store",
            KAFKA_WAIT,
            async || parked(&store).await.is_empty().then_some(()),
        )
        .await;
        running.stop().await;

        let records = h.read_all(Duration::from_secs(3)).await;
        let delivered = changes(&records);
        assert_eq!(
            distinct(&delivered).len(),
            1_000,
            "unexpected extra changes"
        );
        assert_one_partition_per_key(&records);
        assert_log_order_with_replays(&delivered);
        assert_histories(&delivered, KEYS, 9);
        assert_last_is_source_row(&delivered, &source_rows(&h.src).await);
        assert!(parked(&store).await.is_empty());
        assert!(tombstones(&store).await.is_empty());
    }

    #[tokio::test]
    #[ignore = "needs Docker"]
    async fn e2e_kafka_at_most_once_smoke() {
        const KEYS: i64 = 100;
        let h = KafkaHarness::new(KafkaSetup {
            delivery: Some("at_most_once"),
            ..KafkaSetup::default()
        })
        .await;
        let store = h.parking().await;
        let mut running = h.start().await;
        exec(
            &h.src,
            &format!("insert into items select g, 0 from generate_series(1, {KEYS}) g"),
        )
        .await;
        h.wait_for(&mut running, 100).await;
        running.stop().await;

        let records = h.read_all(Duration::from_secs(3)).await;
        let delivered = changes(&records);
        assert_eq!(delivered.len(), 100, "duplicates or extra records");
        assert_eq!(distinct(&delivered).len(), 100);
        assert_eq!(
            ids_seen(&delivered),
            (1..=KEYS).collect::<HashSet<_>>(),
            "keys"
        );
        assert!(delivered.iter().all(|c| c.op == Op::Insert));
        assert_last_is_source_row(&delivered, &source_rows(&h.src).await);
        assert!(parked(&store).await.is_empty());
        assert!(tombstones(&store).await.is_empty());
    }

    /// *K* (read after `run` stopped) equals walle's committed offset and the log end on every
    /// log partition.
    async fn assert_sink_caught_up(h: &KafkaHarness) {
        for p in 0..h.config.log.partitions {
            let end = log_end(&h.sys, p).await;
            assert_eq!(
                walle_committed(&h.sys, p).await,
                end,
                "walle on partition {p}"
            );
            assert_eq!(
                sink_committed("kafka", &h.config, p).await,
                end,
                "K on partition {p}"
            );
        }
    }

    #[tokio::test]
    #[ignore = "needs Docker"]
    async fn e2e_kafka_exactly_once_delivers_each_change_once() {
        const KEYS: i64 = 30;
        const ROUNDS: i64 = 3;
        const TOTAL: usize = 270;
        let h = KafkaHarness::new(KafkaSetup {
            delivery: Some("exactly_once"),
            ..KafkaSetup::default()
        })
        .await;
        let mut running = h.start().await;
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
        h.wait_for(&mut running, TOTAL).await;
        running.stop().await;

        let records = h.read_all(Duration::from_secs(3)).await;
        let delivered = changes(&records);
        assert_eq!(delivered.len(), TOTAL, "records in {TOPIC}");
        assert_one_partition_per_key(&records);
        let mut sys = PgConnection::connect(&h.sys).await.expect("connect sys");
        let logged = read_log(&mut sys).await;
        assert_eq!(logged.len(), TOTAL, "log length");
        assert_exactly_the_log(&delivered, &logged);
        assert_sink_caught_up(&h).await;
    }

    /// Concurrent probes of [`observe_open_transaction`]: one probe takes a few hundred ms (two
    /// fresh consumers and their watermark queries), longer than most transactions stay open.
    const PROBES: u64 = 8;

    /// Wait until a transaction of this run holds records of [`TOPIC`] on the broker, polling
    /// every 5 ms, and abort the run the moment one is seen; `false` if `timeout` passes first
    /// (the run is then left running).
    ///
    /// First waits until none is open: transactions a killed run left open stay open until this
    /// run fences them. Then [`PROBES`] staggered probes poll concurrently, all started after that,
    /// so whatever they see open belongs to this run. The probe that sees it aborts the run itself,
    /// before anything else, to keep the gap between seeing and killing short; the caller still
    /// awaits the cancelled task (aborting again is harmless).
    async fn observe_open_transaction(
        h: &KafkaHarness,
        running: &mut Running,
        timeout: Duration,
    ) -> bool {
        let bootstrap = h.kafka.bootstrap();
        let begun = Instant::now();
        let deadline = begun + timeout;
        let check_run = async |running: &mut Running| {
            if running.task.is_finished() {
                let result = (&mut running.task).await;
                panic!("run exited while waiting for an open transaction: {result:?}");
            }
        };
        loop {
            check_run(running).await;
            if open_transaction_records(&bootstrap, TOPIC).await == 0 {
                break;
            }
            if Instant::now() >= deadline {
                println!("earlier transactions still open after {timeout:?}");
                return false;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let fenced = begun.elapsed();

        let seen = Arc::new(AtomicBool::new(false));
        let polls = Arc::new(AtomicUsize::new(0));
        let kill = Arc::new(running.task.abort_handle());
        let mut probes = tokio::task::JoinSet::new();
        for n in 0..PROBES {
            let (bootstrap, seen, polls, kill) = (
                bootstrap.clone(),
                Arc::clone(&seen),
                Arc::clone(&polls),
                Arc::clone(&kill),
            );
            probes.spawn(async move {
                tokio::time::sleep(Duration::from_millis(35 * n)).await;
                while !seen.load(Ordering::SeqCst) && Instant::now() < deadline {
                    polls.fetch_add(1, Ordering::SeqCst);
                    let open = open_transaction_records(&bootstrap, TOPIC).await;
                    if open > 0 {
                        kill.abort();
                        seen.store(true, Ordering::SeqCst);
                        return Some(open);
                    }
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
                None
            });
        }
        // A probe aborts the run before it sets `seen`, so a finished run is only an early exit
        // once no probe reports what it saw.
        let mut finished = false;
        while !seen.load(Ordering::SeqCst) && Instant::now() < deadline {
            if running.task.is_finished() {
                finished = true;
                seen.store(true, Ordering::SeqCst);
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let mut open = None;
        while let Some(joined) = probes.join_next().await {
            open = open.or(joined.expect("probe"));
        }
        if finished && open.is_none() {
            check_run(running).await;
        }
        let polls = polls.load(Ordering::SeqCst);
        match open {
            Some(records) => println!(
                "open transaction: {records} records, earlier ones fenced after {fenced:.1?}, \
                 seen after {polls} probes in {:.1?}",
                begun.elapsed()
            ),
            None => println!(
                "no open transaction: earlier ones fenced after {fenced:.1?}, {polls} probes"
            ),
        }
        open.is_some()
    }

    #[tokio::test]
    #[ignore = "needs Docker"]
    async fn e2e_kafka_exactly_once_survives_repeated_kills() {
        const KEYS: i64 = 40;
        const ROUNDS: i64 = 20;
        /// Kill rounds always run; more follow, up to [`MAX_KILLS`], until one kill lands inside
        /// an open transaction or the writer is done.
        const KILLS: usize = 6;
        const MAX_KILLS: usize = 12;
        const TOTAL: usize = 840;
        /// Pause between the writer's single-row transactions: a steady stream of small
        /// transactions for walle, spanning all [`MAX_KILLS`] kill rounds (40 keys x 20 rounds x
        /// 100 ms = 80 s; a kill round takes about 3 s locally and up to 6 s on a slow runner).
        const ROW_PAUSE: Duration = Duration::from_millis(100);
        let started = Instant::now();
        let h = KafkaHarness::new(KafkaSetup {
            partitions: 2,
            delivery: Some("exactly_once"),
            sink_extra: ", linger_ms: 100",
            ..KafkaSetup::default()
        })
        .await;

        // Every key: an insert, then one update per round, each update its own transaction. The
        // writer starts once the first run streams (the slot exists), and runs across the kills.
        let mut writer: Option<tokio::task::JoinHandle<()>> = None;
        // Per kill round: (an open transaction observed, the kill left one open).
        let mut rounds: Vec<(bool, bool)> = Vec::new();
        for round in 1..=MAX_KILLS {
            let landed_any = rounds.iter().any(|(_, landed)| *landed);
            let writing = writer.as_ref().is_some_and(|w| !w.is_finished());
            if round > KILLS && (landed_any || !writing) {
                break;
            }
            // The killed reader's walsender lingers until Postgres notices the closed connection,
            // and the next run's epochs come from the clock and must be greater.
            wait_for_inactive_slot(&h.src).await;
            tokio::time::sleep(Duration::from_millis(5)).await;
            let mut running = h.start().await;
            let src = h.src.clone();
            writer.get_or_insert_with(|| {
                tokio::spawn(async move {
                    exec(
                        &src,
                        &format!("insert into items select g, 0 from generate_series(1, {KEYS}) g"),
                    )
                    .await;
                    let mut conn = PgConnection::connect(&src).await.expect("connect writer");
                    for _ in 1..=ROUNDS {
                        for id in 1..=KEYS {
                            tokio::time::sleep(ROW_PAUSE).await;
                            sqlx::query("update items set v = v + 1 where id = $1")
                                .bind(i32::try_from(id).unwrap())
                                .execute(&mut conn)
                                .await
                                .expect("writer update");
                        }
                    }
                    println!("writer done at {:.1?}", started.elapsed());
                })
            });
            let open = observe_open_transaction(&h, &mut running, Duration::from_secs(10)).await;
            // Hard kill: drop `run` mid-flight, without shutdown or drain (the probe that saw an
            // open transaction has already aborted it; aborting again is harmless).
            running.task.abort();
            let killed = (&mut running.task).await;
            assert!(
                killed.as_ref().is_err_and(|e| e.is_cancelled()),
                "{killed:?}"
            );
            // Whether the kill itself landed inside a transaction: one the killed run left open
            // stays open until the next run's producer fences it.
            let left_open = open_transaction_records(&h.kafka.bootstrap(), TOPIC).await;
            let landed = left_open > 0;
            // Heuristic: a commit whose markers are still being written can read as left open, so
            // this can count a kill that landed after a commit; `uncommitted > records.len()`
            // below is the independent check that some transaction was really aborted.
            let mut offsets = Vec::new();
            for p in 0..2 {
                offsets.push((walle_committed(&h.sys, p).await, log_end(&h.sys, p).await));
            }
            println!(
                "kill round {round}: open transaction observed: {open}, kill landed: {landed} \
                 ({left_open} records left open; at {:.1?}; walle committed and log end per \
                 partition: {offsets:?})",
                started.elapsed()
            );
            rounds.push((open, landed));
        }

        wait_for_inactive_slot(&h.src).await;
        tokio::time::sleep(Duration::from_millis(5)).await;
        let mut running = h.start().await;
        writer.expect("writer started").await.expect("writer");
        h.wait_for(&mut running, TOTAL).await;
        poll_for(&mut running, "K at the log end", KAFKA_WAIT, async || {
            for p in 0..2 {
                if walle_committed(&h.sys, p).await != log_end(&h.sys, p).await {
                    return None;
                }
            }
            Some(())
        })
        .await;
        running.stop().await;

        let records = h.read_all(Duration::from_secs(3)).await;
        let delivered = changes(&records);
        let mut sys = PgConnection::connect(&h.sys).await.expect("connect sys");
        let logged = read_log(&mut sys).await;
        assert_eq!(logged.len(), TOTAL, "log length");
        assert_eq!(delivered.len(), TOTAL, "records in {TOPIC}");
        assert_exactly_the_log(&delivered, &logged);
        assert_histories(&delivered, KEYS, ROUNDS);
        assert_sink_caught_up(&h).await;
        let uncommitted = read_topic_uncommitted(
            &h.kafka.bootstrap(),
            TOPIC,
            usize::MAX,
            Duration::from_secs(3),
        )
        .await
        .len();
        assert!(
            uncommitted > records.len(),
            "no aborted transaction: {uncommitted} records read_uncommitted, {} read_committed",
            records.len()
        );
        let observed = rounds.iter().filter(|(open, _)| *open).count();
        let landed = rounds.iter().filter(|(_, landed)| *landed).count();
        println!(
            "chaos: {} kill rounds, {observed} observed an open transaction, {landed} landed inside \
             one; {uncommitted} records read_uncommitted, {} read_committed; {:.1?}",
            rounds.len(),
            records.len(),
            started.elapsed()
        );
        assert!(
            landed >= 1,
            "no kill landed inside a transaction: {rounds:?}"
        );
    }

    #[tokio::test]
    #[ignore = "needs Docker"]
    async fn e2e_kafka_exactly_once_rejected_change_goes_to_dlq() {
        const KEYS: i64 = 20;
        const BLOBS: &str = "cdc.blobs";
        let h = KafkaHarness::new(KafkaSetup {
            delivery: Some("exactly_once"),
            sink_extra: ", message_max_bytes: 1000",
            extra_ddl: Some(
                "create table blobs(id int primary key, w text not null); \
                 alter publication e2e_pub add table blobs;",
            ),
            extra_topics: &[BLOBS],
            ..KafkaSetup::default()
        })
        .await;
        let store = h.parking().await;
        let mut running = h.start().await;

        // Blob 1's insert is over `message_max_bytes`; its two updates are small, as is all of
        // blob 2.
        write_rounds_on(&h.src, KEYS, 2).await;
        exec(
            &h.src,
            "insert into blobs values (1, repeat('x', 2000)), (2, 'small'); \
             update blobs set w = 'a' where id = 1; \
             update blobs set w = 'b' where id = 1; \
             update blobs set w = 'c' where id = 2;",
        )
        .await;
        h.wait_for(&mut running, 60).await;
        let bootstrap = h.kafka.bootstrap();
        let blob_ids = async || -> Vec<i64> {
            read_topic(&bootstrap, BLOBS, usize::MAX, Duration::from_secs(2))
                .await
                .into_iter()
                .map(|r| int_key(&decode_record(r).change))
                .collect()
        };
        poll_for(&mut running, "blob 2's changes", KAFKA_WAIT, async || {
            (blob_ids().await.len() >= 2).then_some(())
        })
        .await;
        // The rejected change is dead, and under `exhausted: block` blob 1's later changes are
        // parked behind it.
        let entries = poll(&mut running, "blob 1 parked", async || {
            let entries = parked(&store).await;
            (entries.len() == 3).then_some(entries)
        })
        .await;
        assert_eq!(entries[0].status, ParkedStatus::Dead, "{:?}", entries[0]);
        assert_eq!(entries[0].change.op, Op::Insert, "{:?}", entries[0]);
        for e in &entries {
            assert_eq!(e.change.table, "blobs", "{e:?}");
            assert_eq!(int_key(&e.change), 1, "{e:?}");
        }
        let listed: Vec<serde_json::Value> = serde_json::from_str(
            &dlq(
                &h.config,
                DlqAction::List {
                    status: None,
                    partition: None,
                    limit: 50,
                    json: true,
                },
            )
            .await,
        )
        .expect("dlq list --json");
        assert_eq!(
            listed
                .iter()
                .map(|e| e["id"].as_i64().unwrap())
                .collect::<Vec<_>>(),
            entries.iter().map(|e| e.id).collect::<Vec<_>>(),
            "dlq list"
        );
        assert_eq!(listed[0]["status"], "dead");

        // Dead entries wait for the operator: two seconds later nothing of blob 1 is visible and
        // nothing moved.
        tokio::time::sleep(Duration::from_secs(2)).await;
        assert_eq!(parked(&store).await, entries, "parked entries changed");
        running.stop().await;
        assert_eq!(blob_ids().await, vec![2, 2], "{BLOBS}");

        let mut sys = PgConnection::connect(&h.sys).await.expect("connect sys");
        let logged = read_log(&mut sys).await;
        let items: Vec<Change> = logged
            .iter()
            .filter(|c| c.table == "items")
            .cloned()
            .collect();
        let delivered = changes(&h.read_all(Duration::from_secs(3)).await);
        assert_exactly_the_log(&delivered, &items);
        assert_histories(&delivered, KEYS, 2);
    }

    #[tokio::test]
    #[ignore = "needs Docker"]
    async fn e2e_kafka_exactly_once_diverged_stops_with_error() {
        const KEYS: i64 = 30;
        let h = KafkaHarness::new(KafkaSetup {
            delivery: Some("exactly_once"),
            ..KafkaSetup::default()
        })
        .await;
        let mut running = h.start().await;
        write_rounds_on(&h.src, KEYS, 2).await;
        h.wait_for(&mut running, 90).await;
        running.stop().await;

        // The sink's offset of partition 0 moves back behind walle's.
        let k = sink_committed("kafka", &h.config, 0).await;
        assert!(k >= 2, "partition 0 holds too few changes: K = {k}");
        assert_eq!(walle_committed(&h.sys, 0).await, k);
        commit_group_offset(
            &h.kafka.bootstrap(),
            &format!("walle-{PIPELINE}-0"),
            "walle-offsets",
            i64::try_from(k - 1).unwrap(),
            "walle:1:1",
        )
        .await;

        let running = Running::start(h.config.clone()).await;
        let result = tokio::time::timeout(KAFKA_WAIT, running.task)
            .await
            .expect("run stops on its own")
            .expect("run task");
        match result {
            Err(
                e @ RunError::Worker {
                    source: WorkerError::SinkDiverged { partition: 0, .. },
                    ..
                },
            ) => assert!(e.to_string().contains("walle is ahead of the sink"), "{e}"),
            other => panic!("expected SinkDiverged on partition 0, got {other:?}"),
        }
    }

    #[tokio::test]
    #[ignore = "needs Docker"]
    async fn e2e_kafka_route_topic_per_table_column() {
        const EU: &str = "cdc.regional.eu";
        const US: &str = "cdc.regional.us";
        let h = KafkaHarness::new(KafkaSetup {
            extra_ddl: Some(
                "create table regional(id int primary key, region text not null); \
                 alter publication e2e_pub add table regional;",
            ),
            // `cdc.regional` (the template's topic for `regional`) must stay empty.
            extra_topics: &[EU, US, "cdc.regional"],
            // `items` has no region: its route is null and the `cdc.{table}` template applies.
            pipeline_extra: "    route:
      topic: \"table == 'regional' ? 'cdc.regional.' + after.region : null\"
      headers: \"{'region': table == 'regional' ? after.region : 'none'}\"",
            ..KafkaSetup::default()
        })
        .await;
        let mut running = h.start().await;
        exec(
            &h.src,
            "insert into items values (1, 0), (2, 0); \
             insert into regional values (1, 'eu'), (2, 'us'), (3, 'eu'); \
             update regional set region = 'us' where id = 3;",
        )
        .await;
        h.wait_for(&mut running, 2).await;
        let bootstrap = h.kafka.bootstrap();
        let read = async |topic: &str, expect: usize, wait: Duration| {
            read_topic(&bootstrap, topic, expect, wait).await
        };
        for topic in [EU, US] {
            let deadline = Instant::now() + KAFKA_WAIT;
            while read(topic, 2, Duration::from_secs(5)).await.len() < 2 {
                assert!(!running.task.is_finished(), "run exited");
                assert!(Instant::now() < deadline, "timed out waiting for {topic}");
            }
        }
        running.stop().await;

        // Per topic: (key, op, region header), in offset order per partition.
        let regions = async |topic: &str| {
            let mut out: Vec<(i64, Op, String)> = read(topic, usize::MAX, Duration::from_secs(3))
                .await
                .into_iter()
                .map(|record| {
                    let header =
                        String::from_utf8(record.header("region").expect("region").to_vec())
                            .expect("utf-8 header");
                    let change = decode_record(record).change;
                    (int_key(&change), change.op, header)
                })
                .collect();
            out.sort_by_key(|r| r.0);
            out
        };
        let eu = |id| (id, Op::Insert, "eu".to_owned());
        assert_eq!(regions(EU).await, vec![eu(1), eu(3)]);
        assert_eq!(
            regions(US).await,
            vec![
                (2, Op::Insert, "us".to_owned()),
                (3, Op::Update, "us".to_owned())
            ]
        );
        assert_eq!(
            regions(TOPIC).await,
            vec![
                (1, Op::Insert, "none".to_owned()),
                (2, Op::Insert, "none".to_owned()),
            ]
        );
        assert!(
            read("cdc.regional", usize::MAX, Duration::from_secs(2))
                .await
                .is_empty(),
            "a regional change went to the template topic"
        );
    }

    #[tokio::test]
    #[ignore = "needs Docker"]
    async fn e2e_kafka_exactly_once_with_filter_delivers_kept_once() {
        const KEYS: i64 = 30;
        const ROUNDS: i64 = 3;
        let h = KafkaHarness::new(KafkaSetup {
            delivery: Some("exactly_once"),
            // Inserts (v = 0) and the second update (v = 2) pass; the last round is all filtered,
            // so K must advance through offset-only transactions.
            pipeline_extra: "    filter: \"after.v % 2 == 0\"",
            ..KafkaSetup::default()
        })
        .await;
        let mut running = h.start().await;
        write_rounds_on(&h.src, KEYS, ROUNDS).await;
        let kept_total = usize::try_from(KEYS * 2).unwrap();
        h.wait_for(&mut running, kept_total).await;
        wait_log_lag_zero(
            &mut running,
            &h.sys,
            u64::try_from(KEYS * (ROUNDS + 1)).unwrap(),
        )
        .await;
        running.stop().await;

        let records = h.read_all(Duration::from_secs(3)).await;
        let delivered = changes(&records);
        assert_eq!(delivered.len(), kept_total, "records in {TOPIC}");
        assert_one_partition_per_key(&records);
        let mut sys = PgConnection::connect(&h.sys).await.expect("connect sys");
        let logged = read_log(&mut sys).await;
        assert_eq!(logged.len(), usize::try_from(KEYS * (ROUNDS + 1)).unwrap());
        let kept: Vec<Change> = logged
            .into_iter()
            .filter(|c| int_value(c).is_some_and(|v| v % 2 == 0))
            .collect();
        assert_eq!(kept.len(), kept_total);
        assert_exactly_the_log(&delivered, &kept);
        assert_sink_caught_up(&h).await;
    }
}

/// Postgres source → walle → NATS JetStream (`kind: nats`), read back from the stream.
#[cfg(feature = "nats")]
mod nats {
    use super::*;
    use walle_core::payload::{HEADER_IDEMPOTENCY_KEY, HEADER_OP, HEADER_PAYLOAD_VERSION};
    use walle_sink_nats::testing::{StoredMessage, StreamOpts, connect, create_stream, read_all};
    use walle_testkit::nats::NatsContainer;
    use walle_worker::WorkerError;

    /// The stream every harness creates; it binds `cdc.>`.
    const STREAM: &str = "cdc";
    /// The subject `cdc.{table}` renders to for `items`.
    const SUBJECT: &str = "cdc.items";
    /// Upper bound for every change reaching the stream, outages included.
    const NATS_WAIT: Duration = Duration::from_secs(120);

    /// Pipeline and stream settings of a [`NatsHarness`].
    #[derive(Default)]
    struct NatsSetup {
        /// `sink.delivery`; omitted when `None`.
        delivery: Option<&'static str>,
        /// The pipeline's `on_failure` value (a YAML flow mapping); omitted when `None`.
        on_failure: Option<&'static str>,
        /// Extra entries of `sink.config`'s flow mapping, each starting with `, `.
        sink_extra: &'static str,
        /// SQL run in the source DB after [`ITEMS_DDL`].
        extra_ddl: Option<&'static str>,
        /// Extra entries of the pipeline's mapping, as YAML lines indented by four spaces.
        pipeline_extra: &'static str,
        /// The stream's `allow_atomic`; `None`: on exactly when the delivery is exactly_once.
        allow_atomic: Option<bool>,
    }

    /// A Postgres container (source and system DB with [`ITEMS_DDL`]), a NATS server with
    /// stream [`STREAM`] and a config wiring them with pipeline [`PIPELINE`] and subject template
    /// `cdc.{table}`.
    struct NatsHarness {
        _pg: PgContainer,
        nats: NatsContainer,
        src: String,
        sys: String,
        config: Config,
    }

    /// One data message read back.
    struct Record {
        subject: String,
        message: StoredMessage,
        change: Change,
    }

    impl NatsHarness {
        async fn new(setup: NatsSetup) -> NatsHarness {
            let pg = PgContainer::start().await;
            pg.create_db(SOURCE_DB).await;
            pg.create_db("sys").await;
            let src = pg.url(SOURCE_DB);
            exec(&src, ITEMS_DDL).await;
            if let Some(ddl) = setup.extra_ddl {
                exec(&src, ddl).await;
            }
            let nats = NatsContainer::start().await;
            let exactly_once = setup.delivery == Some("exactly_once");
            let offsets = format!("walle.offsets.{PIPELINE}.>");
            let subjects: Vec<&str> = if exactly_once {
                vec!["cdc.>", offsets.as_str()]
            } else {
                vec!["cdc.>"]
            };
            let opts = StreamOpts {
                // The docs' recommendation (NATS sink page): redelivery of a retried change stays inside it.
                duplicate_window: Duration::from_secs(600),
                allow_atomic: setup.allow_atomic.unwrap_or(exactly_once),
                ..StreamOpts::default()
            };
            create_stream(
                connect(&nats.url()).await.jetstream(),
                STREAM,
                &subjects,
                opts,
            )
            .await;
            // The tests compare the sink with the whole log after delivery: the janitor keeps
            // delivered entries for the test's life.
            let yaml = format!(
                r#"
system_db: "{sys}"
log: {{ partitions: 4, retention: {{ keep: 1h }} }}
sources:
  - {{ id: e2e, kind: postgres, connection: "{src}", publication: e2e_pub }}
pipelines:
  - id: {PIPELINE}
    source: e2e
    sink: {{ kind: nats,{delivery} config: {{ servers: "{url}", subject: "cdc.{{table}}"{extra} }} }}
{on_failure}
{pipeline_extra}
"#,
                pipeline_extra = setup.pipeline_extra,
                sys = pg.url("sys"),
                url = nats.url(),
                extra = setup.sink_extra,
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
            NatsHarness {
                sys: pg.url("sys"),
                _pg: pg,
                nats,
                src,
                config,
            }
        }

        async fn start(&self) -> Running {
            let running = Running::start(self.config.clone()).await;
            wait_for_active_slot(&self.src, &running).await;
            running
        }

        async fn parking(&self) -> PgParking {
            PgParking::connect(&self.sys)
                .await
                .expect("connect parking store")
        }

        /// How many messages the stream holds (offset markers included).
        async fn stored(&self) -> u64 {
            let connected = connect(&self.nats.url()).await;
            let mut stream = connected
                .jetstream()
                .get_stream(STREAM)
                .await
                .expect("get the stream");
            stream.info().await.expect("stream info").state.messages
        }

        /// Every data message of the stream (offset markers left out), in stream order.
        async fn read(&self) -> Vec<Record> {
            let connected = connect(&self.nats.url()).await;
            read_all(connected.jetstream(), STREAM)
                .await
                .into_iter()
                .filter(|m| m.subject.starts_with("cdc."))
                .map(decode_record)
                .collect()
        }

        /// Wait until the stream holds `total` distinct changes (it may hold duplicates), failing
        /// on [`NATS_WAIT`] or if `run` exits.
        async fn wait_for(&self, running: &mut Running, total: usize) -> Vec<Record> {
            let deadline = Instant::now() + NATS_WAIT;
            loop {
                // A cheap count first: reading every message is slow.
                if self.stored().await >= u64::try_from(total).unwrap() {
                    let records = self.read().await;
                    if distinct(&changes(&records)).len() >= total {
                        return records;
                    }
                }
                if running.task.is_finished() {
                    let result = (&mut running.task).await;
                    panic!("run exited while waiting for {total} changes: {result:?}");
                }
                assert!(
                    Instant::now() < deadline,
                    "timed out waiting for {total} changes in {STREAM}; {} stored",
                    self.stored().await
                );
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
        }
    }

    /// Decode a message's payload (a payload v1 change object) and check its headers against the
    /// change.
    fn decode_record(message: StoredMessage) -> Record {
        let element: Element = serde_json::from_slice(&message.payload)
            .unwrap_or_else(|e| panic!("message payload is not a payload v1 change: {e}"));
        let op = serde_json::to_value(element.op).expect("op");
        let change = decode_element(element)
            .unwrap_or_else(|e| panic!("message payload: {e}"))
            .change;
        let idempotency: String = change
            .idempotency_key()
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect();
        assert_eq!(
            message.header(HEADER_IDEMPOTENCY_KEY),
            Some(idempotency.as_str())
        );
        assert_eq!(message.header(HEADER_PAYLOAD_VERSION), Some("1"));
        assert_eq!(message.header(HEADER_OP), op.as_str());
        // Atomic batches (exactly_once) carry no message id; the others dedupe on it.
        if let Some(id) = message.header("Nats-Msg-Id") {
            assert_eq!(id, idempotency);
        }
        Record {
            subject: message.subject.clone(),
            message,
            change,
        }
    }

    fn changes(records: &[Record]) -> Vec<Change> {
        records.iter().map(|r| r.change.clone()).collect()
    }

    /// What the pipeline was doing, for a failure message, read without fencing anything: walle's
    /// committed offset and the log end per partition, the `consumer_offsets` rows, the sink's
    /// last offset marker per partition, the leases and members, how many messages the stream
    /// holds, and the last events of `run` (`tail`).
    async fn pipeline_state(h: &NatsHarness, tail: &LogTail) -> String {
        let mut partitions = Vec::new();
        for p in 0..h.config.log.partitions {
            partitions.push(format!(
                "p{p}: walle committed {}, log end {}",
                walle_committed(&h.sys, p).await,
                log_end(&h.sys, p).await
            ));
        }
        let mut sys = PgConnection::connect(&h.sys).await.expect("connect sys");
        let offsets: Vec<(String, i32, i64, i64, String)> = sqlx::query_as(
            "select grp, partition, next_offset, epoch, member from walle.consumer_offsets \
             order by grp, partition",
        )
        .fetch_all(&mut sys)
        .await
        .expect("read consumer_offsets");
        let connected = connect(&h.nats.url()).await;
        let mut markers = std::collections::BTreeMap::new();
        for m in read_all(connected.jetstream(), STREAM).await {
            if !m.subject.starts_with("cdc.") {
                markers.insert(
                    m.subject.clone(),
                    format!("seq {} {}", m.seq, String::from_utf8_lossy(&m.payload)),
                );
            }
        }
        format!(
            "{}; consumer_offsets (grp, partition, next, epoch, member) {offsets:?}; sink markers \
             {markers:?}; leases {:?}; members {:?}; {} messages stored\n\
             ---- last {} events of run ----\n{}",
            partitions.join(", "),
            lease_rows(&h.sys).await,
            member_rows(&h.sys).await,
            h.stored().await,
            LogTail::KEEP,
            tail.render()
        )
    }

    /// *K* (read after `run` stopped) equals walle's committed offset and the log end on every
    /// log partition.
    async fn assert_sink_caught_up(h: &NatsHarness) {
        for p in 0..h.config.log.partitions {
            let end = log_end(&h.sys, p).await;
            assert_eq!(
                walle_committed(&h.sys, p).await,
                end,
                "walle on partition {p}"
            );
            assert_eq!(
                sink_committed("nats", &h.config, p).await,
                end,
                "K on partition {p}"
            );
        }
    }

    #[tokio::test]
    #[ignore = "needs Docker"]
    async fn e2e_nats_at_least_once_keeps_per_key_order() {
        const KEYS: i64 = 50;
        const TOTAL: usize = 2_000;
        const WRITERS: u64 = 4;
        let h = NatsHarness::new(NatsSetup::default()).await;
        let mut running = h.start().await;

        exec(
            &h.src,
            &format!("insert into items select g, 0 from generate_series(1, {KEYS}) g"),
        )
        .await;
        let updates = u64::try_from(TOTAL).unwrap() - u64::try_from(KEYS).unwrap();
        let writers: Vec<_> = (0..WRITERS)
            .map(|n| {
                let count = updates / WRITERS + u64::from(n < updates % WRITERS);
                spawn_updates(&h.src, n, KEYS, count)
            })
            .collect();
        for writer in writers {
            writer.await.expect("writer");
        }
        h.wait_for(&mut running, TOTAL).await;
        running.stop().await;

        let records = h.read().await;
        assert!(records.iter().all(|r| r.subject == SUBJECT));
        let delivered = changes(&records);
        // The stream dedupes on `Nats-Msg-Id`: not a single change twice.
        assert_eq!(delivered.len(), TOTAL, "records in {STREAM}");
        assert_eq!(distinct(&delivered).len(), TOTAL, "duplicates");
        assert_per_key_order(&delivered);
        assert_contiguous_values(&delivered);

        // Per key, the idempotency keys in the stream are the log's, in the log's order.
        let mut sys = PgConnection::connect(&h.sys).await.expect("connect sys");
        let per_key = |changes: Vec<&Change>| {
            let mut out: HashMap<i64, Vec<[u8; 16]>> = HashMap::new();
            for c in changes {
                out.entry(int_key(c)).or_default().push(c.idempotency_key());
            }
            out
        };
        let logged = read_log(&mut sys).await;
        assert_eq!(logged.len(), TOTAL, "log length");
        assert_eq!(
            per_key(distinct(&delivered)),
            per_key(logged.iter().collect()),
            "per-key idempotency key sequences: stream vs log"
        );
        assert_last_is_source_row(&delivered, &source_rows(&h.src).await);
    }

    #[tokio::test]
    #[ignore = "needs Docker"]
    async fn e2e_nats_outage_parks_and_recovers_in_order() {
        const KEYS: i64 = 100;
        let h = NatsHarness::new(NatsSetup {
            on_failure: Some("{ retry: { initial: 200ms, max: 2s } }"),
            sink_extra: ", ack_timeout_ms: 2000",
            ..NatsSetup::default()
        })
        .await;
        let store = h.parking().await;
        let mut running = h.start().await;

        // 500 changes delivered: inserts, then 4 rounds of updates.
        write_rounds_on(&h.src, KEYS, 4).await;
        h.wait_for(&mut running, 500).await;

        // The server goes away; 500 more changes time out and are parked.
        h.nats.stop().await;
        for _ in 0..5 {
            exec(&h.src, "update items set v = v + 1").await;
        }
        let entries = poll(&mut running, "parked entries", async || {
            let entries = parked(&store).await;
            (!entries.is_empty()).then_some(entries)
        })
        .await;
        assert!(
            entries.iter().all(|e| e.status == ParkedStatus::Retrying),
            "{entries:?}"
        );

        // The server comes back: everything is redelivered and nothing stays parked.
        h.nats.start_again().await;
        h.wait_for(&mut running, 1_000).await;
        poll_for(
            &mut running,
            "an empty parked store",
            NATS_WAIT,
            async || parked(&store).await.is_empty().then_some(()),
        )
        .await;
        running.stop().await;

        let delivered = changes(&h.read().await);
        assert_eq!(
            distinct(&delivered).len(),
            1_000,
            "unexpected extra changes"
        );
        assert_log_order_with_replays(&delivered);
        assert_histories(&delivered, KEYS, 9);
        assert_last_is_source_row(&delivered, &source_rows(&h.src).await);
        assert!(parked(&store).await.is_empty());
        assert!(tombstones(&store).await.is_empty());
    }

    #[tokio::test]
    #[ignore = "needs Docker"]
    async fn e2e_nats_route_subject_per_table() {
        let h = NatsHarness::new(NatsSetup {
            extra_ddl: Some(
                "create table regional(id int primary key, region text not null); \
                 alter publication e2e_pub add table regional;",
            ),
            // `items` has no region: its route is null and the `cdc.{table}` template applies.
            pipeline_extra: "    route:
      subject: \"table == 'regional' ? 'cdc.regional.' + after.region : null\"
      headers: \"{'region': table == 'regional' ? after.region : 'none'}\"",
            ..NatsSetup::default()
        })
        .await;
        let mut running = h.start().await;
        exec(
            &h.src,
            "insert into items values (1, 0), (2, 0); \
             insert into regional values (1, 'eu'), (2, 'us'), (3, 'eu'); \
             update regional set region = 'us' where id = 3;",
        )
        .await;
        h.wait_for(&mut running, 6).await;
        running.stop().await;

        // Per subject: (key, op, region header), sorted by key (keys of different log partitions arrive in any order; a key's own
        // changes keep the stream order, which the sort preserves).
        let records = h.read().await;
        let on = |subject: &str| -> Vec<(i64, Op, String)> {
            let mut out: Vec<(i64, Op, String)> = records
                .iter()
                .filter(|r| r.subject == subject)
                .map(|r| {
                    let region = r.message.header("region").expect("region header");
                    (int_key(&r.change), r.change.op, region.to_owned())
                })
                .collect();
            out.sort_by_key(|r| r.0);
            out
        };
        let eu = |id| (id, Op::Insert, "eu".to_owned());
        assert_eq!(on("cdc.regional.eu"), vec![eu(1), eu(3)]);
        assert_eq!(
            on("cdc.regional.us"),
            vec![
                (2, Op::Insert, "us".to_owned()),
                (3, Op::Update, "us".to_owned())
            ]
        );
        assert_eq!(
            on(SUBJECT),
            vec![
                (1, Op::Insert, "none".to_owned()),
                (2, Op::Insert, "none".to_owned()),
            ]
        );
        assert_eq!(records.len(), 6, "a change went to an unexpected subject");
    }

    #[tokio::test]
    #[ignore = "needs Docker"]
    async fn e2e_nats_exactly_once_delivers_each_change_once() {
        const KEYS: i64 = 30;
        const ROUNDS: i64 = 3;
        const TOTAL: usize = 270;
        let h = NatsHarness::new(NatsSetup {
            delivery: Some("exactly_once"),
            ..NatsSetup::default()
        })
        .await;
        let mut running = h.start().await;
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
        h.wait_for(&mut running, TOTAL).await;
        running.stop().await;

        let delivered = changes(&h.read().await);
        assert_eq!(delivered.len(), TOTAL, "records in {STREAM}");
        let mut sys = PgConnection::connect(&h.sys).await.expect("connect sys");
        let logged = read_log(&mut sys).await;
        assert_eq!(logged.len(), TOTAL, "log length");
        assert_exactly_the_log(&delivered, &logged);
        assert_sink_caught_up(&h).await;
    }

    #[tokio::test]
    #[ignore = "needs Docker"]
    async fn e2e_nats_exactly_once_survives_repeated_kills() {
        const KEYS: i64 = 30;
        const ROUNDS: i64 = 10;
        const KILLS: usize = 3;
        const TOTAL: usize = 330;
        /// Pause between the writer's single-row transactions: a steady stream of small
        /// transactions (30 keys x 10 rounds x 30 ms = 9 s in all).
        const ROW_PAUSE: Duration = Duration::from_millis(30);
        let started = Instant::now();
        let tail = LogTail::new();
        let _tail = tail.install();
        let h = NatsHarness::new(NatsSetup {
            delivery: Some("exactly_once"),
            ..NatsSetup::default()
        })
        .await;

        // Every key: an insert, then one update per round, each update its own transaction. The
        // writer may write through the round `allowed` holds, raised once each run streams and
        // its baseline is read: run k (of KILLS + 1) releases rounds up to k * ROUNDS / (KILLS +
        // 1), the last run the rest. So every kill round has changes written after its baseline
        // to commit; a writer free-running across the kills could finish before a slow run
        // starts, which then drains the backlog before its baseline and never commits again.
        let (allow, mut allowed) = tokio::sync::watch::channel(0_i64);
        let written = Arc::new(std::sync::atomic::AtomicI64::new(0));
        let writer = {
            let (src, written) = (h.src.clone(), Arc::clone(&written));
            tokio::spawn(async move {
                let _ = allowed.wait_for(|a| *a > 0).await.expect("allowance");
                exec(
                    &src,
                    &format!("insert into items select g, 0 from generate_series(1, {KEYS}) g"),
                )
                .await;
                let mut conn = PgConnection::connect(&src).await.expect("connect writer");
                for round in 1..=ROUNDS {
                    let _ = allowed.wait_for(|a| *a >= round).await.expect("allowance");
                    for id in 1..=KEYS {
                        tokio::time::sleep(ROW_PAUSE).await;
                        sqlx::query("update items set v = v + 1 where id = $1")
                            .bind(i32::try_from(id).unwrap())
                            .execute(&mut conn)
                            .await
                            .expect("writer update");
                    }
                    written.store(round, Ordering::SeqCst);
                }
            })
        };
        let committed = async || {
            let mut total = 0;
            for p in 0..h.config.log.partitions {
                total += walle_committed(&h.sys, p).await;
            }
            total
        };
        for kill in 1..=KILLS {
            // The killed reader's walsender lingers until Postgres notices the closed connection,
            // and the next run's epochs come from the clock and must be greater.
            wait_for_inactive_slot(&h.src).await;
            let mut running = h.start().await;
            // Let this run commit something new, then kill it a little later, so the kill falls
            // among the atomic batches in flight.
            let before = committed().await;
            let share = ROUNDS * i64::try_from(kill).unwrap() / i64::try_from(KILLS + 1).unwrap();
            allow.send_replace(share);
            let deadline = Instant::now() + WAIT;
            while committed().await <= before {
                if running.task.is_finished() {
                    let result = (&mut running.task).await;
                    panic!("run exited while waiting for a new commit: {result:?}");
                }
                if Instant::now() >= deadline {
                    panic!(
                        "kill {kill}: no new commit within {WAIT:?} (walle had committed {before} \
                         changes when this run started streaming; rounds released {share}, \
                         written {}; at {:.1?}): {}",
                        written.load(Ordering::SeqCst),
                        started.elapsed(),
                        pipeline_state(&h, &tail).await
                    );
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            tokio::time::sleep(Duration::from_millis(40 * kill as u64)).await;
            // Hard kill: drop `run` mid-flight, without shutdown or drain.
            running.task.abort();
            let killed = (&mut running.task).await;
            assert!(
                killed.as_ref().is_err_and(|e| e.is_cancelled()),
                "{killed:?}"
            );
            println!(
                "kill {kill}: {} messages stored, walle committed {} changes, writer through \
                 round {} of {share} released; at {:.1?}",
                h.stored().await,
                committed().await,
                written.load(Ordering::SeqCst),
                started.elapsed()
            );
        }

        wait_for_inactive_slot(&h.src).await;
        let mut running = h.start().await;
        allow.send_replace(ROUNDS);
        writer.await.expect("writer");
        h.wait_for(&mut running, TOTAL).await;
        poll_for(&mut running, "K at the log end", NATS_WAIT, async || {
            for p in 0..h.config.log.partitions {
                if walle_committed(&h.sys, p).await != log_end(&h.sys, p).await {
                    return None;
                }
            }
            Some(())
        })
        .await;
        running.stop().await;

        let delivered = changes(&h.read().await);
        let mut sys = PgConnection::connect(&h.sys).await.expect("connect sys");
        let logged = read_log(&mut sys).await;
        assert_eq!(logged.len(), TOTAL, "log length");
        assert_eq!(delivered.len(), TOTAL, "records in {STREAM}");
        assert_exactly_the_log(&delivered, &logged);
        assert_histories(&delivered, KEYS, ROUNDS);
        assert_sink_caught_up(&h).await;
        println!("chaos: {KILLS} kills, {:.1?}", started.elapsed());
    }

    #[tokio::test]
    #[ignore = "needs Docker"]
    async fn e2e_nats_exactly_once_refuses_to_start_without_allow_atomic() {
        let h = NatsHarness::new(NatsSetup {
            delivery: Some("exactly_once"),
            allow_atomic: Some(false),
            ..NatsSetup::default()
        })
        .await;
        let running = Running::start(h.config.clone()).await;
        let result = tokio::time::timeout(NATS_WAIT, running.task)
            .await
            .expect("run stops on its own")
            .expect("run task");
        match result {
            Err(
                e @ RunError::Worker {
                    source: WorkerError::SinkOpen { .. },
                    ..
                },
            ) => assert!(e.to_string().contains("allow_atomic"), "{e}"),
            other => panic!("expected SinkOpen naming allow_atomic, got {other:?}"),
        }
        assert!(h.read().await.is_empty(), "something was published");
    }
}

// ---- The real binary: signals, the shutdown deadline, exit codes ----

#[tokio::test]
#[ignore = "needs Docker"]
async fn e2e_sigterm_exits_cleanly() {
    e2e_sigterm_exits_cleanly_on(TestSystem::Postgres).await;
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn e2e_sigterm_exits_cleanly_sqlite() {
    e2e_sigterm_exits_cleanly_on(TestSystem::Sqlite).await;
}

async fn e2e_sigterm_exits_cleanly_on(system: TestSystem) {
    let h = Harness::new_on(ITEMS_DDL, None, system).await;
    let mut walle = Proc::spawn(&h.yaml, "25s");
    walle.wait_ready("e2e").await;
    exec(
        &h.src,
        "insert into items select g, 0 from generate_series(1, 5) g",
    )
    .await;
    wait_received(&h.received, 5, false).await;

    walle.signal("TERM");
    let sent = Instant::now();
    // 503, or the listener already gone.
    while walle.readyz().await == Some(200) {
        assert!(
            sent.elapsed() < Duration::from_secs(1),
            "/readyz stayed 200"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(walle.exit_code(WAIT).await, Some(0));
    h.wait_for_inactive_slot().await;
}

/// A webhook holding every answer for 60 s, a walle with a 2 s deadline: the deadline, not the
/// sink, ends the process, and nothing acknowledged is lost.
#[tokio::test]
#[ignore = "needs Docker"]
async fn e2e_sigterm_with_hung_sink_exits_by_deadline() {
    let h = Harness::with(
        ITEMS_DDL,
        Setup {
            delay: Some(Duration::from_secs(60)),
            webhook_timeout_ms: Some(120_000),
            ..Setup::default()
        },
    )
    .await;
    let mut walle = Proc::spawn(&h.yaml, "2s");
    walle.wait_ready("e2e").await;
    exec(&h.src, "insert into items values (1, 0)").await;
    wait_received(&h.received, 1, true).await;

    walle.signal("TERM");
    assert_eq!(walle.exit_code(Duration::from_secs(10)).await, Some(1));
    h.wait_for_inactive_slot().await;

    // The row was never acknowledged: a restart on a working receiver delivers it.
    let fast = MockServer::start().await;
    let received = Arc::new(Received::default());
    Mock::given(method("POST"))
        .respond_with(Recorder {
            received: Arc::clone(&received),
            outage: None,
            verdict: None,
            delay: None,
        })
        .mount(&fast)
        .await;
    let mut again = Proc::spawn(&h.yaml.replace(&h.url, &fast.uri()), "25s");
    again.wait_ready("e2e").await;
    wait_received(&received, 1, false).await;
    again.signal("TERM");
    assert_eq!(again.exit_code(WAIT).await, Some(0));
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn e2e_second_sigterm_forces_exit() {
    let h = Harness::with(
        ITEMS_DDL,
        Setup {
            delay: Some(Duration::from_secs(60)),
            webhook_timeout_ms: Some(120_000),
            ..Setup::default()
        },
    )
    .await;
    let mut walle = Proc::spawn(&h.yaml, "60s");
    walle.wait_ready("e2e").await;
    exec(&h.src, "insert into items values (1, 0)").await;
    wait_received(&h.received, 1, true).await;

    walle.signal("TERM");
    tokio::time::sleep(Duration::from_millis(200)).await;
    walle.signal("TERM");
    assert_eq!(walle.exit_code(Duration::from_secs(2)).await, Some(130));
}

/// Operator commands never migrate: on an unmigrated system DB `walle dlq list` exits 1 naming
/// the pending migrations, and walle's and etl's schemas are still absent.
#[tokio::test]
#[ignore = "needs Docker"]
async fn e2e_operator_command_refuses_pending_migrations() {
    let h = Harness::new(ITEMS_DDL, None).await;
    let config_path = std::env::temp_dir().join(format!(
        "walle-e2e-{}-operator-gate.yaml",
        std::process::id()
    ));
    std::fs::write(&config_path, &h.yaml).expect("write config");
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_walle"))
        .arg("--config")
        .arg(&config_path)
        .args(["dlq", "list", "--pipeline", PIPELINE])
        .output()
        .expect("run walle dlq list");
    let _ = std::fs::remove_file(&config_path);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.code(), Some(1), "{stderr}");
    assert!(
        stderr.contains("system DB has pending migrations: walle 0001")
            && stderr.contains("run `walle migrate`"),
        "{stderr}"
    );
    let mut sys = PgConnection::connect(&h.sys).await.expect("connect sys");
    let schemas: i64 =
        sqlx::query_scalar("SELECT count(*) FROM pg_namespace WHERE nspname IN ('walle', 'etl')")
            .fetch_one(&mut sys)
            .await
            .expect("query");
    assert_eq!(schemas, 0, "an operator command migrated the system DB");
}

// ---- Cluster mode guard (single and distributed processes never mix) ----

/// How long a refused start waits for the other mode's instance (`STALE_AFTER + 5 s`), plus slack.
const MODE_GUARD_WAIT: Duration = Duration::from_secs(50);

/// `yaml` with `cluster.mode` set.
fn in_mode(yaml: &str, mode: &str) -> String {
    format!("{yaml}\ncluster: {{ mode: {mode} }}\n")
}

/// A refused start exits 1 and names the instance that blocks it and the way out.
fn assert_refused(walle: &Proc, ours: &str, theirs: &str) {
    let log = walle.output();
    assert!(
        log.contains(&format!("cannot start in {ours} mode"))
            && log.contains(&format!("runs in {theirs} mode"))
            && log.contains("stop it first"),
        "{log}"
    );
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn distributed_refuses_to_start_beside_single() {
    let h = Harness::new(ITEMS_DDL, None).await;
    let mut single = Proc::spawn(&h.yaml, "25s");
    single.wait_ready("e2e").await;

    let mut distributed = Proc::spawn(&in_mode(&h.yaml, "distributed"), "25s");
    assert_eq!(distributed.exit_code(MODE_GUARD_WAIT).await, Some(1));
    assert_refused(&distributed, "distributed", "single");
    assert!(
        single.running(),
        "the refused start disturbed the running one"
    );
    single.signal("TERM");
    assert_eq!(single.exit_code(WAIT).await, Some(0));
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn single_refuses_to_start_beside_distributed() {
    let h = Harness::new(ITEMS_DDL, None).await;
    let mut distributed = Proc::spawn(&in_mode(&h.yaml, "distributed"), "25s");
    distributed.wait_ready("e2e").await;

    let mut single = Proc::spawn(&h.yaml, "25s");
    assert_eq!(single.exit_code(MODE_GUARD_WAIT).await, Some(1));
    assert_refused(&single, "single", "distributed");
    assert!(
        distributed.running(),
        "the refused start disturbed the running one"
    );
    distributed.terminate().await;
}

/// Two processes of different modes starting together: the registration lock lets exactly one
/// pass, the other refuses.
#[tokio::test]
#[ignore = "needs Docker"]
async fn simultaneous_starts_in_both_modes_one_refuses() {
    let h = Harness::new(ITEMS_DDL, None).await;
    let mut procs = [
        Proc::spawn(&h.yaml, "25s"),
        Proc::spawn(&in_mode(&h.yaml, "distributed"), "25s"),
    ];
    let deadline = Instant::now() + MODE_GUARD_WAIT;
    let loser = loop {
        if let Some(i) = (0..2).find(|&i| !procs[i].running()) {
            break i;
        }
        assert!(Instant::now() < deadline, "neither process refused");
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    let winner = 1 - loser;
    assert_eq!(procs[loser].exit_code(WAIT).await, Some(1));
    let (ours, theirs) = if loser == 0 {
        ("single", "distributed")
    } else {
        ("distributed", "single")
    };
    assert_refused(&procs[loser], ours, theirs);
    assert!(procs[winner].running(), "both processes stopped");
    procs[winner].wait_ready("e2e").await;
    procs[winner].signal("TERM");
    assert_eq!(procs[winner].exit_code(WAIT).await, Some(0));
}

/// A single instance killed without a clean shutdown leaves its row until it goes stale: a
/// distributed start waits for that instead of failing, then starts.
#[tokio::test]
#[ignore = "needs Docker"]
async fn crashed_single_instance_delays_distributed_start_until_stale() {
    let h = Harness::new(ITEMS_DDL, None).await;
    let mut single = Proc::spawn(&h.yaml, "25s");
    single.wait_ready("e2e").await;
    single.child.kill().expect("kill -9");
    let killed = Instant::now();
    single.exit_code(WAIT).await;
    h.wait_for_inactive_slot().await;

    let mut distributed = Proc::spawn(&in_mode(&h.yaml, "distributed"), "25s");
    // Still waiting, not failed, well before the row can be 30 s old.
    tokio::time::sleep(Duration::from_secs(8)).await;
    assert!(distributed.running(), "{}", distributed.output());
    assert!(
        distributed.output().contains("waiting for it to stop"),
        "{}",
        distributed.output()
    );
    // Then it starts, no earlier than the row going stale (last written at most 5 s before the
    // kill, stale after 30 s).
    let deadline = Instant::now() + MODE_GUARD_WAIT;
    loop {
        assert!(distributed.running(), "{}", distributed.output());
        if distributed.admin.is_none() {
            distributed.admin = distributed.admin_from_log();
        }
        if distributed.readyz().await == Some(200) {
            break;
        }
        assert!(Instant::now() < deadline, "distributed never started");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    assert!(
        killed.elapsed() >= Duration::from_secs(20),
        "started after only {:?}",
        killed.elapsed()
    );
    distributed.terminate().await;
}

// ---- Distributed mode wiring (leases, members, `walle cluster status`) ----

/// `(name, holder, epoch)` of every row of `walle.leases`, by name.
async fn lease_rows(sys: &str) -> Vec<(String, Option<String>, i64)> {
    let mut conn = PgConnection::connect(sys).await.expect("connect sys");
    sqlx::query_as("SELECT name, holder::text, epoch FROM walle.leases ORDER BY name")
        .fetch_all(&mut conn)
        .await
        .expect("read leases")
}

/// `(scope, member)` of every row of `walle.members`, by scope.
async fn member_rows(sys: &str) -> Vec<(String, String)> {
    let mut conn = PgConnection::connect(sys).await.expect("connect sys");
    sqlx::query_as("SELECT scope, member::text FROM walle.members ORDER BY scope, member")
        .fetch_all(&mut conn)
        .await
        .expect("read members")
}

/// The lease names held by anyone, once `want` of them are held (within [`WAIT`]).
async fn wait_held(sys: &str, want: usize) -> Vec<(String, Option<String>, i64)> {
    let deadline = Instant::now() + WAIT;
    loop {
        let rows = lease_rows(sys).await;
        if rows
            .iter()
            .filter(|(_, holder, _)| holder.is_some())
            .count()
            >= want
        {
            return rows;
        }
        assert!(Instant::now() < deadline, "leases never held: {rows:?}");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// Inserts, updates and deletes 20 keys of `items` and waits for all of it.
async fn deliver_items(h: &Harness) {
    exec(
        &h.src,
        "insert into items select g, 0 from generate_series(1, 20) g",
    )
    .await;
    exec(&h.src, "update items set v = 1").await;
    exec(&h.src, "delete from items where id <= 5").await;
    wait_received(&h.received, 45, false).await;
    let changes = h.received.snapshot();
    assert_per_key_order(&changes);
    let ops: Vec<Op> = distinct(&changes).iter().map(|c| c.op).collect();
    assert_eq!(ops.iter().filter(|op| **op == Op::Insert).count(), 20);
    assert_eq!(ops.iter().filter(|op| **op == Op::Update).count(), 20);
    assert_eq!(ops.iter().filter(|op| **op == Op::Delete).count(), 5);
}

/// A `single` process (`--roles=all`, no `cluster` block) never writes a lease or member row.
#[tokio::test]
#[ignore = "needs Docker"]
async fn single_mode_writes_no_cluster_rows() {
    let h = Harness::new(ITEMS_DDL, None).await;
    let mut walle = Proc::spawn(&h.yaml, "25s");
    walle.wait_ready("e2e").await;
    deliver_items(&h).await;
    assert_eq!(lease_rows(&h.sys).await, vec![]);
    assert_eq!(member_rows(&h.sys).await, vec![]);
    walle.signal("TERM");
    assert_eq!(walle.exit_code(WAIT).await, Some(0));
    assert_eq!(lease_rows(&h.sys).await, vec![]);
    assert_eq!(member_rows(&h.sys).await, vec![]);
}

/// One `distributed` process with every role leads its source and holds every partition, and
/// delivers what `single` delivers.
#[tokio::test]
#[ignore = "needs Docker"]
async fn distributed_all_roles_single_process_delivers() {
    let h = Harness::new(ITEMS_DDL, None).await;
    let mut walle = Proc::spawn(&in_mode(&h.yaml, "distributed"), "25s");
    walle.wait_ready("e2e").await;
    let leases = wait_held(&h.sys, 5).await;
    let names: Vec<&str> = leases.iter().map(|(name, _, _)| name.as_str()).collect();
    assert_eq!(
        names,
        [
            "partition:hook:0",
            "partition:hook:1",
            "partition:hook:2",
            "partition:hook:3",
            "reader:e2e"
        ]
    );
    let holders: BTreeSet<&Option<String>> = leases.iter().map(|(_, h, _)| h).collect();
    assert_eq!(holders.len(), 1, "one member holds everything: {leases:?}");
    let scopes: Vec<String> = member_rows(&h.sys)
        .await
        .into_iter()
        .map(|(s, _)| s)
        .collect();
    assert_eq!(scopes, ["readers", "replays", "workers:hook"]);
    // `/readyz` is 200 for a standby too (D6), and the reader lease is taken before the slot
    // exists: changes made before the leader streams would never reach the slot.
    walle.wait_role("e2e", WAIT, ReaderRole::leads).await;
    deliver_items(&h).await;
    walle.terminate().await;
}

/// `walle cluster status --json` lists the members of each scope and every lease with its
/// holder's hostname, epoch, age and expiry.
#[tokio::test]
#[ignore = "needs Docker"]
async fn cluster_status_lists_leases_json() {
    let h = Harness::new(ITEMS_DDL, None).await;
    let yaml = in_mode(&h.yaml, "distributed");
    let mut walle = Proc::spawn(&yaml, "25s");
    walle.wait_ready("e2e").await;
    wait_held(&h.sys, 5).await;

    let config_path = std::env::temp_dir().join(format!(
        "walle-e2e-{}-cluster-status.yaml",
        std::process::id()
    ));
    std::fs::write(&config_path, &yaml).expect("write config");
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_walle"))
        .arg("--config")
        .arg(&config_path)
        .args(["cluster", "status", "--json"])
        .output()
        .expect("run walle cluster status");
    let _ = std::fs::remove_file(&config_path);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.code(), Some(0), "{stderr}");
    let status: serde_json::Value =
        serde_json::from_slice(&output.stdout).unwrap_or_else(|e| panic!("{e}: {stderr}"));

    let instances = status["instances"].as_array().expect("instances");
    assert_eq!(instances.len(), 1, "{status}");
    assert_eq!(instances[0]["mode"], "distributed", "{status}");
    let hostname = instances[0]["hostname"].as_str().expect("hostname");
    let id = instances[0]["id"].as_str().expect("id");

    let scopes: Vec<&str> = status["members"]
        .as_array()
        .expect("members")
        .iter()
        .map(|m| m["scope"].as_str().expect("scope"))
        .collect();
    assert_eq!(scopes, ["readers", "replays", "workers:hook"], "{status}");

    let leases = status["leases"].as_array().expect("leases");
    assert_eq!(leases.len(), 5, "{status}");
    for lease in leases {
        assert_eq!(lease["holder"], id, "{status}");
        assert_eq!(lease["holder_hostname"], hostname, "{status}");
        assert!(lease["epoch"].as_u64().is_some_and(|e| e > 0), "{status}");
        assert!(
            lease["age_secs"].as_f64().is_some_and(|a| a >= 0.0),
            "{status}"
        );
        assert!(
            lease["expires_in_secs"].as_f64().is_some_and(|e| e > 0.0),
            "{status}"
        );
    }
    assert_eq!(status["warnings"], serde_json::json!([]), "{status}");

    walle.terminate().await;
}

/// A clean stop releases every lease and removes the process from every scope.
#[tokio::test]
#[ignore = "needs Docker"]
async fn clean_stop_leaves_no_members() {
    let h = Harness::new(ITEMS_DDL, None).await;
    let mut walle = Proc::spawn(&in_mode(&h.yaml, "distributed"), "25s");
    walle.wait_ready("e2e").await;
    wait_held(&h.sys, 5).await;
    // One row per scope: readers, replays and the pipeline's workers.
    assert_eq!(member_rows(&h.sys).await.len(), 3);
    walle.signal("TERM");
    // Well under the coordinator's drain (4/5 of 25 s): every lease was handed back at once.
    assert_eq!(walle.exit_code(Duration::from_secs(5)).await, Some(0));
    assert_eq!(member_rows(&h.sys).await, vec![]);
    let leases = lease_rows(&h.sys).await;
    assert_eq!(leases.len(), 5, "the rows (and their epochs) stay");
    assert!(
        leases.iter().all(|(_, holder, _)| holder.is_none()),
        "{leases:?}"
    );
}

/// Postgres source → walle (the binary, as a child process) → moto: the shared parts of the
/// `sqs` and `sns` modules. The child gets test credentials through its own environment, so the
/// test process's environment is never touched.
#[cfg(any(feature = "sqs", feature = "sns"))]
mod aws {
    use super::*;
    use walle_core::group_key::key_token;
    use walle_core::payload::{HEADER_IDEMPOTENCY_KEY, hex};
    use walle_sink_aws::testing::{Received, read_all};
    use walle_testkit::moto::{MotoContainer, REGION};

    /// Upper bound for every change reaching the queue, outages included.
    pub(super) const AWS_WAIT: Duration = Duration::from_secs(180);

    /// The environment of the walle child: moto's test credentials, and no instance metadata
    /// lookups.
    pub(super) const CHILD_ENV: &[(&str, &str)] = &[
        ("AWS_ACCESS_KEY_ID", "test"),
        ("AWS_SECRET_ACCESS_KEY", "test"),
        ("AWS_EC2_METADATA_DISABLED", "true"),
    ];

    /// One message read back.
    pub(super) struct Record {
        pub(super) change: Change,
    }

    /// A Postgres container (source and system DB with [`ITEMS_DDL`]) and a moto container.
    /// `sink` (a YAML flow mapping, `kind` and `config`) is what pipeline [`PIPELINE`] delivers
    /// to; the queue messages are read from is `read_queue`.
    pub(super) struct AwsHarness {
        pub(super) _pg: PgContainer,
        pub(super) moto: MotoContainer,
        pub(super) src: String,
        pub(super) sys: String,
        pub(super) yaml: String,
        pub(super) read_queue: String,
    }

    impl AwsHarness {
        /// `sink` is called with the moto endpoint once moto runs, and returns the sink's YAML
        /// flow mapping and the queue to read from (it may create queues, topics and so on).
        pub(super) async fn new(
            on_failure: Option<&'static str>,
            sink: impl AsyncFnOnce(&str) -> (String, String),
        ) -> AwsHarness {
            let pg = PgContainer::start().await;
            pg.create_db(SOURCE_DB).await;
            pg.create_db("sys").await;
            let src = pg.url(SOURCE_DB);
            exec(&src, ITEMS_DDL).await;
            let moto = MotoContainer::start().await;
            let (sink, read_queue) = sink(&moto.endpoint()).await;
            // The tests compare the queue with the whole log after delivery: the janitor keeps
            // delivered entries for the test's life.
            let yaml = format!(
                r#"
system_db: "{sys}"
log: {{ partitions: 4, retention: {{ keep: 1h }} }}
sources:
  - {{ id: e2e, kind: postgres, connection: "{src}", publication: e2e_pub }}
pipelines:
  - id: {PIPELINE}
    source: e2e
    sink: {sink}
{on_failure}
"#,
                sys = pg.url("sys"),
                on_failure = on_failure
                    .map(|f| format!("    on_failure: {f}"))
                    .unwrap_or_default(),
            );
            AwsHarness {
                sys: pg.url("sys"),
                _pg: pg,
                moto,
                src,
                yaml,
                read_queue,
            }
        }

        /// The sink's YAML flow mapping for `kind` with `target` (`queue_url: ...` or
        /// `topic_arn: ...`) on `endpoint`.
        pub(super) fn sink(kind: &str, target: &str, endpoint: &str) -> String {
            format!(
                "{{ kind: {kind}, config: {{ {target}, endpoint_url: \"{endpoint}\", \
                 region: {REGION} }} }}"
            )
        }

        pub(super) async fn spawn(&self) -> Proc {
            let mut walle = Proc::spawn_bin(
                env!("CARGO_BIN_EXE_walle").as_ref(),
                &self.yaml,
                "30s",
                &[],
                CHILD_ENV,
            );
            walle.wait_ready("e2e").await;
            walle
        }

        pub(super) async fn parking(&self) -> PgParking {
            PgParking::connect(&self.sys)
                .await
                .expect("connect parking store")
        }

        /// Read what is in the queue now (deleting it there), into `seen`; wait until `seen`
        /// holds `total` distinct changes, failing on [`AWS_WAIT`] or if walle exits.
        pub(super) async fn collect(&self, walle: &mut Proc, seen: &mut Vec<Record>, total: usize) {
            let deadline = Instant::now() + AWS_WAIT;
            loop {
                for message in read_all(&self.moto.endpoint(), &self.read_queue).await {
                    seen.push(decode_record(message));
                }
                if distinct(&changes(seen)).len() >= total {
                    return;
                }
                assert!(
                    walle.child.try_wait().expect("try_wait").is_none(),
                    "walle exited while waiting for {total} changes"
                );
                assert!(
                    Instant::now() < deadline,
                    "timed out waiting for {total} changes; {} read, {} distinct",
                    seen.len(),
                    distinct(&changes(seen)).len()
                );
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
        }

        /// What is in the queue now (deleting it there).
        pub(super) async fn drain(&self) -> Vec<Record> {
            read_all(&self.moto.endpoint(), &self.read_queue)
                .await
                .into_iter()
                .map(decode_record)
                .collect()
        }

        /// Wait until the parked store holds an entry, or `walle` exits.
        pub(super) async fn wait_parked(&self, walle: &mut Proc, store: &PgParking) {
            let deadline = Instant::now() + AWS_WAIT;
            loop {
                let entries = parked(store).await;
                if !entries.is_empty() {
                    assert!(
                        entries.iter().all(|e| e.status == ParkedStatus::Retrying),
                        "{entries:?}"
                    );
                    return;
                }
                assert!(
                    walle.child.try_wait().expect("try_wait").is_none(),
                    "walle exited while waiting for parked entries"
                );
                assert!(Instant::now() < deadline, "nothing was parked");
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
        }

        /// Wait until nothing is parked any more.
        pub(super) async fn wait_unparked(&self, walle: &mut Proc, store: &PgParking) {
            let deadline = Instant::now() + AWS_WAIT;
            while !parked(store).await.is_empty() {
                assert!(
                    walle.child.try_wait().expect("try_wait").is_none(),
                    "walle exited while entries were parked"
                );
                assert!(Instant::now() < deadline, "entries stayed parked");
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
        }
    }

    /// Decode a message body (a payload v1 change object) and check the FIFO ids against the
    /// change: the group id is the key token and the deduplication id the idempotency key.
    fn decode_record(message: Received) -> Record {
        let element: Element = serde_json::from_str(&message.body)
            .unwrap_or_else(|e| panic!("message body is not a payload v1 change: {e}"));
        let change = decode_element(element)
            .unwrap_or_else(|e| panic!("message body: {e}"))
            .change;
        let idempotency = hex(&change.idempotency_key());
        assert_eq!(
            message.group_id.as_deref(),
            Some(key_token(&change).as_str())
        );
        assert_eq!(message.dedup_id.as_deref(), Some(idempotency.as_str()));
        if let Some(attribute) = message.attributes.get(HEADER_IDEMPOTENCY_KEY) {
            assert_eq!(attribute, &idempotency);
        }
        Record { change }
    }

    pub(super) fn changes(records: &[Record]) -> Vec<Change> {
        records.iter().map(|r| r.change.clone()).collect()
    }

    /// Writers for `TOTAL` changes over `KEYS` keys, done when this returns.
    pub(super) async fn write_concurrently(src: &str, keys: i64, total: u64, writers: u64) {
        let keys_u = u64::try_from(keys).unwrap();
        exec(
            src,
            &format!("insert into items select g, 0 from generate_series(1, {keys}) g"),
        )
        .await;
        let updates = total - keys_u;
        let handles: Vec<_> = (0..writers)
            .map(|n| {
                let count = updates / writers + u64::from(n < updates % writers);
                spawn_updates(src, n, keys, count)
            })
            .collect();
        for handle in handles {
            handle.await.expect("writer");
        }
    }

    /// Every record's change is in the log's per-key order, once each, ending at the source row.
    pub(super) async fn assert_delivered_in_order(
        h: &AwsHarness,
        records: &[Record],
        total: usize,
    ) {
        let delivered = changes(records);
        assert_eq!(delivered.len(), total, "messages read");
        assert_eq!(distinct(&delivered).len(), total, "duplicates");
        assert_per_key_order(&delivered);
        assert_contiguous_values(&delivered);
        assert_last_is_source_row(&delivered, &source_rows(&h.src).await);
    }
}

/// Postgres source → walle → Amazon SQS (`kind: sqs`, moto), read back from the queue.
#[cfg(feature = "sqs")]
mod sqs {
    use super::aws::*;
    use super::*;
    use walle_sink_aws::testing::{QueueOpts, create_queue, delete_queue};

    const QUEUE: &str = "cdc.fifo";
    const FIFO: QueueOpts = QueueOpts {
        fifo: true,
        max_message_size: None,
    };

    async fn harness(on_failure: Option<&'static str>) -> AwsHarness {
        AwsHarness::new(on_failure, async |endpoint| {
            let queue = create_queue(endpoint, QUEUE, FIFO).await;
            let sink = AwsHarness::sink("sqs", &format!("queue_url: \"{queue}\""), endpoint);
            (sink, queue)
        })
        .await
    }

    #[tokio::test]
    #[ignore = "needs Docker"]
    async fn e2e_sqs_fifo_keeps_per_key_order() {
        const KEYS: i64 = 25;
        const TOTAL: usize = 500;
        let _slot = heavy_slot();
        let started = Instant::now();
        let h = harness(None).await;
        let mut walle = h.spawn().await;
        write_concurrently(&h.src, KEYS, TOTAL as u64, 4).await;
        let mut seen = Vec::new();
        h.collect(&mut walle, &mut seen, TOTAL).await;
        walle.terminate().await;
        seen.extend(h.drain().await);
        // FIFO deduplication: each change once, in per-key order.
        assert_delivered_in_order(&h, &seen, TOTAL).await;

        // Per key, the idempotency keys read are the log's, in the log's order.
        let mut sys = PgConnection::connect(&h.sys).await.expect("connect sys");
        let per_key = |changes: Vec<&Change>| {
            let mut out: HashMap<i64, Vec<[u8; 16]>> = HashMap::new();
            for c in changes {
                out.entry(int_key(c)).or_default().push(c.idempotency_key());
            }
            out
        };
        let logged = read_log(&mut sys).await;
        assert_eq!(logged.len(), TOTAL, "log length");
        let delivered = changes(&seen);
        assert_eq!(
            per_key(delivered.iter().collect()),
            per_key(logged.iter().collect()),
            "per-key idempotency key sequences: queue vs log"
        );
        eprintln!("e2e_sqs_fifo_keeps_per_key_order: {:?}", started.elapsed());
    }

    /// The queue is deleted (changes park, as retryable) and created again under the same name:
    /// everything is delivered, in order.
    #[tokio::test]
    #[ignore = "needs Docker"]
    async fn e2e_sqs_outage_parks_and_recovers_in_order() {
        const KEYS: i64 = 100;
        let _slot = heavy_slot();
        let started = Instant::now();
        let h = harness(Some("{ retry: { initial: 200ms, max: 2s } }")).await;
        let store = h.parking().await;
        let mut walle = h.spawn().await;

        // 500 changes delivered: inserts, then 4 rounds of updates.
        write_rounds_on(&h.src, KEYS, 4).await;
        let mut seen = Vec::new();
        h.collect(&mut walle, &mut seen, 500).await;

        // The queue goes away; 500 more changes cannot be sent and are parked.
        delete_queue(&h.moto.endpoint(), &h.read_queue).await;
        for _ in 0..5 {
            exec(&h.src, "update items set v = v + 1").await;
        }
        h.wait_parked(&mut walle, &store).await;

        // The queue comes back (the same URL): everything is delivered, nothing stays parked.
        let again = create_queue(&h.moto.endpoint(), QUEUE, FIFO).await;
        assert_eq!(again, h.read_queue, "the queue URL changed");
        h.collect(&mut walle, &mut seen, 1_000).await;
        h.wait_unparked(&mut walle, &store).await;
        walle.terminate().await;
        seen.extend(h.drain().await);

        let delivered = changes(&seen);
        assert_eq!(
            distinct(&delivered).len(),
            1_000,
            "unexpected extra changes"
        );
        assert_log_order_with_replays(&delivered);
        assert_histories(&delivered, KEYS, 9);
        assert_last_is_source_row(&delivered, &source_rows(&h.src).await);
        assert!(parked(&store).await.is_empty());
        assert!(tombstones(&store).await.is_empty());
        eprintln!(
            "e2e_sqs_outage_parks_and_recovers_in_order: {:?}",
            started.elapsed()
        );
    }

    /// `exactly_once` is refused at start: the process exits with an error naming the kind and
    /// the guarantee, and starts nothing.
    #[tokio::test]
    #[ignore = "needs Docker"]
    async fn e2e_sqs_refuses_exactly_once() {
        let _slot = heavy_slot();
        let h = harness(None).await;
        let yaml = h.yaml.replace(
            "sink: { kind: sqs,",
            "sink: { kind: sqs, delivery: exactly_once,",
        );
        assert!(yaml.contains("exactly_once"), "{yaml}");
        let path = std::env::temp_dir().join(format!(
            "walle-e2e-{}-sqs-exactly-once.yaml",
            std::process::id()
        ));
        std::fs::write(&path, &yaml).expect("write config");
        // A deadline, so a regression (walle starting instead of refusing) fails the test
        // instead of hanging it.
        let log_path = path.with_extension("log");
        let log = std::fs::File::create(&log_path).expect("create log file");
        let mut child = std::process::Command::new(env!("CARGO_BIN_EXE_walle"))
            .arg("--config")
            .arg(&path)
            .envs(CHILD_ENV.iter().copied())
            .stdout(log.try_clone().expect("clone log file"))
            .stderr(log)
            .spawn()
            .expect("spawn walle");
        let deadline = Instant::now() + Duration::from_secs(30);
        let status = loop {
            if let Some(status) = child.try_wait().expect("try_wait") {
                break Some(status);
            }
            if Instant::now() > deadline {
                let _ = child.kill();
                let _ = child.wait();
                break None;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        };
        let stderr = std::fs::read_to_string(&log_path).unwrap_or_default();
        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(&log_path);
        let status = status.unwrap_or_else(|| panic!("walle did not exit within 30 s: {stderr}"));
        assert_eq!(status.code(), Some(1), "{stderr}");
        assert!(
            stderr.contains("sqs") && stderr.contains("exactly_once"),
            "{stderr}"
        );
        // Nothing started: no slot, no schema in the system DB.
        let mut sys = PgConnection::connect(&h.sys).await.expect("connect sys");
        let schemas: i64 =
            sqlx::query_scalar("SELECT count(*) FROM pg_namespace WHERE nspname = 'walle'")
                .fetch_one(&mut sys)
                .await
                .expect("query");
        assert_eq!(
            schemas, 0,
            "walle started although exactly_once was refused"
        );
    }
}

/// Postgres source → walle → Amazon SNS (`kind: sns`, moto) → an SQS queue, read from the queue.
#[cfg(feature = "sns")]
mod sns {
    use super::aws::*;
    use super::*;
    use walle_sink_aws::testing::create_topic_with_queue;

    #[tokio::test]
    #[ignore = "needs Docker"]
    async fn e2e_sns_fifo_to_sqs_keeps_per_key_order() {
        const KEYS: i64 = 25;
        const TOTAL: usize = 500;
        let _slot = heavy_slot();
        let started = Instant::now();
        let h = AwsHarness::new(None, async |endpoint| {
            let (topic, queue) = create_topic_with_queue(endpoint, "cdc", true).await;
            let sink = AwsHarness::sink("sns", &format!("topic_arn: \"{topic}\""), endpoint);
            (sink, queue)
        })
        .await;
        let mut walle = h.spawn().await;
        write_concurrently(&h.src, KEYS, TOTAL as u64, 4).await;
        let mut seen = Vec::new();
        h.collect(&mut walle, &mut seen, TOTAL).await;
        walle.terminate().await;
        seen.extend(h.drain().await);
        assert_delivered_in_order(&h, &seen, TOTAL).await;
        eprintln!(
            "e2e_sns_fifo_to_sqs_keeps_per_key_order: {:?}",
            started.elapsed()
        );
    }
}

/// Postgres source → walle → Redis Streams (`kind: redis`), read back from the streams.
#[cfg(feature = "redis")]
mod redis {
    use super::*;
    use walle_core::payload::{HEADER_IDEMPOTENCY_KEY, HEADER_OP, HEADER_PAYLOAD_VERSION, hex};
    use walle_sink_redis::testing::read_stream;
    use walle_testkit::redis::{RedisContainer, RedisServerConfig, command};

    /// The stream `cdc.{table}` renders to for `items`.
    const STREAM: &str = "cdc.items";
    /// Upper bound for every change reaching the stream, outages included.
    const REDIS_WAIT: Duration = Duration::from_secs(120);

    /// Pipeline settings of a [`RedisHarness`].
    #[derive(Default)]
    struct RedisSetup {
        /// The pipeline's `on_failure` value (a YAML flow mapping); omitted when `None`.
        on_failure: Option<&'static str>,
        /// Extra entries of `sink.config`'s flow mapping, each starting with `, `.
        sink_extra: &'static str,
        /// SQL run in the source DB after [`ITEMS_DDL`].
        extra_ddl: Option<&'static str>,
        /// Extra entries of the pipeline's mapping, as YAML lines indented by four spaces.
        pipeline_extra: &'static str,
        /// Append-only persistence, so the data survives a server restart.
        aof: bool,
    }

    struct RedisHarness {
        _pg: PgContainer,
        redis: RedisContainer,
        src: String,
        sys: String,
        config: Config,
    }

    /// One entry read back.
    struct Record {
        stream: String,
        fields: Vec<(String, Vec<u8>)>,
        change: Change,
    }

    impl Record {
        fn field(&self, name: &str) -> Option<&str> {
            self.fields
                .iter()
                .find(|(n, _)| n == name)
                .and_then(|(_, v)| std::str::from_utf8(v).ok())
        }
    }

    impl RedisHarness {
        async fn new(setup: RedisSetup) -> RedisHarness {
            let pg = PgContainer::start().await;
            pg.create_db(SOURCE_DB).await;
            pg.create_db("sys").await;
            let src = pg.url(SOURCE_DB);
            exec(&src, ITEMS_DDL).await;
            if let Some(ddl) = setup.extra_ddl {
                exec(&src, ddl).await;
            }
            let redis = if setup.aof {
                RedisContainer::start_with(RedisServerConfig::Aof).await
            } else {
                RedisContainer::start().await
            };
            // The tests compare the streams with the whole log after delivery: the janitor keeps
            // delivered entries for the test's life.
            let yaml = format!(
                r#"
system_db: "{sys}"
log: {{ partitions: 4, retention: {{ keep: 1h }} }}
sources:
  - {{ id: e2e, kind: postgres, connection: "{src}", publication: e2e_pub }}
pipelines:
  - id: {PIPELINE}
    source: e2e
    sink: {{ kind: redis, config: {{ url: "{url}", stream: "cdc.{{table}}"{extra} }} }}
{on_failure}
{pipeline_extra}
"#,
                pipeline_extra = setup.pipeline_extra,
                sys = pg.url("sys"),
                url = redis.url(),
                extra = setup.sink_extra,
                on_failure = setup
                    .on_failure
                    .map(|f| format!("    on_failure: {f}"))
                    .unwrap_or_default(),
            );
            let config = Config::parse_with_env(&yaml, |_| None).expect("valid config");
            RedisHarness {
                sys: pg.url("sys"),
                _pg: pg,
                redis,
                src,
                config,
            }
        }

        async fn start(&self) -> Running {
            let running = Running::start(self.config.clone()).await;
            wait_for_active_slot(&self.src, &running).await;
            running
        }

        async fn parking(&self) -> PgParking {
            PgParking::connect(&self.sys)
                .await
                .expect("connect parking store")
        }

        fn len(&self, stream: &str) -> u64 {
            command(self.redis.port(), &["XLEN", stream])
                .ok()
                .and_then(|r| r.strip_prefix(':').and_then(|n| n.parse().ok()))
                .unwrap_or(0)
        }

        /// Every entry of `stream`, in stream order.
        async fn read(&self, stream: &str) -> Vec<Record> {
            read_stream(&self.redis.url(), stream)
                .await
                .into_iter()
                .map(|(_, fields)| decode_record(stream, fields))
                .collect()
        }

        /// Wait until [`STREAM`] holds `total` distinct changes (it may hold duplicates),
        /// failing on [`REDIS_WAIT`] or if `run` exits.
        async fn wait_for(&self, running: &mut Running, total: usize) {
            let deadline = Instant::now() + REDIS_WAIT;
            loop {
                // A cheap count first: reading every entry is slow.
                if self.len(STREAM) >= u64::try_from(total).unwrap() {
                    let records = self.read(STREAM).await;
                    if distinct(&changes(&records)).len() >= total {
                        return;
                    }
                }
                if running.task.is_finished() {
                    let result = (&mut running.task).await;
                    panic!("run exited while waiting for {total} changes: {result:?}");
                }
                assert!(
                    Instant::now() < deadline,
                    "timed out waiting for {total} changes in {STREAM}; {} entries",
                    self.len(STREAM)
                );
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
        }
    }

    /// Decode an entry (`payload` is a payload v1 change object) and check its fields against
    /// the change.
    fn decode_record(stream: &str, fields: Vec<(String, bytes::Bytes)>) -> Record {
        let fields: Vec<(String, Vec<u8>)> = fields
            .into_iter()
            .map(|(name, value)| (name, value.to_vec()))
            .collect();
        let record = |change| Record {
            stream: stream.to_owned(),
            fields: fields.clone(),
            change,
        };
        let payload = &fields
            .iter()
            .find(|(n, _)| n == "payload")
            .expect("a payload field")
            .1;
        let element: Element = serde_json::from_slice(payload)
            .unwrap_or_else(|e| panic!("payload is not a payload v1 change: {e}"));
        let op = serde_json::to_value(element.op).expect("op");
        let change = decode_element(element)
            .unwrap_or_else(|e| panic!("payload: {e}"))
            .change;
        let record = record(change);
        let idempotency = hex(&record.change.idempotency_key());
        assert_eq!(
            record.field(HEADER_IDEMPOTENCY_KEY),
            Some(idempotency.as_str())
        );
        assert_eq!(record.field(HEADER_PAYLOAD_VERSION), Some("1"));
        assert_eq!(record.field(HEADER_OP), op.as_str());
        record
    }

    fn changes(records: &[Record]) -> Vec<Change> {
        records.iter().map(|r| r.change.clone()).collect()
    }

    #[tokio::test]
    #[ignore = "needs Docker"]
    async fn e2e_redis_keeps_per_key_order() {
        const KEYS: i64 = 50;
        const TOTAL: usize = 2_000;
        const WRITERS: u64 = 4;
        let started = Instant::now();
        let h = RedisHarness::new(RedisSetup::default()).await;
        let mut running = h.start().await;

        exec(
            &h.src,
            &format!("insert into items select g, 0 from generate_series(1, {KEYS}) g"),
        )
        .await;
        let updates = u64::try_from(TOTAL).unwrap() - u64::try_from(KEYS).unwrap();
        let writers: Vec<_> = (0..WRITERS)
            .map(|n| {
                let count = updates / WRITERS + u64::from(n < updates % WRITERS);
                spawn_updates(&h.src, n, KEYS, count)
            })
            .collect();
        for writer in writers {
            writer.await.expect("writer");
        }
        h.wait_for(&mut running, TOTAL).await;
        running.stop().await;

        let records = h.read(STREAM).await;
        let delivered = changes(&records);
        // No failure was injected: one entry per change.
        assert_eq!(delivered.len(), TOTAL, "entries in {STREAM}");
        assert_eq!(distinct(&delivered).len(), TOTAL, "duplicates");
        assert_per_key_order(&delivered);
        assert_contiguous_values(&delivered);

        // Per key, the idempotency keys in the stream are the log's, in the log's order.
        let mut sys = PgConnection::connect(&h.sys).await.expect("connect sys");
        let per_key = |changes: Vec<&Change>| {
            let mut out: HashMap<i64, Vec<[u8; 16]>> = HashMap::new();
            for c in changes {
                out.entry(int_key(c)).or_default().push(c.idempotency_key());
            }
            out
        };
        let logged = read_log(&mut sys).await;
        assert_eq!(logged.len(), TOTAL, "log length");
        assert_eq!(
            per_key(delivered.iter().collect()),
            per_key(logged.iter().collect()),
            "per-key idempotency key sequences: stream vs log"
        );
        assert_last_is_source_row(&delivered, &source_rows(&h.src).await);
        eprintln!("e2e_redis_keeps_per_key_order: {:?}", started.elapsed());
    }

    /// The server is stopped (changes park, as retryable) and started again: everything is
    /// delivered, in order.
    #[tokio::test]
    #[ignore = "needs Docker"]
    async fn e2e_redis_outage_parks_and_recovers_in_order() {
        const KEYS: i64 = 100;
        let started = Instant::now();
        let h = RedisHarness::new(RedisSetup {
            on_failure: Some("{ retry: { initial: 200ms, max: 2s } }"),
            sink_extra: ", response_timeout_ms: 2000, connect_timeout_ms: 1000",
            aof: true,
            ..RedisSetup::default()
        })
        .await;
        let store = h.parking().await;
        let mut running = h.start().await;

        write_rounds_on(&h.src, KEYS, 4).await;
        h.wait_for(&mut running, 500).await;

        h.redis.stop().await;
        for _ in 0..5 {
            exec(&h.src, "update items set v = v + 1").await;
        }
        let entries = poll(&mut running, "parked entries", async || {
            let entries = parked(&store).await;
            (!entries.is_empty()).then_some(entries)
        })
        .await;
        assert!(
            entries.iter().all(|e| e.status == ParkedStatus::Retrying),
            "{entries:?}"
        );

        h.redis.start_again().await;
        h.wait_for(&mut running, 1_000).await;
        poll_for(
            &mut running,
            "an empty parked store",
            REDIS_WAIT,
            async || parked(&store).await.is_empty().then_some(()),
        )
        .await;
        running.stop().await;

        let delivered = changes(&h.read(STREAM).await);
        assert_eq!(
            distinct(&delivered).len(),
            1_000,
            "unexpected extra changes"
        );
        assert_log_order_with_replays(&delivered);
        assert_histories(&delivered, KEYS, 9);
        assert_last_is_source_row(&delivered, &source_rows(&h.src).await);
        assert!(parked(&store).await.is_empty());
        assert!(tombstones(&store).await.is_empty());
        eprintln!(
            "e2e_redis_outage_parks_and_recovers_in_order: {:?}",
            started.elapsed()
        );
    }

    #[tokio::test]
    #[ignore = "needs Docker"]
    async fn e2e_redis_route_stream_per_table() {
        let h = RedisHarness::new(RedisSetup {
            extra_ddl: Some(
                "create table regional(id int primary key, region text not null); \
                 alter publication e2e_pub add table regional;",
            ),
            // `items` has no region: its route is null and the `cdc.{table}` template applies.
            pipeline_extra: "    route:
      stream: \"table == 'regional' ? 'cdc.regional.' + after.region : null\"
      fields: \"{'region': table == 'regional' ? after.region : 'none'}\"",
            ..RedisSetup::default()
        })
        .await;
        let running = h.start().await;
        exec(
            &h.src,
            "insert into items values (1, 0), (2, 0); \
             insert into regional values (1, 'eu'), (2, 'us'), (3, 'eu'); \
             update regional set region = 'us' where id = 3;",
        )
        .await;
        let deadline = Instant::now() + REDIS_WAIT;
        while h.len(STREAM) + h.len("cdc.regional.eu") + h.len("cdc.regional.us") < 6 {
            assert!(!running.task.is_finished(), "run exited");
            assert!(Instant::now() < deadline, "timed out waiting for 6 entries");
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        running.stop().await;

        // Per stream: (key, op, region field), sorted by key (keys of different log partitions
        // arrive in any order; a key's own changes keep the stream order, which the sort keeps).
        let on = |records: Vec<Record>| -> Vec<(i64, Op, String)> {
            let mut out: Vec<(i64, Op, String)> = records
                .iter()
                .map(|r| {
                    let region = r.field("region").expect("region field");
                    (int_key(&r.change), r.change.op, region.to_owned())
                })
                .collect();
            out.sort_by_key(|r| r.0);
            out
        };
        let eu = h.read("cdc.regional.eu").await;
        assert!(eu.iter().all(|r| r.stream == "cdc.regional.eu"));
        assert_eq!(
            on(eu),
            vec![
                (1, Op::Insert, "eu".to_owned()),
                (3, Op::Insert, "eu".to_owned())
            ]
        );
        assert_eq!(
            on(h.read("cdc.regional.us").await),
            vec![
                (2, Op::Insert, "us".to_owned()),
                (3, Op::Update, "us".to_owned())
            ]
        );
        assert_eq!(
            on(h.read(STREAM).await),
            vec![
                (1, Op::Insert, "none".to_owned()),
                (2, Op::Insert, "none".to_owned()),
            ]
        );
    }
}
