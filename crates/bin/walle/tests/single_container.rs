//! Single-container mode: `walle run` with a SQLite `system_db` (plan 14). The only Postgres is
//! the source; the system DB is one local file.

use std::collections::{BTreeSet, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use sqlx::{Connection, PgConnection};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use walle::cli::Role;
use walle::config::Config;
use walle::run::{RunError, run};
use walle_core::health::Readiness;
use walle_core::{Op, Row, Value};
use walle_telemetry::Telemetry;
use walle_testkit::pg::PgContainer;
use wiremock::matchers::method;
use wiremock::{Mock, MockServer};

mod common;
use common::*;

const SOURCE_DB: &str = "src";

/// Every relation, schema and function of the database at `url`, outside temporary schemas, as
/// sorted lines.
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
           union all select 'schema ' || nspname from pg_namespace
             where nspname !~ '^pg_(toast_)?temp_'
         ) catalog order by line",
    )
    .fetch_all(&mut conn)
    .await
    .expect("read catalog")
}

/// Wait until a replication slot of the database at `src` is streaming.
async fn wait_for_active_slot(src: &str, running: &JoinHandle<Result<(), RunError>>) {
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
        assert!(!running.is_finished(), "run exited before streaming");
        assert!(Instant::now() < deadline, "no active replication slot");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn sqlite_run_delivers_insert_update_delete_in_order() {
    init_tracing();
    // The source only: no system database is created in the container.
    let pg = PgContainer::start().await;
    pg.create_db(SOURCE_DB).await;
    let src = pg.url(SOURCE_DB);
    exec(
        &src,
        "create table items(id int primary key, v int not null); \
         create publication e2e_pub for table items;",
    )
    .await;
    let before = catalog(&src).await;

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

    let dir = tempfile::tempdir().expect("tempdir");
    let file = dir.path().join("walle.db");
    let yaml = format!(
        r#"
system_db: "sqlite://{file}"
log: {{ partitions: 4 }}
sources:
  - {{ id: e2e, kind: postgres, connection: "{src}", publication: e2e_pub }}
pipelines:
  - id: hook
    source: e2e
    sink: {{ kind: webhook, config: {{ url: "{url}/hook" }} }}
"#,
        file = file.display(),
        url = server.uri(),
    );
    let config = Config::parse_with_env(&yaml, |_| None).expect("valid config");

    let shutdown = CancellationToken::new();
    let running = {
        let shutdown = shutdown.clone();
        tokio::spawn(async move {
            let telemetry = Telemetry::start(None).await.expect("no-op telemetry");
            let roles = BTreeSet::from([Role::Reader, Role::Worker]);
            let result = run(config, roles, None, shutdown, &telemetry, &Readiness::new()).await;
            telemetry.shutdown().await;
            result
        })
    };
    wait_for_active_slot(&src, &running).await;

    exec(&src, "insert into items values (1, 10)").await;
    exec(&src, "update items set v = 11 where id = 1").await;
    exec(&src, "delete from items where id = 1").await;

    let deadline = Instant::now() + WAIT;
    while distinct(&received.snapshot()).len() < 3 {
        assert!(!running.is_finished(), "run exited: {:?}", running.await);
        assert!(
            Instant::now() < deadline,
            "timed out; received {:?}",
            received.snapshot()
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    shutdown.cancel();
    tokio::time::timeout(WAIT, running)
        .await
        .expect("run stops after shutdown")
        .expect("run task")
        .expect("run returns Ok after shutdown");

    let changes = received.snapshot();
    let history: Vec<(Op, Option<Row>)> = distinct(&changes)
        .into_iter()
        .map(|c| {
            assert_eq!(
                (c.namespace.as_str(), c.table.as_str()),
                ("public", "items")
            );
            assert_eq!(int_key(c), 1);
            (c.op, c.after.clone())
        })
        .collect();
    let row = |v| Some(Row(vec![Value::Int(1), Value::Int(v)]));
    assert_eq!(
        history,
        vec![
            (Op::Insert, row(10)),
            (Op::Update, row(11)),
            (Op::Delete, None)
        ]
    );
    assert!(file.is_file(), "the SQLite system DB exists");

    // walle created nothing in the source: no schema, table or function (etl's state is in the
    // SQLite file too).
    let after = catalog(&src).await;
    let added: Vec<&String> = after.iter().filter(|l| !before.contains(l)).collect();
    let removed: Vec<&String> = before.iter().filter(|l| !after.contains(l)).collect();
    assert!(
        added.is_empty() && removed.is_empty(),
        "the source catalog changed: added {added:?}, removed {removed:?}"
    );
}

// ---- The binary on a SQLite system DB (Task 9): crashes, the data-file lock, the operator CLI
// beside a running process, the API's sessions, backfills.

/// `items(id, v)`, published.
const ITEMS_DDL: &str = "create table items(id int primary key, v int not null); \
                         create publication e2e_pub for table items;";

/// How much later than the running process's own poll interval an operator's write may be
/// picked up (Review Focus 3, E1): scheduling, the CLI's own run and the delivery itself.
const PICKUP_SLACK: Duration = Duration::from_secs(5);

/// A Postgres container holding only the source database, created with `ddl`.
async fn source_db(ddl: &str) -> (PgContainer, String) {
    let pg = PgContainer::start().await;
    pg.create_db(SOURCE_DB).await;
    let src = pg.url(SOURCE_DB);
    exec(&src, ddl).await;
    (pg, src)
}

/// A SQLite system DB file in a temporary directory, removed on drop.
struct SqliteFile {
    dir: tempfile::TempDir,
}

impl SqliteFile {
    fn new() -> SqliteFile {
        SqliteFile {
            dir: tempfile::tempdir().expect("tempdir"),
        }
    }

    fn path(&self) -> std::path::PathBuf {
        self.dir.path().join("walle.db")
    }

    /// `sqlite://<path>`, as `system_db` takes it.
    fn url(&self) -> String {
        format!("sqlite://{}", self.path().display())
    }

    fn sqlite_url(&self) -> walle_log_sqlite::SqliteUrl {
        walle_log_sqlite::SqliteUrl::parse(&self.url()).expect("a sqlite url")
    }

    /// The lock refusal for this file, exactly as walle words it.
    fn lock_message(&self) -> String {
        let db = self.path();
        let db = db.display();
        format!("another walle process is running on {db} (lock {db}.lock)")
    }

    /// Write `yaml` next to the database; its path.
    fn write_config(&self, yaml: &str) -> std::path::PathBuf {
        let path = self.dir.path().join("walle.yaml");
        std::fs::write(&path, yaml).expect("write config");
        path
    }
}

/// A webhook receiver answering with `verdict`.
async fn receiver(verdict: Option<Verdict>) -> (MockServer, Arc<Received>) {
    receiver_with(verdict, None).await
}

/// [`receiver`] holding each accepted answer for `delay`.
async fn receiver_with(
    verdict: Option<Verdict>,
    delay: Option<Duration>,
) -> (MockServer, Arc<Received>) {
    let server = MockServer::start().await;
    let received = Arc::new(Received::default());
    Mock::given(method("POST"))
        .respond_with(Recorder {
            received: Arc::clone(&received),
            outage: None,
            verdict,
            delay,
        })
        .mount(&server)
        .await;
    (server, received)
}

/// A config on the SQLite file `sys`, source `e2e` at `src` and pipeline `hook` with `sink`
/// (a YAML flow mapping), its extra lines `pipeline_extra` (indented by four spaces) and the
/// top-level `extra`. Retention keeps an hour, so a test can read the whole log.
fn sqlite_yaml(sys: &str, src: &str, sink: &str, pipeline_extra: &str, extra: &str) -> String {
    format!(
        r#"
system_db: "{sys}"
log: {{ partitions: 4, retention: {{ keep: 1h }} }}
sources:
  - {{ id: e2e, kind: postgres, connection: "{src}", publication: e2e_pub }}
pipelines:
  - id: hook
    source: e2e
    sink: {sink}
{pipeline_extra}
{extra}
"#
    )
}

/// The webhook sink of the receiver at `url`.
fn webhook(url: &str) -> String {
    format!(r#"{{ kind: webhook, config: {{ url: "{url}/hook" }} }}"#)
}

/// Wait until a replication slot of the database at `src` is streaming for `walle`.
async fn wait_for_proc_slot(src: &str, walle: &mut Proc) {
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
        assert!(walle.running(), "walle exited: {}", walle.output());
        assert!(Instant::now() < deadline, "no active replication slot");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// Spawn `walle` (every role) on `yaml` and wait until it streams from `src`.
async fn start_walle(yaml: &str, src: &str) -> Proc {
    let mut walle = Proc::spawn(yaml, "10s");
    walle.wait_ready("e2e").await;
    wait_for_proc_slot(src, &mut walle).await;
    walle
}

/// What an operator command printed.
struct CliOutput {
    code: Option<i32>,
    stdout: String,
    stderr: String,
}

impl CliOutput {
    fn text(&self) -> String {
        format!("{}{}", self.stdout, self.stderr)
    }
}

/// Run the `walle` binary with `--config config` and `args`, off the test's runtime.
async fn walle_cli(config: &std::path::Path, args: &[&str]) -> CliOutput {
    let config = config.to_owned();
    let args: Vec<String> = args.iter().map(|a| (*a).to_owned()).collect();
    let output = tokio::task::spawn_blocking(move || {
        std::process::Command::new(env!("CARGO_BIN_EXE_walle"))
            .arg("--config")
            .arg(&config)
            .args(&args)
            .output()
    })
    .await
    .expect("cli task")
    .expect("run walle");
    CliOutput {
        code: output.status.code(),
        stdout: String::from_utf8_lossy(&output.stdout).into_owned(),
        stderr: String::from_utf8_lossy(&output.stderr).into_owned(),
    }
}

/// A small xorshift64* for the kill points: random enough, no dependency. The seed is printed
/// so a failing run can be replayed.
struct Rng(u64);

impl Rng {
    fn from_clock() -> Rng {
        let seed = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("clock")
            .as_nanos() as u64
            | 1;
        eprintln!("kill points seed: {seed}");
        Rng(seed)
    }

    /// A duration in `[lo, hi)`.
    fn between(&mut self, lo: Duration, hi: Duration) -> Duration {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        let r = self.0.wrapping_mul(0x2545_F491_4F6C_DD1D);
        let span = u64::try_from((hi - lo).as_millis()).expect("small");
        lo + Duration::from_millis(r % span)
    }
}

/// The writers of the kill tests (the brief's scale): 2,000 keys (four writers of 500), each
/// inserted at version 0 and then updated in 10 rounds, one every second, so every key has 11
/// versions (22,000 changes) and the writes outlast the kill loop.
const KILL_WRITERS: i64 = 4;
const KILL_KEYS_PER_WRITER: i64 = 500;
const KILL_ROUNDS: i64 = 10;
const KILL_PAUSE: Duration = Duration::from_secs(1);
/// `kill -9`s per test.
const KILLS: usize = 3;

/// `kill -9` `walle` [`KILLS`] times at random points while the writers go on, restarting it
/// each time once its slot is free.
async fn kill_loop(walle: &mut Proc, yaml: &str, src: &str) {
    let mut rng = Rng::from_clock();
    for n in 1..=KILLS {
        tokio::time::sleep(rng.between(Duration::from_millis(300), Duration::from_millis(1_000)))
            .await;
        assert!(walle.running(), "walle exited: {}", walle.output());
        walle.child.kill().expect("kill -9");
        walle.child.wait().expect("reap");
        eprintln!("kill -9 #{n}");
        wait_for_inactive_slot(src).await;
        *walle = start_walle(yaml, src).await;
    }
}

/// Per key, the last version written.
fn last_versions(written: &BTreeSet<(i64, i64)>) -> std::collections::BTreeMap<i64, i64> {
    let mut last = std::collections::BTreeMap::new();
    for (key, version) in written {
        let entry = last.entry(*key).or_insert(*version);
        *entry = (*entry).max(*version);
    }
    last
}

/// Review Focus 1: `kill -9` of `walle run` on a SQLite system DB, three times while the source
/// keeps writing. Every `(key, version)` written arrives, in per-key order (replays allowed,
/// D10), and the log holds each change exactly once: the replay dedupe survives the crash.
#[tokio::test]
#[ignore = "needs Docker"]
async fn kill_9_mid_batch_loses_nothing_and_keeps_order() {
    init_tracing();
    let (_pg, src) = source_db(ITEMS_DDL).await;
    // Each answer is held, so a kill finds batches in flight: acknowledged by the receiver but
    // not yet committed by walle, they are delivered again after the restart.
    let (server, received) = receiver_with(None, Some(Duration::from_millis(400))).await;
    let file = SqliteFile::new();
    let yaml = sqlite_yaml(&file.url(), &src, &webhook(&server.uri()), "", "");
    let mut walle = start_walle(&yaml, &src).await;

    let writers = Writers::start_rounds(
        &src,
        KILL_WRITERS,
        KILL_KEYS_PER_WRITER,
        KILL_ROUNDS,
        KILL_PAUSE,
    )
    .await;
    kill_loop(&mut walle, &yaml, &src).await;
    let written = writers.finish().await;
    assert_eq!(
        written.len(),
        usize::try_from(KILL_WRITERS * KILL_KEYS_PER_WRITER * (KILL_ROUNDS + 1)).unwrap()
    );
    let last = last_versions(&written);

    let deadline = Instant::now() + WAIT * 4;
    loop {
        let delivered: HashSet<(i64, i64)> =
            item_versions(&received.snapshot()).into_iter().collect();
        if last.iter().all(|(k, v)| delivered.contains(&(*k, *v))) {
            break;
        }
        assert!(walle.running(), "walle exited: {}", walle.output());
        assert!(
            Instant::now() < deadline,
            "not every last version arrived: {} of {} changes",
            delivered.len(),
            written.len()
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    walle.terminate().await;

    let deliveries = item_versions(&received.snapshot());
    check_at_least_once_order(&deliveries, 0, &last).unwrap();
    let config = Config::parse_with_env(&yaml, |_| None).expect("valid config");
    let logged = read_log_of(&config).await;
    let keys: HashSet<[u8; 16]> = logged
        .iter()
        .map(walle_core::Change::idempotency_key)
        .collect();
    assert_eq!(
        logged.len(),
        keys.len(),
        "the log holds {} duplicate changes",
        logged.len() - keys.len()
    );
    let logged_versions: BTreeSet<(i64, i64)> = item_versions(&logged).into_iter().collect();
    assert_eq!(logged_versions, written, "the log vs what was written");
    eprintln!(
        "kill -9: {} changes written, {} deliveries",
        written.len(),
        deliveries.len()
    );
}

/// [`kill_9_mid_batch_loses_nothing_and_keeps_order`] into Kafka with `delivery: exactly_once`:
/// every change is in the topic exactly once, in per-key order.
#[cfg(feature = "kafka")]
#[tokio::test]
#[ignore = "needs Docker"]
async fn kill_9_with_exactly_once_kafka_delivers_each_change_once() {
    use walle_sink_kafka::testing::{create_topic, read_topic, read_topic_to_end};
    use walle_testkit::kafka::KafkaContainer;
    const TOPIC: &str = "cdc.items";

    init_tracing();
    let (_pg, src) = source_db(ITEMS_DDL).await;
    let kafka = KafkaContainer::start().await;
    create_topic(&kafka.bootstrap(), TOPIC, 4).await;
    let file = SqliteFile::new();
    let sink = format!(
        r#"{{ kind: kafka, delivery: exactly_once, config: {{ brokers: "{}", topic: "cdc.{{table}}" }} }}"#,
        kafka.bootstrap()
    );
    let yaml = sqlite_yaml(&file.url(), &src, &sink, "", "");
    let mut walle = start_walle(&yaml, &src).await;

    let writers = Writers::start_rounds(
        &src,
        KILL_WRITERS,
        KILL_KEYS_PER_WRITER,
        KILL_ROUNDS,
        KILL_PAUSE,
    )
    .await;
    kill_loop(&mut walle, &yaml, &src).await;
    let written = writers.finish().await;
    assert_eq!(
        written.len(),
        usize::try_from(KILL_WRITERS * KILL_KEYS_PER_WRITER * (KILL_ROUNDS + 1)).unwrap()
    );
    let last = last_versions(&written);

    let changes = |records: Vec<walle_sink_kafka::testing::Received>| -> Vec<walle_core::Change> {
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
    };
    let arrived = read_topic(&kafka.bootstrap(), TOPIC, written.len(), WAIT * 4).await;
    assert!(
        arrived.len() >= written.len(),
        "{} of {} changes in the topic",
        arrived.len(),
        written.len()
    );
    assert!(walle.running(), "walle exited: {}", walle.output());
    walle.terminate().await;
    let all = changes(read_topic_to_end(&kafka.bootstrap(), TOPIC, WAIT * 4).await);
    check_exactly_once_order(&item_versions(&all), 0, &last).unwrap();
    eprintln!("kill -9 exactly_once: {} changes", written.len());
}

/// Review Focus 2: a second `walle run` on the same file (any roles) is refused with the lock's
/// message within 10 s, and the first keeps delivering.
#[tokio::test]
#[ignore = "needs Docker"]
async fn second_run_on_the_same_file_is_refused() {
    init_tracing();
    let (_pg, src) = source_db(ITEMS_DDL).await;
    let (server, received) = receiver(None).await;
    let file = SqliteFile::new();
    let yaml = sqlite_yaml(&file.url(), &src, &webhook(&server.uri()), "", "");
    let mut first = start_walle(&yaml, &src).await;

    let mut second = Proc::spawn_with_args(&yaml, "10s", &["--roles=worker"]);
    let code = second.exit_code(Duration::from_secs(10)).await;
    assert!(
        code.is_some_and(|c| c != 0),
        "{code:?}: {}",
        second.output()
    );
    let output = second.output();
    assert!(output.contains(&file.lock_message()), "{output}");
    // Exactly the CLI's failure: exit code 1 and the message on its `error:` line.
    assert_eq!(code, Some(1), "{output}");
    assert!(
        output.contains(&format!("error: {}", file.lock_message())),
        "{output}"
    );

    exec(&src, "insert into items values (1, 1)").await;
    wait_received(&received, 1, false).await;
    assert!(first.running(), "walle exited: {}", first.output());
    first.terminate().await;
}

/// E4: `walle migrate` with nothing pending beside a running process reads only: it prints "up
/// to date" and exits 0 without the lock, and the running process keeps delivering. (A migrate
/// with migrations pending beside a lock holder is refused:
/// [`migrate_with_pending_beside_a_lock_holder_is_refused`].)
#[tokio::test]
#[ignore = "needs Docker"]
async fn noop_migrate_beside_a_running_process_succeeds() {
    init_tracing();
    let (_pg, src) = source_db(ITEMS_DDL).await;
    let (server, received) = receiver(None).await;
    let file = SqliteFile::new();
    let yaml = sqlite_yaml(&file.url(), &src, &webhook(&server.uri()), "", "");
    let mut walle = start_walle(&yaml, &src).await;

    let migrate = walle_cli(&walle.config_path, &["migrate"]).await;
    assert_eq!(migrate.code, Some(0), "{}", migrate.text());
    assert!(
        migrate.stdout.starts_with("walle: up to date ("),
        "{}",
        migrate.text()
    );

    exec(&src, "insert into items values (1, 1)").await;
    wait_received(&received, 1, false).await;
    assert!(walle.running(), "walle exited: {}", walle.output());
    walle.terminate().await;
}

/// Every applied migration version and every schema object of the SQLite file at `url`.
async fn file_state(url: &walle_log_sqlite::SqliteUrl) -> (Vec<i64>, Vec<(String, String)>) {
    let db = walle_log_sqlite::SqliteDb::open(
        url,
        walle_log_sqlite::OpenOptions {
            create: false,
            readers: 1,
        },
    )
    .await
    .expect("open the file");
    let versions: Vec<i64> =
        sqlx::query_scalar("SELECT version FROM _sqlx_migrations ORDER BY version")
            .fetch_all(db.reader())
            .await
            .expect("read migrations");
    let objects: Vec<(String, String)> =
        sqlx::query_as("SELECT type, name FROM sqlite_master ORDER BY type, name")
            .fetch_all(db.reader())
            .await
            .expect("read the schema");
    db.writer().close().await;
    db.reader().close().await;
    (versions, objects)
}

/// The upgrade path (E4): an older `walle run` holds the file's lock while a newer binary's
/// `walle migrate` has a migration pending. The migrate is refused with the lock's message and
/// changes nothing: a schema change never lands under a live process. Released, the same migrate
/// applies it.
#[tokio::test]
async fn migrate_with_pending_beside_a_lock_holder_is_refused() {
    let file = SqliteFile::new();
    let url = file.sqlite_url();
    let known = walle_log_sqlite::migrations::status_at(&url)
        .await
        .expect("status of a missing file");
    let last = known.pending.last().expect("migrations").version;
    let db = walle_log_sqlite::SqliteDb::open(
        &url,
        walle_log_sqlite::OpenOptions {
            create: true,
            readers: 1,
        },
    )
    .await
    .expect("create the file");
    // The file as the previous binary left it: every migration but the last.
    let older = walle_log_sqlite::migrations::apply_up_to(&db, last - 1)
        .await
        .expect("apply the older migrations");
    assert_eq!(
        older.pending.iter().map(|m| m.version).collect::<Vec<_>>(),
        [last]
    );
    db.writer().close().await;
    db.reader().close().await;
    let before = file_state(&url).await;

    // The older `walle run`, holding the file.
    let held = walle_log_sqlite::DataFileLock::acquire(&url).expect("take the lock");
    let config = file.write_config(&format!("system_db: \"{}\"\n", file.url()));
    let migrate = walle_cli(&config, &["migrate"]).await;
    assert_eq!(migrate.code, Some(1), "{}", migrate.text());
    assert!(
        migrate
            .stderr
            .contains(&format!("error: system DB: {}\n", file.lock_message())),
        "{}",
        migrate.text()
    );
    let after = file_state(&url).await;
    assert_eq!(after, before, "the refused migrate changed the file");
    assert!(!after.0.contains(&last));

    // Once the lock holder is gone, the same migrate applies the last migration, whose objects
    // were absent above.
    drop(held);
    let migrate = walle_cli(&config, &["migrate"]).await;
    assert_eq!(migrate.code, Some(0), "{}", migrate.text());
    let applied = file_state(&url).await;
    assert!(applied.0.contains(&last), "{applied:?}");
    let added: Vec<&(String, String)> =
        applied.1.iter().filter(|o| !before.1.contains(o)).collect();
    assert!(!added.is_empty(), "the last migration added nothing");
}

/// `cluster.mode: distributed` needs Postgres: with a SQLite `system_db`, `walle` refuses to
/// start with the config error.
#[tokio::test]
async fn distributed_with_sqlite_refuses_to_start() {
    let file = SqliteFile::new();
    let config = file.write_config(&format!(
        "system_db: \"{}\"\ncluster: {{ mode: distributed }}\n",
        file.url()
    ));
    let run = walle_cli(&config, &[]).await;
    assert_eq!(run.code, Some(1), "{}", run.text());
    assert!(
        run.stderr.contains(
            "cluster.mode: distributed needs a postgres:// system_db (single-container mode \
             stores the system DB in SQLite)"
        ),
        "{}",
        run.text()
    );
    assert!(!file.path().exists(), "the refused start created the file");
}

/// The parked entries `walle dlq list` prints, as JSON.
async fn dlq_list(config: &std::path::Path) -> Vec<serde_json::Value> {
    let list = walle_cli(config, &["dlq", "--pipeline", "hook", "list", "--json"]).await;
    assert_eq!(list.code, Some(0), "{}", list.text());
    serde_json::from_str(&list.stdout).expect("dlq list --json")
}

/// The state `walle backfill status` reports for `id`.
async fn backfill_state(config: &std::path::Path, id: &str) -> String {
    backfill_status(config, id).await["state"]
        .as_str()
        .expect("a state")
        .to_owned()
}

/// `walle backfill status <id> --json`: the backfill's state, progress (rows, chunks, ranges,
/// follow-ups), last error and its source's throttle.
async fn backfill_status(config: &std::path::Path, id: &str) -> serde_json::Value {
    let status = walle_cli(config, &["backfill", "status", id, "--json"]).await;
    assert_eq!(status.code, Some(0), "{}", status.text());
    serde_json::from_str(&status.stdout).expect("status --json")
}

/// Neither output of an operator command mentions SQLite's busy error.
fn assert_not_busy(output: &CliOutput) {
    let text = output.text();
    assert!(
        !text.contains("SQLITE_BUSY") && !text.contains("database is locked"),
        "{text}"
    );
}

/// Review Focus 3: operator commands write while `walle run` holds the file and the source
/// keeps writing. `walle dlq retry` waits out the writer (busy timeout) and succeeds, and the
/// running worker redelivers within its parked-store poll ([`walle_worker::IDLE_WAIT`]) plus
/// [`PICKUP_SLACK`]; `walle backfill start` likewise, and the running reader takes the backfill
/// up within its source's backfill poll interval plus [`PICKUP_SLACK`].
#[tokio::test]
#[ignore = "needs Docker"]
async fn cli_writes_beside_a_running_process() {
    const FATAL: i64 = 1_000;
    init_tracing();
    let (_pg, src) = source_db(ITEMS_DDL).await;
    let failing = Arc::new(std::sync::atomic::AtomicBool::new(true));
    let (server, received) = receiver(Some(reject_key(FATAL, 400, &failing))).await;
    let file = SqliteFile::new();
    let yaml = sqlite_yaml(
        &file.url(),
        &src,
        &webhook(&server.uri()),
        "    on_failure: { retry: { initial: 10ms, max: 200ms } }",
        "",
    );
    let config = Config::parse_with_env(&yaml, |_| None).expect("valid config");
    let backfill_poll = config.sources[0].backfill_config().poll_interval;
    let mut walle = start_walle(&yaml, &src).await;
    let cli = walle.config_path.clone();

    // Write load on keys 1..=50 throughout; key 1000's change is rejected with a 400 (fatal),
    // so it goes to the DLQ as dead.
    let writers = Writers::start_with(&src, 2, 25, Duration::from_millis(20)).await;
    exec(&src, &format!("insert into items values ({FATAL}, 0)")).await;
    let deadline = Instant::now() + WAIT;
    loop {
        let entries = dlq_list(&cli).await;
        if entries.iter().any(|e| e["status"] == "dead") {
            assert_eq!(entries.len(), 1, "{entries:?}");
            break;
        }
        assert!(Instant::now() < deadline, "never dead: {entries:?}");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }

    failing.store(false, std::sync::atomic::Ordering::SeqCst);
    let retry = walle_cli(&cli, &["dlq", "--pipeline", "hook", "retry", "--all-dead"]).await;
    assert_eq!(retry.code, Some(0), "{}", retry.text());
    assert_eq!(retry.stdout.trim(), "retried 1", "{}", retry.text());
    assert_not_busy(&retry);
    let retried = Instant::now();
    let bound = walle_worker::IDLE_WAIT + PICKUP_SLACK;
    while !ids_seen(&received.snapshot()).contains(&FATAL) {
        assert!(
            retried.elapsed() < bound,
            "the retried change was not delivered within {bound:?}"
        );
        assert!(walle.running(), "walle exited: {}", walle.output());
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    eprintln!(
        "dlq retry delivered after {:?} (bound {bound:?})",
        retried.elapsed()
    );

    let start = walle_cli(
        &cli,
        &[
            "backfill",
            "start",
            "--source",
            "e2e",
            "--table",
            "public.items",
        ],
    )
    .await;
    assert_eq!(start.code, Some(0), "{}", start.text());
    assert_not_busy(&start);
    let started = Instant::now();
    let id = start.stdout.split('\t').next().expect("an id").to_owned();
    let bound = backfill_poll + PICKUP_SLACK;
    loop {
        let state = backfill_state(&cli, &id).await;
        if state != "pending" {
            assert_ne!(state, "failed", "backfill {id} failed");
            break;
        }
        assert!(
            started.elapsed() < bound,
            "backfill {id} still pending after {bound:?}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    eprintln!(
        "backfill picked up after {:?} (bound {bound:?})",
        started.elapsed()
    );

    // `walle log forget-group` of a group no pipeline has any more (a removed pipeline's),
    // seeded through the log traits as an operator command opens them.
    join_group(&config, "gone").await;
    assert!(log_groups(&cli).await.contains(&"gone".to_owned()));
    let forget = walle_cli(&cli, &["log", "forget-group", "gone", "--yes"]).await;
    assert_eq!(forget.code, Some(0), "{}", forget.text());
    assert_not_busy(&forget);
    let groups = log_groups(&cli).await;
    assert!(!groups.contains(&"gone".to_owned()), "{groups:?}");
    assert!(groups.contains(&"hook".to_owned()), "{groups:?}");

    writers.stop().await;
    assert!(dlq_list(&cli).await.is_empty(), "the DLQ is not empty");
    assert!(walle.running(), "walle exited: {}", walle.output());
    walle.terminate().await;
}

/// Join consumer group `group` on partition 0 of source `e2e`'s log in `config`'s system DB,
/// as an operator command would write beside the running process.
async fn join_group(config: &Config, group: &str) {
    use walle::system::{PoolRole, Purpose, SystemDb};
    use walle_core::log::{ConsumerGroup, ConsumerLease};
    let db = SystemDb::connect(config, Purpose::Cli)
        .await
        .expect("open the system DB");
    let log = db
        .log_namespaces(PoolRole::Api)
        .await
        .expect("open the log");
    let view = log
        .open(&walle_core::SourceId::from("e2e"))
        .await
        .expect("open the namespace");
    let lease = ConsumerLease {
        member: "test".into(),
        epoch: 1,
    };
    view.join(&ConsumerGroup(group.into()), &lease, 0)
        .await
        .expect("join the group");
    db.close().await;
}

/// The consumer groups `walle log status --json` lists.
async fn log_groups(config: &std::path::Path) -> Vec<String> {
    let status = walle_cli(config, &["log", "status", "--json"]).await;
    assert_eq!(status.code, Some(0), "{}", status.text());
    let json: serde_json::Value = serde_json::from_str(&status.stdout).expect("log status --json");
    json["groups"]
        .as_array()
        .expect("groups")
        .iter()
        .map(|g| g["group"].as_str().expect("a group id").to_owned())
        .collect()
}

/// A free loopback port for the API listener (the restarted process uses the same config).
fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .and_then(|l| l.local_addr())
        .expect("bind a free port")
        .port()
}

/// The `name=value` of a response's session cookie.
fn session_cookie(response: &reqwest::Response) -> String {
    let set_cookie = response
        .headers()
        .get("set-cookie")
        .expect("a set-cookie")
        .to_str()
        .expect("ascii");
    assert!(set_cookie.starts_with("walle_session="), "{set_cookie}");
    set_cookie.split(';').next().expect("name=value").to_owned()
}

/// The API on SQLite (token auth, browser sessions): it answers, the UI is served, a session
/// lives in the file, so it survives a restart, and a logged-out session's cookie is refused.
/// Token sign-in makes the session (see E5 for why not Dex).
#[tokio::test]
#[ignore = "needs Docker"]
async fn api_ui_and_oidc_sessions_on_sqlite() {
    init_tracing();
    let (_pg, src) = source_db(ITEMS_DDL).await;
    let (server, _received) = receiver(None).await;
    let file = SqliteFile::new();
    let (token, hash) = walle_api::auth::tokens::generate("e2e").expect("a token");
    let key = walle_api::config::SessionKey::generate().expect("a session key");
    let port = free_port();
    let api_section = format!(
        "api:\n  listen: \"127.0.0.1:{port}\"\n  auth:\n    methods: [tokens]\n    tokens: \
         [{{ id: e2e, hash: \"{hash}\", role: operator }}]\n  session: {{ key: \"{key}\" }}\n"
    );
    let yaml = sqlite_yaml(&file.url(), &src, &webhook(&server.uri()), "", &api_section);
    let base = format!("http://127.0.0.1:{port}");
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(10))
        .build()
        .expect("client");
    let mut walle = start_walle(&yaml, &src).await;

    // The API answers a token, and the UI's index is served.
    let pipelines = client
        .get(format!("{base}/api/v1/pipelines"))
        .bearer_auth(&token)
        .send()
        .await
        .expect("GET /api/v1/pipelines");
    assert_eq!(pipelines.status(), 200);
    let index = client.get(format!("{base}/")).send().await.expect("GET /");
    assert_eq!(index.status(), 200);
    let content_type = index.headers()["content-type"].to_str().unwrap().to_owned();
    assert!(content_type.starts_with("text/html"), "{content_type}");

    // A browser session, stored in the SQLite file.
    let signed_in = client
        .post(format!("{base}/auth/token"))
        .json(&serde_json::json!({ "token": token }))
        .send()
        .await
        .expect("POST /auth/token");
    assert_eq!(signed_in.status(), 204);
    let cookie = session_cookie(&signed_in);
    let me = |cookie: String| {
        let client = client.clone();
        let url = format!("{base}/api/v1/me");
        async move {
            client
                .get(url)
                .header("cookie", cookie)
                .send()
                .await
                .expect("GET /api/v1/me")
        }
    };
    assert_eq!(me(cookie.clone()).await.status(), 200);

    // It survives a restart.
    walle.terminate().await;
    let mut walle = start_walle(&yaml, &src).await;
    let session = me(cookie.clone()).await;
    assert_eq!(
        session.status(),
        200,
        "the session did not survive the restart"
    );
    let body: serde_json::Value = session.json().await.expect("me json");
    let csrf = body["session"]["csrf_token"]
        .as_str()
        .expect("a csrf token")
        .to_owned();

    // Logged out, its cookie is refused.
    let logout = client
        .post(format!("{base}/auth/logout"))
        .header("cookie", &cookie)
        .header("x-walle-csrf", &csrf)
        .json(&serde_json::json!({}))
        .send()
        .await
        .expect("POST /auth/logout");
    assert_eq!(logout.status(), 200);
    assert_eq!(me(cookie).await.status(), 401);
    walle.terminate().await;
}

/// A backfill started from the CLI beside the running process, on a 20,000-row table under
/// concurrent updates, completes, and what the pipeline got keeps the backfill order guarantees
/// (as `e2e_backfill_under_concurrent_writes_keeps_per_key_order` checks).
#[tokio::test]
#[ignore = "needs Docker"]
async fn backfill_on_sqlite_completes_in_order() {
    const ROWS: i64 = 20_000;
    init_tracing();
    let (_pg, src) = source_db(&versioned_ddl(ROWS)).await;
    let (server, received) = receiver(None).await;
    let file = SqliteFile::new();
    let yaml = format!(
        r#"
system_db: "{sys}"
log: {{ partitions: 4 }}
sources:
  - {{ id: e2e, kind: postgres, connection: "{src}", publication: e2e_pub, backfill: {{ chunk_size: 500 }} }}
pipelines:
  - id: hook
    source: e2e
    sink: {sink}
"#,
        sys = file.url(),
        sink = webhook(&server.uri()),
    );
    let mut walle = start_walle(&yaml, &src).await;
    let cli = walle.config_path.clone();

    let writers = VersionedWriters::spawn_paced(&src, 4, ROWS);
    let start = walle_cli(
        &cli,
        &[
            "backfill",
            "start",
            "--source",
            "e2e",
            "--table",
            "public.versioned",
        ],
    )
    .await;
    assert_eq!(start.code, Some(0), "{}", start.text());
    assert_not_busy(&start);
    let id = start.stdout.split('\t').next().expect("an id").to_owned();
    let started = Instant::now();
    let deadline = started + Duration::from_secs(180);
    let backfill = loop {
        let status = backfill_status(&cli, &id).await;
        let state = status["state"].as_str().expect("a state");
        assert!(
            !matches!(state, "failed" | "cancelled"),
            "backfill {id} ended {state}: {status:#}"
        );
        if state == "completed" {
            break status;
        }
        assert!(walle.running(), "walle exited: {}", walle.output());
        if Instant::now() >= deadline {
            panic!(
                "backfill {id} not completed after {:?}; walle's slot is {} WAL bytes behind; \
                 status: {status:#}",
                started.elapsed(),
                common::source_slot_lag(&src).await
            );
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    };
    let backfill_took = started.elapsed();
    let updates = writers.stop().await;

    let final_rows = source_versions(&src).await;
    let deadline = Instant::now() + Duration::from_secs(120);
    loop {
        let delivered = delivered_versions(&received.snapshot());
        if final_rows
            .iter()
            .all(|(k, v)| delivered.get(k) == Some(&Some(*v)))
        {
            break;
        }
        assert!(walle.running(), "walle exited: {}", walle.output());
        assert!(
            Instant::now() < deadline,
            "delivered states never equal the source"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    walle.terminate().await;

    common::order::assert_backfill_order(
        &received.snapshot(),
        &common::order::OrderCheck {
            table: VERSIONED,
            key: &int_key,
            version_col: 1,
            full_image: &[],
        },
        &final_rows,
    );
    let (rows, evicted) = (
        backfill["rows"].as_i64().expect("rows"),
        backfill["evicted"].as_i64().expect("evicted"),
    );
    eprintln!(
        "backfill on SQLite: {updates} concurrent updates, completed in {backfill_took:?}, \
         {} chunks, {rows} rows, {evicted} evicted",
        backfill["chunks"]
    );
    // The writers overlapped the backfill: some chunk row was evicted by a newer change.
    assert!(evicted > 0, "no chunk row was evicted ({updates} updates)");
    assert_eq!(rows + evicted, ROWS);
}

// ---- The exactly_once resume guard (E8): a sink offset ahead of a fresh log is refused ----

/// The sink offset the guard tests seed: far past anything their fresh log holds.
#[cfg(any(feature = "kafka", feature = "nats"))]
const SEEDED: u64 = 1000;

/// Seed the exactly_once sink of `config`'s pipeline `hook` with a committed offset
/// [`SEEDED`] for log partition 0, as a sink that delivered through another log (an earlier
/// system DB) holds it: an offset-only transaction through the sink's own session.
#[cfg(any(feature = "kafka", feature = "nats"))]
async fn seed_sink_offset(kind: &str, config: &Config) {
    use walle_core::log::Offset;
    use walle_core::sink::{ErrorClass, SinkCommit, TxnOutcome};
    let sink = walle::registry::default_sink_registry()
        .build_transactional(kind, "hook", config.pipelines[0].sink.config.clone())
        .expect("build the transactional sink");
    let deadline = Instant::now() + WAIT;
    let mut session = loop {
        match sink.open(0).await {
            Ok((session, committed)) => {
                assert_eq!(committed, None, "a fresh sink has no offset");
                break session;
            }
            Err(e) if e.class == ErrorClass::Retryable && Instant::now() < deadline => {
                eprintln!("open partition 0: {}", e.message);
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
            Err(e) => panic!("open partition 0: {e:?}"),
        }
    };
    let commit = SinkCommit {
        next: Offset(SEEDED),
        seq: 1,
        epoch: 1,
        log: None,
    };
    match session.write(&[], commit).await {
        TxnOutcome::Committed => {}
        other => panic!("seeding the sink offset: {other:?}"),
    }
}

/// Run every role of `config` in process until it stops on its own; its result.
#[cfg(any(feature = "kafka", feature = "nats"))]
async fn run_until_it_stops(config: Config) -> Result<(), RunError> {
    let running = tokio::spawn(async move {
        let telemetry = Telemetry::start(None).await.expect("no-op telemetry");
        let roles = BTreeSet::from([Role::Reader, Role::Worker]);
        let shutdown = CancellationToken::new();
        let result = run(config, roles, None, shutdown, &telemetry, &Readiness::new()).await;
        telemetry.shutdown().await;
        result
    });
    tokio::time::timeout(WAIT * 2, running)
        .await
        .expect("run stops on its own")
        .expect("run task")
}

/// walle's committed offset of pipeline `hook` on log partition 0, read through the log traits.
#[cfg(any(feature = "kafka", feature = "nats"))]
async fn hook_committed(config: &Config) -> Option<u64> {
    use walle::system::{PoolRole, Purpose, SystemDb};
    use walle_core::log::ConsumerGroup;
    let db = SystemDb::connect(config, Purpose::Cli)
        .await
        .expect("open the system DB");
    let log = db
        .log_namespaces(PoolRole::Api)
        .await
        .expect("open the log");
    let view = log
        .open(&walle_core::SourceId::from("e2e"))
        .await
        .expect("open the namespace");
    let committed = view
        .committed(&ConsumerGroup("hook".into()), 0)
        .await
        .expect("read the committed offset");
    db.close().await;
    committed.map(|o| o.0)
}

/// The guard's refusal: `RunError::Worker` with `SinkAheadOfLog` on partition 0, naming the
/// pipeline, both offsets, the log end and the remedy.
#[cfg(any(feature = "kafka", feature = "nats"))]
fn assert_refused(result: Result<(), RunError>) {
    use walle_worker::WorkerError;
    match result {
        Err(
            e @ RunError::Worker {
                source:
                    WorkerError::SinkAheadOfLog {
                        partition: 0,
                        sink: SEEDED,
                        walle: 0,
                        ..
                    },
                ..
            },
        ) => {
            let text = e.to_string();
            for part in [
                "pipeline hook, partition 0: the sink has committed offset 1000 but walle's log \
                 ends at ",
                "(walle has committed 0)",
                "nothing was delivered",
                "Give the pipeline a new sink position (Kafka: new `transactions.group_prefix` \
                 and `transactions.transactional_id_prefix`; NATS: a new \
                 `transactions.offsets_prefix`)",
            ] {
                assert!(text.contains(part), "{part:?} not in: {text}");
            }
        }
        other => panic!("expected SinkAheadOfLog on partition 0, got {other:?}"),
    }
}

/// One log partition, so every change the source writes lands in the refused partition 0.
#[cfg(any(feature = "kafka", feature = "nats"))]
fn one_partition(yaml: &str) -> String {
    let one = yaml.replace("partitions: 4", "partitions: 1");
    assert_ne!(one, yaml, "the config names its partitions");
    one
}

/// E8's resume guard, Kafka transactions: the sink's consumer group holds offset 1000 from an
/// earlier system DB and walle starts on a fresh SQLite file. The pipeline refuses with
/// `SinkAheadOfLog`, nothing reaches the topic, and walle's committed offset stays at the log
/// start (nothing skipped).
#[cfg(feature = "kafka")]
#[tokio::test]
#[ignore = "needs Docker"]
async fn exactly_once_kafka_refuses_a_sink_offset_ahead_of_a_fresh_log() {
    use walle_sink_kafka::testing::{create_topic, read_topic_to_end};
    use walle_testkit::kafka::KafkaContainer;
    const TOPIC: &str = "cdc.items";

    init_tracing();
    let (_pg, src) = source_db(ITEMS_DDL).await;
    let kafka = KafkaContainer::start().await;
    create_topic(&kafka.bootstrap(), TOPIC, 1).await;
    let file = SqliteFile::new();
    let sink = format!(
        r#"{{ kind: kafka, delivery: exactly_once, config: {{ brokers: "{}", topic: "cdc.{{table}}" }} }}"#,
        kafka.bootstrap()
    );
    let yaml = one_partition(&sqlite_yaml(&file.url(), &src, &sink, "", ""));
    let config = Config::parse_with_env(&yaml, |_| None).expect("valid config");
    seed_sink_offset("kafka", &config).await;
    exec(
        &src,
        "insert into items select g, 0 from generate_series(1, 5) g",
    )
    .await;

    assert_refused(run_until_it_stops(config.clone()).await);
    assert!(
        read_topic_to_end(&kafka.bootstrap(), TOPIC, Duration::from_secs(5))
            .await
            .is_empty(),
        "a change reached the topic"
    );
    assert_eq!(
        hook_committed(&config).await.unwrap_or(0),
        0,
        "walle skipped entries"
    );
}

/// E8's resume guard, NATS: the stream's offset marker holds offset 1000 from an earlier
/// system DB and walle starts on a fresh SQLite file. The pipeline refuses with
/// `SinkAheadOfLog`, no data message reaches the stream, and walle's committed offset stays at
/// the log start (nothing skipped).
#[cfg(feature = "nats")]
#[tokio::test]
#[ignore = "needs Docker"]
async fn exactly_once_nats_refuses_a_sink_offset_ahead_of_a_fresh_log() {
    use walle_sink_nats::testing::{StreamOpts, connect, create_stream, read_all};
    use walle_testkit::nats::NatsContainer;
    const STREAM: &str = "cdc";

    init_tracing();
    let (_pg, src) = source_db(ITEMS_DDL).await;
    let nats = NatsContainer::start().await;
    create_stream(
        connect(&nats.url()).await.jetstream(),
        STREAM,
        &["cdc.>", "walle.offsets.hook.>"],
        StreamOpts {
            duplicate_window: Duration::from_secs(600),
            allow_atomic: true,
            ..StreamOpts::default()
        },
    )
    .await;
    let file = SqliteFile::new();
    let sink = format!(
        r#"{{ kind: nats, delivery: exactly_once, config: {{ servers: "{}", subject: "cdc.{{table}}" }} }}"#,
        nats.url()
    );
    let yaml = one_partition(&sqlite_yaml(&file.url(), &src, &sink, "", ""));
    let config = Config::parse_with_env(&yaml, |_| None).expect("valid config");
    seed_sink_offset("nats", &config).await;
    exec(
        &src,
        "insert into items select g, 0 from generate_series(1, 5) g",
    )
    .await;

    assert_refused(run_until_it_stops(config.clone()).await);
    let data: Vec<_> = read_all(connect(&nats.url()).await.jetstream(), STREAM)
        .await
        .into_iter()
        .filter(|m| m.subject.starts_with("cdc."))
        .collect();
    assert!(
        data.is_empty(),
        "{} data messages reached the stream",
        data.len()
    );
    assert_eq!(
        hook_committed(&config).await.unwrap_or(0),
        0,
        "walle skipped entries"
    );
}
