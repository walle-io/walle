//! Backfills part 2 (plan 4b) end to end through `walle::run`: follow-up chunks for keys whose
//! stream changes lacked unchanged TOAST columns, tables without a primary key, an idle source
//! cluster, chunks sized by bytes, and a source catalog that stays as it was.
//!
//! Each test has its own containers and runs in single mode. They are heavy (a Postgres or two,
//! hundreds of MiB of rows), so at most `WALLE_TEST_HEAVY` (default 2) run at once.

use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use sqlx::{AssertSqlSafe, Connection, PgConnection};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use walle::backfill::{BackfillAction, run_backfill};
use walle::cli::Role;
use walle::config::Config;
use walle::run::{RunError, RunHooks, run_with_hooks};
use walle_core::backfill::{Backfill, BackfillState, BackfillStore, KeySource};
use walle_core::health::Readiness;
use walle_core::{Change, Op, Value};
use walle_log_sql::PgBackfills;
use walle_telemetry::Telemetry;
use walle_telemetry::testing::{MetricsCapture, Snapshot};
use walle_testkit::pg::PgContainer;
use wiremock::matchers::method;
use wiremock::{Mock, MockServer};

mod common;
use common::order::{OrderCheck, assert_backfill_order};
use common::*;

const MIB: u64 = 1024 * 1024;

/// Where a [`Bed`]'s system DB lives.
#[derive(Clone, Copy, PartialEq, Eq)]
enum SystemDb {
    /// A second database of the source's container.
    Shared,
    /// A container of its own, so walle's log writes put no WAL on the source cluster.
    Separate,
}

/// A source DB, a system DB, a webhook receiver and a config wiring them (source `e2e`,
/// publication `e2e_pub`, pipeline `hook`).
struct Bed {
    _source: PgContainer,
    _system: Option<PgContainer>,
    src: String,
    sys: String,
    config: Config,
    /// The config text `config` was parsed from, for a spawned binary.
    yaml: String,
    received: Arc<Received>,
    _server: MockServer,
}

impl Bed {
    /// `ddl` runs in the source DB and must create publication `e2e_pub`; `source_extra` is
    /// added to the source's flow mapping.
    async fn new(ddl: &str, source_extra: &str, system: SystemDb) -> Bed {
        let (source, own) = match system {
            SystemDb::Shared => (PgContainer::start().await, None),
            SystemDb::Separate => {
                let (a, b) = tokio::join!(PgContainer::start(), PgContainer::start());
                (a, Some(b))
            }
        };
        source.create_db("src").await;
        let sys_pg = own.as_ref().unwrap_or(&source);
        sys_pg.create_db("sys").await;
        let (src, sys) = (source.url("src"), sys_pg.url("sys"));
        exec(&src, ddl).await;

        let server = MockServer::builder()
            .disable_request_recording()
            .start()
            .await;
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
  - {{ id: e2e, kind: postgres, connection: "{src}", publication: e2e_pub{source_extra} }}
pipelines:
  - id: hook
    source: e2e
    sink: {{ kind: webhook, config: {{ url: "{url}/hook" }} }}
"#,
            source_extra = if source_extra.is_empty() {
                String::new()
            } else {
                format!(", {source_extra}")
            },
            url = server.uri(),
        );
        let config = Config::parse_with_env(&yaml, |_| None).expect("valid config");
        Bed {
            _source: source,
            _system: own,
            src,
            sys,
            config,
            yaml,
            received,
            _server: server,
        }
    }

    /// `run` with `roles`, recording metrics into a fresh capture; returns once the slot streams.
    async fn start(&self, roles: &[Role]) -> (Running, MetricsCapture) {
        let capture = MetricsCapture::new();
        let running = Running::start(
            self.config.clone(),
            capture.telemetry(),
            roles.iter().copied().collect(),
        );
        let deadline = Instant::now() + WAIT;
        while scalar(
            &self.src,
            "select count(*) from pg_replication_slots where database = current_database() \
             and active",
        )
        .await
            == 0
        {
            assert!(!running.task.is_finished(), "run exited before streaming");
            assert!(Instant::now() < deadline, "no active replication slot");
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        (running, capture)
    }

    async fn backfills(&self) -> PgBackfills {
        PgBackfills::connect(&self.sys)
            .await
            .expect("connect backfill store")
    }

    /// `walle backfill start --source e2e --table public.<table> [--key ..]`; returns the id.
    async fn start_backfill(&self, table: &str, key: Option<&[&str]>) -> String {
        let store = self.backfills().await;
        let mut out = Vec::new();
        run_backfill(
            &store,
            &walle::backfill::source_infos(&self.config),
            BackfillAction::Start {
                source: "e2e".into(),
                table: vec![format!("public.{table}")],
                filter: None,
                pipeline: vec![],
                key: key.map(|k| k.iter().map(|c| (*c).to_owned()).collect()),
                parallelism: None,
            },
            &mut out,
        )
        .await
        .expect("walle backfill start");
        let out = String::from_utf8(out).expect("utf-8 output");
        out.split('\t').next().expect("an id").to_owned()
    }

    /// Poll until the source's rows of `table` (`select id, version`) and the last delivered
    /// versions (column `version_col`) agree for every key; the source is read once, so writers
    /// must have stopped.
    async fn wait_converged(
        &self,
        running: &mut Running,
        table: &str,
        version_col: usize,
    ) -> HashMap<i64, i64> {
        let source = versions(&self.src, table).await;
        let received = Arc::clone(&self.received);
        poll_for(
            running,
            &format!("delivered {table} equals the source"),
            Duration::from_secs(180),
            async || {
                let delivered = last_versions(&received.snapshot(), table, version_col);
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

/// An in-process `run`.
struct Running {
    task: JoinHandle<Result<(), RunError>>,
    shutdown: CancellationToken,
}

impl Running {
    fn start(config: Config, telemetry: Telemetry, roles: BTreeSet<Role>) -> Running {
        init_tracing();
        let shutdown = CancellationToken::new();
        let token = shutdown.clone();
        let task = tokio::spawn(async move {
            let readiness = Readiness::new();
            let result = run_with_hooks(
                config,
                roles,
                None,
                token,
                &telemetry,
                &readiness,
                RunHooks::default(),
            )
            .await;
            telemetry.shutdown().await;
            result
        });
        Running { task, shutdown }
    }

    async fn stop(self) {
        self.shutdown.cancel();
        tokio::time::timeout(Duration::from_secs(60), self.task)
            .await
            .expect("run stops after shutdown")
            .expect("run task")
            .expect("run returns Ok after shutdown");
    }
}

/// Poll `probe` until it returns `Some`, failing on the deadline or if `run` exits.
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
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// Poll until backfill `id` is Completed (failing if it fails or is cancelled).
async fn wait_completed(
    running: &mut Running,
    store: &PgBackfills,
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

async fn scalar(url: &str, sql: &str) -> i64 {
    let mut conn = PgConnection::connect(url).await.expect("connect");
    sqlx::query_scalar(AssertSqlSafe(sql.to_owned()))
        .fetch_one(&mut conn)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
}

/// The source's rows of `table`, `id → version`.
async fn versions(src: &str, table: &str) -> HashMap<i64, i64> {
    let mut conn = PgConnection::connect(src).await.expect("connect src");
    let rows: Vec<(i32, i32)> =
        sqlx::query_as(AssertSqlSafe(format!("select id, version from {table}")))
            .fetch_all(&mut conn)
            .await
            .expect("read versions");
    rows.into_iter()
        .map(|(id, v)| (i64::from(id), i64::from(v)))
        .collect()
}

/// The last delivered `version` (column `col`) of every key of `table`, after dropping
/// duplicates; `None` for a delete.
fn last_versions(changes: &[Change], table: &str, col: usize) -> HashMap<i64, Option<i64>> {
    distinct(changes)
        .into_iter()
        .filter(|c| c.table == table)
        .map(|c| {
            let version = c.after.as_ref().map(|row| match row.0.get(col) {
                Some(Value::Int(v)) => *v,
                other => panic!("unexpected version {other:?}"),
            });
            (int_key(c), version)
        })
        .collect()
}

/// Writers each running single-row transactions `version = version + 1` on random `id`s of
/// `1..=keys` of `table` until stopped. They never touch any other column, so on a table with a
/// TOASTed column every update is a partial one (the TOAST value is unchanged).
struct Writers {
    stop: Arc<AtomicBool>,
    tasks: Vec<JoinHandle<u64>>,
}

impl Writers {
    fn spawn(src: &str, table: &str, writers: u64, keys: i64) -> Writers {
        let stop = Arc::new(AtomicBool::new(false));
        let tasks = (0..writers)
            .map(|n| {
                let (src, stop) = (src.to_owned(), Arc::clone(&stop));
                let sql = format!("update {table} set version = version + 1 where id = $1");
                tokio::spawn(async move {
                    let mut conn = PgConnection::connect(&src).await.expect("connect writer");
                    // xorshift64*, seeded per writer: random enough, no dependency.
                    let mut state = 0x9E37_79B9_7F4A_7C15_u64 ^ (n + 1).wrapping_mul(0xA24B_AED4);
                    let mut updates = 0;
                    while !stop.load(Ordering::SeqCst) {
                        state ^= state >> 12;
                        state ^= state << 25;
                        state ^= state >> 27;
                        let r = state.wrapping_mul(0x2545_F491_4F6C_DD1D);
                        let key = i64::try_from(r % u64::try_from(keys).unwrap()).unwrap() + 1;
                        sqlx::query(AssertSqlSafe(sql.clone()))
                            .bind(i32::try_from(key).unwrap())
                            .execute(&mut conn)
                            .await
                            .expect("writer update");
                        updates += 1;
                    }
                    updates
                })
            })
            .collect();
        Writers { stop, tasks }
    }

    /// Stop every writer; the number of committed updates.
    async fn stop(self) -> u64 {
        self.stop.store(true, Ordering::SeqCst);
        let mut total = 0;
        for task in self.tasks {
            total += task.await.expect("writer task");
        }
        total
    }
}

/// `walle.backfill.followups` for `outcome`.
fn followups(metrics: &Snapshot, outcome: &str) -> f64 {
    metrics
        .counter("walle.backfill.followups", &[("outcome", outcome)])
        .unwrap_or(0.0)
}

/// Wait until the source cluster has no WAL the slot has not confirmed: on a cluster nothing
/// else writes to, it is idle from here on.
async fn wait_slot_caught_up(running: &mut Running, src: &str) {
    let written = scalar(src, "select (pg_current_wal_lsn() - '0/0')::int8").await;
    poll_for(
        running,
        "the slot confirmed every write",
        Duration::from_secs(120),
        async || {
            let confirmed = scalar(
                src,
                "select coalesce(max((confirmed_flush_lsn - '0/0')::int8), 0) \
                 from pg_replication_slots where database = current_database()",
            )
            .await;
            (confirmed >= written).then_some(())
        },
    )
    .await;
}

/// Bring the source cluster to the idle-cluster scenario: the slot has confirmed every write and
/// `pg_switch_wal()` has just completed, so the insert position is the new segment's start, past
/// its 40-byte page header, where no record ends.
///
/// The gap of exactly 40 bytes between the insert and flush positions is what proves the scenario
/// was reached: any other gap means some record was inserted after the switch. On the test's own
/// cluster that is the server's background WAL (autovacuum after heavy updates, a checkpoint, a
/// standby snapshot), which walle does not control, so the switch is retried: up to `ATTEMPTS`
/// times, waiting for the slot to catch up again before each. The check itself is never relaxed;
/// if no attempt sees the 40-byte gap, the test fails with every gap it saw.
async fn switch_wal_when_idle(running: &mut Running, src: &str) {
    const ATTEMPTS: usize = 30;
    let mut conn = PgConnection::connect(src).await.expect("connect");
    let mut gaps = Vec::with_capacity(ATTEMPTS);
    for _ in 0..ATTEMPTS {
        wait_slot_caught_up(running, src).await;
        sqlx::query("select pg_switch_wal()")
            .execute(&mut conn)
            .await
            .expect("switch wal");
        let gap: i64 = sqlx::query_scalar(
            "select (pg_current_wal_insert_lsn() - pg_current_wal_flush_lsn())::int8",
        )
        .fetch_one(&mut conn)
        .await
        .expect("insert and flush lsn");
        if gap == 40 {
            if !gaps.is_empty() {
                eprintln!(
                    "idle cluster: background WAL right after earlier switches, gaps {gaps:?}"
                );
            }
            return;
        }
        gaps.push(gap);
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    panic!(
        "insert lsn - flush lsn right after the switch was never 40 in {ATTEMPTS} attempts: \
         {gaps:?}"
    );
}

// ---------------------------------------------------------------------------------------------
// Unchanged TOAST columns and follow-up chunks
// ---------------------------------------------------------------------------------------------

/// `toasty(id, version, doc)`: `doc` is 20 KiB stored out of line (`STORAGE EXTERNAL`, so it is
/// TOASTed although it would compress), under the default replica identity. Row `id`'s `doc` is
/// `md5(id)` repeated 640 times and never changes.
fn toasty_ddl(rows: i64) -> String {
    format!(
        "create table toasty(id int primary key, version int not null, doc text not null); \
         alter table toasty alter column doc set storage external; \
         insert into toasty select g, 0, repeat(md5(g::text), 640) from generate_series(1, {rows}) g;"
    )
}

/// `toasty`'s `doc` per key: `(its first 32 characters, its length)`.
async fn toasty_docs(src: &str) -> HashMap<i64, (String, i64)> {
    let mut conn = PgConnection::connect(src).await.expect("connect src");
    let rows: Vec<(i32, String, i32)> =
        sqlx::query_as("select id, left(doc, 32), length(doc) from toasty")
            .fetch_all(&mut conn)
            .await
            .expect("read docs");
    rows.into_iter()
        .map(|(id, prefix, len)| (i64::from(id), (prefix, i64::from(len))))
        .collect()
}

/// The last `doc` value delivered per key of `toasty`: from `read` rows and from stream changes
/// that carry it (an insert, or an update that names it in `changed`). An update whose `changed`
/// leaves `doc` out had it unchanged and carries NULL for it, so it says nothing about `doc`.
fn delivered_docs(changes: &[Change]) -> HashMap<i64, String> {
    const DOC: usize = 2;
    let mut docs = HashMap::new();
    for change in distinct(changes) {
        if change.table != "toasty" {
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

/// Partial updates (the TOASTed `doc` unchanged) on random keys while a backfill runs: a key a
/// partial update evicts from a chunk is read again by a follow-up chunk, so every key's last
/// delivered `doc` equals the source's, except keys given up after three attempts (at most 1 %).
/// The backfill order guarantees hold, and every `read` row is a full image.
#[tokio::test]
#[ignore = "needs Docker"]
async fn e2e_toast_followup_delivers_unchanged_toast() {
    const ROWS: i64 = 20_000;
    let _heavy = heavy_slot();
    let ddl = format!(
        "{} create publication e2e_pub for table toasty;",
        toasty_ddl(ROWS)
    );
    let bed = Bed::new(&ddl, "backfill: { chunk_size: 500 }", SystemDb::Shared).await;
    let store = bed.backfills().await;
    let (mut running, capture) = bed.start(&[Role::Reader, Role::Worker]).await;

    let writers = Writers::spawn(&bed.src, "toasty", 4, ROWS);
    let started = Instant::now();
    let id = bed.start_backfill("toasty", None).await;
    let backfill = wait_completed(&mut running, &store, &id, Duration::from_secs(300)).await;
    let took = started.elapsed();
    let updates = writers.stop().await;
    let final_rows = bed.wait_converged(&mut running, "toasty", 1).await;
    let metrics = capture.collect().await;
    running.stop().await;

    let changes = bed.received.snapshot();
    assert_backfill_order(
        &changes,
        &OrderCheck {
            table: "toasty",
            key: &int_key,
            version_col: 1,
            full_image: &[2],
        },
        &final_rows,
    );

    let source = toasty_docs(&bed.src).await;
    let delivered = delivered_docs(&changes);
    let mut missing = Vec::new();
    let mut wrong = Vec::new();
    for (key, (prefix, len)) in &source {
        match delivered.get(key) {
            None => missing.push(*key),
            Some(doc) => {
                let expected = prefix.repeat(usize::try_from(*len).unwrap() / prefix.len());
                if *doc != expected {
                    wrong.push(*key);
                }
            }
        }
    }
    missing.sort_unstable();
    eprintln!(
        "toast follow-ups: {updates} partial updates, backfill in {took:?}, {} chunks, {} rows, \
         {} evicted, follow-ups queued {} emitted {} absent {} requeued {} gave_up {} \
         (store: gave_up {}); keys without the source's doc: {} {missing:?}",
        backfill.chunks,
        backfill.rows,
        backfill.evicted,
        followups(&metrics, "queued"),
        followups(&metrics, "emitted"),
        followups(&metrics, "absent"),
        followups(&metrics, "requeued"),
        followups(&metrics, "gave_up"),
        backfill.gave_up,
        missing.len(),
    );
    assert!(wrong.is_empty(), "keys delivered a wrong doc: {wrong:?}");
    assert!(
        missing.len() as u64 <= backfill.gave_up,
        "{} keys lack their doc but only {} were given up: {missing:?}",
        missing.len(),
        backfill.gave_up
    );
    assert!(
        missing.len() as u64 * 100 <= ROWS as u64,
        "more than 1 % of the keys lack their doc: {}",
        missing.len()
    );
    assert!(
        followups(&metrics, "emitted") > 0.0,
        "no follow-up chunk emitted a row ({updates} partial updates, {} evicted)",
        backfill.evicted
    );
}

// ---------------------------------------------------------------------------------------------
// Tables without a primary key
// ---------------------------------------------------------------------------------------------

/// A table without a primary key whose replica identity is a unique index: the backfill reads in
/// that index's key, concurrent writes keep the per-key order, and every row lands.
#[tokio::test]
#[ignore = "needs Docker"]
async fn e2e_backfill_without_pk_uses_replica_identity_index() {
    const ROWS: i64 = 20_000;
    let _heavy = heavy_slot();
    let ddl = format!(
        "create table nopk(id int not null, version int not null); \
         create unique index nopk_id on nopk(id); \
         alter table nopk replica identity using index nopk_id; \
         insert into nopk select g, 0 from generate_series(1, {ROWS}) g; \
         create publication e2e_pub for table nopk;"
    );
    let bed = Bed::new(&ddl, "backfill: { chunk_size: 500 }", SystemDb::Shared).await;
    let store = bed.backfills().await;
    let (mut running, capture) = bed.start(&[Role::Reader, Role::Worker]).await;

    let writers = Writers::spawn(&bed.src, "nopk", 4, ROWS);
    let id = bed.start_backfill("nopk", None).await;
    let backfill = wait_completed(&mut running, &store, &id, Duration::from_secs(180)).await;
    let updates = writers.stop().await;
    let final_rows = bed.wait_converged(&mut running, "nopk", 1).await;
    let metrics = capture.collect().await;
    running.stop().await;

    assert_eq!(backfill.key_source, Some(KeySource::ReplicaIdentity));
    assert_eq!(backfill.key_columns, Some(vec!["id".to_owned()]));
    assert_backfill_order(
        &bed.received.snapshot(),
        &OrderCheck {
            table: "nopk",
            key: &int_key,
            version_col: 1,
            full_image: &[0, 1],
        },
        &final_rows,
    );
    let evicted = metrics
        .counter("walle.backfill.evicted", &[])
        .unwrap_or(0.0);
    eprintln!(
        "no primary key: {updates} updates, {} chunks, {} rows, {evicted} evicted",
        backfill.chunks, backfill.rows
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

// ---------------------------------------------------------------------------------------------
// Idle source cluster
// ---------------------------------------------------------------------------------------------

/// On a source cluster nothing writes to (the system DB on its own container), a backfill
/// started right after `pg_switch_wal()` completes: its chunk's WAL position is the new
/// segment's start, where no record ends, and the background writer's standby snapshot (within
/// about 15 s) moves the slot past it. 90 s is a generous bound.
#[tokio::test]
#[ignore = "needs Docker"]
async fn e2e_idle_cluster_backfill_completes() {
    const ROWS: i64 = 100;
    let _heavy = heavy_slot();
    let bed = Bed::new(
        "create table idle(id int primary key, version int not null); \
         create publication e2e_pub for table idle;",
        "backfill: { chunk_size: 1000 }",
        SystemDb::Separate,
    )
    .await;
    let store = bed.backfills().await;
    let (mut running, _capture) = bed.start(&[Role::Reader, Role::Worker]).await;
    // Filled after the slot exists, so the fill is streamed and its commit confirmed.
    exec(
        &bed.src,
        &format!("insert into idle select g, 0 from generate_series(1, {ROWS}) g"),
    )
    .await;
    switch_wal_when_idle(&mut running, &bed.src).await;

    let started = Instant::now();
    let id = bed.start_backfill("idle", None).await;
    let backfill = wait_completed(&mut running, &store, &id, Duration::from_secs(90)).await;
    let took = started.elapsed();
    let received = Arc::clone(&bed.received);
    poll_for(&mut running, "every read row delivered", WAIT, async || {
        let reads = distinct(&received.snapshot())
            .iter()
            .filter(|c| c.op == Op::Read)
            .count();
        (reads == usize::try_from(ROWS).unwrap()).then_some(())
    })
    .await;
    running.stop().await;
    eprintln!("idle cluster after a WAL switch: backfill completed in {took:?}");
    assert_eq!(backfill.rows, u64::try_from(ROWS).unwrap());
}

// ---------------------------------------------------------------------------------------------
// Chunks sized by bytes
// ---------------------------------------------------------------------------------------------

/// A size as `vmmap` prints it (`1857K`, `60.2M`, `1.2G`), in bytes.
fn vmmap_size(text: &str) -> u64 {
    let text = text.trim();
    let (number, unit) = text.split_at(text.len() - 1);
    let scale = match unit {
        "K" => 1024.0,
        "M" => MIB as f64,
        "G" => (1024 * MIB) as f64,
        _ => panic!("a vmmap size: {text}"),
    };
    (number
        .parse::<f64>()
        .unwrap_or_else(|_| panic!("a vmmap size: {text}"))
        * scale) as u64
}

/// The memory of process `pid` now and at its peak so far, in bytes. On macOS that is the
/// physical footprint (`vmmap --summary`): `ps`'s RSS there also counts freed memory that the
/// allocator keeps mapped as reclaimable (measured: an RSS of about 260 MiB while the footprint
/// was 60 MiB, 184 MiB of it reclaimable `MALLOC_MEDIUM`). Elsewhere it is the resident set
/// size and its high-water mark (`/proc/<pid>/status`: `VmRSS`, `VmHWM`).
fn memory(pid: u32) -> (u64, u64) {
    if cfg!(target_os = "macos") {
        let out = std::process::Command::new("vmmap")
            .args(["--summary", &pid.to_string()])
            .output()
            .expect("run vmmap");
        let text = String::from_utf8_lossy(&out.stdout);
        let field = |name: &str| {
            text.lines()
                .find_map(|line| line.strip_prefix(name))
                .map(vmmap_size)
                .unwrap_or_else(|| panic!("no {name:?} in vmmap's output: {text}"))
        };
        (
            field("Physical footprint:"),
            field("Physical footprint (peak):"),
        )
    } else {
        let status =
            std::fs::read_to_string(format!("/proc/{pid}/status")).expect("read /proc status");
        let field = |name: &str| {
            status
                .lines()
                .find_map(|line| line.strip_prefix(name))
                .and_then(|v| v.trim().trim_end_matches("kB").trim().parse::<u64>().ok())
                .unwrap_or_else(|| panic!("no {name} in {status}"))
                * 1024
        };
        (field("VmRSS:"), field("VmHWM:"))
    }
}

/// The cumulative count of the Prometheus histogram bucket `le` of a metric whose name starts
/// with `prefix`, in a `/metrics` body.
fn prometheus_bucket(body: &str, prefix: &str, le: &str) -> u64 {
    body.lines()
        .filter(|line| line.starts_with(prefix) && line.contains("_bucket{"))
        .filter(|line| line.contains(&format!("le=\"{le}\"")))
        .map(|line| {
            line.rsplit(' ')
                .next()
                .and_then(|v| v.parse::<f64>().ok())
                .unwrap_or_else(|| panic!("a bucket count in {line}")) as u64
        })
        .sum()
}

/// 2,000 rows of 1 MiB with `chunk_bytes: 8MiB`. No chunk exceeds the first growth step
/// (4 × 8 MiB): the sizer aims every chunk at 8 MiB once it has measured rows, and a chunk stops
/// after the row that reaches 8 MiB, which bounds the first chunk too (100 rows before any row
/// was measured, 100 MiB here without the stop). The chunk bytes histogram shows none above
/// 16 MiB. The `walle` process's memory (see [`memory`]) grows by less than 256 MiB during the
/// backfill. It is a binary of its own (so other tests of this binary do not count) with the
/// reader role only (no worker holding delivered batches), so its memory is the reader's and the
/// backfill's.
#[tokio::test]
#[ignore = "needs Docker"]
async fn e2e_wide_rows_stay_within_chunk_bytes() {
    const ROWS: i64 = 2_000;
    let _heavy = heavy_slot();
    // `md5` is 32 characters; 32,768 of them make 1 MiB (compressible, so the table stays small
    // on disk, but each value is read as 1 MiB of text).
    let ddl = format!(
        "create table wide(id int primary key, version int not null, doc text not null); \
         insert into wide select g, 0, repeat(md5(g::text), 32768) from generate_series(1, {ROWS}) g; \
         create publication e2e_pub for table wide;"
    );
    let bed = Bed::new(&ddl, "backfill: { chunk_bytes: 8MiB }", SystemDb::Shared).await;
    let store = bed.backfills().await;
    let yaml = format!("{}\ntelemetry: {{ prometheus: true }}\n", bed.yaml);
    let mut walle = Proc::spawn_with_args(&yaml, "10s", &["--roles=reader"]);
    walle.wait_ready("e2e").await;
    let pid = walle.child.id();

    let (baseline, _) = memory(pid);
    let started = Instant::now();
    let id = bed.start_backfill("wide", None).await;
    let backfill = loop {
        assert!(walle.running(), "walle exited during the backfill");
        let b = store.get(&id).await.expect("get backfill").expect("exists");
        assert!(
            !matches!(b.state, BackfillState::Failed | BackfillState::Cancelled),
            "backfill ended {:?}: {:?}",
            b.state,
            b.error
        );
        if b.state == BackfillState::Completed {
            break b;
        }
        assert!(
            started.elapsed() < Duration::from_secs(300),
            "backfill not completed: {b:?}"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    };
    let took = started.elapsed();
    // The peak since the process started bounds the peak during the backfill.
    let (_, peak) = memory(pid);
    let admin = walle.admin.clone().expect("admin address");
    let body = reqwest::Client::builder()
        .no_proxy()
        .build()
        .expect("client")
        .get(format!("http://{admin}/metrics"))
        .send()
        .await
        .expect("scrape /metrics")
        .text()
        .await
        .expect("metrics body");
    walle.terminate().await;

    let name = "walle_backfill_chunk_bytes";
    let chunks = prometheus_bucket(&body, name, "+Inf");
    let at_most_16mib = prometheus_bucket(&body, name, "16777216");
    let at_most_256mib = prometheus_bucket(&body, name, "268435456");
    let growth = peak.saturating_sub(baseline);
    eprintln!(
        "wide rows: {} rows in {took:?}, {} durable chunks, {chunks} chunk reads, \
         {at_most_16mib} at most 16 MiB, {at_most_256mib} at most 256 MiB; walle memory {:.1} MiB \
         before, peak {:.1} MiB (growth {:.1} MiB)",
        backfill.rows,
        backfill.chunks,
        baseline as f64 / MIB as f64,
        peak as f64 / MIB as f64,
        growth as f64 / MIB as f64,
    );
    assert_eq!(backfill.rows, u64::try_from(ROWS).unwrap());
    assert!(chunks >= backfill.chunks, "{body}");
    assert_eq!(at_most_256mib, chunks, "a chunk read more than 256 MiB");
    assert_eq!(
        at_most_16mib,
        chunks,
        "{} chunks read more than 16 MiB (chunk_bytes 8 MiB)",
        chunks - at_most_16mib
    );
    assert!(
        growth < 256 * MIB,
        "walle's memory grew by {:.1} MiB during the backfill",
        growth as f64 / MIB as f64
    );
}

// ---------------------------------------------------------------------------------------------
// The source catalog stays as it was
// ---------------------------------------------------------------------------------------------

/// Every relation, function, sequence, event trigger, trigger, schema, publication, type,
/// replication slot, extension, row security policy, role and role setting of the source
/// cluster (relations and the like of the source database), outside temporary schemas, as
/// sorted lines.
async fn catalog(url: &str) -> Vec<String> {
    let mut conn = PgConnection::connect(url).await.expect("connect");
    sqlx::query_scalar(
        "select line from (
           select 'relation ' || n.nspname || '.' || c.relname || ' ' || c.relkind::text ||
                  ' replident ' || c.relreplident::text as line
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
           union all select 'publication table ' || pubname || ' ' || schemaname || '.' || tablename
             from pg_publication_tables
           union all select 'type ' || n.nspname || '.' || t.typname
             from pg_type t join pg_namespace n on n.oid = t.typnamespace
             where n.nspname !~ '^pg_(toast_)?temp_'
           union all select 'slot ' || slot_name || ' ' || coalesce(plugin, '-') || ' ' ||
                  slot_type || ' ' || coalesce(database, '-') || ' temporary ' || temporary::text
             from pg_replication_slots
           union all select 'extension ' || extname || ' ' || extversion from pg_extension
           union all select 'policy ' || polrelid::regclass::text || ' ' || polname from pg_policy
           union all select 'role ' || rolname || ' super ' || rolsuper::text || ' replication ' ||
                  rolreplication::text || ' login ' || rolcanlogin::text || ' bypassrls ' ||
                  rolbypassrls::text || ' createdb ' || rolcreatedb::text || ' createrole ' ||
                  rolcreaterole::text
             from pg_roles
           union all select 'role setting ' || setrole::text || ' ' || setdatabase::text || ' ' ||
                  array_to_string(setconfig, ',')
             from pg_db_role_setting
         ) catalog order by line",
    )
    .fetch_all(&mut conn)
    .await
    .expect("read catalog")
}

/// The 4a catalog check extended to part 2: before and after a declared-key backfill, a
/// follow-up-heavy backfill (partial updates on a TOASTed table) and a backfill on the idle
/// cluster, the source has the same relations, functions, triggers, schemas, publications,
/// types, replication slots, extensions, policies, roles and role settings. The snapshots are
/// taken while walle runs, so its own slot is in both.
#[tokio::test]
#[ignore = "needs Docker"]
async fn e2e_source_db_untouched_by_part2() {
    const ROWS: i64 = 5_000;
    let _heavy = heavy_slot();
    let ddl = format!(
        "create table coded(id int primary key, code int not null, version int not null); \
         create unique index coded_code on coded(code); \
         insert into coded select g, 100000 - g, 0 from generate_series(1, {ROWS}) g; \
         {} \
         create table idle(id int primary key, version int not null); \
         insert into idle select g, 0 from generate_series(1, 100) g; \
         create publication e2e_pub for table coded, toasty, idle;",
        toasty_ddl(ROWS)
    );
    let bed = Bed::new(&ddl, "backfill: { chunk_size: 500 }", SystemDb::Separate).await;
    let store = bed.backfills().await;
    let (mut running, capture) = bed.start(&[Role::Reader, Role::Worker]).await;
    let before = catalog(&bed.src).await;

    // A declared key.
    let declared = bed.start_backfill("coded", Some(&["code"])).await;
    let declared = wait_completed(&mut running, &store, &declared, Duration::from_secs(120)).await;
    assert_eq!(declared.key_source, Some(KeySource::Declared));
    assert_eq!(declared.key_columns, Some(vec!["code".to_owned()]));
    assert_eq!(declared.rows, u64::try_from(ROWS).unwrap());

    // Follow-ups: partial updates of a TOASTed table while it is copied.
    let writers = Writers::spawn(&bed.src, "toasty", 4, ROWS);
    let toasty = bed.start_backfill("toasty", None).await;
    wait_completed(&mut running, &store, &toasty, Duration::from_secs(180)).await;
    let updates = writers.stop().await;
    let metrics = capture.collect().await;
    let queued = followups(&metrics, "queued");
    eprintln!("untouched: {updates} partial updates, {queued} follow-ups queued");
    assert!(queued > 0.0, "no follow-up was queued ({updates} updates)");

    // The idle cluster, right after a WAL switch.
    switch_wal_when_idle(&mut running, &bed.src).await;
    let idle = bed.start_backfill("idle", None).await;
    wait_completed(&mut running, &store, &idle, Duration::from_secs(90)).await;

    let after = catalog(&bed.src).await;
    running.stop().await;
    let added: Vec<&String> = after.iter().filter(|l| !before.contains(l)).collect();
    let removed: Vec<&String> = before.iter().filter(|l| !after.contains(l)).collect();
    assert!(
        added.is_empty() && removed.is_empty(),
        "the source catalog changed: added {added:?}, removed {removed:?}"
    );
    assert!(
        before.iter().any(|l| l.starts_with("slot ")),
        "the catalog lists walle's slot: {before:?}"
    );
}
