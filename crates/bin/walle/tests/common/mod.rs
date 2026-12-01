//! Helpers shared by the Docker test binaries: the webhook receiver (payload v1 decoding), the
//! spawned `walle` binary ([`Proc`]), and small assertions on delivered changes.
//!
//! Each test binary uses a different subset.
#![allow(dead_code)]

use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde::Deserialize;
use sqlx::{AssertSqlSafe, Connection, PgConnection};
use tokio::task::JoinHandle;
use walle_core::{Change, Op, Row, Value};
use wiremock::{Request, Respond, ResponseTemplate};

/// Upper bound for any single wait in these tests.
pub const WAIT: Duration = Duration::from_secs(30);
/// How long a SIGTERM may take to stop a process ([`Proc::terminate`]). A stop hands its leases
/// back at once (well under a second); one that waits out the coordinator's drain (up to
/// `shutdown_timeout`) is a regression this bound catches.
pub const STOP_BOUND: Duration = Duration::from_secs(5);

#[derive(Deserialize)]
pub struct Body {
    pub version: u32,
    pub changes: Vec<Element>,
}

/// A JSON object whose entries keep their wire order (a `serde_json::Map` may sort them).
pub struct Ordered(pub Vec<(String, Value)>);

impl<'de> Deserialize<'de> for Ordered {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct Visitor;
        impl<'de> serde::de::Visitor<'de> for Visitor {
            type Value = Ordered;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("an object of tagged values")
            }
            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                mut map: A,
            ) -> Result<Ordered, A::Error> {
                let mut entries = Vec::new();
                while let Some(entry) = map.next_entry::<String, Value>()? {
                    entries.push(entry);
                }
                Ok(Ordered(entries))
            }
        }
        d.deserialize_map(Visitor)
    }
}

impl Ordered {
    pub fn row(&self) -> Row {
        Row(self.0.iter().map(|(_, v)| v.clone()).collect())
    }

    pub fn names(&self) -> Vec<String> {
        self.0.iter().map(|(n, _)| n.clone()).collect()
    }
}

/// One payload v1 element. Deliberately strict: an unknown field fails the decode.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Element {
    pub idempotency_key: String,
    pub source_id: walle_core::SourceId,
    pub namespace: String,
    pub table: String,
    pub op: Op,
    pub schema_version: u32,
    pub key: Ordered,
    pub before: Option<Ordered>,
    pub after: Option<Ordered>,
    pub changed: Option<Vec<String>>,
    pub position: walle_core::Position,
    pub txn: Option<walle_core::Txn>,
    pub origin: walle_core::Origin,
    pub message: Option<walle_core::LogicalMessage>,
}

/// A decoded webhook element: the change with positional rows (values in column order), and the
/// column names the body gave its `after` row (its `key` row for a delete).
pub struct Decoded {
    pub change: Change,
    pub names: Vec<String>,
}

/// Decodes a payload v1 element; its `idempotency_key` must match the key computed from the
/// change, and `changed` must name columns of the row.
pub fn decode_element(element: Element) -> Result<Decoded, String> {
    let names = element
        .after
        .as_ref()
        .or(element.before.as_ref())
        .map_or_else(|| element.key.names(), Ordered::names);
    let changed_cols = element
        .changed
        .as_ref()
        .map(|changed| {
            changed
                .iter()
                .map(|n| {
                    names
                        .iter()
                        .position(|x| x == n)
                        .and_then(|i| u16::try_from(i).ok())
                        .ok_or_else(|| format!("changed column {n} not in {names:?}"))
                })
                .collect::<Result<Vec<u16>, String>>()
        })
        .transpose()?;
    let change = Change {
        source_id: element.source_id,
        namespace: element.namespace,
        table: element.table,
        op: element.op,
        key: element.key.row(),
        before: element.before.as_ref().map(Ordered::row),
        after: element.after.as_ref().map(Ordered::row),
        changed_cols,
        schema_version: element.schema_version,
        position: element.position,
        txn: element.txn,
        origin: element.origin,
        message: element.message,
        schema: None,
        trace: None,
        route: None,
    };
    let expected: String = change
        .idempotency_key()
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect();
    if element.idempotency_key != expected {
        return Err(format!(
            "idempotency_key {} != {expected}",
            element.idempotency_key
        ));
    }
    Ok(Decoded { change, names })
}

/// What the receiver has seen, in arrival order.
#[derive(Default)]
pub struct Received {
    /// Changes of accepted batches.
    pub changes: Mutex<Vec<Change>>,
    /// Changes of every decodable batch, accepted or rejected by the [`Verdict`].
    pub attempted: Mutex<Vec<Change>>,
    /// The column names of the first delivery of each change, by idempotency key.
    pub names: Mutex<HashMap<[u8; 16], Vec<String>>>,
    /// Requests answered with 503 because of the simulated outage.
    pub rejected: AtomicUsize,
    /// When the first request arrived (the outage window starts there).
    pub first_request: Mutex<Option<Instant>>,
}

impl Received {
    pub fn snapshot(&self) -> Vec<Change> {
        self.changes.lock().unwrap().clone()
    }

    /// The column names the body gave `change`'s row.
    pub fn names_of(&self, change: &Change) -> Vec<String> {
        self.names
            .lock()
            .unwrap()
            .get(&change.idempotency_key())
            .cloned()
            .expect("change was delivered")
    }

    pub fn attempted(&self) -> Vec<Change> {
        self.attempted.lock().unwrap().clone()
    }
}

/// How the receiver answers a decoded batch: `None` accepts it, `Some(status)` rejects the whole
/// batch with that status.
pub type Verdict = Arc<dyn Fn(&[Change]) -> Option<u16> + Send + Sync>;

/// A verdict rejecting, with `status`, every batch holding a change of int key `key` while
/// `failing` is set.
pub fn reject_key(key: i64, status: u16, failing: &Arc<AtomicBool>) -> Verdict {
    let failing = Arc::clone(failing);
    Arc::new(move |changes| {
        (failing.load(Ordering::SeqCst) && changes.iter().any(|c| int_key(c) == key))
            .then_some(status)
    })
}

/// Records every accepted batch; during the outage window answers 503 without recording, and
/// rejects the batches its verdict refuses (recording them as attempted only).
pub struct Recorder {
    pub received: Arc<Received>,
    pub outage: Option<Duration>,
    pub verdict: Option<Verdict>,
    /// Hold every accepted answer this long (after recording the request).
    pub delay: Option<Duration>,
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
        let decoded: Result<Vec<Decoded>, String> = serde_json::from_slice::<Body>(&request.body)
            .map_err(|e| e.to_string())
            .and_then(|body| {
                if body.version != 1 {
                    return Err(format!("payload version {}", body.version));
                }
                body.changes.into_iter().map(decode_element).collect()
            });
        match decoded {
            Ok(decoded) => {
                let mut names = self.received.names.lock().unwrap();
                for d in &decoded {
                    names
                        .entry(d.change.idempotency_key())
                        .or_insert_with(|| d.names.clone());
                }
                drop(names);
                let changes: Vec<Change> = decoded.into_iter().map(|d| d.change).collect();
                self.received
                    .attempted
                    .lock()
                    .unwrap()
                    .extend(changes.iter().cloned());
                if let Some(status) = self.verdict.as_ref().and_then(|v| v(&changes)) {
                    return ResponseTemplate::new(status);
                }
                self.received.changes.lock().unwrap().extend(changes);
                match self.delay {
                    Some(delay) => ResponseTemplate::new(200).set_delay(delay),
                    None => ResponseTemplate::new(200),
                }
            }
            // A 4xx is fatal to the sink: the worker parks the change as dead, so the test never
            // sees it and fails waiting for it.
            Err(e) => ResponseTemplate::new(400).set_body_string(format!("undecodable body: {e}")),
        }
    }
}

/// Logs from `run` when `WALLE_LOG` is set (tracing EnvFilter syntax), e.g. `WALLE_LOG=debug`.
pub fn init_tracing() {
    if let Ok(filter) = std::env::var("WALLE_LOG") {
        let _ = tracing_subscriber::fmt()
            .with_env_filter(tracing_subscriber::EnvFilter::new(filter))
            .with_test_writer()
            .try_init();
    }
}

pub async fn exec(url: &str, sql: &str) {
    let mut conn = PgConnection::connect(url).await.expect("connect");
    sqlx::raw_sql(AssertSqlSafe(sql.to_owned()))
        .execute(&mut conn)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
}

/// Writers on table `items`, each updating its own keys round after round until stopped.
pub struct Writers {
    stop: Arc<AtomicBool>,
    tasks: Vec<JoinHandle<BTreeSet<(i64, i64)>>>,
}

impl Writers {
    /// Inserts keys 1..=100 (version 0) into `items` of `src` and starts four writers, each
    /// updating its 25 keys to the next version every `pause`.
    pub async fn start(src: &str, pause: Duration) -> Writers {
        Writers::start_with(src, 4, 25, pause).await
    }

    /// Inserts keys `1..=writers * keys` (version 0) into `items` of `src` and starts `writers`
    /// writers, each updating its own `keys` keys to the next version every `pause` (one
    /// statement, so one transaction, per round).
    pub async fn start_with(src: &str, writers: i64, keys: i64, pause: Duration) -> Writers {
        exec(
            src,
            &format!(
                "insert into items select g, 0 from generate_series(1, {}) g",
                writers * keys
            ),
        )
        .await;
        let stop = Arc::new(AtomicBool::new(false));
        let tasks = (0..writers)
            .map(|w: i64| {
                let (src, stop) = (src.to_owned(), Arc::clone(&stop));
                tokio::spawn(async move {
                    let (lo, hi) = (w * keys + 1, w * keys + keys);
                    let mut written: BTreeSet<(i64, i64)> = (lo..=hi).map(|id| (id, 0)).collect();
                    let mut conn = PgConnection::connect(&src).await.expect("connect src");
                    let mut round = 0;
                    while !stop.load(Ordering::SeqCst) {
                        round += 1;
                        sqlx::query("update items set v = $1 where id between $2 and $3")
                            .bind(round)
                            .bind(lo)
                            .bind(hi)
                            .execute(&mut conn)
                            .await
                            .expect("update");
                        written.extend((lo..=hi).map(|id| (id, round)));
                        tokio::time::sleep(pause).await;
                    }
                    written
                })
            })
            .collect();
        Writers { stop, tasks }
    }

    /// Stops the writers; every `(key, version)` they wrote.
    pub async fn stop(self) -> BTreeSet<(i64, i64)> {
        self.stop.store(true, Ordering::SeqCst);
        let mut all = BTreeSet::new();
        for task in self.tasks {
            all.extend(task.await.expect("writer"));
        }
        all
    }
}

/// First delivery of each change (by idempotency key), in arrival order.
pub fn distinct(changes: &[Change]) -> Vec<&Change> {
    let mut seen = HashSet::new();
    changes
        .iter()
        .filter(|c| seen.insert(c.idempotency_key()))
        .collect()
}

/// Per group key, positions strictly increase in arrival order once duplicates are dropped.
pub fn assert_per_key_order(changes: &[Change]) {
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
pub fn int_key(change: &Change) -> i64 {
    match change.key.0.as_slice() {
        [Value::Int(id)] => *id,
        other => panic!("unexpected key {other:?}"),
    }
}

pub fn ids_seen(changes: &[Change]) -> HashSet<i64> {
    changes.iter().map(int_key).collect()
}

/// Every change in the log, partition by partition, in offset order.
pub async fn read_log(sys: &mut PgConnection) -> Vec<Change> {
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

/// A spawned `walle` process; killed on drop so a failing test leaves nothing behind, and its
/// output (kept in a file) is printed when the test fails.
pub struct Proc {
    pub child: std::process::Child,
    /// The admin listener's bound address, read from the process's log once known.
    pub admin: Option<String>,
    pub config_path: std::path::PathBuf,
    pub log_path: std::path::PathBuf,
}

impl Proc {
    /// Spawn the binary on `yaml` plus an admin listener on loopback port 0 and
    /// `shutdown_timeout`, logging JSON so the bound address can be read back.
    pub fn spawn(yaml: &str, shutdown_timeout: &str) -> Proc {
        Proc::spawn_with_args(yaml, shutdown_timeout, &[])
    }

    /// [`Proc::spawn`] with extra command-line arguments (e.g. `--roles=reader,worker`).
    pub fn spawn_with_args(yaml: &str, shutdown_timeout: &str, args: &[&str]) -> Proc {
        // Unique per spawn: parallel tests may read the clock within its resolution.
        static SPAWNED: AtomicUsize = AtomicUsize::new(0);
        let n = SPAWNED.fetch_add(1, Ordering::Relaxed);
        let base = std::env::temp_dir().join(format!("walle-e2e-{}-{n}", std::process::id()));
        let config_path = base.with_extension("yaml");
        let log_path = base.with_extension("log");
        std::fs::write(
            &config_path,
            format!(
                "{yaml}\nadmin: {{ listen: \"127.0.0.1:0\" }}\nshutdown_timeout: {shutdown_timeout}\n"
            ),
        )
        .expect("write config");
        let log = std::fs::File::create(&log_path).expect("create log file");
        let child = std::process::Command::new(env!("CARGO_BIN_EXE_walle"))
            .arg("--config")
            .arg(&config_path)
            .args(["--log-format", "json"])
            .args(args)
            .stdout(log.try_clone().expect("clone log file"))
            .stderr(log)
            .spawn()
            .expect("spawn walle");
        Proc {
            child,
            admin: None,
            config_path,
            log_path,
        }
    }

    pub fn signal(&self, name: &str) {
        let status = std::process::Command::new("kill")
            .args([format!("-{name}"), self.child.id().to_string()])
            .status()
            .expect("run kill");
        assert!(status.success(), "kill -{name} failed");
    }

    /// The address from this process's "admin listener up" log line, once it is written.
    pub fn admin_from_log(&self) -> Option<String> {
        let log = std::fs::read_to_string(&self.log_path).ok()?;
        log.lines()
            .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
            .find(|entry| entry["fields"]["message"] == "admin listener up")
            .and_then(|entry| entry["fields"]["addr"].as_str().map(str::to_owned))
    }

    /// `/readyz` status and body, or `None` when the address is not known yet or the
    /// connection fails.
    pub async fn readyz_report(&self) -> Option<(u16, serde_json::Value)> {
        let admin = self.admin.as_ref()?;
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(2))
            .no_proxy()
            .build()
            .expect("client");
        let response = client
            .get(format!("http://{admin}/readyz"))
            .send()
            .await
            .ok()?;
        let status = response.status().as_u16();
        let body = response.json().await.unwrap_or(serde_json::Value::Null);
        Some((status, body))
    }

    /// `/readyz` status, or `None` when the connection fails.
    pub async fn readyz(&self) -> Option<u16> {
        self.readyz_report().await.map(|(status, _)| status)
    }

    /// Wait for this process's `/readyz` to answer 200 with a report naming `reader:<source>`.
    pub async fn wait_ready(&mut self, source: &str) {
        let reader = format!("reader:{source}");
        let deadline = Instant::now() + WAIT;
        loop {
            assert!(
                self.child.try_wait().expect("try_wait").is_none(),
                "walle exited before it was ready"
            );
            if self.admin.is_none() {
                self.admin = self.admin_from_log();
            }
            if let Some((200, report)) = self.readyz_report().await {
                let names: Vec<&str> = report["components"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(|c| c["name"].as_str())
                    .collect();
                assert!(
                    names.contains(&reader.as_str()),
                    "a ready /readyz without {reader}: {report}"
                );
                return;
            }
            assert!(Instant::now() < deadline, "walle never became ready");
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    /// The exit code, once the process has exited within `within`.
    /// Sends SIGTERM and checks the process exits with 0 within [`STOP_BOUND`]; returns how long
    /// it took.
    pub async fn terminate(&mut self) -> Duration {
        let start = Instant::now();
        self.signal("TERM");
        assert_eq!(self.exit_code(STOP_BOUND).await, Some(0));
        start.elapsed()
    }

    pub async fn exit_code(&mut self, within: Duration) -> Option<i32> {
        let deadline = Instant::now() + within;
        loop {
            if let Some(status) = self.child.try_wait().expect("try_wait") {
                return status.code();
            }
            assert!(
                Instant::now() < deadline,
                "walle still running after {within:?}"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
}

impl Drop for Proc {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        if std::thread::panicking() {
            let log = std::fs::read_to_string(&self.log_path).unwrap_or_default();
            eprintln!(
                "---- walle output ({}) ----\n{log}",
                self.log_path.display()
            );
        }
        let _ = std::fs::remove_file(&self.config_path);
        let _ = std::fs::remove_file(&self.log_path);
    }
}

/// Wait until the receiver holds `n` accepted or attempted changes.
pub async fn wait_received(received: &Received, n: usize, attempted: bool) {
    let deadline = Instant::now() + WAIT;
    loop {
        let seen = if attempted {
            received.attempted().len()
        } else {
            received.snapshot().len()
        };
        if seen >= n {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "receiver saw {seen} of {n} changes"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

impl Proc {
    /// The process's log text.
    pub fn output(&self) -> String {
        std::fs::read_to_string(&self.log_path).unwrap_or_default()
    }

    /// Whether the process is still running.
    pub fn running(&mut self) -> bool {
        self.child.try_wait().expect("try_wait").is_none()
    }
}

/// What `/readyz` says about a reader component.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReaderRole {
    pub ready: bool,
    /// `leader` or `standby` (distributed mode); `None` in single mode.
    pub role: Option<String>,
}

impl ReaderRole {
    /// It holds the lease and streams.
    pub fn leads(&self) -> bool {
        self.ready && self.role.as_deref() == Some("leader")
    }
}

impl Proc {
    /// The `reader:<source>` component of this process's `/readyz`, or `None` when the admin
    /// listener is not known yet or does not answer.
    pub async fn reader_role(&mut self, source: &str) -> Option<ReaderRole> {
        if self.admin.is_none() {
            self.admin = self.admin_from_log();
        }
        let (_, report) = self.readyz_report().await?;
        let name = format!("reader:{source}");
        let component = report["components"]
            .as_array()?
            .iter()
            .find(|c| c["name"] == name.as_str())?
            .clone();
        Some(ReaderRole {
            ready: component["ready"].as_bool().unwrap_or(false),
            role: component["role_state"].as_str().map(str::to_owned),
        })
    }

    /// Waits up to `within` for `probe` to hold for this process's `reader:<source>`; the time
    /// it took.
    pub async fn wait_role(
        &mut self,
        source: &str,
        within: Duration,
        probe: impl Fn(&ReaderRole) -> bool,
    ) -> Duration {
        let started = Instant::now();
        loop {
            assert!(self.running(), "walle exited: {}", self.output());
            if let Some(role) = self.reader_role(source).await
                && probe(&role)
            {
                return started.elapsed();
            }
            assert!(
                started.elapsed() < within,
                "reader:{source} not as expected within {within:?}: {:?}",
                self.reader_role(source).await
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
}

/// Every change in the log with its partition and offset, partition by partition, in offset
/// order.
pub async fn read_log_entries(sys: &mut PgConnection) -> Vec<(u32, u64, Change)> {
    let rows: Vec<(i32, i64, Vec<u8>)> = sqlx::query_as(
        "select partition, start_offset, payload from walle.log_batches \
         order by partition, start_offset",
    )
    .fetch_all(sys)
    .await
    .expect("read log");
    rows.into_iter()
        .flat_map(|(p, start, payload)| {
            let changes: Vec<Change> = serde_json::from_slice(&payload).expect("decode batch");
            let (p, start) = (u32::try_from(p).unwrap(), u64::try_from(start).unwrap());
            changes
                .into_iter()
                .zip(start..)
                .map(move |(c, o)| (p, o, c))
        })
        .collect()
}

/// `(key, version)` of every change of the `items(id, v)` table with an `after` row, in the order
/// given: the key is `id`, the version `v`.
pub fn item_versions(changes: &[Change]) -> Vec<(i64, i64)> {
    changes
        .iter()
        .filter_map(|c| match c.after.as_ref()?.0.as_slice() {
            [Value::Int(id), Value::Int(v)] => Some((*id, *v)),
            _ => None,
        })
        .collect()
}

/// Per key, in delivery order, the versions delivered.
fn by_key(deliveries: &[(i64, i64)]) -> std::collections::BTreeMap<i64, Vec<i64>> {
    let mut keys: std::collections::BTreeMap<i64, Vec<i64>> = std::collections::BTreeMap::new();
    for (key, version) in deliveries {
        keys.entry(*key).or_default().push(*version);
    }
    keys
}

/// Checks the per-key order of `at_least_once` deliveries (decision D10): per key, the
/// deliveries split into runs of consecutive versions; the first run starts at `first`, each
/// later run starts at or below the highest version delivered before it (a replay from the
/// committed offset) and steps by exactly 1 inside the run; the last delivered version is the
/// key's entry in `last`, and `last` names exactly the delivered keys.
///
/// `deliveries` are `(key, version)` in arrival order.
///
/// # Errors
/// What is wrong, naming the key.
pub fn check_at_least_once_order(
    deliveries: &[(i64, i64)],
    first: i64,
    last: &std::collections::BTreeMap<i64, i64>,
) -> Result<(), String> {
    let keys = by_key(deliveries);
    if let Some(key) = last.keys().find(|k| !keys.contains_key(k)) {
        return Err(format!("key {key}: nothing delivered"));
    }
    for (key, versions) in &keys {
        let Some(expected_last) = last.get(key) else {
            return Err(format!("key {key}: delivered, but not expected"));
        };
        let mut previous: Option<i64> = None;
        let mut highest = first - 1;
        for (i, version) in versions.iter().copied().enumerate() {
            match previous {
                None if version != first => {
                    return Err(format!(
                        "key {key}: starts at version {version}, not {first}: {versions:?}"
                    ));
                }
                Some(p) if version != p + 1 && (version > highest || version < first) => {
                    return Err(format!(
                        "key {key}: delivery {i} is version {version} after {p} (highest so far \
                         {highest}): neither the next version nor a replay: {versions:?}"
                    ));
                }
                _ => {}
            }
            previous = Some(version);
            highest = highest.max(version);
        }
        if previous != Some(*expected_last) {
            return Err(format!(
                "key {key}: last delivery is {previous:?}, expected {expected_last}: {versions:?}"
            ));
        }
    }
    Ok(())
}

/// Checks `exactly_once` deliveries: per key, exactly the versions `first..=last[key]`, each
/// once, in order, and `last` names exactly the delivered keys.
///
/// # Errors
/// What is wrong, naming the key.
pub fn check_exactly_once_order(
    deliveries: &[(i64, i64)],
    first: i64,
    last: &std::collections::BTreeMap<i64, i64>,
) -> Result<(), String> {
    let keys = by_key(deliveries);
    if let Some(key) = last.keys().find(|k| !keys.contains_key(k)) {
        return Err(format!("key {key}: nothing delivered"));
    }
    for (key, versions) in &keys {
        let Some(expected_last) = last.get(key) else {
            return Err(format!("key {key}: delivered, but not expected"));
        };
        let expected: Vec<i64> = (first..=*expected_last).collect();
        if *versions != expected {
            return Err(format!(
                "key {key}: delivered {versions:?}, expected {first}..={expected_last}"
            ));
        }
    }
    Ok(())
}

#[cfg(test)]
mod order_checks {
    use std::collections::BTreeMap;

    use super::{check_at_least_once_order, check_exactly_once_order};

    fn al(versions: &[i64]) -> Result<(), String> {
        let deliveries: Vec<(i64, i64)> = versions.iter().map(|v| (7, *v)).collect();
        let last = BTreeMap::from([(7, *versions.last().unwrap())]);
        check_at_least_once_order(&deliveries, 0, &last)
    }

    #[test]
    fn at_least_once_accepts_the_exact_sequence() {
        assert_eq!(al(&[0, 1, 2, 3]), Ok(()));
    }

    #[test]
    fn at_least_once_accepts_replays_from_the_committed_offset() {
        assert_eq!(al(&[0, 1, 2, 3, 2, 3, 4, 5]), Ok(()));
        assert_eq!(al(&[0, 1, 2, 0, 1, 2, 3]), Ok(()));
        assert_eq!(
            al(&[0, 1, 2, 3, 3, 4]),
            Ok(()),
            "a repeat is a one-step replay"
        );
        assert_eq!(al(&[0, 1, 1, 1, 2]), Ok(()));
        assert_eq!(al(&[0, 1, 2, 1, 2, 1, 2, 3]), Ok(()), "replayed twice");
    }

    #[test]
    fn at_least_once_rejects_a_jump_ahead() {
        assert!(al(&[0, 1, 3, 4]).is_err());
        assert!(
            al(&[0, 1, 2, 1, 3]).is_err(),
            "a replay that skips a version"
        );
        assert!(
            al(&[1, 2, 3]).is_err(),
            "the first run must start at the first version"
        );
    }

    #[test]
    fn at_least_once_rejects_a_step_back_inside_a_run_beyond_what_was_seen() {
        assert!(al(&[0, 1, 2, 5, 6]).is_err());
        assert!(al(&[0, 1, 2, 4, 3, 4]).is_err());
    }

    #[test]
    fn at_least_once_rejects_a_run_below_the_first_version() {
        assert!(al(&[0, 1, 2, -1, 0, 1, 2]).is_err());
    }

    #[test]
    fn at_least_once_requires_the_last_version_last() {
        let last = BTreeMap::from([(7, 4)]);
        let deliveries = [(7, 0), (7, 1), (7, 2), (7, 3)];
        assert!(
            check_at_least_once_order(&deliveries, 0, &last).is_err(),
            "lost the tail"
        );
        let deliveries = [(7, 0), (7, 1), (7, 2), (7, 3), (7, 4), (7, 3)];
        assert!(
            check_at_least_once_order(&deliveries, 0, &last).is_err(),
            "ended on a replay short of the last version"
        );
    }

    #[test]
    fn at_least_once_checks_each_key_and_the_key_set() {
        let last = BTreeMap::from([(1, 2), (2, 1)]);
        let interleaved = [(1, 0), (2, 0), (1, 1), (2, 1), (1, 2)];
        assert_eq!(check_at_least_once_order(&interleaved, 0, &last), Ok(()));
        let missing = [(1, 0), (1, 1), (1, 2)];
        assert!(
            check_at_least_once_order(&missing, 0, &last).is_err(),
            "key 2 lost"
        );
        let extra = [(1, 0), (1, 1), (1, 2), (2, 0), (2, 1), (3, 0)];
        assert!(
            check_at_least_once_order(&extra, 0, &last).is_err(),
            "key 3 unexpected"
        );
    }

    fn eo(deliveries: &[(i64, i64)]) -> Result<(), String> {
        let last = BTreeMap::from([(1, 2), (2, 1)]);
        check_exactly_once_order(deliveries, 0, &last)
    }

    #[test]
    fn exactly_once_wants_the_exact_sequence_once() {
        assert_eq!(eo(&[(1, 0), (2, 0), (1, 1), (2, 1), (1, 2)]), Ok(()));
        assert!(
            eo(&[(1, 0), (1, 1), (1, 1), (1, 2), (2, 0), (2, 1)]).is_err(),
            "duplicate"
        );
        assert!(eo(&[(1, 0), (1, 2), (2, 0), (2, 1)]).is_err(), "gap");
        assert!(eo(&[(1, 0), (1, 1), (2, 0), (2, 1)]).is_err(), "short");
        assert!(
            eo(&[(1, 1), (1, 0), (1, 2), (2, 0), (2, 1)]).is_err(),
            "reordered"
        );
        assert!(eo(&[(1, 0), (1, 1), (1, 2)]).is_err(), "key lost");
    }
}
