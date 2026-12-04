//! The binary upgrade across migration 0017 (plan 12c, decision N15): the real pre-namespace
//! binary streams two sources, is stopped mid-stream, this build's `walle migrate` applies 0017,
//! and this build continues on the same config while the writers keep going.
//!
//! Local only, no CI job (N15). Build the old binary once (it stays cached under
//! `target/old-bin/`), then run the test with its path:
//!
//! ```text
//! just old-bin 22a8d1d
//! WALLE_OLD_BIN=$(just old-bin 22a8d1d) WALLE_TEST_PG=17 \
//!     cargo test -p walle --test upgrade_e2e -- --ignored --nocapture
//! ```
//!
//! Without `WALLE_OLD_BIN` the test prints a skip and passes, so it is harmless in `just it`.
//! It needs Docker (two Postgres containers from `WALLE_TEST_PG` and a Kafka broker) and the
//! `kafka` feature (on by default) in both binaries.
#![cfg_attr(not(feature = "kafka"), allow(dead_code, unused_imports))]

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use sqlx::{Connection, PgConnection};
use walle_core::{Change, partition_for};
use wiremock::{Request, Respond, ResponseTemplate};

mod common;
use common::*;

/// `log.partitions`.
const PARTITIONS: u32 = 4;
const DDL: &str = "create table items(id int primary key, v int not null); \
                   create publication up_pub for table items;";
/// Writers per source, and keys per writer: keys `1..=100` in each source.
const WRITERS: i64 = 4;
const KEYS_PER_WRITER: i64 = 25;
/// Each writer's pause between its rounds (one update of its 25 keys).
const PAUSE: Duration = Duration::from_millis(200);
/// How long each binary streams the live writes. The old binary pauses both pipelines halfway,
/// so the shared range holds a backlog of each source when it stops.
const RUN: Duration = Duration::from_secs(20);
/// The key of `pa` the receiver refuses (503) twice before accepting it.
const FAILING_KEY: i64 = 7;
const FAILURES: usize = 2;
/// The Kafka topic `cdc.{table}` renders to.
const TOPIC: &str = "cdc.items";
/// Upper bound for the drain after the writers stop, and for the shared range's trim.
const DRAIN: Duration = Duration::from_secs(180);

/// One change `pa`'s receiver accepted: the change, its log offset, and which binary sent it.
#[derive(Clone)]
struct Delivery {
    change: Change,
    offset: u64,
    new_binary: bool,
}

/// `pa`'s webhook receiver: refuses the first [`FAILURES`] batches holding [`FAILING_KEY`], records
/// every other batch.
struct Receiver {
    deliveries: Arc<Mutex<Vec<Delivery>>>,
    refused: Arc<AtomicUsize>,
    /// Set once the new binary starts.
    new_binary: Arc<std::sync::atomic::AtomicBool>,
}

impl Respond for Receiver {
    fn respond(&self, request: &Request) -> ResponseTemplate {
        let body: Body = match serde_json::from_slice(&request.body) {
            Ok(body) => body,
            Err(e) => return ResponseTemplate::new(400).set_body_string(e.to_string()),
        };
        let new_binary = self.new_binary.load(Ordering::SeqCst);
        let mut batch = Vec::new();
        for element in body.changes {
            let Some(offset) = element.offset else {
                return ResponseTemplate::new(400).set_body_string("no offset");
            };
            match decode_element(element) {
                Ok(d) => batch.push(Delivery {
                    change: d.change,
                    offset,
                    new_binary,
                }),
                Err(e) => return ResponseTemplate::new(400).set_body_string(e),
            }
        }
        if batch.iter().any(|d| int_key(&d.change) == FAILING_KEY)
            && self
                .refused
                .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| {
                    (n < FAILURES).then_some(n + 1)
                })
                .is_ok()
        {
            return ResponseTemplate::new(503);
        }
        self.deliveries.lock().unwrap().extend(batch);
        ResponseTemplate::new(200)
    }
}

/// A free loopback port for the API listener (both binaries use the same config).
fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .and_then(|l| l.local_addr())
        .expect("bind a free port")
        .port()
}

/// `POST {api}/pipelines/{pipeline}/{action}` (`pause` or `resume`), then wait until the
/// pipeline's state is `state`.
async fn control(api: &str, pipeline: &str, action: &str, state: &str) {
    let client = reqwest::Client::builder()
        .no_proxy()
        .build()
        .expect("client");
    let body = if action == "pause" {
        r#"{"reason":"upgrade e2e"}"#
    } else {
        "{}"
    };
    let response = client
        .post(format!("{api}/pipelines/{pipeline}/{action}"))
        .header("content-type", "application/json")
        .body(body)
        .send()
        .await
        .expect("control request");
    assert!(
        response.status().is_success(),
        "{action} {pipeline}: {}",
        response.status()
    );
    let deadline = Instant::now() + WAIT;
    loop {
        let body: serde_json::Value = client
            .get(format!("{api}/pipelines/{pipeline}"))
            .send()
            .await
            .expect("pipeline request")
            .json()
            .await
            .expect("pipeline body");
        if body["state"] == state {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "{pipeline} not {state} after {action}: {body}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// Wait until a replication slot of the source DB at `src` is streaming.
async fn wait_for_active_slot(src: &str, proc: &mut Proc) {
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
        assert!(proc.running(), "walle exited: {}", proc.output());
        assert!(Instant::now() < deadline, "no active replication slot");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// `next_offset` of every shared partition (`0..PARTITIONS`) in `walle.log_heads`.
async fn shared_heads(sys: &mut PgConnection) -> BTreeMap<u32, u64> {
    let rows: Vec<(i32, i64)> = sqlx::query_as(
        "select partition, next_offset from walle.log_heads where partition < $1 \
         order by partition",
    )
    .bind(i32::try_from(PARTITIONS).unwrap())
    .fetch_all(sys)
    .await
    .expect("log_heads");
    to_map(rows)
}

/// `walle.log_legacy`: the frozen end `E_i` of each shared partition.
async fn legacy_ends(sys: &mut PgConnection) -> BTreeMap<u32, u64> {
    let rows: Vec<(i32, i64)> =
        sqlx::query_as("select partition, end_offset from walle.log_legacy order by partition")
            .fetch_all(sys)
            .await
            .expect("log_legacy");
    to_map(rows)
}

fn to_map(rows: Vec<(i32, i64)>) -> BTreeMap<u32, u64> {
    rows.into_iter()
        .map(|(p, o)| (u32::try_from(p).unwrap(), u64::try_from(o).unwrap()))
        .collect()
}

/// The last version written of each key.
fn last_versions(written: &BTreeSet<(i64, i64)>) -> BTreeMap<i64, i64> {
    let mut last = BTreeMap::new();
    for (key, version) in written {
        last.insert(*key, *version);
    }
    last
}

/// Per key, offsets strictly increase over the first delivery of each change (arrival order),
/// and each change was delivered at one offset only (never appended twice). Returns how many
/// changes sat in the shared range (offset below `E_i`) and how many in the namespace.
fn check_offsets(
    pipeline: &str,
    deliveries: &[(Change, u64)],
    ends: &BTreeMap<u32, u64>,
) -> (usize, usize) {
    let mut at: HashMap<[u8; 16], u64> = HashMap::new();
    let mut last: HashMap<i64, u64> = HashMap::new();
    let (mut shared, mut namespaced) = (0, 0);
    for (change, offset) in deliveries {
        let key = int_key(change);
        if let Some(first) = at.insert(change.idempotency_key(), *offset) {
            assert_eq!(
                first, *offset,
                "{pipeline}: key {key}'s change {:?} delivered at offsets {first} and {offset}: \
                 appended twice",
                change.position
            );
            continue;
        }
        if let Some(previous) = last.insert(key, *offset) {
            assert!(
                *offset > previous,
                "{pipeline}: key {key}: offset {offset} delivered after {previous}"
            );
        }
        let end = ends[&partition_for(&change.group_key(), PARTITIONS)];
        if *offset < end {
            shared += 1;
        } else {
            namespaced += 1;
        }
    }
    (shared, namespaced)
}

#[cfg(feature = "kafka")]
#[tokio::test]
#[ignore = "needs Docker and WALLE_OLD_BIN"]
async fn upgrade_from_shared_log_loses_and_reorders_nothing() {
    use walle_sink_kafka::testing::{create_topic, read_topic};
    use walle_testkit::kafka::KafkaContainer;
    use walle_testkit::pg::PgContainer;
    use wiremock::matchers::method;
    use wiremock::{Mock, MockServer};

    let Some(old_bin) = std::env::var_os("WALLE_OLD_BIN") else {
        println!(
            "skipped: set WALLE_OLD_BIN to a walle built before migration 0017 \
             (WALLE_OLD_BIN=$(just old-bin 22a8d1d))"
        );
        return;
    };
    let old_bin = std::path::PathBuf::from(old_bin);
    let new_bin = std::path::Path::new(env!("CARGO_BIN_EXE_walle"));
    let started = Instant::now();
    let version = |bin: &std::path::Path| {
        let out = std::process::Command::new(bin)
            .arg("--version")
            .output()
            .expect("run --version");
        String::from_utf8_lossy(&out.stdout).trim().to_owned()
    };
    println!(
        "old binary: {} ({}); new binary: {}; Postgres {}",
        old_bin.display(),
        version(&old_bin),
        version(new_bin),
        std::env::var("WALLE_TEST_PG").unwrap_or_else(|_| "17".into())
    );

    // Two source containers (the system DB beside source a), a Kafka broker, pa's receiver.
    let (pg_a, pg_b) = tokio::join!(PgContainer::start(), PgContainer::start());
    pg_a.create_db("srca").await;
    pg_a.create_db("sys").await;
    pg_b.create_db("srcb").await;
    let (src_a, src_b, sys) = (pg_a.url("srca"), pg_b.url("srcb"), pg_a.url("sys"));
    exec(&src_a, DDL).await;
    exec(&src_b, DDL).await;
    let kafka = KafkaContainer::start().await;
    create_topic(&kafka.bootstrap(), TOPIC, 8).await;
    let deliveries = Arc::new(Mutex::new(Vec::<Delivery>::new()));
    let refused = Arc::new(AtomicUsize::new(0));
    let new_binary = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(Receiver {
            deliveries: Arc::clone(&deliveries),
            refused: Arc::clone(&refused),
            new_binary: Arc::clone(&new_binary),
        })
        .mount(&server)
        .await;

    // Only keys valid at 22a8d1d (the config schema is unchanged by plan 12c).
    let api_port = free_port();
    let yaml = format!(
        r#"
system_db: "{sys}"
log: {{ partitions: {PARTITIONS}, retention: {{ interval: 200ms }} }}
api: {{ listen: "127.0.0.1:{api_port}" }}
sources:
  - {{ id: a, kind: postgres, connection: "{src_a}", publication: up_pub }}
  - {{ id: b, kind: postgres, connection: "{src_b}", publication: up_pub }}
pipelines:
  - id: pa
    source: a
    sink: {{ kind: webhook, delivery: at_least_once, config: {{ url: "{hook}/hook" }} }}
    on_failure: {{ retry: {{ initial: 100ms, max: 500ms }} }}
  - id: pb
    source: b
    sink: {{ kind: kafka, delivery: exactly_once, config: {{ brokers: "{brokers}", topic: "cdc.{{table}}" }} }}
"#,
        hook = server.uri(),
        brokers = kafka.bootstrap(),
    );
    let api = format!("http://127.0.0.1:{api_port}/api/v1");

    // The old binary, all roles, then live writes on both sources.
    let setup = started.elapsed();
    let mut old = Proc::spawn_bin(&old_bin, &yaml, "10s", &["--roles=all"], &[]);
    old.wait_ready("a").await;
    wait_for_active_slot(&src_a, &mut old).await;
    wait_for_active_slot(&src_b, &mut old).await;
    let writers_a = Writers::start_with(&src_a, WRITERS, KEYS_PER_WRITER, PAUSE).await;
    let writers_b = Writers::start_with(&src_b, WRITERS, KEYS_PER_WRITER, PAUSE).await;
    tokio::time::sleep(RUN / 2).await;
    // Both pipelines pause (a row, so it holds across the upgrade): the old binary keeps
    // appending, and the shared range holds a backlog of each source when it stops.
    for pipeline in ["pa", "pb"] {
        control(&api, pipeline, "pause", "paused").await;
    }
    let by_old = deliveries.lock().unwrap().len();
    let pb_by_old = read_topic(
        &kafka.bootstrap(),
        TOPIC,
        usize::MAX,
        Duration::from_secs(3),
    )
    .await
    .len();
    tokio::time::sleep(RUN / 2).await;
    assert!(old.running(), "the old binary exited: {}", old.output());
    assert!(by_old > 0, "the old binary delivered nothing to pa");
    assert!(pb_by_old > 0, "the old binary delivered nothing to pb");
    assert_eq!(
        deliveries.lock().unwrap().len(),
        by_old,
        "pa delivered while paused"
    );

    // Stop it mid-stream (the writers keep going), then migrate with the new binary.
    let stop = Instant::now();
    old.signal("TERM");
    assert_eq!(
        old.exit_code(Duration::from_secs(30)).await,
        Some(0),
        "the old binary's exit: {}",
        old.output()
    );
    let stopped_in = stop.elapsed();
    let mut sys_conn = PgConnection::connect(&sys).await.expect("connect sys");
    let old_heads = shared_heads(&mut sys_conn).await;
    assert_eq!(old_heads.len(), PARTITIONS as usize, "the old log's heads");
    assert!(
        old_heads.values().sum::<u64>() > 0,
        "the old binary appended nothing"
    );
    let migrate = Instant::now();
    let out = std::process::Command::new(new_bin)
        .arg("--config")
        .arg(&old.config_path)
        .arg("migrate")
        .output()
        .expect("run walle migrate");
    let migrate_output = format!(
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(out.status.success(), "walle migrate: {migrate_output}");
    assert!(
        migrate_output.contains("0017"),
        "walle migrate applied 0017: {migrate_output}"
    );
    let migrated_in = migrate.elapsed();
    let ends = legacy_ends(&mut sys_conn).await;
    assert_eq!(
        ends, old_heads,
        "walle.log_legacy holds the old binary's last heads"
    );
    drop(old);

    // The new binary on the same config; `verify` proves the start applies nothing.
    let gap = stop.elapsed();
    new_binary.store(true, Ordering::SeqCst);
    let mut new = Proc::spawn_bin(
        new_bin,
        &yaml,
        "10s",
        &["--roles=all"],
        &[("WALLE_SYSTEM_DB_MIGRATIONS", "verify")],
    );
    new.wait_ready("a").await;
    wait_for_active_slot(&src_a, &mut new).await;
    wait_for_active_slot(&src_b, &mut new).await;
    let ready_in = stop.elapsed() - gap;
    for pipeline in ["pa", "pb"] {
        control(&api, pipeline, "resume", "running").await;
    }
    tokio::time::sleep(RUN).await;
    let written_a = writers_a.stop().await;
    let written_b = writers_b.stop().await;
    let (last_a, last_b) = (last_versions(&written_a), last_versions(&written_b));
    println!(
        "written: a {} changes, b {} changes; before the pause pa received {by_old}, pb \
         {pb_by_old}",
        written_a.len(),
        written_b.len()
    );

    // Drain: every version of every key reaches its pipeline.
    let drain = Instant::now();
    let deadline = drain + DRAIN;
    loop {
        let seen: BTreeSet<(i64, i64)> = {
            let d = deliveries.lock().unwrap();
            let changes: Vec<Change> = d.iter().map(|d| d.change.clone()).collect();
            item_versions(&changes).into_iter().collect()
        };
        if seen.is_superset(&written_a) {
            break;
        }
        assert!(new.running(), "the new binary exited: {}", new.output());
        assert!(
            Instant::now() < deadline,
            "pa: {} of {} versions after {DRAIN:?}",
            seen.intersection(&written_a).count(),
            written_a.len()
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    let records = loop {
        let records = read_topic(
            &kafka.bootstrap(),
            TOPIC,
            written_b.len(),
            Duration::from_secs(10),
        )
        .await;
        if records.len() >= written_b.len() {
            break records;
        }
        assert!(new.running(), "the new binary exited: {}", new.output());
        assert!(
            Instant::now() < deadline,
            "pb: {} of {} records in {TOPIC} after {DRAIN:?}",
            records.len(),
            written_b.len()
        );
    };
    let drained_in = drain.elapsed();
    // A moment for a late duplicate to arrive, then everything Kafka holds.
    tokio::time::sleep(Duration::from_secs(2)).await;
    let all = read_topic(
        &kafka.bootstrap(),
        TOPIC,
        usize::MAX,
        Duration::from_secs(5),
    )
    .await;
    let records = if all.len() >= records.len() {
        all
    } else {
        records
    };

    // pa (at_least_once): every version, per-key order with replays (D10), offsets.
    let pa = deliveries.lock().unwrap().clone();
    assert!(
        pa.iter().all(|d| d.change.source_id.0.as_str() == "a"),
        "pa received a change of another source"
    );
    assert_eq!(
        refused.load(Ordering::SeqCst),
        FAILURES,
        "key {FAILING_KEY} refused twice"
    );
    let pa_changes: Vec<Change> = pa.iter().map(|d| d.change.clone()).collect();
    let pa_versions: BTreeSet<(i64, i64)> = item_versions(&pa_changes).into_iter().collect();
    assert_eq!(pa_versions, written_a, "pa: exactly the versions written");
    check_at_least_once_order(&item_versions(&pa_changes), 0, &last_a)
        .unwrap_or_else(|e| panic!("pa: {e}"));
    let pa_offsets: Vec<(Change, u64)> = pa.iter().map(|d| (d.change.clone(), d.offset)).collect();
    let (pa_shared, pa_namespaced) = check_offsets("pa", &pa_offsets, &ends);
    let pa_new = pa.iter().filter(|d| d.new_binary).count();
    let pa_new_shared = pa
        .iter()
        .filter(|d| {
            d.new_binary && d.offset < ends[&partition_for(&d.change.group_key(), PARTITIONS)]
        })
        .count();
    assert!(
        pa_new_shared > 0,
        "pa: the new binary delivered none of the shared range's backlog"
    );

    // pb (exactly_once): every version once, in order, offsets.
    let pb: Vec<(Change, u64)> = records
        .iter()
        .map(|r| {
            let element: Element =
                serde_json::from_value(r.value.clone()).expect("a payload v1 change");
            let offset = element.offset.expect("a fenced record carries its offset");
            (decode_element(element).expect("decode").change, offset)
        })
        .collect();
    assert!(
        pb.iter().all(|(c, _)| c.source_id.0.as_str() == "b"),
        "pb received a change of another source"
    );
    let pb_changes: Vec<Change> = pb.iter().map(|(c, _)| c.clone()).collect();
    assert_eq!(pb.len(), written_b.len(), "pb: each version once");
    check_exactly_once_order(&item_versions(&pb_changes), 0, &last_b)
        .unwrap_or_else(|e| panic!("pb: {e}"));
    let (pb_shared, pb_namespaced) = check_offsets("pb", &pb, &ends);
    assert!(
        pb_shared > pb_by_old,
        "pb: the new binary delivered none of the shared range's backlog ({pb_shared} shared, \
         {pb_by_old} delivered before the pause)"
    );

    for (pipeline, shared, namespaced) in [
        ("pa", pa_shared, pa_namespaced),
        ("pb", pb_shared, pb_namespaced),
    ] {
        assert!(
            shared > 0 && namespaced > 0,
            "{pipeline}: changes from both sides of the switch ({shared} shared, {namespaced} \
             in the namespace)"
        );
    }

    // Retention trims the shared range to empty once both pipelines are past every E_i.
    let trim = Instant::now();
    loop {
        let batches: i64 =
            sqlx::query_scalar("select count(*) from walle.log_batches where partition < $1")
                .bind(i32::try_from(PARTITIONS).unwrap())
                .fetch_one(&mut sys_conn)
                .await
                .expect("count shared batches");
        let starts: Vec<(i32, i64)> = sqlx::query_as(
            "select partition, start_offset from walle.log_starts where partition < $1 \
             order by partition",
        )
        .bind(i32::try_from(PARTITIONS).unwrap())
        .fetch_all(&mut sys_conn)
        .await
        .expect("shared starts");
        if batches == 0 && to_map(starts.clone()) == ends {
            break;
        }
        assert!(
            Instant::now() < trim + DRAIN,
            "the shared range is not trimmed to empty: {batches} batches, starts {starts:?}, \
             ends {ends:?}"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    let trimmed_in = trim.elapsed();
    assert_eq!(
        shared_heads(&mut sys_conn).await,
        ends,
        "nothing appended to the shared range after 0017"
    );
    // Every consumer row the old binary wrote records its pipeline's source (decision N9), the
    // single-mode exactly_once pipeline `pb` included: none is left holding every namespace.
    let rows: Vec<(String, i32, Option<String>)> = sqlx::query_as(
        "select grp, partition, namespace from walle.consumer_offsets order by grp, partition",
    )
    .fetch_all(&mut sys_conn)
    .await
    .expect("consumer rows");
    assert!(
        rows.iter().any(|(grp, _, _)| grp == "pb"),
        "pb has consumer rows: {rows:?}"
    );
    for (grp, partition, namespace) in &rows {
        let source = match grp.as_str() {
            "pa" => "a",
            "pb" => "b",
            other => panic!("an unexpected consumer group {other:?}: {rows:?}"),
        };
        assert_eq!(
            namespace.as_deref(),
            Some(source),
            "{grp} partition {partition} records its source: {rows:?}"
        );
    }
    let stop_new = Instant::now();
    new.signal("TERM");
    assert_eq!(new.exit_code(Duration::from_secs(30)).await, Some(0));

    println!(
        "upgrade e2e: setup {setup:.1?}; old binary stopped in {stopped_in:.1?}; migrate \
         {migrated_in:.1?}; new binary ready {ready_in:.1?} after it; drain {drained_in:.1?}; \
         shared range trimmed {trimmed_in:.1?} later; new binary stopped in {:.1?}; total \
         {:.1?}",
        stop_new.elapsed(),
        started.elapsed()
    );
    println!(
        "E_i {ends:?}; pa: {} deliveries ({} distinct, {pa_new} by the new binary, {pa_new_shared} of them \
         from the shared range), {pa_shared} \
         from the shared range, {pa_namespaced} from namespace a; pb: {} records, {pb_shared} \
         from the shared range, {pb_namespaced} from namespace b",
        pa.len(),
        distinct(&pa_changes).len(),
        pb.len()
    );
}
