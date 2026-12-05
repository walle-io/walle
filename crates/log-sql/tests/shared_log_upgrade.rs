//! Migration 0017 on a system DB written by walle before log namespaces (plan 12c, decisions N4,
//! N15). The fixture `tests/fixtures/shared-log-0016.sql.gz` is a `pg_dump` of schemas `walle`
//! and `etl` taken after running the pre-namespace binary (`scripts/shared-log-fixture.sh`, see
//! `tests/fixtures/README.md`). Each test restores it into a fresh database, records what the
//! old binary left, connects `PgLog` (which applies 0017) and checks that state survived.
//!
//! Run with `cargo test -p walle-log-sql --test shared_log_upgrade -- --ignored`
//! (`WALLE_TEST_PG` picks the server, default 17).

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};

use sqlx::PgPool;
use sqlx::postgres::PgPoolOptions;
use walle_core::backfill::{BackfillState, BackfillStore, KeySource};
use walle_core::log::{
    ConsumerGroup, ConsumerLease, LogError, LogNamespaces, LogStore, Offset, OffsetRange,
    WriterLease,
};
use walle_core::{Change, Origin, SourceId};
use walle_log_sql::{PgBackfills, PgLog};
use walle_testkit::change;
use walle_testkit::pg::PgContainer;

const FIXTURE: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/tests/fixtures/shared-log-0016.sql.gz"
);

/// Every consumer group the fixture holds, with the source its pipeline read. `pa_gone` is the
/// orphan: its pipeline was removed from the config after its first commits.
const GROUPS: [(&str, &str); 4] = [
    ("pa_alo", "a"),
    ("pa_paused", "a"),
    ("pa_gone", "a"),
    ("pb_old", "b"),
];

/// The tables whose rows 0017 must leave alone (it only adds columns to two of them).
const TABLES: [&str; 10] = [
    "log_batches",
    "consumer_offsets",
    "parked",
    "log_floors",
    "log_discards",
    "log_orphans",
    "backfills",
    "writer_positions",
    "writer_epochs",
    "leases",
];

static NEXT_DB: AtomicUsize = AtomicUsize::new(0);

fn source_of(group: &str) -> &'static str {
    GROUPS
        .iter()
        .find(|(g, _)| *g == group)
        .map(|(_, s)| *s)
        .unwrap_or_else(|| panic!("the fixture holds an unexpected group {group:?}"))
}

/// What the old binary left, read before 0017 runs.
#[derive(Debug)]
struct Before {
    partitions: u32,
    counts: BTreeMap<&'static str, i64>,
    /// `log_heads.next_offset` per partition: the shared range's ends.
    heads: BTreeMap<u32, u64>,
    /// Every retained entry, decoded from `log_batches` as 0016 wrote them.
    entries: BTreeMap<(u32, u64), Change>,
    /// `(grp, partition) -> (next_offset, epoch)`.
    committed: BTreeMap<(String, u32), (u64, u64)>,
    /// `(grp, partition) -> (floor_offset, reason)`.
    floors: BTreeMap<(String, u32), (u64, String)>,
    /// `(pipeline, partition, log_offset, status)` of every parked row.
    parked: Vec<(String, u32, u64, String)>,
}

struct Upgraded {
    _pg: PgContainer,
    admin: PgPool,
    before: Before,
    log: PgLog,
}

impl Upgraded {
    /// Restore the fixture into a fresh database of a fresh container, snapshot it, then connect
    /// `PgLog` (applying 0017).
    async fn start() -> Upgraded {
        assert!(
            Path::new(FIXTURE).is_file(),
            "missing fixture {FIXTURE}: run scripts/shared-log-fixture.sh"
        );
        let pg = PgContainer::start().await;
        let db = format!("upgrade_{}", NEXT_DB.fetch_add(1, Ordering::Relaxed));
        pg.create_db(&db).await;
        pg.restore_gzip(&db, Path::new(FIXTURE));
        let url = pg.url(&db);
        let admin = PgPoolOptions::new()
            .max_connections(2)
            .connect(&url)
            .await
            .expect("admin pool");
        let before = snapshot(&admin).await;
        let log = PgLog::connect(&url, before.partitions)
            .await
            .expect("connect PgLog to the fixture (applies 0017)");
        Upgraded {
            _pg: pg,
            admin,
            before,
            log,
        }
    }

    async fn view(&self, source: &str) -> std::sync::Arc<dyn LogStore> {
        self.log
            .open(&SourceId::from(source))
            .await
            .unwrap_or_else(|e| panic!("open {source}: {e}"))
    }

    fn shared_end(&self, partition: u32) -> u64 {
        self.before.heads[&partition]
    }
}

async fn counts(admin: &PgPool) -> BTreeMap<&'static str, i64> {
    let mut counts = BTreeMap::new();
    for table in TABLES {
        let n: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT count(*) FROM walle.{table}"
        )))
        .fetch_one(admin)
        .await
        .unwrap_or_else(|e| panic!("count walle.{table}: {e}"));
        counts.insert(table, n);
    }
    counts
}

async fn floors(admin: &PgPool) -> BTreeMap<(String, u32), (u64, String)> {
    let rows: Vec<(String, i32, i64, String)> =
        sqlx::query_as("SELECT grp, partition, floor_offset, reason FROM walle.log_floors")
            .fetch_all(admin)
            .await
            .expect("read log_floors");
    rows.into_iter()
        .map(|(g, p, o, r)| ((g, p as u32), (o as u64, r)))
        .collect()
}

async fn parked(admin: &PgPool) -> Vec<(String, u32, u64, String)> {
    let rows: Vec<(String, i32, i64, String)> = sqlx::query_as(
        "SELECT pipeline, partition, log_offset, status FROM walle.parked ORDER BY id",
    )
    .fetch_all(admin)
    .await
    .expect("read parked");
    rows.into_iter()
        .map(|(pl, p, o, s)| (pl, p as u32, o as u64, s))
        .collect()
}

async fn snapshot(admin: &PgPool) -> Before {
    let partitions: i32 = sqlx::query_scalar("SELECT partitions FROM walle.log_meta")
        .fetch_one(admin)
        .await
        .expect("read log_meta");
    let heads: Vec<(i32, i64)> =
        sqlx::query_as("SELECT partition, next_offset FROM walle.log_heads")
            .fetch_all(admin)
            .await
            .expect("read log_heads");
    let batches: Vec<(i32, i64, i64, Vec<u8>)> = sqlx::query_as(
        "SELECT partition, start_offset, end_offset, payload FROM walle.log_batches",
    )
    .fetch_all(admin)
    .await
    .expect("read log_batches");
    let mut entries = BTreeMap::new();
    for (partition, start, end, payload) in batches {
        let changes: Vec<Change> = serde_json::from_slice(&payload)
            .unwrap_or_else(|e| panic!("decode batch {partition}/{start}: {e}"));
        assert_eq!(
            changes.len() as i64,
            end - start,
            "batch {partition}/{start}"
        );
        for (k, change) in changes.into_iter().enumerate() {
            entries.insert((partition as u32, start as u64 + k as u64), change);
        }
    }
    let committed: Vec<(String, i32, i64, i64)> =
        sqlx::query_as("SELECT grp, partition, next_offset, epoch FROM walle.consumer_offsets")
            .fetch_all(admin)
            .await
            .expect("read consumer_offsets");
    Before {
        partitions: partitions as u32,
        counts: counts(admin).await,
        heads: heads
            .into_iter()
            .map(|(p, o)| (p as u32, o as u64))
            .collect(),
        entries,
        committed: committed
            .into_iter()
            .map(|(g, p, o, e)| ((g, p as u32), (o as u64, e as u64)))
            .collect(),
        floors: floors(admin).await,
        parked: parked(admin).await,
    }
}

/// Read `view`'s `partition` from `from` up to (not including) `to`.
async fn read_range(view: &dyn LogStore, partition: u32, from: u64, to: u64) -> Vec<(u64, Change)> {
    let mut got = Vec::new();
    let mut next = from;
    while next < to {
        let page = view
            .read(partition, Offset(next), 500)
            .await
            .unwrap_or_else(|e| panic!("read {partition} from {next}: {e}"));
        assert!(
            !page.is_empty(),
            "read {partition} from {next} below {to} is empty"
        );
        for entry in page {
            if entry.offset.0 >= to {
                return got;
            }
            assert_eq!(entry.offset.0, next, "contiguous offsets in {partition}");
            next += 1;
            got.push((entry.offset.0, entry.change));
        }
    }
    got
}

fn lease(member: &str, epoch: u64) -> ConsumerLease {
    ConsumerLease {
        member: member.into(),
        epoch,
    }
}

/// The fixture holds what the script promises, so the other tests check something.
fn assert_fixture_shape(before: &Before) {
    let groups: BTreeSet<&str> = before.committed.keys().map(|(g, _)| g.as_str()).collect();
    let expected: BTreeSet<&str> = GROUPS.iter().map(|(g, _)| *g).collect();
    assert_eq!(groups, expected, "consumer groups of the fixture");
    assert!(
        before.heads.values().all(|&h| h > 0),
        "every shared partition was appended to: {:?}",
        before.heads
    );
    assert!(
        !before.entries.is_empty(),
        "the shared range retains entries"
    );
    for source in ["a", "b"] {
        assert!(
            before
                .entries
                .values()
                .any(|c| c.source_id == SourceId::from(source)),
            "the shared range retains entries of {source}"
        );
    }
    assert!(
        before
            .parked
            .iter()
            .any(|(p, _, _, s)| p == "pa_alo" && s == "dead"),
        "pa_alo has a dead parked change: {:?}",
        before.parked
    );
    assert!(
        before.floors.keys().any(|(g, _)| g == "pb_old"),
        "pb_old has a discard: old floor: {:?}",
        before.floors
    );
    for table in ["log_discards", "log_orphans", "backfills", "writer_epochs"] {
        assert!(
            before.counts[table] > 0,
            "walle.{table} is empty in the fixture"
        );
    }
    assert!(
        before
            .entries
            .values()
            .any(|c| matches!(&c.origin, Origin::Backfill { .. })
                && c.source_id == SourceId::from("b")),
        "the shared range retains rows of b's backfill"
    );
    let paused_behind = before
        .committed
        .iter()
        .any(|((g, p), (o, _))| g == "pa_paused" && *o < before.heads[p]);
    assert!(paused_behind, "pa_paused holds a backlog");
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn fixture_migrates_and_keeps_every_table() {
    let up = Upgraded::start().await;
    assert_fixture_shape(&up.before);

    let discards: i64 =
        sqlx::query_scalar("SELECT count(*) FROM walle.log_discards WHERE pipeline = 'pb_old'")
            .fetch_one(&up.admin)
            .await
            .unwrap();
    assert!(discards > 0, "pb_old recorded a discard");
    let orphans: Vec<String> = sqlx::query_scalar("SELECT grp FROM walle.log_orphans")
        .fetch_all(&up.admin)
        .await
        .unwrap();
    assert!(orphans.contains(&"pa_gone".to_string()), "{orphans:?}");
    let backfills: Vec<(String, String)> =
        sqlx::query_as("SELECT source_id, state FROM walle.backfills")
            .fetch_all(&up.admin)
            .await
            .unwrap();
    assert!(
        backfills.iter().any(|(s, st)| s == "b" && st == "running"),
        "a backfill of b was stopped mid-way: {backfills:?}"
    );
    let writers: Vec<String> =
        sqlx::query_scalar("SELECT DISTINCT writer FROM walle.writer_positions")
            .fetch_all(&up.admin)
            .await
            .unwrap();
    for writer in ["reader:a", "reader:b"] {
        assert!(writers.iter().any(|w| w == writer), "{writers:?}");
    }
    assert!(
        writers.iter().any(|w| w.starts_with("backfill:")),
        "the stopped backfill's dedupe state: {writers:?}"
    );

    assert_eq!(
        counts(&up.admin).await,
        up.before.counts,
        "row counts across 0017"
    );
    let legacy: Vec<(i32, i64)> =
        sqlx::query_as("SELECT partition, end_offset FROM walle.log_legacy ORDER BY partition")
            .fetch_all(&up.admin)
            .await
            .unwrap();
    let legacy: BTreeMap<u32, u64> = legacy
        .into_iter()
        .map(|(p, o)| (p as u32, o as u64))
        .collect();
    assert_eq!(
        legacy, up.before.heads,
        "log_legacy holds the pre-migration heads"
    );
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn every_group_drains_its_source_then_reads_its_namespace() {
    let up = Upgraded::start().await;
    let partitions = up.before.partitions;

    let mut drained: BTreeMap<&str, usize> = BTreeMap::new();
    // Drain: from where each group stands to the shared end, the view of its source returns the
    // shared range exactly as 0016 wrote it (every source's entries; readers filter).
    for ((group, partition), (committed, epoch)) in &up.before.committed {
        let source = source_of(group);
        let view = up.view(source).await;
        let e = up.shared_end(*partition);
        assert_eq!(view.shared_end(*partition).await.unwrap(), Offset(e));
        let started = view
            .claim(
                &ConsumerGroup(group.clone()),
                &lease("upgrade-test", epoch + 1),
                *partition,
            )
            .await
            .unwrap_or_else(|e| panic!("claim {group}/{partition}: {e}"));
        assert_eq!(
            started,
            Offset(*committed),
            "{group}/{partition} starts where it was"
        );
        let floor = up
            .before
            .floors
            .get(&(group.clone(), *partition))
            .map_or(0, |(f, _)| *f);
        let from = (*committed).max(floor);
        let got = read_range(view.as_ref(), *partition, from, e).await;
        let expected: Vec<(u64, Change)> = up
            .before
            .entries
            .range((*partition, from)..(*partition, e))
            .map(|((_, o), c)| (*o, c.clone()))
            .collect();
        assert_eq!(got, expected, "{group}/{partition} drains [{from}, {e})");
        *drained.entry(group.as_str()).or_default() += got.len();
    }
    for group in ["pa_paused", "pa_gone"] {
        assert!(
            drained[group] > 0,
            "{group} has shared entries to drain: {drained:?}"
        );
    }

    // Appends through each source's view continue at the shared end.
    let mut lsn = u64::MAX / 2;
    for source in ["a", "b"] {
        let view = up.view(source).await;
        let writer = WriterLease {
            writer: format!("upgrade-test:{source}"),
            epoch: 1,
        };
        for partition in 0..partitions {
            let e = up.shared_end(partition);
            lsn += 1;
            let appended = view
                .append(&writer, partition, vec![change(source, lsn, lsn as i64)])
                .await
                .unwrap_or_else(|err| panic!("append {source}/{partition}: {err}"));
            assert_eq!(
                appended,
                OffsetRange {
                    start: Offset(e),
                    end: Offset(e + 1)
                },
                "{source}/{partition}"
            );
            let read = view.read(partition, Offset(e), 10).await.unwrap();
            assert_eq!(read.len(), 1, "{source}/{partition}");
            assert_eq!(read[0].change.source_id, SourceId::from(source));
        }
    }

    // Every group commits the shared end, then its first namespace entry; its row is adopted.
    for ((group, partition), (_, epoch)) in &up.before.committed {
        let source = source_of(group);
        let view = up.view(source).await;
        let e = up.shared_end(*partition);
        let g = ConsumerGroup(group.clone());
        let l = lease("upgrade-test", epoch + 1);
        view.commit(&g, &l, *partition, Offset(e))
            .await
            .unwrap_or_else(|err| panic!("commit {group}/{partition} at {e}: {err}"));
        view.commit(&g, &l, *partition, Offset(e + 1))
            .await
            .unwrap_or_else(|err| panic!("commit {group}/{partition} at {}: {err}", e + 1));
        let row: (i64, Option<String>) = sqlx::query_as(
            "SELECT next_offset, namespace FROM walle.consumer_offsets \
             WHERE grp = $1 AND partition = $2",
        )
        .bind(group)
        .bind(*partition as i32)
        .fetch_one(&up.admin)
        .await
        .unwrap();
        assert_eq!(
            row,
            ((e + 1) as i64, Some(source.to_string())),
            "{group}/{partition}"
        );
    }
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn parked_and_floors_keep_their_offsets() {
    let up = Upgraded::start().await;
    assert!(!up.before.parked.is_empty(), "the fixture parks changes");
    let after = parked(&up.admin).await;
    assert_eq!(after, up.before.parked, "parked rows across 0017");
    for (pipeline, partition, offset, _) in &after {
        let e = up.shared_end(*partition);
        assert!(
            *offset < e,
            "parked {pipeline}/{partition}@{offset} is below the shared end {e}"
        );
    }
    assert!(!up.before.floors.is_empty(), "the fixture raised floors");
    assert_eq!(
        floors(&up.admin).await,
        up.before.floors,
        "floors across 0017"
    );
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn old_rows_adopt_on_first_claim() {
    let up = Upgraded::start().await;
    let namespaces: Vec<Option<String>> =
        sqlx::query_scalar("SELECT namespace FROM walle.consumer_offsets")
            .fetch_all(&up.admin)
            .await
            .unwrap();
    assert!(!namespaces.is_empty());
    assert!(
        namespaces.iter().all(Option::is_none),
        "rows written before 0017 have no namespace: {namespaces:?}"
    );

    let group = ConsumerGroup("pa_alo".into());
    let (committed, epoch) = up.before.committed[&("pa_alo".to_string(), 0)];
    let a = up.view("a").await;
    assert_eq!(
        a.claim(&group, &lease("upgrade-test", epoch + 1), 0)
            .await
            .unwrap(),
        Offset(committed)
    );
    let stored: Option<String> = sqlx::query_scalar(
        "SELECT namespace FROM walle.consumer_offsets WHERE grp = 'pa_alo' AND partition = 0",
    )
    .fetch_one(&up.admin)
    .await
    .unwrap();
    assert_eq!(stored.as_deref(), Some("a"));

    let b = up.view("b").await;
    let refused = b
        .claim(&group, &lease("upgrade-test", epoch + 2), 0)
        .await
        .expect_err("pa_alo reads a");
    assert!(
        matches!(
            &refused,
            LogError::NamespaceMismatch { group, partition: 0, stored, requested }
                if group == "pa_alo" && stored == "a" && requested == "b"
        ),
        "{refused}"
    );
}

/// Migration 0018 moves a running backfill's cursor into range 0: it resumes where it was, and
/// its key columns stay unset (resolved again at the next chunk, as 4a did).
#[tokio::test]
#[ignore = "needs Docker"]
async fn backfill_cursor_moves_to_range_zero() {
    let up = Upgraded::start().await;
    let old: Option<sqlx::types::Json<Vec<Option<String>>>> =
        sqlx::query_scalar("SELECT cursor FROM walle.backfills WHERE id = 'bf-1'")
            .fetch_one(&up.admin)
            .await
            .expect("read the legacy cursor");
    let old = old.expect("the killed backfill had a cursor").0;

    let store = PgBackfills::from_pool(up.log.read_pool().clone())
        .await
        .expect("backfills on the migrated system DB");
    let got = store
        .get("bf-1")
        .await
        .expect("get")
        .expect("the killed backfill survived");
    assert_eq!(got.state, BackfillState::Running);
    assert_eq!(got.ranges.len(), 1, "{:?}", got.ranges);
    assert_eq!(got.ranges[0].spec.no, 0);
    assert_eq!(got.ranges[0].cursor, Some(old.clone()));
    assert!(!got.ranges[0].exhausted && got.ranges[0].followups.is_empty());
    assert_eq!(
        (got.ranges[0].rows, got.ranges[0].chunks),
        (got.rows, got.chunks)
    );
    assert_eq!(got.cursor, Some(old));
    assert_eq!(got.key_source, Some(KeySource::PrimaryKey));
    assert_eq!(got.key_columns, None);
    assert_eq!(got.key, None);
    assert_eq!(got.gave_up, 0);
}
