//! walle's system DB migration set against a real Postgres (`WALLE_TEST_PG`, default 17). Run
//! with `cargo test -p walle-log-sql --test migrations -- --ignored`.
//!
//! Every test gets its own freshly created database.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use sqlx::postgres::PgPoolOptions;
use sqlx::{AssertSqlSafe, Connection, PgConnection};
use walle_core::log::LogNamespaces;
use walle_core::migrations::MigrationError;
use walle_log_sql::migrations::{apply, status};
use walle_log_sql::testing::trim_shared_unchecked;
use walle_log_sql::{PgLog, PgLogPools};
use walle_testkit::pg::PgContainer;

const WAIT: Duration = Duration::from_secs(60);
const KNOWN: usize = 21;
const FUTURE: i64 = 99_991_231_000_000;

static NEXT_DB: AtomicUsize = AtomicUsize::new(0);

async fn fresh_db(pg: &PgContainer) -> String {
    let name = format!("migrations_{}", NEXT_DB.fetch_add(1, Ordering::Relaxed));
    pg.create_db(&name).await;
    pg.url(&name)
}

async fn exec(url: &str, sql: &'static str) {
    let mut conn = PgConnection::connect(url).await.expect("connect");
    sqlx::raw_sql(sql)
        .execute(&mut conn)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
}

async fn pg_log(url: &str) -> Result<PgLog, walle_core::log::LogError> {
    let pool = PgPoolOptions::new().connect_lazy(url).expect("lazy pool");
    PgLog::with_pools(
        url,
        4,
        PgLogPools {
            append: pool.clone(),
            read: pool,
        },
    )
    .await
}

/// sqlx-postgres' `generate_lock_id` (`migrate.rs`), copied: the key of the advisory lock its
/// migrator takes for database `name`.
fn sqlx_lock_id(name: &str) -> i64 {
    // CRC-32/ISO-HDLC, the `crc` crate's `CRC_32_ISO_HDLC`.
    let mut crc: u32 = 0xFFFF_FFFF;
    for byte in name.bytes() {
        crc ^= u32::from(byte);
        for _ in 0..8 {
            crc = if crc & 1 == 1 {
                (crc >> 1) ^ 0xEDB8_8320
            } else {
                crc >> 1
            };
        }
    }
    0x3d32ad9e * i64::from(!crc)
}

#[test]
fn sqlx_lock_id_uses_crc32() {
    // CRC-32/ISO-HDLC of "123456789" is 0xCBF43926 (the catalogue's check value).
    assert_eq!(sqlx_lock_id("123456789"), 0x3d32ad9e * 0xCBF4_3926);
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn status_on_empty_db_creates_nothing() {
    let pg = PgContainer::start().await;
    let url = fresh_db(&pg).await;
    let status = status(&url).await.expect("status");
    assert_eq!(status.set, "walle");
    assert_eq!(status.applied, 0);
    assert_eq!(status.pending.len(), KNOWN);
    assert_eq!(status.pending[0].version, 1);
    assert_eq!(status.pending[0].description, "log");
    assert!(!status.blocks_start());

    let mut conn = PgConnection::connect(&url).await.expect("connect");
    let schemas: i64 =
        sqlx::query_scalar("SELECT count(*) FROM pg_namespace WHERE nspname = 'walle'")
            .fetch_one(&mut conn)
            .await
            .expect("query");
    assert_eq!(schemas, 0, "status created schema walle");
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn apply_then_status_is_current() {
    let pg = PgContainer::start().await;
    let url = fresh_db(&pg).await;
    let applied = apply(&url, WAIT).await.expect("apply");
    assert!(applied.is_current(), "{applied:?}");
    assert_eq!(applied.applied, KNOWN);
    assert_eq!(status(&url).await.expect("status"), applied);
    // A second apply is a no-op.
    assert_eq!(apply(&url, WAIT).await.expect("apply again"), applied);
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn concurrent_apply_is_safe() {
    let pg = PgContainer::start().await;
    let url = fresh_db(&pg).await;
    let started = Instant::now();
    let applies = futures::future::join_all((0..8).map(|_| apply(&url, WAIT)));
    let logs = futures::future::join_all((0..2).map(|_| pg_log(&url)));
    let (applies, logs) = tokio::time::timeout(WAIT, async { tokio::join!(applies, logs) })
        .await
        .expect("concurrent starts finish within 60 s");
    for result in applies {
        assert!(result.expect("apply").is_current());
    }
    for result in logs {
        result.expect("PgLog::with_pools");
    }
    assert!(started.elapsed() < WAIT);

    let mut conn = PgConnection::connect(&url).await.expect("connect");
    let rows: Vec<(i64, i64)> = sqlx::query_as(
        "SELECT version, count(*) FROM walle._sqlx_migrations GROUP BY version ORDER BY version",
    )
    .fetch_all(&mut conn)
    .await
    .expect("query");
    assert_eq!(rows.len(), KNOWN);
    assert!(rows.iter().all(|(_, n)| *n == 1), "{rows:?}");
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn newer_db_is_refused() {
    let pg = PgContainer::start().await;
    let url = fresh_db(&pg).await;
    apply(&url, WAIT).await.expect("apply");
    exec(
        &url,
        "INSERT INTO walle._sqlx_migrations \
         (version, description, success, checksum, execution_time) \
         VALUES (99991231000000, 'from the future', true, '\\x00', 0)",
    )
    .await;

    let status = status(&url).await.expect("status");
    assert_eq!(status.unknown, [FUTURE]);
    assert!(status.blocks_start());

    let expected = MigrationError::NewerThanBinary {
        set: "walle",
        versions: vec![FUTURE],
    }
    .to_string();
    let error = apply(&url, WAIT).await.unwrap_err();
    assert!(
        matches!(error, MigrationError::NewerThanBinary { .. }),
        "{error}"
    );
    assert_eq!(error.to_string(), expected);
    let error = pg_log(&url).await.err().expect("PgLog refuses");
    assert!(error.to_string().contains(&expected), "{error}");
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn modified_checksum_is_refused() {
    let pg = PgContainer::start().await;
    let url = fresh_db(&pg).await;
    apply(&url, WAIT).await.expect("apply");
    exec(
        &url,
        "UPDATE walle._sqlx_migrations SET checksum = '\\x00' WHERE version = 2",
    )
    .await;

    let status = status(&url).await.expect("status");
    assert_eq!(status.modified, [2]);
    assert!(status.blocks_start());

    let expected = MigrationError::Modified {
        set: "walle",
        versions: vec![2],
    }
    .to_string();
    let error = apply(&url, WAIT).await.unwrap_err();
    assert!(matches!(error, MigrationError::Modified { .. }), "{error}");
    assert_eq!(error.to_string(), expected);
    let error = pg_log(&url).await.err().expect("PgLog refuses");
    assert!(error.to_string().contains(&expected), "{error}");
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn lock_wait_is_bounded() {
    let pg = PgContainer::start().await;
    let url = fresh_db(&pg).await;
    let name = url.rsplit('/').next().expect("database name").to_owned();
    let mut holder = PgConnection::connect(&url).await.expect("connect");
    sqlx::query("SELECT pg_advisory_lock($1)")
        .bind(sqlx_lock_id(&name))
        .execute(&mut holder)
        .await
        .expect("hold the migration lock");

    let started = Instant::now();
    let error = apply(&url, Duration::from_secs(1)).await.unwrap_err();
    assert!(
        matches!(error, MigrationError::LockTimeout(wait) if wait == Duration::from_secs(1)),
        "{error}"
    );
    assert!(
        started.elapsed() < Duration::from_secs(3),
        "{:?}",
        started.elapsed()
    );
    assert_eq!(
        error.to_string(),
        "another process held the system DB migration lock for more than 1s"
    );

    // Once the lock is free, apply goes through.
    holder.close().await.expect("release");
    assert!(apply(&url, WAIT).await.expect("apply").is_current());
}

/// Apply walle's migrations up to and including `version` only, as an older binary would have.
async fn migrate_to(url: &str, version: i64) {
    let mut conn = PgConnection::connect(url).await.expect("connect");
    sqlx::raw_sql("CREATE SCHEMA IF NOT EXISTS walle; SET search_path = walle")
        .execute(&mut conn)
        .await
        .expect("schema");
    let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("migrations");
    let migrator = sqlx::migrate::Migrator::new(dir).await.expect("migrations");
    migrator.run_to(version, &mut conn).await.expect("migrate");
    conn.close().await.expect("close");
}

async fn applied_versions(conn: &mut PgConnection) -> Vec<i64> {
    sqlx::query_scalar("SELECT version FROM walle._sqlx_migrations ORDER BY version")
        .fetch_all(conn)
        .await
        .expect("versions")
}

/// 0015 backfills each batch's `start_byte` as the running payload byte sum of its partition, the
/// heads' `next_byte` as the total, and one `log_starts` row per head at its lowest batch (or its
/// head when it has none).
#[tokio::test]
#[ignore = "needs Docker"]
async fn migration_backfills_start_byte() {
    let pg = PgContainer::start().await;
    let url = fresh_db(&pg).await;
    migrate_to(&url, 14).await;
    let mut conn = PgConnection::connect(&url).await.expect("connect");
    assert_eq!(
        applied_versions(&mut conn).await,
        (1..=14).collect::<Vec<_>>()
    );

    // Partitions 0..3 with 5 batches of 2 entries each (partition 2's begin at offset 10), and
    // partition 3 with none.
    sqlx::query("INSERT INTO walle.log_meta (partitions) VALUES (4)")
        .execute(&mut conn)
        .await
        .unwrap();
    let length = |p: i64, i: i64| 3 + 7 * p + 11 * i;
    let first = |p: i64| if p == 2 { 10 } else { 0 };
    for p in 0..3i64 {
        for i in 0..5i64 {
            let start = first(p) + 2 * i;
            sqlx::query(
                "INSERT INTO walle.log_batches (partition, start_offset, end_offset, payload) \
                 VALUES ($1, $2, $3, convert_to(repeat('x', $4), 'UTF8'))",
            )
            .bind(p as i32)
            .bind(start)
            .bind(start + 2)
            .bind(length(p, i) as i32)
            .execute(&mut conn)
            .await
            .unwrap();
        }
        sqlx::query("INSERT INTO walle.log_heads (partition, next_offset) VALUES ($1, $2)")
            .bind(p as i32)
            .bind(first(p) + 10)
            .execute(&mut conn)
            .await
            .unwrap();
    }
    sqlx::query("INSERT INTO walle.log_heads (partition, next_offset) VALUES (3, 7)")
        .execute(&mut conn)
        .await
        .unwrap();

    assert!(apply(&url, WAIT).await.expect("apply 0015").is_current());
    assert_eq!(
        applied_versions(&mut conn).await,
        (1..=i64::try_from(KNOWN).unwrap()).collect::<Vec<_>>()
    );

    let batches: Vec<(i32, i64, i64)> = sqlx::query_as(
        "SELECT partition, start_offset, start_byte FROM walle.log_batches \
         ORDER BY partition, start_offset",
    )
    .fetch_all(&mut conn)
    .await
    .unwrap();
    let mut expected = Vec::new();
    let mut totals = Vec::new();
    for p in 0..3i64 {
        let mut running = 0;
        for i in 0..5i64 {
            expected.push((p as i32, first(p) + 2 * i, running));
            running += length(p, i);
        }
        totals.push((p as i32, running));
    }
    totals.push((3, 0));
    assert_eq!(batches, expected);
    let heads: Vec<(i32, i64)> =
        sqlx::query_as("SELECT partition, next_byte FROM walle.log_heads ORDER BY 1")
            .fetch_all(&mut conn)
            .await
            .unwrap();
    assert_eq!(heads, totals);
    let starts: Vec<(i32, i64)> =
        sqlx::query_as("SELECT partition, start_offset FROM walle.log_starts ORDER BY 1")
            .fetch_all(&mut conn)
            .await
            .unwrap();
    assert_eq!(starts, vec![(0, 0), (1, 0), (2, 10), (3, 7)]);
    let nullable: String = sqlx::query_scalar(
        "SELECT is_nullable FROM information_schema.columns \
         WHERE table_schema = 'walle' AND table_name = 'log_batches' AND column_name = 'start_byte'",
    )
    .fetch_one(&mut conn)
    .await
    .unwrap();
    assert_eq!(nullable, "NO");

    // The migrated log opens and keeps counting where the backfill stopped (a namespace
    // continues each shared partition's stream).
    let log = PgLog::connect(&url, 4)
        .await
        .expect("open the migrated log");
    let range = log
        .open(&walle_core::SourceId::from("src"))
        .await
        .expect("open src")
        .append(
            &walle_core::log::WriterLease {
                writer: "reader:src".into(),
                epoch: 1,
            },
            3,
            vec![walle_testkit::change("src", 1, 1)],
        )
        .await
        .unwrap();
    assert_eq!(range.start, walle_core::log::Offset(7));
    // `src` (slot 1) holds partition 3's stream from 7 on in physical partition 4 + 3.
    let (start_byte, next_byte, length): (i64, i64, i64) = sqlx::query_as(
        "SELECT b.start_byte, h.next_byte, octet_length(b.payload)::bigint \
         FROM walle.log_batches b JOIN walle.log_heads h USING (partition) WHERE partition = 7",
    )
    .fetch_one(&mut conn)
    .await
    .unwrap();
    assert_eq!((start_byte, next_byte), (0, length));
}

/// 0017 on an existing log: the shared range is slot 0, each shared partition's end is recorded,
/// the consumer and discard rows get a namespace column, and the shared heads are frozen.
#[tokio::test]
#[ignore = "needs Docker"]
async fn migration_0017_freezes_an_existing_log() {
    let pg = PgContainer::start().await;
    let url = fresh_db(&pg).await;
    migrate_to(&url, 16).await;
    exec(
        &url,
        "INSERT INTO walle.log_meta (partitions) VALUES (2); \
         INSERT INTO walle.log_heads (partition, next_offset, next_byte) VALUES (0, 5, 50), (1, 0, 0); \
         INSERT INTO walle.log_starts (partition, start_offset) VALUES (0, 2), (1, 0); \
         INSERT INTO walle.consumer_offsets (grp, partition, next_offset, epoch, member) \
             VALUES ('p', 0, 3, 1, 'm')",
    )
    .await;
    assert!(apply(&url, WAIT).await.expect("apply 0017").is_current());
    let mut conn = PgConnection::connect(&url).await.expect("connect");
    let namespaces: Vec<(String, i32, i32, i32)> =
        sqlx::query_as("SELECT namespace, slot, base, partitions FROM walle.log_namespaces")
            .fetch_all(&mut conn)
            .await
            .unwrap();
    assert_eq!(namespaces, vec![(String::new(), 0, 0, 2)]);
    let legacy: Vec<(i32, i64, i64)> =
        sqlx::query_as("SELECT partition, end_offset, end_byte FROM walle.log_legacy ORDER BY 1")
            .fetch_all(&mut conn)
            .await
            .unwrap();
    assert_eq!(legacy, vec![(0, 5, 50), (1, 0, 0)]);
    let namespace: Option<String> =
        sqlx::query_scalar("SELECT namespace FROM walle.consumer_offsets WHERE grp = 'p'")
            .fetch_one(&mut conn)
            .await
            .unwrap();
    assert_eq!(
        namespace, None,
        "an existing group adopts a namespace on its next join"
    );
    let discards: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM information_schema.columns WHERE table_schema = 'walle' \
         AND table_name = 'log_discards' AND column_name = 'namespace' AND is_nullable = 'YES'",
    )
    .fetch_one(&mut conn)
    .await
    .unwrap();
    assert_eq!(discards, 1);
    for partition in [0, 1] {
        let refused = sqlx::query(
            "UPDATE walle.log_heads SET next_offset = next_offset + 1 WHERE partition = $1",
        )
        .bind(partition)
        .execute(&mut conn)
        .await
        .expect_err("frozen");
        let code = refused
            .as_database_error()
            .and_then(|e| e.code())
            .map(|c| c.into_owned());
        assert_eq!(code.as_deref(), Some("WL001"), "{refused}");
    }
    // Rows beyond the shared range are not frozen.
    exec(
        &url,
        "INSERT INTO walle.log_heads (partition, next_offset) VALUES (2, 0); \
         UPDATE walle.log_heads SET next_offset = 1 WHERE partition = 2",
    )
    .await;
}

/// 0021 cannot know what was trimmed before it, only that it was appended before it: a partition
/// an older version had trimmed is certain for later times, also one that will never be trimmed
/// again (the shared range, empty), and one still at its first offset is known to be complete.
#[tokio::test]
#[ignore = "needs Docker"]
async fn migration_0021_vouches_for_later_times_only() {
    use walle_core::log::{Deleted, Offset};
    use walle_core::retention::{LimitKind, LogRetention as _, UnconsumedBound};
    let pg = PgContainer::start().await;
    let url = fresh_db(&pg).await;
    migrate_to(&url, 16).await;
    // Partition 0 was trimmed whole, 1 never, 2 in part, 3 never had an entry.
    exec(
        &url,
        "INSERT INTO walle.log_meta (partitions) VALUES (4); \
         INSERT INTO walle.log_heads (partition, next_offset, next_byte) \
         VALUES (0, 5, 50), (1, 4, 40), (2, 4, 40), (3, 0, 0); \
         INSERT INTO walle.log_starts (partition, start_offset) \
         VALUES (0, 5), (1, 0), (2, 2), (3, 0); \
         INSERT INTO walle.log_batches \
             (partition, start_offset, end_offset, start_byte, payload, created_at) \
         VALUES (1, 0, 4, 0, '\\x00', '2024-01-01Z'), (2, 2, 4, 20, '\\x00', '2024-01-01Z')",
    )
    .await;
    // A namespace of version 0020 that trimmed its partition 0, not 1, 2 and 3.
    migrate_to(&url, 20).await;
    exec(
        &url,
        "INSERT INTO walle.log_namespaces (namespace, slot, base, partitions) \
         VALUES ('used', 1, 4, 4); \
         INSERT INTO walle.log_heads (partition, next_offset, next_byte) \
         VALUES (4, 7, 70), (5, 4, 40), (6, 4, 40), (7, 0, 0); \
         INSERT INTO walle.log_starts (partition, start_offset) \
         VALUES (4, 7), (5, 4), (6, 4), (7, 0)",
    )
    .await;
    let mut conn = PgConnection::connect(&url).await.unwrap();
    let mut clock = async || -> i64 {
        sqlx::query_scalar("SELECT (extract(epoch FROM clock_timestamp()) * 1000000)::int8")
            .fetch_one(&mut conn)
            .await
            .unwrap()
    };
    let before = clock().await;
    let log = PgLog::connect(&url, 4).await.unwrap();
    let after = clock().await;

    let mut conn = PgConnection::connect(&url).await.unwrap();
    let stamped: Vec<(i32, i64)> = sqlx::query_as(
        "SELECT partition, trimmed_to FROM walle.log_starts \
         WHERE trimmed_unrecorded_us IS NOT NULL ORDER BY 1",
    )
    .fetch_all(&mut conn)
    .await
    .unwrap();
    assert_eq!(stamped, [(0, 5), (2, 2), (4, 7)]);

    // One that existed, and one made after the upgrade.
    for source in ["used", "new"] {
        let view = log.open(&source.into()).await.unwrap();
        for partition in [0, 2] {
            let oldest = view.oldest(partition).await.unwrap();
            let stamp = oldest.deleted.unrecorded_us.unwrap();
            assert!((before..=after).contains(&stamp), "{source}: {oldest:?}");
            assert_eq!(oldest.deleted.newest_us, None);
            // From before all that is retained up to the upgrade: something may be missing.
            assert!(oldest.may_miss_since(1_600_000_000_000_000), "{oldest:?}");
            assert_eq!(oldest.may_miss_since(before - 1), partition == 0);
            assert!(!oldest.may_miss_since(after + 1), "{oldest:?}");
        }
        for partition in [1, 3] {
            let oldest = view.oldest(partition).await.unwrap();
            assert_eq!(oldest.deleted, Deleted::default(), "{source}/{partition}");
        }
    }

    // A process of the older version that still runs trims the shared range whole. Until a trim
    // finds that, nothing is certain; then later times are, although it deletes nothing.
    let view = log.open(&"new".into()).await.unwrap();
    trim_shared_unchecked(&log, 1, Offset(4)).await.unwrap();
    let unknown = view.oldest(1).await.unwrap();
    assert_eq!(unknown.deleted.unrecorded_us, Some(i64::MAX));
    assert!(unknown.may_miss_since(after + 3_600_000_000));
    let bound = UnconsumedBound {
        to: Offset(4),
        reason: LimitKind::Messages,
    };
    let trimmed = log.trim(1, Duration::ZERO, 10, Some(bound)).await.unwrap();
    assert_eq!(trimmed.unwrap().batches, 0);
    let known = view.oldest(1).await.unwrap();
    let stamp = known.deleted.unrecorded_us.unwrap();
    assert!((after..after + 600_000_000).contains(&stamp), "{known:?}");
    assert!(known.may_miss_since(stamp) && !known.may_miss_since(stamp + 1));
}

/// 0021 waits for a trim of an older version in flight, and its stamp is after that trim's end.
#[tokio::test]
#[ignore = "needs Docker"]
async fn migration_0021_waits_for_a_trim_in_flight() {
    let pg = PgContainer::start().await;
    let url = fresh_db(&pg).await;
    migrate_to(&url, 20).await;
    exec(
        &url,
        "INSERT INTO walle.log_meta (partitions) VALUES (1); \
         INSERT INTO walle.log_starts (partition, start_offset) VALUES (0, 0); \
         INSERT INTO walle.log_legacy (partition, end_offset, end_byte) VALUES (0, 5, 50)",
    )
    .await;
    let mut trimmer = PgConnection::connect(&url).await.unwrap();
    let mut trim = trimmer.begin().await.unwrap();
    sqlx::query("UPDATE walle.log_starts SET start_offset = 5 WHERE partition = 0")
        .execute(&mut *trim)
        .await
        .unwrap();
    let migrating = tokio::spawn({
        let url = url.clone();
        async move { apply(&url, WAIT).await }
    });
    let mut conn = PgConnection::connect(&url).await.unwrap();
    let deadline = Instant::now() + WAIT;
    loop {
        let waits: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM pg_locks WHERE NOT granted \
             AND relation = 'walle.log_starts'::regclass AND mode = 'AccessExclusiveLock')",
        )
        .fetch_one(&mut conn)
        .await
        .unwrap();
        if waits {
            break;
        }
        assert!(Instant::now() < deadline, "the migration never waited");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let ends: i64 =
        sqlx::query_scalar("SELECT (extract(epoch FROM clock_timestamp()) * 1000000)::int8")
            .fetch_one(&mut *trim)
            .await
            .unwrap();
    trim.commit().await.unwrap();
    assert!(migrating.await.unwrap().unwrap().is_current());
    let (to, stamp): (Option<i64>, Option<i64>) =
        sqlx::query_as("SELECT trimmed_to, trimmed_unrecorded_us FROM walle.log_starts")
            .fetch_one(&mut conn)
            .await
            .unwrap();
    assert_eq!(to, Some(5));
    assert!(stamp.is_some_and(|at| at >= ends), "{stamp:?} < {ends}");
}

/// 0017 on a database without a log records nothing and installs no trigger; the first
/// `PgLog::connect` writes the empty shared range and the trigger.
#[tokio::test]
#[ignore = "needs Docker"]
async fn migration_0017_on_empty_log() {
    let pg = PgContainer::start().await;
    let url = fresh_db(&pg).await;
    assert!(apply(&url, WAIT).await.expect("apply").is_current());
    let mut conn = PgConnection::connect(&url).await.expect("connect");
    let count = async |conn: &mut PgConnection, sql: &'static str| -> i64 {
        sqlx::query_scalar(sql).fetch_one(conn).await.unwrap()
    };
    let trigger = "SELECT count(*) FROM pg_trigger WHERE tgname = 'log_heads_frozen'";
    assert_eq!(
        count(&mut conn, "SELECT count(*) FROM walle.log_namespaces").await,
        0
    );
    assert_eq!(
        count(&mut conn, "SELECT count(*) FROM walle.log_legacy").await,
        0
    );
    assert_eq!(count(&mut conn, trigger).await, 0);

    let log = PgLog::connect(&url, 3).await.expect("open");
    let legacy: Vec<(i32, i64, i64)> =
        sqlx::query_as("SELECT partition, end_offset, end_byte FROM walle.log_legacy ORDER BY 1")
            .fetch_all(&mut conn)
            .await
            .unwrap();
    assert_eq!(legacy, vec![(0, 0, 0), (1, 0, 0), (2, 0, 0)]);
    assert_eq!(
        count(&mut conn, "SELECT count(*) FROM walle.log_namespaces").await,
        1
    );
    assert_eq!(count(&mut conn, trigger).await, 1);
    let refused = sqlx::query("UPDATE walle.log_heads SET next_offset = 1 WHERE partition = 2")
        .execute(&mut conn)
        .await
        .expect_err("frozen");
    assert!(
        refused.to_string().contains("frozen shared log range"),
        "{refused}"
    );
    drop(log);
}

/// 0016 creates the lease and member tables with their keys, and `members_by_member`.
#[tokio::test]
#[ignore = "needs Docker"]
async fn migration_0016_creates_cluster_tables() {
    let pg = PgContainer::start().await;
    let url = fresh_db(&pg).await;
    migrate_to(&url, 15).await;
    assert!(apply(&url, WAIT).await.expect("apply 0016").is_current());
    let mut conn = PgConnection::connect(&url).await.expect("connect");
    for table in ["leases", "members"] {
        let rows: i64 =
            sqlx::query_scalar(AssertSqlSafe(format!("SELECT count(*) FROM walle.{table}")))
                .fetch_one(&mut conn)
                .await
                .unwrap_or_else(|e| panic!("{table}: {e}"));
        assert_eq!(rows, 0, "{table}");
    }
    let columns: Vec<(String, String, String, String)> = sqlx::query_as(
        "SELECT table_name::text, column_name::text, data_type::text, is_nullable::text \
         FROM information_schema.columns \
         WHERE table_schema = 'walle' AND table_name IN ('leases', 'members') \
         ORDER BY table_name, ordinal_position",
    )
    .fetch_all(&mut conn)
    .await
    .unwrap();
    let columns: Vec<String> = columns
        .iter()
        .map(|(t, c, ty, null)| format!("{t}.{c} {ty} {null}"))
        .collect();
    assert_eq!(
        columns,
        [
            "leases.name text NO",
            "leases.holder uuid YES",
            "leases.epoch bigint NO",
            "leases.acquired_at timestamp with time zone NO",
            "leases.expires_at timestamp with time zone NO",
            "members.scope text NO",
            "members.member uuid NO",
            "members.joined_at timestamp with time zone NO",
            "members.expires_at timestamp with time zone NO",
            "members.items ARRAY NO",
            "members.digest text NO",
        ]
    );
    let keys: Vec<(String, String)> = sqlx::query_as(
        "SELECT conrelid::regclass::text, pg_get_constraintdef(oid) FROM pg_constraint \
         WHERE contype = 'p' AND conrelid IN ('walle.leases'::regclass, 'walle.members'::regclass) \
         ORDER BY 1",
    )
    .fetch_all(&mut conn)
    .await
    .unwrap();
    assert_eq!(
        keys,
        [
            ("walle.leases".to_string(), "PRIMARY KEY (name)".to_string()),
            (
                "walle.members".to_string(),
                "PRIMARY KEY (scope, member)".to_string()
            ),
        ]
    );
    let index: String = sqlx::query_scalar(
        "SELECT indexdef FROM pg_indexes WHERE schemaname = 'walle' AND indexname = 'members_by_member'",
    )
    .fetch_one(&mut conn)
    .await
    .unwrap();
    assert!(index.ends_with("(member)"), "{index}");
}

/// 0015 on a database with an empty log (or none at all) creates its tables and seeds nothing
/// extra; opening a log afterwards seeds `log_starts`.
#[tokio::test]
#[ignore = "needs Docker"]
async fn migration_0015_on_empty_log() {
    let pg = PgContainer::start().await;
    let url = fresh_db(&pg).await;
    migrate_to(&url, 14).await;
    assert!(apply(&url, WAIT).await.expect("apply 0015").is_current());
    let mut conn = PgConnection::connect(&url).await.expect("connect");
    for table in ["log_starts", "log_floors", "log_orphans", "log_discards"] {
        let rows: i64 =
            sqlx::query_scalar(AssertSqlSafe(format!("SELECT count(*) FROM walle.{table}")))
                .fetch_one(&mut conn)
                .await
                .unwrap_or_else(|e| panic!("{table}: {e}"));
        assert_eq!(rows, 0, "{table}");
    }
    let options: Vec<String> = sqlx::query_scalar(
        "SELECT unnest(reloptions) FROM pg_class WHERE oid = 'walle.log_batches'::regclass",
    )
    .fetch_all(&mut conn)
    .await
    .unwrap();
    for option in [
        "autovacuum_vacuum_scale_factor=0",
        "autovacuum_vacuum_threshold=1000",
        "autovacuum_vacuum_cost_delay=0",
    ] {
        assert!(options.iter().any(|o| o == option), "{options:?}");
    }
    let toast: Vec<String> = sqlx::query_scalar(
        "SELECT unnest(t.reloptions) FROM pg_class c JOIN pg_class t ON t.oid = c.reltoastrelid \
         WHERE c.oid = 'walle.log_batches'::regclass",
    )
    .fetch_all(&mut conn)
    .await
    .unwrap();
    assert_eq!(toast.len(), 3, "{toast:?}");

    let log = PgLog::connect(&url, 3).await.expect("open");
    let starts: Vec<(i32, i64)> =
        sqlx::query_as("SELECT partition, start_offset FROM walle.log_starts ORDER BY 1")
            .fetch_all(&mut conn)
            .await
            .unwrap();
    assert_eq!(starts, vec![(0, 0), (1, 0), (2, 0)]);
    drop(log);
}

/// 0021 reserves `~` for replay groups: a system DB whose consumer groups contain it is refused,
/// naming them, and nothing of the migration is applied.
#[tokio::test]
#[ignore = "needs Docker"]
async fn migration_refuses_tilde_groups() {
    let pg = PgContainer::start().await;
    let url = fresh_db(&pg).await;
    migrate_to(&url, 20).await;
    exec(
        &url,
        "INSERT INTO walle.consumer_offsets (grp, partition, next_offset, epoch, member) \
         VALUES ('a~b', 0, 0, 1, 'm'), ('a~b', 1, 0, 1, 'm'), ('plain', 0, 0, 1, 'm'), \
                ('~', 0, 0, 1, 'm')",
    )
    .await;
    let error = apply(&url, WAIT).await.unwrap_err().to_string();
    assert!(
        error.contains("\"a~b\", \"~\"") && error.contains("reserved for replays"),
        "{error}"
    );
    assert!(!error.contains("plain"), "{error}");
    let mut conn = PgConnection::connect(&url).await.expect("connect");
    assert_eq!(applied_versions(&mut conn).await.last(), Some(&20));
    let created: bool = sqlx::query_scalar(
        "SELECT to_regclass('walle.replays') IS NOT NULL \
             OR to_regclass('walle.replay_ids') IS NOT NULL",
    )
    .fetch_one(&mut conn)
    .await
    .expect("query");
    assert!(!created);
    exec(
        &url,
        "DELETE FROM walle.consumer_offsets WHERE grp LIKE '%~%'",
    )
    .await;
    assert!(apply(&url, WAIT).await.expect("apply").is_current());
}
