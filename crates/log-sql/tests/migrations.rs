//! walle's system DB migration set against a real Postgres (`WALLE_TEST_PG`, default 17). Run
//! with `cargo test -p walle-log-sql --test migrations -- --ignored`.
//!
//! Every test gets its own freshly created database.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use sqlx::postgres::PgPoolOptions;
use sqlx::{Connection, PgConnection};
use walle_core::migrations::MigrationError;
use walle_log_sql::migrations::{apply, status};
use walle_log_sql::{PgLog, PgLogPools};
use walle_testkit::pg::PgContainer;

const WAIT: Duration = Duration::from_secs(60);
const KNOWN: usize = 13;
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
