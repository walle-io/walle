//! `PgContainer::restore_gzip` fails loudly, with the container's error output, on a script that
//! is not gzip or is cut short: a partial restore must never pass as a complete one.
#![cfg(feature = "pg")]

use std::panic::AssertUnwindSafe;
use std::path::PathBuf;

use walle_testkit::pg::PgContainer;

const FIXTURE: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../log-sql/tests/fixtures/shared-log-0016.sql.gz"
);

/// Write `bytes` to a fresh file in the temp directory.
fn script(name: &str, bytes: &[u8]) -> PathBuf {
    let path = std::env::temp_dir().join(format!("walle-{}-{name}.sql.gz", std::process::id()));
    std::fs::write(&path, bytes).unwrap();
    path
}

/// The message `restore_gzip` panics with restoring `bytes` into a fresh database `db`.
fn restore_panic(pg: &PgContainer, db: &str, bytes: &[u8]) -> String {
    let path = script(db, bytes);
    let result = std::panic::catch_unwind(AssertUnwindSafe(|| pg.restore_gzip(db, &path)));
    std::fs::remove_file(&path).ok();
    let payload = result.expect_err("restoring a broken script must fail");
    payload
        .downcast_ref::<String>()
        .cloned()
        .or_else(|| payload.downcast_ref::<&str>().map(|s| (*s).to_owned()))
        .unwrap_or_default()
}

#[tokio::test]
#[ignore = "needs Docker"]
async fn restore_gzip_fails_loudly_on_a_broken_script() {
    let pg = PgContainer::start().await;
    pg.create_db("not_gzip").await;
    let message = restore_panic(&pg, "not_gzip", b"SELECT 1;\n");
    assert!(
        message.contains("restore") && message.contains("gzip"),
        "the error names the failure: {message}"
    );

    let whole = std::fs::read(FIXTURE).unwrap();
    pg.create_db("cut_short").await;
    let message = restore_panic(&pg, "cut_short", &whole[..whole.len() / 2]);
    assert!(
        message.contains("restore") && message.contains("gzip"),
        "the error names the failure: {message}"
    );
}
