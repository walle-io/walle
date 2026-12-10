//! The durable log identity (plan 15, decisions L1-L3) of the SQLite system DB, on temporary
//! files (no Docker).

use std::path::Path;

use tempfile::TempDir;
use walle_core::SourceId;
use walle_core::log::{ConsumerGroup, LogId, LogIdentity, LogNamespaces};
use walle_log_sqlite::{OpenOptions, SqliteDb, SqliteLog, SqliteUrl, migrations};

fn url_in(dir: &TempDir, name: &str) -> SqliteUrl {
    SqliteUrl {
        path: dir.path().join(name),
    }
}

async fn open_db(path: &Path) -> SqliteDb {
    SqliteDb::open(
        &SqliteUrl {
            path: path.to_owned(),
        },
        OpenOptions {
            create: true,
            readers: 2,
        },
    )
    .await
    .expect("open the system DB")
}

/// A migrated log on the file `name` (created if missing).
async fn log_at(dir: &TempDir, name: &str) -> SqliteLog {
    let db = open_db(&url_in(dir, name).path).await;
    migrations::apply(&db).await.expect("migrate");
    SqliteLog::open(db, 2).await.expect("open the log")
}

async fn identity_of(log: &SqliteLog, group: &str) -> LogIdentity {
    log.open(&SourceId::from("a"))
        .await
        .expect("open a namespace")
        .identity(&ConsumerGroup(group.into()))
        .await
        .expect("identity")
}

#[tokio::test]
async fn fresh_file_has_an_identity_and_no_legacy_groups() {
    let dir = tempfile::tempdir().unwrap();
    let identity = identity_of(&log_at(&dir, "walle.db").await, "p").await;
    let text = identity.id.to_string();
    assert_eq!(text.parse::<LogId>().unwrap(), identity.id);
    assert_eq!(text.len(), 36);
    assert_eq!(&text[14..15], "4", "version nibble: {text}");
    assert!(matches!(&text[19..20], "8" | "9" | "a" | "b"), "{text}");
    assert_eq!(text, text.to_lowercase());
    assert!(!identity.accepts_legacy);
}

#[tokio::test]
async fn identity_is_stable_across_reopens() {
    let dir = tempfile::tempdir().unwrap();
    let first = identity_of(&log_at(&dir, "walle.db").await, "p").await;
    let second = identity_of(&log_at(&dir, "walle.db").await, "p").await;
    assert_eq!(first.id, second.id);
}

#[tokio::test]
async fn namespace_views_share_the_log_identity() {
    let dir = tempfile::tempdir().unwrap();
    let log = log_at(&dir, "walle.db").await;
    let group = ConsumerGroup("p".into());
    let a = log.open(&SourceId::from("a")).await.unwrap();
    let b = log.open(&SourceId::from("b")).await.unwrap();
    assert_eq!(
        a.identity(&group).await.unwrap().id,
        b.identity(&group).await.unwrap().id
    );
}

#[tokio::test]
async fn upgrade_records_existing_groups_as_legacy() {
    let dir = tempfile::tempdir().unwrap();
    let path = url_in(&dir, "walle.db").path;
    let db = open_db(&path).await;
    migrations::apply_up_to(&db, 7).await.expect("migrate to 7");
    sqlx::query(
        "INSERT INTO consumer_offsets (grp, partition, next_offset, epoch, member) \
         VALUES ('old', 0, 0, 1, 'm')",
    )
    .execute(db.writer())
    .await
    .expect("an old group's offset");
    migrations::apply(&db).await.expect("migrate to 8");
    let log = SqliteLog::open(db, 2).await.expect("open the log");
    assert!(identity_of(&log, "old").await.accepts_legacy);
    assert!(!identity_of(&log, "new").await.accepts_legacy);
}

#[tokio::test]
async fn two_files_have_different_identities() {
    let dir = tempfile::tempdir().unwrap();
    let one = identity_of(&log_at(&dir, "one.db").await, "p").await;
    let two = identity_of(&log_at(&dir, "two.db").await, "p").await;
    assert_ne!(one.id, two.id);
}

#[tokio::test]
async fn damaged_identity_is_reported() {
    let dir = tempfile::tempdir().unwrap();
    let url = url_in(&dir, "walle.db");
    {
        let log = log_at(&dir, "walle.db").await;
        sqlx::query("UPDATE walle_meta SET log_id = NULL")
            .execute(log.db().writer())
            .await
            .unwrap();
    }
    let db = open_db(&url.path).await;
    let err = SqliteLog::open(db, 2).await.err().expect("a damaged file");
    assert_eq!(
        err.to_string(),
        format!(
            "system DB {}: walle_meta.log_id is missing or not a UUID; the \
             file is damaged",
            url.path.display()
        )
    );
}

#[tokio::test]
async fn generated_ids_are_always_well_formed_v4() {
    let dir = tempfile::tempdir().unwrap();
    for n in 0..64 {
        let id = identity_of(&log_at(&dir, &format!("{n}.db")).await, "p")
            .await
            .id
            .to_string();
        assert_eq!(&id[14..15], "4", "{id}");
        assert!(matches!(&id[19..20], "8" | "9" | "a" | "b"), "{id}");
    }
}
