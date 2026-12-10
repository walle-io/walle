//! `SqliteSessions` on temporary files (no Docker): the same contract `PgSessions` keeps, an
//! update-only `save` included.

use std::collections::HashMap;
use std::time::Duration;

use cookie::time::OffsetDateTime;
use tempfile::TempDir;
use tower_sessions_core::session::{Id, Record};
use tower_sessions_core::session_store::{ExpiredDeletion, SessionStore};
use walle_log_sqlite::{OpenOptions, SqliteDb, SqliteSessions, SqliteUrl, migrations};

/// A fresh, migrated system DB's sessions. Keep the `TempDir` as long as the store.
async fn fresh() -> (TempDir, SqliteSessions) {
    let dir = tempfile::tempdir().expect("temp dir");
    let url = SqliteUrl {
        path: dir.path().join("walle.db"),
    };
    let db = SqliteDb::open(
        &url,
        OpenOptions {
            create: true,
            readers: 2,
        },
    )
    .await
    .expect("open the system DB");
    migrations::apply(&db).await.expect("migrate");
    (dir, SqliteSessions::new(db))
}

/// A record expiring at `expiry`, holding `value` under `k`.
fn record(expiry: OffsetDateTime, value: &str) -> Record {
    let mut data = HashMap::new();
    data.insert("k".to_owned(), serde_json::json!(value));
    Record {
        id: Id::default(),
        data,
        expiry_date: expiry,
    }
}

fn in_an_hour() -> OffsetDateTime {
    OffsetDateTime::now_utc() + HOUR
}

fn an_hour_ago() -> OffsetDateTime {
    OffsetDateTime::now_utc() - HOUR
}

const HOUR: Duration = Duration::from_secs(3600);

#[tokio::test]
async fn create_load_round_trip() {
    let (_dir, store) = fresh().await;
    let mut rec = record(in_an_hour(), "v1");
    store.create(&mut rec).await.expect("create");
    let loaded = store.load(&rec.id).await.expect("load").expect("stored");
    assert_eq!(loaded.id, rec.id);
    assert_eq!(loaded.data, rec.data);
    // MessagePack keeps the expiry to the nanosecond.
    assert_eq!(loaded.expiry_date, rec.expiry_date);

    // `save` updates an existing session.
    rec.data.insert("k".to_owned(), serde_json::json!("v2"));
    store.save(&rec).await.expect("save");
    let loaded = store.load(&rec.id).await.expect("load").expect("stored");
    assert_eq!(loaded.data["k"], serde_json::json!("v2"));

    // An unknown id loads nothing; an expired session loads nothing.
    assert!(store.load(&Id::default()).await.expect("load").is_none());
    let mut expired = record(an_hour_ago(), "old");
    store.create(&mut expired).await.expect("create");
    assert!(store.load(&expired.id).await.expect("load").is_none());

    // `create` draws a fresh id when the record's is taken.
    let mut clash = record(in_an_hour(), "other");
    clash.id = rec.id;
    store.create(&mut clash).await.expect("create");
    assert_ne!(clash.id, rec.id);
    let first = store.load(&rec.id).await.expect("load").expect("kept");
    assert_eq!(first.data["k"], serde_json::json!("v2"));
}

#[tokio::test]
async fn save_does_not_resurrect_a_deleted_session() {
    let (_dir, store) = fresh().await;
    let mut rec = record(in_an_hour(), "v1");
    store.create(&mut rec).await.expect("create");
    store.delete(&rec.id).await.expect("delete");
    assert!(store.load(&rec.id).await.expect("load").is_none());

    // A request that loaded the session before the logout saves it afterwards.
    store.save(&rec).await.expect("save is not an error");
    assert!(store.load(&rec.id).await.expect("load").is_none());

    // Nor does `save` insert a session that was never created.
    let never = record(in_an_hour(), "never");
    store.save(&never).await.expect("save");
    assert!(store.load(&never.id).await.expect("load").is_none());
}

#[tokio::test]
async fn delete_expired_removes_only_expired() {
    let (_dir, store) = fresh().await;
    let mut live = record(in_an_hour(), "live");
    let mut expired = record(an_hour_ago(), "expired");
    store.create(&mut live).await.expect("create");
    store.create(&mut expired).await.expect("create");

    store.delete_expired().await.expect("delete expired");

    assert!(store.load(&live.id).await.expect("load").is_some());
    // The expired row is gone, not merely unloadable: `save` cannot bring it back.
    expired.expiry_date = in_an_hour();
    store.save(&expired).await.expect("save");
    assert!(store.load(&expired.id).await.expect("load").is_none());
}
