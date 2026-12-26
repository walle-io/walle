//! walle's SQLite migration set (S7): `migrations/` in this crate, recorded in sqlx's
//! `_sqlx_migrations` table, reported with the same [`MigrationStatus`] rules as Postgres.

use sqlx::migrate::{MigrateError, Migrator};
use sqlx::sqlite::SqliteConnectOptions;
use sqlx::{Connection, SqliteConnection};
use walle_core::migrations::{MigrationError, MigrationStatus, compare};

use crate::db::{SqliteDb, SqliteError, is_foreign, not_a_database};
use crate::url::SqliteUrl;

/// The name of walle's migration set in [`MigrationStatus::set`].
pub(crate) const WALLE_SET: &str = "walle";

pub(crate) fn migrator() -> Migrator {
    sqlx::migrate!("./migrations")
}

/// walle's migrations in the open system DB. Read-only.
pub async fn status(db: &SqliteDb) -> Result<MigrationStatus, MigrationError> {
    let mut conn = db.reader().acquire().await.map_err(backend)?;
    status_on(&mut conn).await
}

/// walle's migrations in the system DB at `url`. Read-only: a missing file has every migration
/// pending, and nothing is created.
pub async fn status_at(url: &SqliteUrl) -> Result<MigrationStatus, MigrationError> {
    if !url.path.exists() {
        return Ok(compare(WALLE_SET, &known(&migrator()), &[]));
    }
    let options = SqliteConnectOptions::new()
        .filename(&url.path)
        .read_only(true);
    let not_sqlite = |e: sqlx::Error| match not_a_database(&e) {
        true => MigrationError::Backend(SqliteError::NotSqlite(url.path.clone()).to_string()),
        false => backend(e),
    };
    let mut conn = SqliteConnection::connect_with(&options)
        .await
        .map_err(not_sqlite)?;
    let status = status_on_raw(&mut conn).await.map_err(not_sqlite);
    conn.close().await.map_err(backend)?;
    status
}

/// Apply walle's pending migrations. Refuses a database that [blocks a
/// start](MigrationStatus::blocks_start) and a SQLite file that holds another application's
/// tables, writing nothing to either. Returns the status afterwards.
pub async fn apply(db: &SqliteDb) -> Result<MigrationStatus, MigrationError> {
    let mut conn = db.writer().acquire().await.map_err(backend)?;
    status_on(&mut conn).await?.guard()?;
    // `SqliteDb::open` already refuses a foreign file; checked again in case one was handed a
    // database whose tables appeared after it opened.
    if is_foreign(&mut conn).await.map_err(backend)? {
        return Err(MigrationError::Backend(
            SqliteError::Foreign(db.path().to_owned()).to_string(),
        ));
    }
    migrator()
        .run_direct(None, &mut *conn, false)
        .await
        .map_err(|e| match e {
            MigrateError::VersionMissing(version) => MigrationError::NewerThanBinary {
                set: WALLE_SET,
                versions: vec![version],
            },
            MigrateError::VersionMismatch(version) => MigrationError::Modified {
                set: WALLE_SET,
                versions: vec![version],
            },
            other => MigrationError::Backend(other.to_string()),
        })?;
    status_on(&mut conn).await
}

/// Apply walle's migrations up to and including `version`, nothing later: a database as an older
/// binary left it, for upgrade tests. Not for production use.
#[doc(hidden)]
pub async fn apply_up_to(db: &SqliteDb, version: i64) -> Result<MigrationStatus, MigrationError> {
    let mut conn = db.writer().acquire().await.map_err(backend)?;
    migrator()
        .run_direct(Some(version), &mut *conn, false)
        .await
        .map_err(|e| MigrationError::Backend(e.to_string()))?;
    status_on(&mut conn).await
}

async fn status_on(conn: &mut SqliteConnection) -> Result<MigrationStatus, MigrationError> {
    status_on_raw(conn).await.map_err(backend)
}

/// [`status_on`], with the database error as SQLite returned it.
async fn status_on_raw(conn: &mut SqliteConnection) -> Result<MigrationStatus, sqlx::Error> {
    let exists: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = \
         '_sqlx_migrations')",
    )
    .fetch_one(&mut *conn)
    .await?;
    let applied: Vec<(i64, Vec<u8>)> = match exists {
        true => {
            sqlx::query_as("SELECT version, checksum FROM _sqlx_migrations")
                .fetch_all(&mut *conn)
                .await?
        }
        false => Vec::new(),
    };
    Ok(compare(WALLE_SET, &known(&migrator()), &applied))
}

fn known(migrator: &Migrator) -> Vec<(i64, &str, Option<&[u8]>)> {
    migrator
        .iter()
        .filter(|m| !m.migration_type.is_down_migration())
        .map(|m| (m.version, &*m.description, Some(&*m.checksum)))
        .collect()
}

fn backend(e: sqlx::Error) -> MigrationError {
    MigrationError::Backend(e.to_string())
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use sqlx::{Connection, SqliteConnection};

    use super::*;
    use crate::db::OpenOptions;

    fn url_in(dir: &Path, rel: &str) -> SqliteUrl {
        SqliteUrl {
            path: dir.join(rel),
        }
    }

    async fn open(url: &SqliteUrl, create: bool) -> SqliteDb {
        SqliteDb::open(url, OpenOptions { create, readers: 2 })
            .await
            .unwrap()
    }

    fn known_count() -> usize {
        migrator()
            .iter()
            .filter(|m| !m.migration_type.is_down_migration())
            .count()
    }

    async fn table_exists(db: &SqliteDb, name: &str) -> bool {
        sqlx::query_scalar::<_, i64>(
            "SELECT count(*) FROM sqlite_master WHERE type = 'table' AND name = ?",
        )
        .bind(name)
        .fetch_one(db.reader())
        .await
        .unwrap()
            == 1
    }

    #[tokio::test]
    async fn fresh_status_is_all_pending_and_creates_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let url = url_in(dir.path(), "sub/walle.db");
        let status = status_at(&url).await.unwrap();
        assert_eq!(status.set, "walle");
        assert_eq!(status.applied, 0);
        assert_eq!(status.pending.len(), known_count());
        assert_eq!(status.pending[0].version, 1);
        assert!(!status.blocks_start());
        assert!(!url.path.exists());
        assert!(!dir.path().join("sub").exists());
    }

    #[tokio::test]
    async fn apply_then_status_is_current() {
        let dir = tempfile::tempdir().unwrap();
        let url = url_in(dir.path(), "walle.db");
        let db = open(&url, true).await;
        assert_eq!(status(&db).await.unwrap().pending.len(), known_count());
        let applied = apply(&db).await.unwrap();
        assert!(applied.is_current(), "{applied:?}");
        assert_eq!(applied.applied, known_count());
        assert!(status(&db).await.unwrap().is_current());
        let (kind, created_at): (String, i64) =
            sqlx::query_as("SELECT kind, created_at FROM walle_meta WHERE id = 1")
                .fetch_one(db.reader())
                .await
                .unwrap();
        assert_eq!(kind, "walle-system-db");
        // Unix microseconds: after 2020-01-01, before 2100-01-01.
        assert!((1_577_836_800_000_000..4_102_444_800_000_000).contains(&created_at));
        db.writer().close().await;
        db.reader().close().await;
        assert!(status_at(&url).await.unwrap().is_current());
    }

    #[tokio::test]
    async fn apply_up_to_leaves_the_later_migrations_pending() {
        let dir = tempfile::tempdir().unwrap();
        let url = url_in(dir.path(), "walle.db");
        let db = open(&url, true).await;
        let last = migrator().iter().map(|m| m.version).max().unwrap();
        let older = apply_up_to(&db, last - 1).await.unwrap();
        assert_eq!(older.applied, known_count() - 1);
        let pending: Vec<i64> = older.pending.iter().map(|m| m.version).collect();
        assert_eq!(pending, [last]);
        assert!(!older.blocks_start(), "{older:?}");
        assert!(apply(&db).await.unwrap().is_current());
    }

    /// 0009 reserves `~` for replay groups: a database whose consumer groups contain it is
    /// refused, naming them, and stays as it was.
    #[tokio::test]
    async fn migration_refuses_tilde_groups() {
        let dir = tempfile::tempdir().unwrap();
        let db = open(&url_in(dir.path(), "walle.db"), true).await;
        let older = apply_up_to(&db, 8).await.unwrap();
        for (group, partition) in [("a~b", 0), ("a~b", 1), ("plain", 0), ("~", 0)] {
            sqlx::query(
                "INSERT INTO consumer_offsets (grp, partition, next_offset, epoch, member) \
                 VALUES (?1, ?2, 0, 1, 'm')",
            )
            .bind(group)
            .bind(partition)
            .execute(db.writer())
            .await
            .unwrap();
        }
        let err = apply(&db).await.unwrap_err().to_string();
        assert!(
            err.contains("\"a~b\", \"~\"") && err.contains("reserved for replays"),
            "{err}"
        );
        assert!(!err.contains("plain"), "{err}");
        assert_eq!(status(&db).await.unwrap(), older);
        assert!(!table_exists(&db, "replays").await);
        // Renamed away, the same database migrates.
        sqlx::query("DELETE FROM consumer_offsets WHERE grp LIKE '%~%'")
            .execute(db.writer())
            .await
            .unwrap();
        assert!(apply(&db).await.unwrap().is_current());
        assert!(table_exists(&db, "replays").await);
    }

    /// 0009 cannot know what was trimmed before it, only that it was appended before it.
    #[tokio::test]
    async fn migration_0009_vouches_for_later_times_only() {
        type Row = (i64, Option<i64>, Option<i64>, Option<i64>);
        let dir = tempfile::tempdir().unwrap();
        let db = open(&url_in(dir.path(), "walle.db"), true).await;
        apply_up_to(&db, 8).await.unwrap();
        for sql in [
            "INSERT INTO log_legacy (partition, end_offset, end_byte) VALUES (0, 0, 0), (1, 0, 0)",
            "INSERT INTO log_namespaces (namespace, slot, base, partitions, created_at) \
             VALUES ('', 0, 0, 2, 0), ('src', 1, 2, 2, 0)",
            "INSERT INTO log_starts (partition, start_offset) VALUES (0, 0), (1, 0), (2, 7), (3, 0)",
        ] {
            sqlx::query(sql).execute(db.writer()).await.unwrap();
        }
        let before = crate::log::now_micros();
        assert!(apply(&db).await.unwrap().is_current());
        let after = crate::log::now_micros();
        let rows: Vec<Row> = sqlx::query_as(
            "SELECT partition, trimmed_to, trimmed_newest_us, trimmed_unrecorded_us \
             FROM log_starts ORDER BY 1",
        )
        .fetch_all(db.reader())
        .await
        .unwrap();
        let stamp = rows[2].3.expect("the trimmed partition is stamped");
        // SQLite's clock has milliseconds, and the stamp is rounded up.
        assert!(
            (before..=after + 1000).contains(&stamp),
            "{before} {stamp} {after}"
        );
        let none = |partition| (partition, None, None, None);
        assert_eq!(
            rows,
            [none(0), none(1), (2, Some(7), None, Some(stamp)), none(3)]
        );
    }

    #[tokio::test]
    async fn apply_is_idempotent() {
        let dir = tempfile::tempdir().unwrap();
        let url = url_in(dir.path(), "walle.db");
        let db = open(&url, true).await;
        let first = apply(&db).await.unwrap();
        let second = apply(&db).await.unwrap();
        assert_eq!(first, second);
        assert!(second.is_current());
        let rows: i64 = sqlx::query_scalar("SELECT count(*) FROM walle_meta")
            .fetch_one(db.reader())
            .await
            .unwrap();
        assert_eq!(rows, 1);
    }

    #[tokio::test]
    async fn newer_database_blocks_start() {
        let dir = tempfile::tempdir().unwrap();
        let url = url_in(dir.path(), "walle.db");
        let db = open(&url, true).await;
        // sqlx's own `_sqlx_migrations` layout, with a version this binary does not know.
        sqlx::query(
            "CREATE TABLE _sqlx_migrations (version BIGINT PRIMARY KEY, description TEXT NOT \
             NULL, installed_on TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP, success BOOLEAN \
             NOT NULL, checksum BLOB NOT NULL, execution_time BIGINT NOT NULL)",
        )
        .execute(db.writer())
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO _sqlx_migrations (version, description, success, checksum, \
             execution_time) VALUES (9999, 'from the future', 1, x'00', 0)",
        )
        .execute(db.writer())
        .await
        .unwrap();
        let before = status(&db).await.unwrap();
        assert!(before.blocks_start());
        assert_eq!(before.unknown, [9999]);
        let err = apply(&db).await.unwrap_err();
        assert!(
            matches!(&err, MigrationError::NewerThanBinary { versions, .. } if *versions == [9999]),
            "{err}"
        );
        assert!(!table_exists(&db, "walle_meta").await);
        assert_eq!(status(&db).await.unwrap(), before);
    }

    #[tokio::test]
    async fn foreign_sqlite_file_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        // Another application's SQLite file.
        let url = url_in(dir.path(), "other.db");
        let mut conn = SqliteConnection::connect_with(
            &sqlx::sqlite::SqliteConnectOptions::new()
                .filename(&url.path)
                .create_if_missing(true),
        )
        .await
        .unwrap();
        sqlx::query("CREATE TABLE notes (body TEXT)")
            .execute(&mut conn)
            .await
            .unwrap();
        conn.close().await.unwrap();
        let err = SqliteDb::open(
            &url,
            OpenOptions {
                create: false,
                readers: 2,
            },
        )
        .await
        .unwrap_err();
        assert!(matches!(&err, SqliteError::Foreign(path) if *path == url.path));
        assert_eq!(
            err.to_string(),
            format!(
                "{} is not a walle system DB: it holds tables but no walle migrations; point \
                 system_db at a new file (or the right one)",
                url.path.display()
            )
        );
        // The file is left as it was: still a rollback-journal database, no WAL files, no tables
        // added.
        let mut conn = SqliteConnection::connect_with(
            &sqlx::sqlite::SqliteConnectOptions::new()
                .filename(&url.path)
                .read_only(true),
        )
        .await
        .unwrap();
        let mode: String = sqlx::query_scalar("PRAGMA journal_mode")
            .fetch_one(&mut conn)
            .await
            .unwrap();
        assert_eq!(mode, "delete");
        let tables: Vec<String> =
            sqlx::query_scalar("SELECT name FROM sqlite_master WHERE type = 'table'")
                .fetch_all(&mut conn)
                .await
                .unwrap();
        assert_eq!(tables, ["notes"]);
        conn.close().await.unwrap();
        assert!(!dir.path().join("other.db-wal").exists());
        assert!(!dir.path().join("other.db-shm").exists());

        // An empty file is fine.
        let empty = url_in(dir.path(), "empty.db");
        std::fs::File::create(&empty.path).unwrap();
        let db = open(&empty, false).await;
        assert!(apply(&db).await.unwrap().is_current());

        // So is a fresh path.
        let fresh = url_in(dir.path(), "fresh/walle.db");
        let db = open(&fresh, true).await;
        assert!(apply(&db).await.unwrap().is_current());
    }
}
