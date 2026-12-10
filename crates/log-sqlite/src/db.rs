//! The system DB handle: one SQLite file in WAL mode with fixed durability settings (S1, S13), a
//! one-connection writer pool, a reader pool, and the in-process notifier that replaces
//! Postgres's `LISTEN/NOTIFY`.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use std::time::Duration;

use sqlx::sqlite::{
    SqliteAutoVacuum, SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions, SqliteSynchronous,
};
use sqlx::{Connection, SqliteConnection, SqlitePool};
use tokio::sync::watch;

use crate::url::SqliteUrl;

/// The writer pool's size, minimum and maximum: exactly one connection. Every write in this crate
/// relies on it (one writer, each transaction `BEGIN IMMEDIATE`, nothing to interleave), and so
/// does the ordering of the etl state store's cache reload in `walle-source-postgres`, which reads
/// on this connection to queue behind a cancelled write's in-flight COMMIT. Never raise it: a
/// second writer connection silently reintroduces that race.
pub const WRITER_CONNECTIONS: u32 = 1;

// Raising the constant fails the build, not only the tests.
const _: () = assert!(WRITER_CONNECTIONS == 1);

/// How [`SqliteDb::open`] opens the file.
#[derive(Clone, Copy, Debug)]
pub struct OpenOptions {
    /// Create a missing file (and its directory). `false`: a missing file is
    /// [`SqliteError::Missing`].
    pub create: bool,
    /// Size of the reader pool (callers use `min(partitions + 4, 32)`).
    pub readers: u32,
}

#[derive(Debug, thiserror::Error)]
pub enum SqliteError {
    #[error(
        "the system DB {} does not exist; run `walle migrate` (or start with system_db_migrations: auto) to create it",
        .0.display()
    )]
    Missing(PathBuf),
    #[error(
        "{} is not a walle system DB: it holds tables but no walle migrations; point system_db at a new file (or the right one)",
        .0.display()
    )]
    Foreign(PathBuf),
    #[error(
        "{} is not a SQLite database (or it is damaged); point system_db at a new file (or the right one)",
        .0.display()
    )]
    NotSqlite(PathBuf),
    #[error("another walle process is running on {} (lock {})", db.display(), lock.display())]
    Locked { db: PathBuf, lock: PathBuf },
    #[error(
        "system DB {}: {source}; check that the directory exists and walle may write to it",
        path.display()
    )]
    Io {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error(
        "cannot open the system DB {}: {source}; check that the directory exists and walle may write to it",
        path.display()
    )]
    Open {
        path: PathBuf,
        #[source]
        source: sqlx::Error,
    },
}

/// The system DB: every write goes through [`writer`](Self::writer) (one connection, each
/// transaction `BEGIN IMMEDIATE`), reads through [`reader`](Self::reader).
#[derive(Clone, Debug)]
pub struct SqliteDb {
    path: PathBuf,
    writer: SqlitePool,
    reader: SqlitePool,
    notifier: Notifier,
}

impl SqliteDb {
    /// Open (with `opts.create`, create) the file at `url` with the fixed settings: WAL,
    /// `synchronous = FULL`, `fullfsync` and `checkpoint_fullfsync` on, foreign keys on, a 5 s
    /// busy timeout and incremental auto-vacuum.
    pub async fn open(url: &SqliteUrl, opts: OpenOptions) -> Result<SqliteDb, SqliteError> {
        let path = url.path.clone();
        if opts.create {
            if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
                std::fs::create_dir_all(parent).map_err(|source| SqliteError::Io {
                    path: parent.to_owned(),
                    source,
                })?;
            }
        } else if !path.exists() {
            return Err(SqliteError::Missing(path));
        }
        let open_err = |source| SqliteError::Open {
            path: path.clone(),
            source,
        };
        // Refuse another application's database before the writer's pragmas change its header
        // (journal_mode = WAL is persistent and creates -wal/-shm).
        let non_empty = std::fs::metadata(&path).is_ok_and(|m| m.len() > 0);
        let contents = match probe_at(&path).await {
            _ if !non_empty => Contents::default(),
            Ok(contents) => contents,
            Err(e) if not_a_database(&e) => return Err(SqliteError::NotSqlite(path)),
            Err(e) => return Err(open_err(e)),
        };
        if contents.is_foreign() {
            return Err(SqliteError::Foreign(path));
        }
        let options = connect_options(&path).create_if_missing(opts.create);
        // `auto_vacuum` only before the first table: from then on SQLite keeps the mode in the
        // file's header (and cannot change it there without a VACUUM), while on a database that
        // holds tables the pragma is a write transaction. Sent on every connection, it made every
        // operator command (`walle backfill status`, ...) take the write lock and commit beside a
        // running process, starving that process's single writer (E11).
        let writer_options = if contents.tables == 0 {
            options.clone().auto_vacuum(SqliteAutoVacuum::Incremental)
        } else {
            options.clone()
        };
        // The writer connects first: it creates the file and switches it to WAL before any reader
        // connects. Both bounds are `WRITER_CONNECTIONS`; the minimum keeps the one connection open
        // (`connect_with` opens it eagerly either way, after the probe above).
        let writer = SqlitePoolOptions::new()
            .max_connections(WRITER_CONNECTIONS)
            .min_connections(WRITER_CONNECTIONS)
            .connect_with(writer_options)
            .await
            .map_err(open_err)?;
        let reader = SqlitePoolOptions::new()
            .max_connections(opts.readers.max(1))
            .connect_with(options.create_if_missing(false))
            .await
            .map_err(open_err)?;
        Ok(SqliteDb {
            path,
            writer,
            reader,
            notifier: Notifier::default(),
        })
    }

    /// The single writer connection (`max_connections = 1`).
    pub fn writer(&self) -> &SqlitePool {
        &self.writer
    }

    pub fn reader(&self) -> &SqlitePool {
        &self.reader
    }

    pub fn notifier(&self) -> &Notifier {
        &self.notifier
    }

    pub fn path(&self) -> &Path {
        &self.path
    }
}

/// What a database holds, as [`SqliteDb::open`] needs it before its first write.
#[derive(Clone, Copy, Debug, Default)]
struct Contents {
    /// Tables other than SQLite's own.
    tables: i64,
    /// Whether `_sqlx_migrations` is one of them.
    migrations: bool,
}

impl Contents {
    /// Tables and no `_sqlx_migrations`: another application's database.
    fn is_foreign(self) -> bool {
        self.tables > 0 && !self.migrations
    }
}

/// What the database at `path` holds. Reads over a `read_only` connection with no pragmas that
/// write, so the file is left as it was.
async fn probe_at(path: &Path) -> Result<Contents, sqlx::Error> {
    let options = SqliteConnectOptions::new().filename(path).read_only(true);
    let mut conn = SqliteConnection::connect_with(&options).await?;
    let contents = contents(&mut conn).await;
    conn.close().await?;
    contents
}

/// `error` says the file is not a SQLite database (`SQLITE_NOTADB`, 26) or is damaged
/// (`SQLITE_CORRUPT`, 11), extended codes included.
pub(crate) fn not_a_database(error: &sqlx::Error) -> bool {
    error
        .as_database_error()
        .and_then(|e| e.code())
        .and_then(|code| code.parse::<i32>().ok())
        .is_some_and(|code| matches!(code & 0xff, 11 | 26))
}

/// The database holds tables and no `_sqlx_migrations`: another application's database.
pub(crate) async fn is_foreign(conn: &mut SqliteConnection) -> Result<bool, sqlx::Error> {
    Ok(contents(conn).await?.is_foreign())
}

async fn contents(conn: &mut SqliteConnection) -> Result<Contents, sqlx::Error> {
    let (tables, migrations): (i64, i64) = sqlx::query_as(
        "SELECT count(*), coalesce(sum(name = '_sqlx_migrations'), 0) FROM sqlite_master \
         WHERE type = 'table' AND name NOT LIKE 'sqlite\\_%' ESCAPE '\\'",
    )
    .fetch_one(conn)
    .await?;
    Ok(Contents {
        tables,
        migrations: migrations > 0,
    })
}

/// SQLite's busy timeout on every connection (S1): how long a write waits for another
/// connection's write lock before it fails with "database is locked".
pub(crate) const BUSY_TIMEOUT: Duration = Duration::from_secs(5);

/// The fixed connection settings (S1, S13); not configurable. [`SqliteDb::open`] adds
/// `auto_vacuum` to the writer of a database with no tables yet; sqlx sends it before
/// `journal_mode`, so it takes effect before the first table.
fn connect_options(path: &Path) -> SqliteConnectOptions {
    SqliteConnectOptions::new()
        .filename(path)
        .journal_mode(SqliteJournalMode::Wal)
        .synchronous(SqliteSynchronous::Full)
        .foreign_keys(true)
        .busy_timeout(BUSY_TIMEOUT)
        .pragma("fullfsync", "ON")
        .pragma("checkpoint_fullfsync", "ON")
}

/// In-process change signals, one counter per key (a physical partition; [`u32::MAX`] is
/// reserved for controls). Writers [`notify`](Self::notify) after their transaction commits.
#[derive(Clone, Debug, Default)]
pub struct Notifier {
    keys: Arc<Mutex<HashMap<u32, watch::Sender<u64>>>>,
}

impl Notifier {
    /// A receiver that sees a change on every later [`notify`](Self::notify) of `key`.
    pub fn subscribe(&self, key: u32) -> watch::Receiver<u64> {
        self.keys()
            .entry(key)
            .or_insert_with(|| watch::channel(0).0)
            .subscribe()
    }

    /// Bump `key`'s counter, waking its subscribers. A key nobody subscribed to is a no-op.
    pub fn notify(&self, key: u32) {
        if let Some(sender) = self.keys().get(&key) {
            sender.send_modify(|count| *count = count.wrapping_add(1));
        }
    }

    fn keys(&self) -> std::sync::MutexGuard<'_, HashMap<u32, watch::Sender<u64>>> {
        // The map stays consistent even if a holder panicked: recover it.
        self.keys
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn url_in(dir: &Path, rel: &str) -> SqliteUrl {
        SqliteUrl {
            path: dir.join(rel),
        }
    }

    const CREATE: OpenOptions = OpenOptions {
        create: true,
        readers: 4,
    };

    async fn pragma(pool: &SqlitePool, name: &str) -> String {
        use sqlx::Row;
        let row = sqlx::query(sqlx::AssertSqlSafe(format!("PRAGMA {name}")))
            .fetch_one(pool)
            .await
            .unwrap();
        row.try_get::<i64, _>(0)
            .map(|v| v.to_string())
            .or_else(|_| row.try_get::<String, _>(0))
            .unwrap()
    }

    #[tokio::test]
    async fn pragmas_are_set() {
        let dir = tempfile::tempdir().unwrap();
        let db = SqliteDb::open(&url_in(dir.path(), "walle.db"), CREATE)
            .await
            .unwrap();
        for pool in [db.writer(), db.reader()] {
            assert_eq!(pragma(pool, "journal_mode").await, "wal");
            assert_eq!(pragma(pool, "synchronous").await, "2");
            assert_eq!(pragma(pool, "foreign_keys").await, "1");
            assert_eq!(pragma(pool, "busy_timeout").await, "5000");
            assert_eq!(pragma(pool, "fullfsync").await, "1");
            assert_eq!(pragma(pool, "checkpoint_fullfsync").await, "1");
        }
        // On a fresh, empty file `auto_vacuum` reports a connection's pending value, not the
        // header's: the writer's, which sets it before the first table.
        assert_eq!(pragma(db.writer(), "auto_vacuum").await, "2");
        // Once the tables exist, a connection that sets no pragmas reads the header: incremental
        // auto-vacuum took effect before the first table (sqlx sends it before journal_mode),
        // which the vacuum depends on (S1). Reopened, both pools read it from the header too.
        crate::migrations::apply(&db).await.unwrap();
        db.writer().close().await;
        db.reader().close().await;
        let reopened = SqliteDb::open(&url_in(dir.path(), "walle.db"), CREATE)
            .await
            .unwrap();
        for pool in [reopened.writer(), reopened.reader()] {
            assert_eq!(pragma(pool, "auto_vacuum").await, "2");
        }
        reopened.writer().close().await;
        reopened.reader().close().await;
        let plain = SqliteConnectOptions::new().filename(dir.path().join("walle.db"));
        let mut conn = SqliteConnection::connect_with(&plain).await.unwrap();
        let auto_vacuum: i64 = sqlx::query_scalar("PRAGMA auto_vacuum")
            .fetch_one(&mut conn)
            .await
            .unwrap();
        assert_eq!(
            auto_vacuum, 2,
            "the database header has incremental auto-vacuum"
        );
        conn.close().await.unwrap();
    }

    /// Opening an existing system DB writes nothing: it opens at once while another connection
    /// (a running `walle run`) holds the write lock, and that connection sees no commit. Before
    /// E11 every connection sent `auto_vacuum`, a write transaction on a database with tables, so
    /// each operator command queued for the write lock (failing after the busy timeout).
    #[tokio::test]
    async fn opening_an_existing_file_writes_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let url = url_in(dir.path(), "walle.db");
        let running = SqliteDb::open(&url, CREATE).await.unwrap();
        crate::migrations::apply(&running).await.unwrap();
        let mut held = running.writer().acquire().await.unwrap();
        async fn data_version(conn: &mut SqliteConnection) -> i64 {
            sqlx::query_scalar("PRAGMA data_version")
                .fetch_one(conn)
                .await
                .unwrap()
        }
        let before = data_version(&mut held).await;
        sqlx::query("BEGIN IMMEDIATE")
            .execute(&mut *held)
            .await
            .unwrap();

        let opened = tokio::time::timeout(
            Duration::from_secs(2),
            SqliteDb::open(
                &url,
                OpenOptions {
                    create: false,
                    readers: 2,
                },
            ),
        )
        .await
        .expect("opening waited for the write lock")
        .unwrap();
        let tables: i64 = sqlx::query_scalar("SELECT count(*) FROM sqlite_master")
            .fetch_one(opened.reader())
            .await
            .unwrap();
        assert!(tables > 0);
        opened.writer().close().await;
        opened.reader().close().await;

        sqlx::query("ROLLBACK").execute(&mut *held).await.unwrap();
        assert_eq!(
            data_version(&mut held).await,
            before,
            "another connection committed while opening"
        );
    }

    /// A file that is not SQLite at all gets a hint that names the fix, whether or not `create`
    /// is set, and is left as it was.
    #[tokio::test]
    async fn non_sqlite_file_is_refused_with_the_hint() {
        let dir = tempfile::tempdir().unwrap();
        let url = url_in(dir.path(), "walle.db");
        let bytes = b"these bytes are not a SQLite database\n".repeat(200);
        std::fs::write(&url.path, &bytes).unwrap();
        for create in [false, true] {
            let err = SqliteDb::open(&url, OpenOptions { create, readers: 1 })
                .await
                .unwrap_err();
            assert!(matches!(&err, SqliteError::NotSqlite(path) if *path == url.path));
            assert_eq!(
                err.to_string(),
                format!(
                    "{} is not a SQLite database (or it is damaged); point system_db at a new \
                     file (or the right one)",
                    url.path.display()
                )
            );
        }
        assert_eq!(std::fs::read(&url.path).unwrap(), bytes);
        assert!(!dir.path().join("walle.db-wal").exists());
        assert!(!dir.path().join("walle.db-shm").exists());
    }

    #[tokio::test]
    async fn writer_pool_has_one_connection() {
        let dir = tempfile::tempdir().unwrap();
        let db = SqliteDb::open(&url_in(dir.path(), "walle.db"), CREATE)
            .await
            .unwrap();
        assert_eq!(WRITER_CONNECTIONS, 1, "never raise the writer pool's size");
        assert_eq!(db.writer().options().get_max_connections(), 1);
        assert_eq!(db.writer().options().get_min_connections(), 1);
        let held = db.writer().acquire().await.unwrap();
        assert!(db.writer().try_acquire().is_none());
        drop(held);
        assert_eq!(db.reader().options().get_max_connections(), 4);
    }

    #[tokio::test]
    async fn open_creates_missing_parent_directory() {
        let dir = tempfile::tempdir().unwrap();
        let url = url_in(dir.path(), "a/b c/walle.db");
        let db = SqliteDb::open(&url, CREATE).await.unwrap();
        assert!(url.path.is_file());
        assert_eq!(db.path(), url.path);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn open_reports_unwritable_directory() {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir().unwrap();
        let ro = dir.path().join("ro");
        std::fs::create_dir(&ro).unwrap();
        std::fs::set_permissions(&ro, std::fs::Permissions::from_mode(0o500)).unwrap();
        // root ignores directory permissions.
        if std::fs::File::create(ro.join("probe")).is_ok() {
            eprintln!("skipped: running as root");
            return;
        }
        for rel in ["ro/walle.db", "ro/sub/walle.db"] {
            let url = url_in(dir.path(), rel);
            let err = SqliteDb::open(&url, CREATE).await.unwrap_err();
            let shown = err.to_string();
            let named = match rel {
                "ro/walle.db" => url.path.clone(),
                _ => ro.join("sub"),
            };
            assert!(
                shown.contains(&named.display().to_string()),
                "{rel}: {shown}"
            );
        }
        std::fs::set_permissions(&ro, std::fs::Permissions::from_mode(0o700)).unwrap();
    }

    #[tokio::test]
    async fn missing_file_without_create_is_an_error() {
        let dir = tempfile::tempdir().unwrap();
        let url = url_in(dir.path(), "walle.db");
        let err = SqliteDb::open(
            &url,
            OpenOptions {
                create: false,
                readers: 1,
            },
        )
        .await
        .unwrap_err();
        assert!(matches!(&err, SqliteError::Missing(path) if *path == url.path));
        assert!(!url.path.exists());
    }

    #[tokio::test]
    async fn notifier_wakes_subscribers_of_its_key_only() {
        let notifier = Notifier::default();
        let mut one = notifier.subscribe(1);
        let also_one = notifier.subscribe(1);
        let two = notifier.subscribe(2);
        let controls = notifier.subscribe(u32::MAX);
        notifier.notify(1);
        tokio::time::timeout(Duration::from_secs(5), one.changed())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(*one.borrow_and_update(), 1);
        assert!(also_one.has_changed().unwrap());
        assert!(!two.has_changed().unwrap());
        assert!(!controls.has_changed().unwrap());
        notifier.notify(u32::MAX);
        assert!(controls.has_changed().unwrap());
        assert!(!two.has_changed().unwrap());
        // Notifying a key nobody subscribed to is fine.
        notifier.notify(7);
    }
}
