//! walle's system DB in one SQLite file (single-container mode): the `sqlite:` URL, the database
//! handle with its fixed durability settings, the data-file lock that keeps a second process off
//! the file, walle's SQLite migration set, the log ([`SqliteLog`]) with its retention, and the
//! stores beside it (audit, instances, controls, schemas, parking, backfills, replays, sessions).

pub mod audit;
pub mod backfills;
pub mod controls;
pub mod db;
pub mod instances;
pub mod lock;
pub mod log;
pub mod migrations;
pub mod namespace;
pub mod parking;
pub mod replays;
pub mod retention;
pub mod schemas;
pub mod sessions;
pub mod url;

pub use audit::SqliteAudit;
pub use backfills::SqliteBackfills;
pub use controls::{SqliteControlWatcher, SqliteControls};
pub use db::{Notifier, OpenOptions, SqliteDb, SqliteError, WRITER_CONNECTIONS};
pub use instances::SqliteInstances;
pub use lock::DataFileLock;
pub use log::{SqliteLog, max_recorded_epoch};
pub use namespace::SqliteNamespace;
pub use parking::SqliteParking;
pub use replays::SqliteReplays;
pub use schemas::SqliteSchemaRegistry;
pub use sessions::SqliteSessions;
pub use sqlx::SqlitePool;
pub use url::{SqliteUrl, SqliteUrlError};
