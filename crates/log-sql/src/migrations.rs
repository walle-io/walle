//! walle's own migration set in the system DB (schema `walle`, table `walle._sqlx_migrations`):
//! its status and an explicit, guarded apply.

use std::time::Duration;

use sqlx::{Connection, PgConnection};
use walle_core::migrations::{MigrationError, MigrationStatus, compare};

use crate::postgres::{migrate, migrator};

/// The name of walle's migration set in [`MigrationStatus::set`].
pub(crate) const WALLE_SET: &str = "walle";

/// walle's migrations in the system DB at `url`. Read-only: without `walle._sqlx_migrations`
/// every migration is pending, and nothing is created.
pub async fn status(url: &str) -> Result<MigrationStatus, MigrationError> {
    let mut conn = PgConnection::connect(url).await.map_err(backend)?;
    let status = status_on(&mut conn).await;
    conn.close().await.map_err(backend)?;
    status
}

/// Apply walle's pending migrations to the system DB at `url`, waiting at most `lock_wait` for a
/// lock another process holds. Refuses a database that [blocks a
/// start](MigrationStatus::blocks_start). Returns the status afterwards.
pub async fn apply(url: &str, lock_wait: Duration) -> Result<MigrationStatus, MigrationError> {
    let mut conn = PgConnection::connect(url).await.map_err(backend)?;
    status_on(&mut conn).await?.guard()?;
    // `migrate` changes the connection's settings; it is closed afterwards.
    migrate(&mut conn, Some(lock_wait)).await?;
    let status = status_on(&mut conn).await?;
    conn.close().await.map_err(backend)?;
    Ok(status)
}

async fn status_on(conn: &mut PgConnection) -> Result<MigrationStatus, MigrationError> {
    let exists: bool =
        sqlx::query_scalar("SELECT to_regclass('walle._sqlx_migrations') IS NOT NULL")
            .fetch_one(&mut *conn)
            .await
            .map_err(backend)?;
    let applied: Vec<(i64, Vec<u8>)> = match exists {
        true => sqlx::query_as("SELECT version, checksum FROM walle._sqlx_migrations")
            .fetch_all(&mut *conn)
            .await
            .map_err(backend)?,
        false => Vec::new(),
    };
    let migrator = migrator();
    let known: Vec<(i64, &str, Option<&[u8]>)> = migrator
        .iter()
        .filter(|m| !m.migration_type.is_down_migration())
        .map(|m| (m.version, &*m.description, Some(&*m.checksum)))
        .collect();
    Ok(compare(WALLE_SET, &known, &applied))
}

fn backend(e: sqlx::Error) -> MigrationError {
    MigrationError::Backend(e.to_string())
}
