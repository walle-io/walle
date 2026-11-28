//! etl's state-store migration set in the system DB (schema `etl`, table `etl._sqlx_migrations`):
//! its status and an explicit, guarded apply.
//!
//! etl owns these migrations and runs them itself (`PostgresStore::new`), with `ignore_missing`
//! on, so it has no downgrade guard of its own: [`status`] supplies it. Checksums are not
//! compared, since etl owns the files.

use std::time::Duration;

use etl::store::PostgresStore;
use sqlx::{Connection, PgConnection};
use walle_core::migrations::{MigrationError, MigrationStatus, compare};

use crate::source::pg_connection;

/// The name of etl's state-store migration set in [`MigrationStatus::set`].
const ETL_SET: &str = "etl";

/// Version and description of every migration in `etl/migrations/postgres_store` at the pinned
/// etl rev, copied by hand (description: the file name's, underscores as spaces). Update it with
/// the etl pin; the test `etl_store_versions_match_pinned_etl` fails until then.
pub const ETL_STORE_MIGRATIONS: &[(i64, &str)] = &[
    (20250827000000, "base"),
    (20260415090000, "schema storage ddl support"),
    (20260511090000, "replication progress"),
    (20260610120000, "table column default expression"),
    (20260803120000, "composite snapshot ids"),
    (20260810120000, "previous replication mask"),
    (20260813120000, "destination metadata creating status"),
    (20260813120100, "destination metadata creating rows"),
    (20261002120100, "table schema primary key deferrable"),
    (20261029140000, "pipeline id v2"),
    (20261103090000, "backfill pipeline id v2"),
    (20261103120000, "string pipeline keys"),
    (20261104120000, "drop legacy pipeline id"),
];

/// Versions of etl's source migration set (`etl/migrations/source`) at the pinned etl rev. That
/// set shares `etl._sqlx_migrations` when the system DB is also a source's database, so its rows
/// are not store-set candidates. Update it with the etl pin.
const ETL_SOURCE_MIGRATION_VERSIONS: &[i64] = &[
    20260415100000,
    20260724120000,
    20261002120000,
    20261018120000,
    20261109120000,
];

/// The pipeline id the store is opened with to migrate; `PostgresStore::new` reads no state.
const MIGRATE_PIPELINE: &str = "walle-migrate";

/// etl's state-store migrations in the system DB at `url`. Read-only: without
/// `etl._sqlx_migrations` every migration is pending, and nothing is created. Rows of etl's
/// source set are left out; any other version this binary does not know is `unknown`.
pub async fn status(url: &str) -> Result<MigrationStatus, MigrationError> {
    let mut conn = PgConnection::connect(url).await.map_err(backend)?;
    let status = status_on(&mut conn).await;
    conn.close().await.map_err(backend)?;
    status
}

/// Apply etl's pending state-store migrations to the system DB at `url` (and nothing else),
/// giving up after `lock_wait`. Refuses a database that [blocks a
/// start](MigrationStatus::blocks_start). Returns the status afterwards.
///
/// The wait covers etl's whole migration run, lock wait included. etl's own migration connection
/// waits at most 10s for a lock (its default `lock_timeout`), so callers that may run
/// concurrently serialize on a lock of their own first (`walle::migrate` does, bounded by its
/// own wait) and etl's lock is then only briefly contended. A lock wait that runs out, here or in
/// etl, is [`MigrationError::LockTimeout`]. On timeout the run is dropped, which closes its
/// connection and so releases its lock; every migration runs in a transaction of its own, so
/// none is left half-applied.
pub async fn apply(url: &str, lock_wait: Duration) -> Result<MigrationStatus, MigrationError> {
    status(url).await?.guard()?;
    let config = pg_connection(url).map_err(|e| MigrationError::Backend(e.to_string()))?;
    match tokio::time::timeout(lock_wait, PostgresStore::new(MIGRATE_PIPELINE, config)).await {
        Err(_) => return Err(MigrationError::LockTimeout(lock_wait)),
        Ok(Err(e)) if is_lock_timeout(&e) => return Err(MigrationError::LockTimeout(lock_wait)),
        Ok(Err(e)) => return Err(MigrationError::Backend(e.to_string())),
        Ok(Ok(_store)) => {}
    }
    status(url).await
}

async fn status_on(conn: &mut PgConnection) -> Result<MigrationStatus, MigrationError> {
    let exists: bool = sqlx::query_scalar("SELECT to_regclass('etl._sqlx_migrations') IS NOT NULL")
        .fetch_one(&mut *conn)
        .await
        .map_err(backend)?;
    let applied: Vec<(i64, Vec<u8>)> = match exists {
        true => sqlx::query_as("SELECT version, checksum FROM etl._sqlx_migrations")
            .fetch_all(&mut *conn)
            .await
            .map_err(backend)?,
        false => Vec::new(),
    };
    let applied: Vec<(i64, Vec<u8>)> = applied
        .into_iter()
        .filter(|(version, _)| !ETL_SOURCE_MIGRATION_VERSIONS.contains(version))
        .collect();
    let known: Vec<(i64, &str, Option<&[u8]>)> = ETL_STORE_MIGRATIONS
        .iter()
        .map(|(version, description)| (*version, *description, None))
        .collect();
    Ok(compare(ETL_SET, &known, &applied))
}

/// Whether Postgres's `lock_not_available` (SQLSTATE `55P03`, `lock_timeout` ran out) is in
/// `e`'s source chain.
fn is_lock_timeout(e: &(dyn std::error::Error + 'static)) -> bool {
    std::iter::successors(Some(e), |e| e.source()).any(|e| {
        e.downcast_ref::<sqlx::Error>()
            .and_then(sqlx::Error::as_database_error)
            .and_then(|e| e.code())
            .is_some_and(|code| code == "55P03")
    })
}

fn backend(e: sqlx::Error) -> MigrationError {
    MigrationError::Backend(e.to_string())
}

#[cfg(test)]
mod tests {
    use sqlx::{Connection, PgConnection};
    use walle_testkit::pg::PgContainer;

    use super::*;

    /// The source set's versions match the pinned etl's, so its rows are never mistaken for
    /// unknown store migrations.
    #[tokio::test]
    #[ignore = "needs Docker"]
    async fn etl_source_versions_match_pinned_etl() {
        let pg = PgContainer::start().await;
        pg.create_db("etl_source_set").await;
        let url = pg.url("etl_source_set");
        etl::migrations::run_source_migrations(&pg_connection(&url).expect("url"))
            .await
            .expect("source migrations");
        let mut conn = PgConnection::connect(&url).await.expect("connect");
        let versions: Vec<i64> =
            sqlx::query_scalar("SELECT version FROM etl._sqlx_migrations ORDER BY version")
                .fetch_all(&mut conn)
                .await
                .expect("versions");
        assert_eq!(versions, ETL_SOURCE_MIGRATION_VERSIONS);
        // The source set alone is not a store migration.
        let status = status_on(&mut conn).await.expect("status");
        assert!(status.unknown.is_empty(), "{status:?}");
        assert_eq!(status.pending.len(), ETL_STORE_MIGRATIONS.len());
    }
}
