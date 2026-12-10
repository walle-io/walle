//! The web UI's sessions on SQLite (table `sessions`, migration `0007_sessions_etl.sql`, S9),
//! mirroring `PgSessions`: the same record encoding as tower-sessions-sqlx-store (the whole
//! record, as MessagePack) and the same update-only `save`.
//!
//! tower-sessions saves a session after the request that used it. An upsert there would let a
//! request that loaded a session before a concurrent logout insert it again, and the stolen
//! cookie of a signed-out user would keep working. New sessions are always stored by `create`
//! (tower-sessions calls `save` only for a session that has an id), so an `UPDATE ... WHERE id`
//! loses nothing and never brings an ended session back.
//!
//! `expiry_date` is stored as unix microseconds and compared with the process clock.
//! tower-sessions-sqlx-store's own `sqlite` feature is not used: it enables sqlx's full `sqlite`
//! feature set (S1).

use async_trait::async_trait;
use tower_sessions_core::session::{Id, Record};
use tower_sessions_core::session_store::{self, ExpiredDeletion, SessionStore};

use crate::db::SqliteDb;
use crate::log::{BEGIN, now_micros};

/// SQLite-backed session store. Cheap to clone.
#[derive(Clone, Debug)]
pub struct SqliteSessions {
    db: SqliteDb,
}

impl SqliteSessions {
    /// The sessions of an open, migrated system DB.
    pub fn new(db: SqliteDb) -> Self {
        SqliteSessions { db }
    }
}

fn backend(error: impl std::fmt::Display) -> session_store::Error {
    session_store::Error::Backend(error.to_string())
}

fn encode(record: &Record) -> session_store::Result<Vec<u8>> {
    rmp_serde::to_vec(record).map_err(|error| session_store::Error::Encode(error.to_string()))
}

/// `record`'s expiry as unix microseconds (clamped to `i64`).
fn expiry_micros(record: &Record) -> i64 {
    let micros = record.expiry_date.unix_timestamp_nanos() / 1_000;
    i64::try_from(micros).unwrap_or(if micros < 0 { i64::MIN } else { i64::MAX })
}

#[async_trait]
impl SessionStore for SqliteSessions {
    /// Stores a new session, drawing a fresh id while the current one is taken.
    async fn create(&self, record: &mut Record) -> session_store::Result<()> {
        let mut tx = self.db.writer().begin_with(BEGIN).await.map_err(backend)?;
        loop {
            let taken: Option<i64> = sqlx::query_scalar("SELECT 1 FROM sessions WHERE id = ?1")
                .bind(record.id.to_string())
                .fetch_optional(&mut *tx)
                .await
                .map_err(backend)?;
            if taken.is_none() {
                break;
            }
            record.id = Id::default();
        }
        sqlx::query("INSERT INTO sessions (id, data, expiry_date) VALUES (?1, ?2, ?3)")
            .bind(record.id.to_string())
            .bind(encode(record)?)
            .bind(expiry_micros(record))
            .execute(&mut *tx)
            .await
            .map_err(backend)?;
        tx.commit().await.map_err(backend)
    }

    /// Updates the row of `record.id`; when there is none (the session ended), nothing.
    async fn save(&self, record: &Record) -> session_store::Result<()> {
        let data = encode(record)?;
        let mut tx = self.db.writer().begin_with(BEGIN).await.map_err(backend)?;
        let updated = sqlx::query("UPDATE sessions SET data = ?2, expiry_date = ?3 WHERE id = ?1")
            .bind(record.id.to_string())
            .bind(data)
            .bind(expiry_micros(record))
            .execute(&mut *tx)
            .await
            .map_err(backend)?;
        tx.commit().await.map_err(backend)?;
        if updated.rows_affected() == 0 {
            tracing::debug!("not saving a session that ended meanwhile");
        }
        Ok(())
    }

    /// The session of `id`, unless it has expired.
    async fn load(&self, id: &Id) -> session_store::Result<Option<Record>> {
        let data: Option<Vec<u8>> =
            sqlx::query_scalar("SELECT data FROM sessions WHERE id = ?1 AND expiry_date > ?2")
                .bind(id.to_string())
                .bind(now_micros())
                .fetch_optional(self.db.reader())
                .await
                .map_err(backend)?;
        data.map(|data| {
            rmp_serde::from_slice(&data)
                .map_err(|error| session_store::Error::Decode(error.to_string()))
        })
        .transpose()
    }

    async fn delete(&self, id: &Id) -> session_store::Result<()> {
        let mut tx = self.db.writer().begin_with(BEGIN).await.map_err(backend)?;
        sqlx::query("DELETE FROM sessions WHERE id = ?1")
            .bind(id.to_string())
            .execute(&mut *tx)
            .await
            .map_err(backend)?;
        tx.commit().await.map_err(backend)
    }
}

#[async_trait]
impl ExpiredDeletion for SqliteSessions {
    /// Deletes every session whose expiry has passed.
    async fn delete_expired(&self) -> session_store::Result<()> {
        let mut tx = self.db.writer().begin_with(BEGIN).await.map_err(backend)?;
        sqlx::query("DELETE FROM sessions WHERE expiry_date < ?1")
            .bind(now_micros())
            .execute(&mut *tx)
            .await
            .map_err(backend)?;
        tx.commit().await.map_err(backend)
    }
}
