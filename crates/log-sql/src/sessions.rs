//! The web UI's sessions in `walle.sessions` (migration 0014), through tower-sessions-sqlx-store's
//! `PostgresStore`, with one change: `save` only updates a row that exists.
//!
//! tower-sessions saves a session after the request that used it, and `PostgresStore::save` is
//! an upsert. So a request that loaded a session before a concurrent logout would insert it
//! again, and the stolen cookie of a signed-out user would keep working. New sessions are always
//! stored by `create` (tower-sessions calls `save` only for a session that has an id), so an
//! `UPDATE ... WHERE id = $1` loses nothing and never brings an ended session back.

use async_trait::async_trait;
use sqlx::PgPool;
use tower_sessions_core::session::{Id, Record};
use tower_sessions_core::session_store::{self, ExpiredDeletion, SessionStore};
use tower_sessions_sqlx_store::PostgresStore;

/// `walle.sessions`. Cheap to clone.
#[derive(Clone, Debug)]
pub struct PgSessions {
    pool: PgPool,
    store: PostgresStore,
}

impl PgSessions {
    /// The sessions on `pool`. The table comes from walle's migrations; the store's own
    /// `migrate()` is never called.
    pub fn new(pool: PgPool) -> Self {
        let store = PostgresStore::new(pool.clone())
            .with_schema_name("walle")
            .and_then(|store| store.with_table_name("sessions"))
            .expect("walle and sessions are valid identifiers");
        Self { pool, store }
    }
}

fn backend(error: impl std::fmt::Display) -> session_store::Error {
    session_store::Error::Backend(error.to_string())
}

#[async_trait]
impl SessionStore for PgSessions {
    async fn create(&self, record: &mut Record) -> session_store::Result<()> {
        self.store.create(record).await
    }

    /// Updates the row of `record.id`; when there is none (the session ended), nothing.
    async fn save(&self, record: &Record) -> session_store::Result<()> {
        // The same encoding as `PostgresStore`: the whole record, as MessagePack.
        let data = rmp_serde::to_vec(record)
            .map_err(|error| session_store::Error::Encode(error.to_string()))?;
        let updated =
            sqlx::query("UPDATE walle.sessions SET data = $2, expiry_date = $3 WHERE id = $1")
                .bind(record.id.to_string())
                .bind(data)
                .bind(record.expiry_date)
                .execute(&self.pool)
                .await
                .map_err(backend)?;
        if updated.rows_affected() == 0 {
            tracing::debug!("not saving a session that ended meanwhile");
        }
        Ok(())
    }

    async fn load(&self, id: &Id) -> session_store::Result<Option<Record>> {
        self.store.load(id).await
    }

    async fn delete(&self, id: &Id) -> session_store::Result<()> {
        self.store.delete(id).await
    }
}

#[async_trait]
impl ExpiredDeletion for PgSessions {
    async fn delete_expired(&self) -> session_store::Result<()> {
        self.store.delete_expired().await
    }
}
