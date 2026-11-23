//! Replication slot statistics for the apply slot, read-only.

use std::time::Duration;

use sqlx::{PgConnection, Row};

/// How far a replication slot is behind and whether Postgres still retains its WAL.
#[derive(Debug, Clone, PartialEq)]
pub struct SlotStats {
    /// `pg_current_wal_lsn()` minus the slot's `confirmed_flush_lsn`, in bytes.
    pub lag_bytes: u64,
    /// `pg_stat_replication.flush_lag` of the slot's walsender; reading it needs a role that may
    /// see that view's rows (`pg_read_all_stats`, or the walsender's own role). `None` when no
    /// walsender is attached (the reader is not connected) or Postgres has no flush lag sample yet.
    pub lag_time: Option<Duration>,
    /// `reserved`, `extended`, `unreserved` or `lost`.
    pub wal_status: Option<String>,
    /// WAL the slot can still retain before it is invalidated; `None` when unbounded.
    pub safe_wal_size: Option<i64>,
}

/// `slot`'s statistics in one read-only statement over `pg_replication_slots`,
/// `pg_current_wal_lsn()` and `pg_stat_replication`, or `None` when the slot does not exist in
/// the current database.
pub async fn slot_stats(
    conn: &mut PgConnection,
    slot: &str,
) -> Result<Option<SlotStats>, sqlx::Error> {
    let row = sqlx::query(
        "select coalesce(pg_catalog.pg_wal_lsn_diff(pg_catalog.pg_current_wal_lsn(),
                                                    s.confirmed_flush_lsn), 0)::int8,
                extract(epoch from r.flush_lag)::float8,
                s.wal_status,
                s.safe_wal_size
         from pg_catalog.pg_replication_slots s
         left join pg_catalog.pg_stat_replication r on r.pid = s.active_pid
         where s.slot_name = $1 and s.database = pg_catalog.current_database()",
    )
    .bind(slot)
    .fetch_optional(conn)
    .await?;
    row.map(|row| {
        let lag_bytes: i64 = row.try_get(0)?;
        let lag_time: Option<f64> = row.try_get(1)?;
        Ok(SlotStats {
            lag_bytes: u64::try_from(lag_bytes).unwrap_or(0),
            lag_time: lag_time.map(|s| Duration::from_secs_f64(s.max(0.0))),
            wal_status: row.try_get(2)?,
            safe_wal_size: row.try_get(3)?,
        })
    })
    .transpose()
}
