//! Replication slot statistics for the apply slot, read-only, and the [`SlotStatsHandle`] a
//! reader's latest sample is kept in.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use sqlx::{PgConnection, Row};
use walle_core::instances::SlotReport;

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
    /// A walsender holds the slot (`pg_replication_slots.active`).
    pub active: bool,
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
                s.safe_wal_size,
                s.active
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
            active: row.try_get(4)?,
        })
    })
    .transpose()
}

/// The latest slot sample of each source this process reads, shared between the slot sampler
/// that writes it and the heartbeat that reports it (D15); cheap to clone.
#[derive(Clone, Debug, Default)]
pub struct SlotStatsHandle {
    latest: Arc<Mutex<BTreeMap<String, SlotReport>>>,
}

impl SlotStatsHandle {
    pub fn new() -> Self {
        Self::default()
    }

    /// Records `source`'s latest sample of `slot`; `None` when the sample failed or the slot
    /// does not exist, so a stale lag is never reported as current.
    pub fn record(&self, source: &str, slot: &str, stats: Option<&SlotStats>) {
        let report = SlotReport {
            source: source.to_owned(),
            slot: slot.to_owned(),
            lag_bytes: stats.map(|s| s.lag_bytes),
            wal_status: stats.and_then(|s| s.wal_status.clone()),
            active: stats.is_some_and(|s| s.active),
        };
        self.latest
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(source.to_owned(), report);
    }

    /// The latest sample of every source sampled so far, by source id.
    pub fn reports(&self) -> Vec<SlotReport> {
        self.latest
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .values()
            .cloned()
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn handle_keeps_the_latest_sample_per_source() {
        let handle = SlotStatsHandle::new();
        assert!(handle.reports().is_empty());
        let stats = SlotStats {
            lag_bytes: 42,
            lag_time: None,
            wal_status: Some("reserved".into()),
            safe_wal_size: None,
            active: true,
        };
        handle.record("b", "walle_apply_b", Some(&stats));
        handle.record("a", "walle_apply_a", Some(&stats));
        handle.clone().record("a", "walle_apply_a", None);
        assert_eq!(
            handle.reports(),
            vec![
                SlotReport {
                    source: "a".into(),
                    slot: "walle_apply_a".into(),
                    lag_bytes: None,
                    wal_status: None,
                    active: false,
                },
                SlotReport {
                    source: "b".into(),
                    slot: "walle_apply_b".into(),
                    lag_bytes: Some(42),
                    wal_status: Some("reserved".into()),
                    active: true,
                },
            ]
        );
    }
}
