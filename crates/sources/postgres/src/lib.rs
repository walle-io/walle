#![doc = "walle Postgres source built on supabase/etl"]

pub(crate) mod backfill;
pub mod catalog;
pub mod convert;
mod destination;
mod enrich;
pub mod etl_store;
pub mod preflight;
#[cfg(test)]
mod replay_test;
mod seed;
mod slot_stats;
mod source;
mod sqlite_store;
mod state_store;
mod store;
mod union;

pub use backfill::manager::BackfillConfig;
/// The most key ranges a backfill splits a table into.
pub use backfill::manager::MAX_PARALLELISM as MAX_BACKFILL_PARALLELISM;
pub use backfill::throttle::{GroupLimits, LogBacklog, RetentionBacklog, ThrottleConfig};
pub use enrich::{EnrichSpec, EnrichStartError, PgEnricher};
pub use slot_stats::{SlotStats, SlotStatsHandle, slot_stats};
pub use source::{
    InitialSnapshot, MemoryBackpressure, PostgresSource, PostgresSourceConfig, TakeoverPolicy,
};
pub use state_store::StateStoreConfig;

/// The name of the apply-worker replication slot etl creates for the pipeline `pipeline_id` (a
/// source id), as [`PostgresSource::slot_name`] reports it.
pub fn apply_slot_name(pipeline_id: &str) -> String {
    seed::apply_slot_name_lossy(pipeline_id)
}

/// The chunk reader for the crate's integration tests; not a stable API.
#[cfg(feature = "testing")]
#[doc(hidden)]
pub mod backfill_testing {
    pub use crate::backfill::chunk::{ChunkError, ChunkRead, ChunkRequest, ChunkScope, read_chunk};
    pub use crate::backfill::key::KeyRequest;
    pub use crate::backfill::ranges::plan_table_ranges;
    pub use crate::backfill::snapshot::PgSnapshot;
    pub use crate::backfill::throttle::{SignalRequest, SourceSignals, read_signals};
    use bytes::Bytes;
    use etl::{data::Cell, schema::ReplicatedTableSchema};
    pub use walle_core::backfill::RangeSpec;
    use walle_core::{Change, Row};

    use crate::PostgresSource;

    /// The schema the running `source`'s stream last decoded `namespace.table` with.
    pub fn stream_schema(
        source: &PostgresSource,
        namespace: &str,
        table: &str,
    ) -> Option<ReplicatedTableSchema> {
        source
            .reader_link()?
            .stream_schemas
            .get(namespace, table)
            .map(|(schema, _version)| schema)
    }

    /// A source connection like the backfill manager's, from a `postgres://` URL.
    pub async fn connect(url: &str) -> Result<sqlx::PgConnection, sqlx::Error> {
        let config =
            crate::source::pg_connection(url).map_err(|e| sqlx::Error::Configuration(e.into()))?;
        crate::backfill::chunk::connect_source(&config).await
    }

    /// See [`crate::convert::key_for`].
    pub fn key_for(schema: &ReplicatedTableSchema, full_row: &[Cell]) -> Row {
        crate::convert::key_for(schema, full_row)
    }

    /// See [`crate::convert::group_key_with`].
    pub fn group_key_with(change: &mut Change, key: Row) -> Bytes {
        crate::convert::group_key_with(change, key)
    }
}
