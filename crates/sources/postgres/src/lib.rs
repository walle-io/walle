#![doc = "walle Postgres source built on supabase/etl"]

pub mod convert;
mod destination;
mod seed;
mod slot_stats;
mod source;
mod store;
mod union;

pub use slot_stats::{SlotStats, slot_stats};
pub use source::{MemoryBackpressure, PostgresSource, PostgresSourceConfig};
