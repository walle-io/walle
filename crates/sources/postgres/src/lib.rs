#![doc = "walle Postgres source built on supabase/etl"]

pub mod convert;
mod destination;
mod seed;
mod source;

pub use source::{MemoryBackpressure, PostgresSource, PostgresSourceConfig};
