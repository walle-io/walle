//! SQL-backed implementations of walle's durable internal log (`walle_core::log::LogStore`).

mod postgres;

pub use postgres::PgLog;
