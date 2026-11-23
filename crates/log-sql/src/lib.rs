//! SQL-backed implementations of walle's durable internal log (`walle_core::log::LogStore`) and
//! parking store (`walle_core::parking::ParkingStore`).

mod parking;
mod postgres;

pub use parking::PgParking;
pub use postgres::PgLog;
