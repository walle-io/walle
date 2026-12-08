//! Redis Streams sink: appends each change to a stream with `XADD`.
//!
//! [`RedisSink`] sends a batch in waves (at most one change per key per wave), each wave as
//! pipelines of `XADD`s, one pipeline at a time on the sink's multiplexed connection, with one
//! outcome per change. [`RedisConfig`] is the `sink.config` of `kind: redis`.

mod check;
mod config;
mod conn;
mod entry;
mod redact;
mod sink;
#[cfg(feature = "testing")]
pub mod testing;

pub use config::*;
pub use sink::*;
