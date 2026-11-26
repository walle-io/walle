//! Kafka sink: produces each change as one record to Apache Kafka.

mod config;
mod record;
mod sink;
#[cfg(feature = "testing")]
pub mod testing;

pub use config::*;
pub use record::{
    HEADER_BACKFILL_ID, HEADER_IDEMPOTENCY_KEY, HEADER_OP, HEADER_ORIGIN, HEADER_PAYLOAD_VERSION,
    HEADER_SCHEMA_VERSION, HEADER_SOURCE, HEADER_TRACEPARENT, TopicTemplate, valid_topic_name,
};
pub use sink::{KafkaSink, KafkaSinkFactory};
