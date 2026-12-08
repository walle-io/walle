//! The `sns` sink: each change is one Amazon SNS message, published with `PublishBatch`.
//!
//! Delivery runs in waves ([`walle_core::sink::waves`]) exactly as for SQS: wave *n* holds the
//! *n*-th change of every key, packed into requests of at most 10 entries and `max_message_bytes`,
//! and a key's next change is sent only once its previous one was accepted. On a FIFO topic (its
//! name ends in `.fifo`) each message carries `MessageGroupId` (the change's key token, or
//! `route.message_group_id`) and `MessageDeduplicationId` (the idempotency key). Every entry gets
//! its own outcome from the response's `Successful` and `Failed` lists. A route
//! `message_group_id` on a standard topic is `Fatal`: SNS standard topics reject it.

mod check;
mod config;
mod sink;

pub use config::SnsConfig;
pub use sink::{SnsSink, SnsSinkFactory};
