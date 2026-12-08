//! The `sqs` sink: each change is one Amazon SQS message, sent with `SendMessageBatch`.
//!
//! Delivery runs in waves ([`walle_core::sink::waves`]): wave *n* holds the *n*-th change of every
//! key, packed into requests of at most 10 entries and `max_message_bytes`, and a key's next
//! change is sent only once its previous one was accepted. On a FIFO queue (its name ends in
//! `.fifo`) each message carries `MessageGroupId` (the change's key token, or
//! `route.message_group_id`) and `MessageDeduplicationId` (the idempotency key), so per-key order
//! holds in the queue and a redelivery within SQS's 5-minute window is not stored twice. Every
//! entry gets its own outcome from the response's `Successful` and `Failed` lists.

mod check;
mod config;
mod sink;

pub use config::SqsConfig;
pub use sink::{SqsSink, SqsSinkFactory};
