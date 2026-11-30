//! NATS JetStream sink: publishes each change as one message to a JetStream stream.
//!
//! `at_most_once` and `at_least_once` share one publish path: every change is a JetStream
//! publish carrying `Nats-Msg-Id` (the hex idempotency key) and, when `stream` is set,
//! `Nats-Expected-Stream`. Within one `deliver`, a change is published only after the previous
//! change of its key was acked `Ok` (per-key stop-and-wait, so per-key order in the stream is
//! exact even across a reconnect); changes of different keys are pipelined, at most
//! `max_in_flight` acks outstanding. Every ack is awaited (at most `ack_timeout_ms`), giving one
//! outcome per change. A key with *k* changes in one batch takes *k* round trips. The first
//! `deliver` connects.
//!
//! `exactly_once` ([`NatsTransactionalSink`]) writes each batch and the partition's offset marker
//! as one JetStream atomic batch; see its module docs.

mod atomic;
mod check;
mod config;
mod conn;
mod message;
mod publish;
mod sink;
mod subject;
#[cfg(feature = "testing")]
pub mod testing;
mod txn;

pub use config::*;
pub use sink::{NatsSink, NatsSinkFactory};
pub use subject::*;
pub use txn::{MAX_TXN_CHANGES, NatsSession, NatsTransactionalSink};
