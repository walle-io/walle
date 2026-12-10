//! Test-only crate: Docker end-to-end tests of `exactly_once` delivery that span a system DB
//! backend (Postgres, SQLite) and a transactional sink (Kafka, NATS JetStream), driving
//! `walle_worker::Worker` directly. The tests are in `tests/`; this library is empty.
//!
//! They live outside the `walle` package so its CI group stays within its time limit. Run with
//! `cargo test -p walle-eos-e2e -- --ignored`.
