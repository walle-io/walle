//! Shared pieces of the SQS and SNS sinks: config, SDK client construction, message attributes
//! and body, the in-sink request retry and the error classification. The two sinks themselves
//! sit behind the `sqs` and `sns` features.

// Without either sink the shared pieces have no user.
#![cfg_attr(not(any(feature = "sqs", feature = "sns")), allow(dead_code))]

mod attrs;
mod batch;
mod body;
#[cfg(any(feature = "sqs", feature = "sns"))]
mod check;
mod classify;
mod client;
mod config;
mod logging;
mod redact;
mod retry;
#[cfg(feature = "sns")]
mod sns;
#[cfg(feature = "sqs")]
mod sqs;
#[cfg(feature = "testing")]
pub mod testing;
#[cfg(all(test, feature = "sqs", feature = "sns"))]
mod wire_tests;

pub use config::{AssumeRole, AwsAuth, AwsConfig};
#[cfg(feature = "sns")]
pub use sns::{SnsConfig, SnsSink, SnsSinkFactory};
#[cfg(feature = "sqs")]
pub use sqs::{SqsConfig, SqsSink, SqsSinkFactory};
