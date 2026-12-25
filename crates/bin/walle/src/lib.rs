//! walle process: CLI, config and the single-process `run`.

pub mod admin;
pub mod backfill;
pub mod check;
pub mod cli;
pub mod cluster_cmd;
pub mod config;
pub mod describe;
pub mod dev_cmd;
pub mod dlq;
pub mod docs;
pub mod health;
pub mod heartbeat;
pub mod janitor;
pub mod log_cmd;
pub mod masking;
pub mod migrate;
#[cfg(feature = "python")]
pub mod python;
pub mod reader_ha;
pub mod redact;
pub mod registry;
pub mod replay_cmd;
pub mod replay_runner;
pub mod run;
pub mod sampler;
pub mod schemas;
pub mod shutdown;
pub mod system;
#[cfg(test)]
mod test_spawn;
pub mod token;
pub mod types_cmd;
