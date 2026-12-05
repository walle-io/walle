//! Snapshot-watermark backfills: the reconciler, the chunk reader and the manager that drives
//! them.

pub(crate) mod chunk;
pub(crate) mod key;
pub(crate) mod manager;
pub(crate) mod ranges;
pub(crate) mod reconcile;
pub(crate) mod sizing;
pub(crate) mod snapshot;
pub(crate) mod text_codec;
pub(crate) mod throttle;
