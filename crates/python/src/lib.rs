//! walle in-process Python functions (plan 16c).
//!
//! [`stubs`] generates the per-table types modules `walle_types.<source>`; it has no pyo3
//! dependency, so it builds in the default feature set and serves `walle types generate`. [`check`] (feature
//! `check`) is the embedded ty checker; [`runtime`] (feature `runtime`) is the embedded CPython
//! interpreter, the per-change API and the batch API (its frames in `arrow`); [`checks`] (feature
//! `check`) is a pipeline's load-time type checks and re-checks on schema changes, without an
//! interpreter; [`step`] (both features) is `PyStep`, walle-core's `PythonStep` over them; [`pool`]
//! (both features) is a process pool's wire and child (plan 16e). The `bench` feature only
//! builds `examples/bench.rs`, the Task 1 measurement harness.

#[cfg(feature = "runtime")]
mod arrow;
#[cfg(feature = "check")]
pub mod check;
#[cfg(feature = "check")]
pub mod checks;
#[cfg(feature = "runtime")]
mod convert;
#[cfg(all(feature = "check", feature = "runtime"))]
pub mod pool;
#[cfg(feature = "runtime")]
pub mod runtime;
#[cfg(all(feature = "check", feature = "runtime"))]
pub mod step;
pub mod stubs;

// Only `examples/bench.rs` uses it without `runtime`; this keeps cargo's unused-dependency
// lint quiet.
#[cfg(all(feature = "bench", not(feature = "runtime")))]
use pyo3_arrow as _;
