//! A pipeline's process pool (plan 16e): walle re-executes itself as `walle python-worker`
//! children that import the pipeline's functions and answer its calls over a Unix socketpair,
//! so a function that crashes, hangs or leaks takes down its child, never walle.
//!
//! [`wire`] is the messages and their framing; [`child`] is the child's side ([`serve`]);
//! [`supervisor`] is the parent's side of one child ([`supervisor::ChildProc`]); [`step`] is the
//! pipeline's `PythonStep` over a pool of them ([`step::PoolStep`]), with its children in
//! `children` and its kill counts in `kills`.

pub mod child;
mod children;
mod kills;
pub mod step;
pub mod supervisor;
pub mod wire;

pub use child::serve;
