//! Test-only: keeps child-process spawns apart from data-file lock drop-then-reacquire
//! sequences in this crate's unit-test binary.
//!
//! The data-file lock is an `flock`, which belongs to the open file description
//! ([`walle_log_sqlite::DataFileLock`]). A test that spawns a process (`probe_ignores_proxy_env`
//! re-runs this binary) copies every open descriptor into the child until its `exec` closes them;
//! if another test drops its lock in that window and takes it again at once, the child's copy
//! still holds the lock and the re-acquire fails. So a spawn takes [`spawning`] (exclusive)
//! around the call, which returns only after the child's `exec` (`output()` waits for it to exit),
//! and a test that drops a lock and takes it again takes [`reacquiring`] (shared) from before it
//! first takes the lock until after the re-acquire. Deterministic: no retries, no sleeps.

use std::sync::{PoisonError, RwLock, RwLockReadGuard, RwLockWriteGuard};

static SPAWN: RwLock<()> = RwLock::new(());

/// Held around a child-process spawn: no lock drop-then-reacquire runs meanwhile.
pub(crate) fn spawning() -> RwLockWriteGuard<'static, ()> {
    SPAWN.write().unwrap_or_else(PoisonError::into_inner)
}

/// Held from before a test first takes a data-file lock until after it takes it again: no
/// child process is spawned meanwhile.
pub(crate) fn reacquiring() -> RwLockReadGuard<'static, ()> {
    SPAWN.read().unwrap_or_else(PoisonError::into_inner)
}
