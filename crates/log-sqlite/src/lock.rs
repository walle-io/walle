//! One process per data file (S6): an exclusive OS lock on `<db file>.lock`, held for the
//! process's lifetime. The OS releases it when the process dies, `kill -9` included.

use std::fs::{File, TryLockError};

use crate::db::SqliteError;
use crate::url::SqliteUrl;

/// The held lock on `<db file>.lock`; released on drop.
///
/// The lock is `flock(2)` (`File::try_lock`), which belongs to the open file description, not to
/// the descriptor or the process: it is released when the last descriptor referring to that
/// description closes. A child process forked or spawned while this file is open holds a copy of
/// its descriptor until the child's `exec` closes it (`O_CLOEXEC`), so for that short window the
/// lock outlives a drop here, and an immediate re-acquire in the same process sees it held.
/// `walle run` spawns nothing, so this only matters to tests that spawn processes beside a
/// drop-then-reacquire; they keep the two apart (the spawning lock test lives in its own test
/// binary, `tests/lock_process.rs`). `fcntl` locks are not an alternative: they are per process,
/// so a second acquire in the same process would succeed, and closing any descriptor of the file
/// would drop the lock.
#[derive(Debug)]
pub struct DataFileLock {
    _file: File,
}

impl DataFileLock {
    /// Take the lock without waiting. Creates the lock file and its directory.
    pub fn acquire(url: &SqliteUrl) -> Result<DataFileLock, SqliteError> {
        let lock = url.lock_path();
        let io = |path: &std::path::Path| {
            let path = path.to_owned();
            move |source| SqliteError::Io { path, source }
        };
        if let Some(parent) = lock.parent().filter(|p| !p.as_os_str().is_empty()) {
            std::fs::create_dir_all(parent).map_err(io(parent))?;
        }
        let file = File::options()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&lock)
            .map_err(io(&lock))?;
        match file.try_lock() {
            Ok(()) => Ok(DataFileLock { _file: file }),
            Err(TryLockError::WouldBlock) => Err(SqliteError::Locked {
                db: url.path.clone(),
                lock,
            }),
            Err(TryLockError::Error(source)) => Err(SqliteError::Io { path: lock, source }),
        }
    }
}

#[cfg(test)]
mod tests {
    //! No test of this binary spawns a process (see [`DataFileLock`]): the one that does,
    //! `lock_is_released_when_the_process_dies`, is in `tests/lock_process.rs`.

    use std::path::Path;

    use super::*;

    fn url_in(dir: &Path) -> SqliteUrl {
        SqliteUrl {
            path: dir.join("data/walle.db"),
        }
    }

    #[test]
    fn second_acquire_is_refused_with_the_message() {
        let dir = tempfile::tempdir().unwrap();
        let url = url_in(dir.path());
        let _held = DataFileLock::acquire(&url).unwrap();
        assert!(url.lock_path().is_file());
        let err = DataFileLock::acquire(&url).unwrap_err();
        let db = url.path.display();
        assert_eq!(
            err.to_string(),
            format!("another walle process is running on {db} (lock {db}.lock)")
        );
        assert!(
            matches!(&err, SqliteError::Locked { db, lock } if *db == url.path && *lock == url.lock_path())
        );
    }

    #[test]
    fn lock_is_released_on_drop() {
        let dir = tempfile::tempdir().unwrap();
        let url = url_in(dir.path());
        drop(DataFileLock::acquire(&url).unwrap());
        let _again = DataFileLock::acquire(&url).unwrap();
    }
}
