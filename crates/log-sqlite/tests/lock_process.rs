//! The data-file lock across processes (S6). In its own test binary on purpose: the test spawns
//! a child process, and a spawn copies every descriptor this process has open into the child
//! until its `exec`. The lock is an `flock`, which lives as long as any copy of its descriptor, so
//! a spawn beside another test's drop-then-reacquire made that re-acquire fail now and then (see
//! [`DataFileLock`]). Nothing else in this binary holds a lock.

use std::io::{BufRead, BufReader};
use std::process::{Child, Command, Stdio};

use walle_log_sqlite::{DataFileLock, SqliteError, SqliteUrl};

/// Set to a database path, makes [`lock_helper_holds_the_lock`] take the lock and sleep.
const HELPER_ENV: &str = "WALLE_LOG_SQLITE_LOCK_HELPER";
/// Printed by the helper once it holds the lock (libtest may print it after the test name).
const HELD: &str = "walle-log-sqlite: lock held";

/// The helper process, killed and reaped when dropped: a failing assertion does not leave it
/// sleeping for two minutes.
struct Helper(Child);

impl Drop for Helper {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[test]
fn lock_is_released_when_the_process_dies() {
    let dir = tempfile::tempdir().unwrap();
    let url = SqliteUrl {
        path: dir.path().join("data/walle.db"),
    };
    let mut child = Helper(
        Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "lock_helper_holds_the_lock",
                "--nocapture",
                "--test-threads=1",
            ])
            .env(HELPER_ENV, &url.path)
            .stdout(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    let stdout = BufReader::new(child.0.stdout.take().unwrap());
    let mut locked = false;
    for line in stdout.lines() {
        if line.unwrap().contains(HELD) {
            locked = true;
            break;
        }
    }
    assert!(locked, "the helper process did not take the lock");
    assert!(matches!(
        DataFileLock::acquire(&url),
        Err(SqliteError::Locked { .. })
    ));
    child.0.kill().unwrap();
    child.0.wait().unwrap();
    let _ours = DataFileLock::acquire(&url).unwrap();
}

/// Not a test on its own: a no-op unless [`HELPER_ENV`] is set, which
/// [`lock_is_released_when_the_process_dies`] does in a child process.
#[test]
fn lock_helper_holds_the_lock() {
    let Some(path) = std::env::var_os(HELPER_ENV) else {
        return;
    };
    let _held = DataFileLock::acquire(&SqliteUrl { path: path.into() }).unwrap();
    println!("{HELD}");
    std::thread::sleep(std::time::Duration::from_secs(120));
}
