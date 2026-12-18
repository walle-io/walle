//! `walle dev` as a process, on a SQLite system DB (no Docker).

use std::fs::File;
use std::path::Path;
use std::process::{Command, ExitStatus, Stdio};
use std::time::{Duration, Instant};

/// Longest a command may take here: these finish in well under a second.
const BOUND: Duration = Duration::from_secs(60);

/// A config with pipeline `p` on a SQLite system DB in `dir`; the source is never reached.
fn config(dir: &Path) -> std::path::PathBuf {
    let path = dir.join("walle.yaml");
    std::fs::write(
        &path,
        format!(
            "system_db: \"sqlite://{}\"
log: {{ partitions: 1 }}
sources:
  - {{ id: s, kind: postgres, connection: 'postgres://r@127.0.0.1:1/app', publication: p }}
pipelines:
  - {{ id: p, source: s, sink: {{ kind: stdout }} }}
",
            dir.join("walle.db").display()
        ),
    )
    .unwrap();
    path
}

/// Runs walle with `args` in `dir`, its output in files there (a pipe it fills would block it),
/// killed past [`BOUND`]: (status, stdout, stderr), or `None` when it did not finish.
fn walle(dir: &Path, args: &[&str]) -> Option<(ExitStatus, String, String)> {
    let (out, err) = (dir.join("out"), dir.join("err"));
    let mut child = Command::new(env!("CARGO_BIN_EXE_walle"))
        .args(args)
        .current_dir(dir)
        .stdin(Stdio::null())
        .stdout(File::create(&out).unwrap())
        .stderr(File::create(&err).unwrap())
        .spawn()
        .unwrap();
    let deadline = Instant::now() + BOUND;
    let status = loop {
        if let Some(status) = child.try_wait().unwrap() {
            break status;
        }
        if Instant::now() > deadline {
            child.kill().unwrap();
            child.wait().unwrap();
            return None;
        }
        std::thread::sleep(Duration::from_millis(20));
    };
    let read = |path| std::fs::read_to_string(path).unwrap();
    Some((status, read(&out), read(&err)))
}

/// `walle dev run` completes while other threads log: here SQLite's connection threads log each
/// statement at debug (under `walle run`'s python feature, the function load and the type check
/// thread log at info). The command must not hold the stderr lock while it runs, or they block
/// on it, and the command with them.
#[test]
fn dev_run_completes_while_other_threads_log() {
    let dir = tempfile::tempdir().unwrap();
    let config = config(dir.path());
    let config = config.to_str().unwrap();
    let (status, _, err) = walle(dir.path(), &["--config", config, "migrate"]).expect("migrates");
    assert!(status.success(), "{err}");

    let run = [
        "--config",
        config,
        "--log",
        "debug",
        "dev",
        "run",
        "--pipeline",
        "p",
        "--wait",
        "0s",
    ];
    let Some((status, out, err)) = walle(dir.path(), &run) else {
        panic!("walle dev run did not finish within {BOUND:?}");
    };
    assert!(status.success(), "{err}");
    assert!(out.starts_with("0 samples, newest first"), "{out}");
    // This asserts that SQLite statements were logged, not which thread logged them: the fmt layer
    // `init_logging` builds prints no thread name or id, and the production format is not changed
    // for a test. The statement log is emitted off the main thread: sqlx's SQLite driver runs each
    // connection's statements on its own worker thread. The cross-thread path was proven by the
    // RED run, which hung before the fix (the main thread held the stderr lock while the worker
    // thread's statement log waited on it).
    assert!(err.contains("sqlx::query"), "other threads logged: {err}");
}
