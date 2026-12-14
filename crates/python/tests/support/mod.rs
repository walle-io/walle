//! Shared by the Python integration tests (Task 5's per-change API, Task 7's batch API).
#![allow(dead_code)]

pub mod values;

use std::path::PathBuf;
use std::sync::OnceLock;

use walle_python::runtime::{LoadError, Loaded, Python};

/// The SDK's uv environment (`cd python/walle-sdk && uv sync --python 3.15`), or
/// `WALLE_PYTHON_VENV`.
pub fn venv() -> PathBuf {
    std::env::var_os("WALLE_PYTHON_VENV").map_or_else(
        || PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../python/walle-sdk/.venv"),
        PathBuf::from,
    )
}

/// The process's interpreter, started once.
pub fn python() -> &'static Python {
    static PYTHON: OnceLock<Python> = OnceLock::new();
    PYTHON.get_or_init(|| Python::start(&venv()).expect("interpreter start"))
}

/// A directory for the test functions, alive for the whole test run.
fn dir() -> &'static tempfile::TempDir {
    static DIR: OnceLock<tempfile::TempDir> = OnceLock::new();
    DIR.get_or_init(|| tempfile::tempdir().expect("tempdir"))
}

/// Writes `source` to `<module>.py` (module names must be unique per test binary) and loads
/// `function`.
pub fn load(module: &str, source: &str, function: &str) -> Result<Loaded, LoadError> {
    let path = dir().path().join(format!("{module}.py"));
    std::fs::write(&path, source).unwrap();
    python().load(&path, function)
}
