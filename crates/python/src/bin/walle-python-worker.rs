//! A process pool's child as its own binary, for the pool's tests (walle runs the same
//! `serve` as its hidden `walle python-worker` subcommand).

use std::process::ExitCode;

fn main() -> ExitCode {
    walle_python::pool::serve()
}
