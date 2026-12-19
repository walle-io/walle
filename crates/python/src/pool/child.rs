//! A pool's child ([`serve`]): it imports a pipeline's functions and answers its parent's calls
//! over the socket that is its stdin (plan 16e W3, W5, PL1, PL2).

use std::collections::HashMap;
use std::io::{self, Read};
use std::os::fd::AsFd;
use std::os::unix::net::UnixStream;
use std::process::ExitCode;
use std::sync::{Arc, mpsc};

use pyo3::Python as Interpreter;
use walle_core::schema::TableSchema;
use walle_core::{CallKind, Change, RouteField, Specials};

use super::wire::{
    self, FrameError, FromChild, RouteNames, ToChild, WireCallError, WireChange, WireLoadError,
    WireOut,
};
use crate::checks::LoadSpec;
use crate::runtime::{Loaded, PyCallErrorKind, Python};
use crate::step;

/// A protocol error: the child answers [`FromChild::Error`] and exits with it.
const PROTOCOL_ERROR: u8 = 2;
/// The functions did not load, or the socket failed.
const FAILED: u8 = 1;

/// Serves the parent at the other end of stdin, a Unix socket (PL2), until it closes: exit code
/// 0. A reader thread of its own reads the socket and exits the process on end of stream, even
/// while the main thread is inside a Python call, so a child never outlives its parent (PL1).
///
/// The main thread takes `Hello` (a mismatch is refused, exit code 2), then `Load` (the
/// interpreter's start with the venv, then `step::load_calls`; a failure is answered and exits
/// with code 1), then requests, each answered in order, one at a time. A message out of order
/// or a bad frame is a protocol error (exit code 2). Python's `print` goes to the child's
/// stdout (line-buffered) and what Python writes to stderr to its stderr; its stdin is
/// `/dev/null` once loaded ([`STDIO`]).
pub fn serve() -> ExitCode {
    let socket = match std::io::stdin().as_fd().try_clone_to_owned() {
        Ok(fd) => UnixStream::from(fd),
        Err(e) => {
            eprintln!("walle python-worker: stdin: {e}");
            return ExitCode::from(FAILED);
        }
    };
    let mut reader = match socket.try_clone() {
        Ok(reader) => reader,
        Err(e) => {
            eprintln!("walle python-worker: socket: {e}");
            return ExitCode::from(FAILED);
        }
    };
    let (requests, received) = mpsc::channel::<Result<ToChild, FrameError>>();
    let watcher = std::thread::Builder::new()
        .name("walle-python-worker-eof".to_owned())
        .spawn(move || {
            loop {
                match wire::read_frame::<ToChild>(&mut reader) {
                    Ok(Some(message)) => {
                        if requests.send(Ok(message)).is_err() {
                            return;
                        }
                    }
                    // The parent closed its end, or died: exit now, whatever the main thread does.
                    Ok(None) => std::process::exit(0),
                    Err(FrameError::Io(e)) if e.kind() == io::ErrorKind::UnexpectedEof => {
                        std::process::exit(0)
                    }
                    Err(FrameError::Io(e)) => {
                        eprintln!("walle python-worker: socket: {e}");
                        std::process::exit(i32::from(FAILED))
                    }
                    // A bad frame: the main thread answers it and exits once it is free, but it
                    // may be inside a call that never returns, so keep watching for the end of
                    // stream (PL1). The stream is out of step, so its bytes are discarded.
                    Err(e) => {
                        let _ = requests.send(Err(e));
                        drain(&mut reader)
                    }
                }
            }
        });
    if let Err(e) = watcher {
        eprintln!("walle python-worker: cannot start the socket reader: {e}");
        return ExitCode::from(FAILED);
    }
    let mut child = Child {
        socket,
        loaded: None,
        schemas: HashMap::new(),
        route_fields: Vec::new(),
        route_names: RouteNames::default(),
    };
    child.run(&received)
}

/// Reads and discards `socket` until it closes (or fails), then exits the process: code 0 at end
/// of stream, as PL1 asks.
fn drain(socket: &mut UnixStream) -> ! {
    let mut buffer = [0u8; 8192];
    loop {
        match socket.read(&mut buffer) {
            Ok(0) => std::process::exit(0),
            Ok(_) => {}
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
            Err(e) => {
                eprintln!("walle python-worker: socket: {e}");
                std::process::exit(i32::from(FAILED))
            }
        }
    }
}

/// The functions a child imported, with the spec they came from.
struct Imports {
    loaded: Vec<Loaded>,
    spec: LoadSpec,
}

struct Child {
    socket: UnixStream,
    loaded: Option<Imports>,
    schemas: HashMap<(String, String, u32), Arc<TableSchema>>,
    route_fields: Vec<RouteField>,
    route_names: RouteNames,
}

/// Why the serve loop stops.
enum Stop {
    /// A protocol error: answered with [`FromChild::Error`], exit code 2.
    Protocol(String),
    /// Exit with this code (the error, if any, already reported).
    Exit(u8),
}

impl Child {
    fn run(&mut self, received: &mpsc::Receiver<Result<ToChild, FrameError>>) -> ExitCode {
        let next = || match received.recv() {
            Ok(Ok(message)) => Ok(message),
            Ok(Err(e)) => Err(Stop::Protocol(e.to_string())),
            // The reader stopped without exiting the process: it cannot happen; stop.
            Err(_) => Err(Stop::Exit(0)),
        };
        let result = (|| -> Result<(), Stop> {
            match next()? {
                ToChild::Hello { version, protocol } => {
                    wire::check_hello(&version, protocol).map_err(Stop::Protocol)?;
                    self.send(&FromChild::Hello {
                        version: wire::VERSION.to_owned(),
                        protocol: wire::PROTOCOL,
                    })?;
                }
                other => return Err(unexpected(&other, "Hello")),
            }
            loop {
                let message = next()?;
                self.handle(message)?;
            }
        })();
        match result {
            Ok(()) => ExitCode::SUCCESS,
            Err(Stop::Exit(code)) => ExitCode::from(code),
            Err(Stop::Protocol(message)) => {
                eprintln!("walle python-worker: {message}");
                let _ = self.send(&FromChild::Error(message));
                ExitCode::from(PROTOCOL_ERROR)
            }
        }
    }

    fn send(&mut self, message: &FromChild) -> Result<(), Stop> {
        wire::write_frame(&mut self.socket, message).map_err(|e| {
            eprintln!("walle python-worker: {e}");
            Stop::Exit(FAILED)
        })
    }

    fn handle(&mut self, message: ToChild) -> Result<(), Stop> {
        match message {
            ToChild::Load { venv, spec } => {
                if self.loaded.is_some() {
                    return Err(Stop::Protocol("a second Load".to_owned()));
                }
                match load(&venv, &spec) {
                    Ok(loaded) => {
                        self.loaded = Some(Imports { loaded, spec });
                        self.send(&FromChild::Loaded(Ok(())))
                    }
                    Err(e) => {
                        self.send(&FromChild::Loaded(Err(e)))?;
                        Err(Stop::Exit(FAILED))
                    }
                }
            }
            ToChild::Schema(schema) => {
                self.schemas.insert(
                    (
                        schema.namespace.clone(),
                        schema.table.clone(),
                        schema.version,
                    ),
                    schema,
                );
                Ok(())
            }
            ToChild::RouteFields(fields) => {
                self.route_fields = self.route_names.fields(fields);
                Ok(())
            }
            ToChild::Recheck(regenerated) => {
                let imports = self.imports("Recheck")?;
                let results = step::apply(&imports.loaded, &imports.spec, &regenerated);
                for schema in regenerated.schemas {
                    self.schemas.insert(
                        (
                            schema.namespace.clone(),
                            schema.table.clone(),
                            schema.version,
                        ),
                        schema,
                    );
                }
                self.send(&FromChild::Rechecked(results))
            }
            ToChild::Call { function, change } => {
                let outputs = self.call(function, change)?;
                self.send(&FromChild::Outputs(outputs))
            }
            ToChild::CallBatch { function, changes } => {
                let outputs = self.call_batch(function, changes)?;
                self.send(&FromChild::BatchOutputs(outputs))
            }
            other @ ToChild::Hello { .. } => Err(unexpected(&other, "a request")),
        }
    }

    fn imports(&self, what: &str) -> Result<&Imports, Stop> {
        self.loaded
            .as_ref()
            .ok_or_else(|| Stop::Protocol(format!("{what} before Load")))
    }

    /// Function `function`'s `Loaded` and name.
    fn function(&self, function: usize) -> Result<(&Loaded, &str, CallKind), Stop> {
        let imports = self.imports("a call")?;
        match (
            imports.loaded.get(function),
            imports.spec.functions.get(function),
        ) {
            (Some(loaded), Some(f)) => Ok((loaded, &f.function, f.kind)),
            _ => Err(Stop::Protocol(format!(
                "a call of function {function}; {} are loaded",
                imports.loaded.len()
            ))),
        }
    }

    /// `change` with its schema resolved and its output index restored.
    fn resolve(&self, name: &str, wire: WireChange) -> Result<Change, WireCallError> {
        let (namespace, table, version) = &wire.schema;
        let schema = self
            .schemas
            .get(&wire.schema)
            .ok_or_else(|| WireCallError {
                kind: PyCallErrorKind::Conversion,
                message: format!(
                    "{name}: no schema {namespace}.{table} version {version} was sent to the \
                     python worker"
                ),
                traceback: None,
            })?;
        Ok(Change {
            schema: Some(Arc::clone(schema)),
            output_index: wire.output_index,
            ..wire.change
        })
    }

    fn call(
        &self,
        function: usize,
        change: WireChange,
    ) -> Result<Result<Vec<WireOut>, WireCallError>, Stop> {
        let (loaded, name, _) = self.function(function)?;
        let change = match self.resolve(name, change) {
            Ok(change) => change,
            Err(e) => return Ok(Err(e)),
        };
        let schema = change.schema.clone().expect("resolved above");
        Ok(loaded
            .call_change(&change, &schema, &self.route_fields)
            .map(|outs| outs.into_iter().map(|o| WireOut::of(o, &schema)).collect())
            .map_err(WireCallError::from))
    }

    #[allow(clippy::type_complexity)]
    fn call_batch(
        &self,
        function: usize,
        changes: Vec<WireChange>,
    ) -> Result<Result<Vec<Result<Vec<WireOut>, WireCallError>>, WireCallError>, Stop> {
        let (loaded, name, kind) = self.function(function)?;
        let changes = match changes
            .into_iter()
            .map(|c| self.resolve(name, c))
            .collect::<Result<Vec<_>, _>>()
        {
            Ok(changes) => changes,
            Err(e) => return Ok(Err(e)),
        };
        // The parent groups a batch by shape (as `PyStep::call_batch` checks): the frame is
        // built with the first change's schema.
        let Some(schema) = changes.first().and_then(|c| c.schema.clone()) else {
            return Ok(Ok(Vec::new()));
        };
        let specials = match kind {
            CallKind::Batch { specials } => specials,
            CallKind::Change => Specials::Reject,
        };
        Ok(loaded
            .call_batch(&changes, &schema, specials)
            .map(|results| {
                results
                    .into_iter()
                    .map(|r| {
                        r.map(|outs| outs.into_iter().map(|o| WireOut::of(o, &schema)).collect())
                            .map_err(WireCallError::from)
                    })
                    .collect()
            })
            .map_err(WireCallError::from))
    }
}

/// Points fd 0 (the socket, PL2; the child reads its own duplicate) at `/dev/null`, so user code
/// cannot read the parent's frames, and line-buffers `sys.stdout`, so a `print` reaches the
/// parent's log even when the child is killed or exits on end of stream.
const STDIO: &std::ffi::CStr = c"import os, sys
null = os.open(os.devnull, os.O_RDONLY)
os.dup2(null, 0)
os.close(null)
sys.stdout.reconfigure(line_buffering=True)
";

/// Starts the interpreter with `venv`, sets up its stdio ([`STDIO`]) and imports `spec`'s
/// functions.
fn load(venv: &std::path::Path, spec: &LoadSpec) -> Result<Vec<Loaded>, WireLoadError> {
    let whole = |reason: String| WireLoadError {
        function: None,
        name: None,
        reason,
    };
    let python = Python::start(venv).map_err(|e| whole(format!("python worker: {e}")))?;
    Interpreter::attach(|py| py.run(STDIO, None, None))
        .map_err(|e| whole(format!("python worker: cannot set up stdio: {e}")))?;
    step::load_calls(&python, spec).map_err(|e| WireLoadError::of(&e))
}

fn unexpected(message: &ToChild, expected: &str) -> Stop {
    let got = match message {
        ToChild::Hello { .. } => "Hello",
        ToChild::Load { .. } => "Load",
        ToChild::Schema(_) => "Schema",
        ToChild::RouteFields(_) => "RouteFields",
        ToChild::Recheck(_) => "Recheck",
        ToChild::Call { .. } => "Call",
        ToChild::CallBatch { .. } => "CallBatch",
    };
    Stop::Protocol(format!("expected {expected}, got {got}"))
}
