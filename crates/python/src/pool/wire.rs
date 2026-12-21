//! The messages between a pool's parent and its child, and their framing (plan 16e W10, PL4).
//!
//! A frame is a `u32` big-endian body length, then the body: one message encoded with
//! `rmp-serde`, structs as maps ([`rmp_serde::to_vec_named`]): `Change` skips some fields when
//! serializing (`trace` when unset), which a positional encoding cannot decode. A frame larger
//! than [`MAX_FRAME`] is a protocol error. Both ends are the same binary, so the wire carries
//! walle's own types for every call; the child builds a batch call's Arrow frame itself, as the
//! in-process step does.
//!
//! The first frame each way is [`ToChild::Hello`] / [`FromChild::Hello`]: a [`VERSION`] or
//! [`PROTOCOL`] mismatch is refused ([`check_hello`]). Then the parent sends [`ToChild::Load`]
//! and gets [`FromChild::Loaded`], then requests, each answered in order. A protocol error gets
//! [`FromChild::Error`] and the child exits with code 2.
//!
//! Fields `Change` does not serialize are carried beside it: [`WireChange::output_index`] and
//! the schema as a `(namespace, table, version)` triple the child resolves from the
//! [`ToChild::Schema`]s sent before. An output's change is its input's, so the parent restores
//! the input's `route`, `enriched` and `replay` mark ([`WireOut::into_output`]; the mark never
//! crosses to the child); its schema is the input's unless the function changed the columns, when
//! [`WireOut::derived`] carries it.
//!
//! Route fields: `RouteField::name` is `&'static str`, which cannot be deserialized from a frame
//! buffer, so they travel as [`WireRouteField`]s (owned names). The child turns them back into
//! `RouteField`s by leaking each distinct name once ([`RouteNames`]); a pipeline's route fields
//! are fixed and few, so the leak is bounded.

use std::collections::HashMap;
use std::io::{self, Read, Write};
use std::path::PathBuf;
use std::sync::Arc;

use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use walle_core::schema::TableSchema;
use walle_core::{Change, PythonOutput, Route, RouteField, RouteKind};

use crate::checks::{DryRuns, LoadError, LoadSpec, Regenerated};
use crate::runtime::{PyCallError, PyCallErrorKind, PyOut};

/// The wire protocol's version; a child of another is refused.
pub const PROTOCOL: u32 = 1;

/// The binary's version; a child of another is refused.
pub const VERSION: &str = env!("CARGO_PKG_VERSION");

/// The largest frame body: 256 MiB.
pub const MAX_FRAME: usize = 256 << 20;

/// A parent's message to its child.
// One message lives per request, moved into its frame: boxing `Call`'s change buys nothing.
#[allow(clippy::large_enum_variant)]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum ToChild {
    /// The handshake, first.
    Hello { version: String, protocol: u32 },
    /// Start the interpreter with `venv` and import `spec`'s functions; once, after `Hello`.
    Load { venv: PathBuf, spec: LoadSpec },
    /// A schema later calls name by `(namespace, table, version)`.
    Schema(Arc<TableSchema>),
    /// The route fields of the pipeline's sink, for every later per-change call.
    RouteFields(Vec<WireRouteField>),
    /// A re-check's regenerated stubs and dry runs (`step::apply`); answered with `Rechecked`.
    Recheck(Regenerated),
    /// `function` (by index in the load spec) on one change; answered with `Outputs`.
    Call { function: usize, change: WireChange },
    /// Batch `function` on `changes`, all of one shape; answered with `BatchOutputs`.
    CallBatch {
        function: usize,
        changes: Vec<WireChange>,
    },
}

/// A child's answer.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum FromChild {
    /// The handshake's answer: the child's own version and protocol.
    Hello { version: String, protocol: u32 },
    /// The load's result.
    Loaded(Result<(), WireLoadError>),
    /// `step::apply`'s dry run results.
    Rechecked(DryRuns),
    /// A per-change call's outputs.
    Outputs(Result<Vec<WireOut>, WireCallError>),
    /// A batch call's outputs, per change in order.
    BatchOutputs(Result<Vec<Result<Vec<WireOut>, WireCallError>>, WireCallError>),
    /// A protocol error (a handshake mismatch, a message out of order, a bad frame); the child
    /// exits with code 2 after it.
    Error(String),
}

/// A change to call a function on.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WireChange {
    pub change: Change,
    /// [`Change::output_index`], which `Change` does not serialize.
    pub output_index: u32,
    /// Its schema's namespace, table and version, sent before as a [`ToChild::Schema`].
    pub schema: (String, String, u32),
}

impl WireChange {
    /// `change` for the wire: its schema's triple (else its own namespace, table and
    /// `schema_version`) and its output index. Its `schema`, `route` and `enriched` stay behind.
    pub fn of(change: &Change) -> WireChange {
        let schema = match &change.schema {
            Some(s) => (s.namespace.clone(), s.table.clone(), s.version),
            None => (
                change.namespace.clone(),
                change.table.clone(),
                change.schema_version,
            ),
        };
        WireChange {
            change: Change {
                schema: None,
                route: None,
                enriched: None,
                ..change.clone()
            },
            output_index: change.output_index,
            schema,
        }
    }
}

/// One output of a call ([`PyOut`]).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WireOut {
    pub change: Change,
    /// [`Change::output_index`], which `Change` does not serialize.
    pub output_index: u32,
    pub route: Option<Route>,
    pub key: Option<String>,
    /// The output's schema when the function changed the columns (a derived schema, never
    /// registered); `None`: its input's.
    pub derived: Option<Arc<TableSchema>>,
}

impl WireOut {
    /// `out`, an output of a call on a change of `input` (the schema the call was given).
    pub fn of(out: PyOut, input: &Arc<TableSchema>) -> WireOut {
        let derived = out.change.schema.filter(|s| !Arc::ptr_eq(s, input));
        WireOut {
            output_index: out.change.output_index,
            change: Change {
                schema: None,
                route: None,
                enriched: None,
                ..out.change
            },
            route: out.route,
            key: out.key,
            derived,
        }
    }

    /// The output as the in-process step gives it, for a call on `input`: the schema (the
    /// derived one, else `input`'s), `route`, `enriched` and `replay` (`input`'s, since an
    /// output's change is a copy of its input) and the output index restored.
    pub fn into_output(self, input: &Change) -> PythonOutput {
        PythonOutput {
            change: Change {
                schema: self.derived.or_else(|| input.schema.clone()),
                route: input.route.clone(),
                enriched: input.enriched.clone(),
                replay: input.replay.clone(),
                output_index: self.output_index,
                ..self.change
            },
            route: self.route,
            key: self.key,
        }
    }
}

/// A call's error ([`PyCallError`]).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WireCallError {
    pub kind: PyCallErrorKind,
    pub message: String,
    pub traceback: Option<String>,
}

impl From<PyCallError> for WireCallError {
    fn from(e: PyCallError) -> Self {
        WireCallError {
            kind: e.kind,
            message: e.message,
            traceback: e.traceback,
        }
    }
}

impl From<WireCallError> for PyCallError {
    fn from(e: WireCallError) -> Self {
        PyCallError {
            kind: e.kind,
            message: e.message,
            traceback: e.traceback,
        }
    }
}

/// Why a child could not load the functions ([`LoadError`]): `function` and `name` are set for
/// [`LoadError::Function`]; a failure of the whole load (the interpreter's start, the tables'
/// names) has neither.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WireLoadError {
    pub function: Option<usize>,
    pub name: Option<String>,
    pub reason: String,
}

impl WireLoadError {
    /// The error for the wire. A `Thread` error has no wire form; its message is the reason.
    pub fn of(e: &LoadError) -> WireLoadError {
        match e {
            LoadError::Function {
                function,
                name,
                reason,
                ..
            } => WireLoadError {
                function: Some(*function),
                name: Some(name.clone()),
                reason: reason.clone(),
            },
            LoadError::Types { reason, .. } => WireLoadError {
                function: None,
                name: None,
                reason: reason.clone(),
            },
            e @ LoadError::Thread { .. } => WireLoadError {
                function: None,
                name: None,
                reason: e.to_string(),
            },
        }
    }

    /// The load error of pipeline `pipeline` (its index in the config): a function's
    /// `pipelines[i].functions[j] (<function>): <reason>`, else `pipelines[i].functions: <reason>`.
    pub fn into_load_error(self, pipeline: usize) -> LoadError {
        match self.function {
            Some(function) => LoadError::Function {
                pipeline,
                function,
                name: self.name.unwrap_or_default(),
                reason: self.reason,
            },
            None => LoadError::Types {
                pipeline,
                reason: self.reason,
            },
        }
    }
}

/// A route field on the wire: [`RouteField`] with an owned name.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WireRouteField {
    pub name: String,
    pub kind: RouteKind,
}

impl From<&RouteField> for WireRouteField {
    fn from(f: &RouteField) -> Self {
        WireRouteField {
            name: f.name.to_owned(),
            kind: f.kind,
        }
    }
}

/// Turns [`WireRouteField`]s back into [`RouteField`]s, leaking each distinct name once.
#[derive(Debug, Default)]
pub struct RouteNames(HashMap<String, &'static str>);

impl RouteNames {
    pub fn fields(&mut self, fields: Vec<WireRouteField>) -> Vec<RouteField> {
        fields
            .into_iter()
            .map(|f| {
                let name = match self.0.get(&f.name) {
                    Some(name) => *name,
                    None => {
                        let name: &'static str = Box::leak(f.name.clone().into_boxed_str());
                        self.0.insert(f.name, name);
                        name
                    }
                };
                RouteField { name, kind: f.kind }
            })
            .collect()
    }
}

/// `Ok` if a peer's handshake matches this binary's [`VERSION`] and [`PROTOCOL`]; else why not.
pub fn check_hello(version: &str, protocol: u32) -> Result<(), String> {
    if version != VERSION || protocol != PROTOCOL {
        return Err(format!(
            "python worker handshake mismatch: peer is version {version} protocol {protocol}, \
             this is version {VERSION} protocol {PROTOCOL}"
        ));
    }
    Ok(())
}

/// Why a frame could not be read or written.
#[derive(Debug, thiserror::Error)]
pub enum FrameError {
    #[error("python worker socket: {0}")]
    Io(#[from] io::Error),
    #[error("python worker frame of {0} bytes is over the {MAX_FRAME} byte limit")]
    TooLarge(usize),
    #[error("python worker frame: cannot encode: {0}")]
    Encode(#[from] rmp_serde::encode::Error),
    #[error("python worker frame: cannot decode: {0}")]
    Decode(#[from] rmp_serde::decode::Error),
}

/// Writes `message` as one frame, in one write.
pub fn write_frame<T: Serialize>(w: &mut impl Write, message: &T) -> Result<(), FrameError> {
    let mut frame = vec![0; 4];
    rmp_serde::encode::write_named(&mut frame, message)?;
    let len = frame.len() - 4;
    if len > MAX_FRAME {
        return Err(FrameError::TooLarge(len));
    }
    let len = u32::try_from(len).map_err(|_| FrameError::TooLarge(len))?;
    frame[..4].copy_from_slice(&len.to_be_bytes());
    w.write_all(&frame)?;
    w.flush()?;
    Ok(())
}

/// Reads one frame's message; `None` at end of stream before a frame starts. End of stream
/// inside a frame is an `Io` error of kind `UnexpectedEof`.
pub fn read_frame<T: DeserializeOwned>(r: &mut impl Read) -> Result<Option<T>, FrameError> {
    let mut len = [0u8; 4];
    let mut got = 0;
    while got < len.len() {
        match r.read(&mut len[got..]) {
            Ok(0) if got == 0 => return Ok(None),
            Ok(0) => return Err(io::Error::from(io::ErrorKind::UnexpectedEof).into()),
            Ok(n) => got += n,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
            Err(e) => return Err(e.into()),
        }
    }
    let len = u32::from_be_bytes(len) as usize;
    if len > MAX_FRAME {
        return Err(FrameError::TooLarge(len));
    }
    let mut body = vec![0; len];
    r.read_exact(&mut body)?;
    Ok(Some(rmp_serde::from_slice(&body)?))
}
