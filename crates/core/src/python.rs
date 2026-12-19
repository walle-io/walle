//! The Python step contract (T5 step 5, plan 16c): how the worker calls a pipeline's Python
//! functions without depending on the interpreter.
//!
//! The worker makes each [`PythonStep::call`] (one change, a per-change function) and each
//! [`PythonStep::call_batch`] (one table's changes, a batch function) on a blocking thread
//! (`spawn_blocking`), and never across an `await`. It gives every call at most its function's
//! [`PythonFunction::timeout`]: past it, the worker stops waiting, never uses the call's result,
//! and counts the call as stuck until its thread returns (P7, ruling R2). A batch call that
//! raises is bisected by the worker (R27), each of its calls under the same timeout.
//!
//! A step that kills a call's worker process ([`PythonStep::kills_on_timeout`], plan 16e) ends
//! a call past its timeout itself, so the worker waits for it. A call killed under the function
//! ([`PythonError::kill`]: a timeout, a crash or the memory limit) is retried, never failed (W4):
//! a per-change call retries its input; a batch call killed by a crash or the memory limit is
//! bisected like a raise, and one of more than one change killed past its timeout halves the
//! next batch (R34).

use std::sync::Arc;
use std::time::Duration;

use crate::schema::TableSchema;
use crate::{Change, Route, RouteField};

/// Whether two changes' resolved schemas frame alike in one batch call: the same schema, by
/// identity, or the same version and the same column list (names, types, nullability, key
/// ordinals and source facts). A per-change function's output or an `undeclared: pass` change can
/// carry a schema derived from its table's (columns added, dropped or renamed) under the same
/// version, so the version alone does not say how a row's values line up with its columns.
pub fn same_shape(a: Option<&Arc<TableSchema>>, b: Option<&Arc<TableSchema>>) -> bool {
    match (a, b) {
        (None, None) => true,
        (Some(a), Some(b)) => {
            Arc::ptr_eq(a, b) || (a.version == b.version && a.columns == b.columns)
        }
        _ => false,
    }
}

/// `changes` grouped for batch calls, by index, each group in order and the groups in order of
/// their first change: one group per table (namespace and name) and schema shape
/// ([`same_shape`]). A batch call frames its changes with one schema, so each group is one call.
pub fn batch_groups<'a>(changes: impl IntoIterator<Item = &'a Change>) -> Vec<Vec<usize>> {
    let mut groups: Vec<(&'a Change, Vec<usize>)> = Vec::new();
    for (i, change) in changes.into_iter().enumerate() {
        let group = groups.iter_mut().find(|(first, _)| {
            first.namespace == change.namespace
                && first.table == change.table
                && first.schema_version == change.schema_version
                && same_shape(first.schema.as_ref(), change.schema.as_ref())
        });
        match group {
            Some((_, members)) => members.push(i),
            None => groups.push((change, vec![i])),
        }
    }
    groups.into_iter().map(|(_, members)| members).collect()
}

/// What a pipeline's function does with a change of an op its parameter type does not declare
/// (R6). There is no default: a function that does not declare every row op of its tables must
/// set one, or it fails to load.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Undeclared {
    /// Delivered untouched by this function.
    Pass,
    /// Filtered out (reason `python`).
    Drop,
}

/// What a batch function does with a change whose row holds a value its frame cannot carry as a
/// cell: ±infinity (date, timestamp, numeric), numeric NaN, or time 24:00:00 (R24 to R26).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum Specials {
    /// The change fails before the call (under `on_transform_error`), naming the column; the
    /// rest of the batch runs. The default (R26, owner).
    #[default]
    Reject,
    /// The cell is a null listed in the row's `_walle_special`, restored on return (R25).
    Allow,
}

/// Which API a function implements (P4).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum CallKind {
    /// `@walle.transform`: one change per call ([`PythonStep::call`]).
    #[default]
    Change,
    /// `@walle.batch_transform`: one table's changes per call ([`PythonStep::call_batch`]).
    Batch { specials: Specials },
}

/// One of a pipeline's functions, in list order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PythonFunction {
    /// The function's name: the `py:<name>` label of its metrics and the `function` label of
    /// `walle.python.timeouts`.
    pub name: String,
    /// The longest one call may take before the worker abandons it.
    pub timeout: Duration,
    /// Its `undeclared` setting; `None` when it declares every row op of its tables.
    pub undeclared: Option<Undeclared>,
    /// Per change or per batch.
    pub kind: CallKind,
}

/// Whether a function takes a change.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Declared {
    /// Its parameter type declares the change's table and op: it is called.
    Yes,
    /// Not one of its tables, or a change with no row (truncate, message): passed on untouched.
    NotItsTable,
    /// One of its tables, of an op it does not declare: handled per its `undeclared` setting.
    Undeclared,
}

/// One output of a call (T1): the change to deliver and what it sets directly.
#[derive(Debug, Clone, PartialEq)]
pub struct PythonOutput {
    /// The change, as the function returned it.
    pub change: Change,
    /// Route fields the output set; they win over the pipeline's `route` expression.
    pub route: Option<Route>,
    /// The record key the output set (re-keying, T3): the sink's `key` route field.
    pub key: Option<String>,
}

/// Why a call's worker process was killed under it (plan 16e, W4): the call has no result, and
/// the change is retried rather than failed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kill {
    /// The call ran past its function's timeout and its worker was killed.
    Timeout,
    /// The worker died during the call (a segfault, an abort, an exit).
    Crash,
    /// The worker crossed its memory limit and was killed.
    Memory,
}

impl Kill {
    /// `timeout`, `crash` or `memory`: the `reason` label of the kill metrics.
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Timeout => "timeout",
            Self::Crash => "crash",
            Self::Memory => "memory",
        }
    }
}

/// A failed call: the function raised, or an output cannot be delivered (R14). It fails the
/// change at stage `python` under `on_transform_error`. A call whose worker was killed under it
/// ([`Self::kill`]) is not the change's fault: the worker retries it instead (W4).
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{message}")]
pub struct PythonError {
    /// `<function>: <ExceptionType>: <message>`, or `<function>: <what is wrong>`; never a
    /// traceback (an implementation logs that itself, at WARN).
    pub message: String,
    /// Set when the call's worker process was killed under it; `None` when the function failed.
    pub kill: Option<Kill>,
}

impl PythonError {
    /// The function failed (raised, or returned something that cannot be delivered).
    pub fn failed(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            kill: None,
        }
    }

    /// The call's worker process was killed under it, for `kill`.
    pub fn killed(kill: Kill, message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            kill: Some(kill),
        }
    }
}

/// A pipeline's Python functions.
///
/// [`Self::functions`] and [`Self::declares`] are also called on the worker's async threads, so
/// they must be cheap and must never block or take the interpreter lock: answer them from plain
/// Rust data held by the implementation. Only [`Self::call`] and [`Self::call_batch`] run Python,
/// always on a blocking thread.
pub trait PythonStep: Send + Sync + 'static {
    /// The functions, in the order the pipeline lists them; the worker chains them (R3). Must
    /// not block or take the interpreter lock.
    fn functions(&self) -> &[PythonFunction];

    /// Whether function `function` (an index into [`Self::functions`]) takes `change`. Must not
    /// block or take the interpreter lock.
    fn declares(&self, function: usize, change: &Change) -> Declared;

    /// Why the functions work degraded now, one line each (empty while none is): a function
    /// whose tables have no schema yet, so it was loaded unchecked (P5), or one that failed its
    /// type check after a schema change and keeps running (P6), `function <name>: type check
    /// failed: <first diagnostic>`. The worker reports them with its stuck calls (R2). Must not
    /// block or take the interpreter lock.
    fn degraded_reasons(&self) -> Vec<String> {
        Vec::new()
    }

    /// Whether the step itself ends a call past its function's timeout (it kills the call's
    /// worker process and returns [`Kill::Timeout`]). The worker then waits for every call
    /// however long it takes, and never abandons one or counts it as stuck (R2 does not apply).
    fn kills_on_timeout(&self) -> bool {
        false
    }

    /// The worker runs `partitions` of the pipeline's partitions now: called whenever the number
    /// changes, and with 0 once the worker stops. Must not block.
    fn hold(&self, _partitions: usize) {}

    /// Calls function `function` with `change`, as the built-ins left it (its schema resolved).
    /// Called on a blocking thread.
    /// An output's route may set only `route_fields`, the sink's (R18). `[]` filters the change.
    /// An `Err` with a [`PythonError::kill`] retries the change instead of failing it.
    fn call(
        &self,
        function: usize,
        change: &Change,
        route_fields: &[RouteField],
    ) -> Result<Vec<PythonOutput>, PythonError>;

    /// Calls batch function `function` once with `changes`: all of one table and one schema,
    /// the same version and the same column list ([`same_shape`]; [`batch_groups`] groups them),
    /// in order. Called on a blocking thread.
    ///
    /// `Err`: the call raised (or its frame could not be collected). The worker then bisects
    /// `changes` (R27): batch functions must be row-independent, so a change that still fails
    /// alone is the failing one. With a [`PythonError::kill`] of [`Kill::Crash`] or
    /// [`Kill::Memory`] it is bisected the same way, but a change killed alone is retried, not
    /// failed. [`Kill::Timeout`] retries a call of one change, and stops the worker's run for a
    /// call of more, which halves its next batch (R34). `Ok`: one entry per change, in order:
    /// its outputs (`[]` filters it, several are a fan-out in frame order), or why it alone
    /// failed (its row was rejected before the call, or an output row of it is invalid, R14).
    /// Batch outputs set no route or key.
    fn call_batch(
        &self,
        function: usize,
        changes: &[Change],
        route_fields: &[RouteField],
    ) -> Result<Vec<Result<Vec<PythonOutput>, PythonError>>, PythonError>;
}
