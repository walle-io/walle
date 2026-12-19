//! [`PyStep`]: a pipeline's Python functions as walle-core's [`PythonStep`], in process: their
//! type checks ([`Checks`], see its module for the load-time checks, P5, and the re-checks on a
//! schema change, P6) plus the functions this process imports ([`load_calls`]).
//!
//! Loading ([`PyStep::load`]): [`Checks::load`], then [`load_calls`] on its [`LoadSpec`]: each
//! function's import (its top-level `from walle_types.<source> import ...` resolving to the
//! types it was checked against), its decorator checked against the kind its source shows, for
//! a batch function a dry run on an empty frame of each table's schema (R28), then
//! [`Loaded::set_tables`]. Any failure fails the load with
//! `pipelines[i].functions[j] (<function>): <reason>`.
//!
//! A newer schema version is checked again ([`Checks::recheck`]): on the step's own check thread
//! when [`PythonStep::declares`] sees it on a change, on the calling thread when given to
//! [`PyStep::on_schema`]. Its batch dry runs and [`Loaded::set_tables`] run here ([`apply`]).
//!
//! [`PythonStep::functions`], [`PythonStep::declares`] and [`PythonStep::degraded_reasons`]
//! answer from plain Rust data: they never block on a check and never take the interpreter
//! lock.

use std::sync::{Arc, mpsc};
use std::time::Duration;

use walle_core::schema::TableSchema;
use walle_core::{
    CallKind, Change, Declared, PythonError, PythonFunction, PythonOutput, PythonStep, RouteField,
    Specials,
};
use walle_telemetry::PythonMetrics;

use crate::check::Checker;
pub use crate::checks::{
    Checks, DryRuns, ERROR_INTERVAL, FunctionLoad, FunctionSpec, LoadError, LoadSpec, Pipeline,
    Regenerated, Report, SchemaSource, SourceTable,
};
use crate::runtime::{self, Loaded, PyCallError, PyOut, Python};

/// `tables` with each schema as the pipeline's functions receive its changes: through the
/// pipeline's `columns` rules ([`walle_transform::Transform::project_schema`], the projection
/// the worker applies before the Python step, T5), keeping the source's version. The types a
/// function is checked against, its batch dry run and its runtime type hints are then those of
/// the change it gets. A table whose schema the rules cannot be applied to (a mask naming a
/// column it does not have, say) loses its schema and keeps the reason in
/// [`SourceTable::unprojected`] (R35): its functions load unchecked and degraded, never stopping
/// the start; its changes fail at stage `columns` at runtime, as they would anyway.
pub fn project_tables(
    tables: Vec<SourceTable>,
    transform: &walle_transform::Transform,
) -> Vec<SourceTable> {
    tables
        .into_iter()
        .map(|mut t| {
            if let Some(schema) = &t.schema {
                match transform.project_schema(schema) {
                    Ok(projected) => t.schema = Some(projected),
                    Err(e) => {
                        t.schema = None;
                        t.unprojected = Some(e);
                    }
                }
            }
            t
        })
        .collect()
}

/// What every [`PyStep`] of the process shares.
#[derive(Clone)]
pub struct Runtime {
    /// The process's interpreter.
    pub python: Python,
    /// The embedded ty, shared: it parses typeshed and site-packages once.
    pub checker: Arc<Checker>,
    pub metrics: PythonMetrics,
    /// How often a stale function's type check ERROR may be logged; [`ERROR_INTERVAL`].
    pub error_interval: Duration,
    /// Starts each type check message: empty for a worker's steps, `dry run: ` for the steps an
    /// API-only process loads for its dry runs, so they are not taken for the workers'.
    pub log_prefix: &'static str,
}

impl Runtime {
    pub fn new(python: Python, checker: Arc<Checker>, metrics: PythonMetrics) -> Self {
        Self {
            python,
            checker,
            metrics,
            error_interval: ERROR_INTERVAL,
            log_prefix: "",
        }
    }
}

/// A pipeline's Python functions (walle-core's [`PythonStep`]).
pub struct PyStep {
    checks: Arc<Checks>,
    calls: Arc<Calls>,
    /// Wakes the check thread: a table showed a new schema version.
    wake: mpsc::Sender<()>,
}

/// The functions this process imported, with the spec they were imported from.
struct Calls {
    loaded: Vec<Loaded>,
    spec: LoadSpec,
}

impl Calls {
    fn apply(&self, regenerated: &Regenerated) -> DryRuns {
        apply(&self.loaded, &self.spec, regenerated)
    }
}

impl PyStep {
    /// Loads `pipeline`'s functions, in order, with the tables and schemas `schemas` gives (see
    /// the module docs for the steps). Blocking (ty, the import and the dry runs): call it on a
    /// blocking thread, and one pipeline at a time, since imports must be sequential
    /// ([`Python::load`]).
    pub fn load(
        runtime: &Runtime,
        pipeline: Pipeline<'_>,
        schemas: &dyn SchemaSource,
    ) -> Result<PyStep, LoadError> {
        let mut checks = Checks::load(&runtime.checker, pipeline, schemas)?;
        let spec = checks.load_spec();
        let loaded = load_calls(&runtime.python, &spec)?;
        checks.report(Report {
            metrics: runtime.metrics.clone(),
            error_interval: runtime.error_interval,
            log_prefix: runtime.log_prefix,
        });
        let checks = Arc::new(checks);
        let calls = Arc::new(Calls { loaded, spec });
        let (wake, woken) = mpsc::channel::<()>();
        let (thread_checks, thread_calls) = (Arc::clone(&checks), Arc::clone(&calls));
        std::thread::Builder::new()
            .name("walle-python-check".to_owned())
            .spawn(move || {
                while woken.recv().is_ok() {
                    // Coalesce: one re-check covers every version seen so far.
                    while woken.try_recv().is_ok() {}
                    thread_checks.recheck(&|r| thread_calls.apply(r));
                }
            })
            .map_err(|error| LoadError::Thread {
                pipeline: pipeline.index,
                error,
            })?;
        Ok(PyStep {
            checks,
            calls,
            wake,
        })
    }

    /// Takes `schema` (as the functions receive it: after the `columns` rules, as a change's
    /// schema at the Python step is) as its table's latest and checks the functions of that
    /// table again (P6),
    /// on the calling thread: blocking (ty, and a batch function's dry run under the interpreter
    /// lock). [`PythonStep::declares`] does the same on the step's own check thread when a change
    /// shows a new version. A table the pipeline does not select is ignored.
    pub fn on_schema(&self, schema: &Arc<TableSchema>) {
        if self.checks.observe(schema) {
            self.checks.recheck(&|r| self.calls.apply(r));
        }
    }
}

/// Imports `spec`'s functions, in order: for each, the file's check that it still holds the
/// source walle checked (R9), its types module (as it was checked
/// against), the import, its decorator against the kind its source shows, a batch function's dry
/// runs ([`FunctionLoad::dry_run`]), then [`Loaded::set_tables`]. Blocking, and one pipeline at
/// a time ([`Python::load`]).
pub fn load_calls(python: &Python, spec: &LoadSpec) -> Result<Vec<Loaded>, LoadError> {
    spec.functions
        .iter()
        .enumerate()
        .map(|(j, f)| {
            load_call(python, spec, f).map_err(|reason| LoadError::Function {
                pipeline: spec.index,
                function: j,
                name: f.function.clone(),
                reason,
            })
        })
        .collect()
}

fn load_call(python: &Python, spec: &LoadSpec, f: &FunctionLoad) -> Result<Loaded, String> {
    unchanged(f)?;
    // Its top-level `from walle_types.<source> import ...` must resolve at import as it did
    // when checked.
    python.provide_types(&spec.types_module, &spec.stubs_source)?;
    let loaded = python.load(&f.path, &f.function).map_err(|e| match e {
        runtime::LoadError::Import {
            traceback: Some(ref traceback),
            ..
        } => format!("{e}\n{traceback}"),
        e => e.to_string(),
    })?;
    let expected = match f.kind {
        CallKind::Change => runtime::FunctionKind::Transform,
        CallKind::Batch { .. } => runtime::FunctionKind::Batch,
    };
    if loaded.kind() != expected {
        return Err("its decorator at import is not the one its source shows".to_owned());
    }
    dry_run(&loaded, &f.dry_run)?;
    loaded.set_tables(&spec.stubs);
    Ok(loaded)
}

/// Whether `f`'s file still holds the source walle checked (R9): code that passed no check is
/// never imported, and every process of a pipeline runs the same code.
fn unchanged(f: &FunctionLoad) -> Result<(), String> {
    let now = std::fs::read(&f.path).map_err(|e| format!("{}: {e}", f.path.display()))?;
    match now == f.source.as_bytes() {
        true => Ok(()),
        false => Err(format!(
            "{} changed since walle checked it; restart walle to load the new version",
            f.path.display()
        )),
    }
}

/// A re-check's work on the imported functions `loaded` (of `spec`): the dry runs of
/// [`Regenerated::dry_runs`], each on its function's tables' schemas, then
/// [`Loaded::set_tables`] on every function. [`Checks::recheck`]'s `apply` in process; a pool's
/// child runs it on its own imports.
pub fn apply(loaded: &[Loaded], spec: &LoadSpec, regenerated: &Regenerated) -> DryRuns {
    let mut results = Vec::with_capacity(regenerated.dry_runs.len());
    for (j, l) in loaded.iter().enumerate() {
        if regenerated.dry_runs.contains(&j) {
            let schemas: Vec<Arc<TableSchema>> = spec.functions[j]
                .tables
                .iter()
                .filter_map(|(namespace, table)| {
                    regenerated
                        .schemas
                        .iter()
                        .find(|s| &s.namespace == namespace && &s.table == table)
                })
                .cloned()
                .collect();
            results.push((j, dry_run(l, &schemas)));
        }
        l.set_tables(&regenerated.tables);
    }
    results
}

/// A batch function's dry run on each of `schemas`; nothing for a per-change one.
fn dry_run(loaded: &Loaded, schemas: &[Arc<TableSchema>]) -> Result<(), String> {
    if loaded.kind() != runtime::FunctionKind::Batch {
        return Ok(());
    }
    for schema in schemas {
        loaded
            .dry_run(schema)
            .map_err(|e| format!("dry run on {}.{}: {e}", schema.namespace, schema.table))?;
    }
    Ok(())
}

pub(crate) fn python_error(pipeline: &str, function: &str, e: PyCallError) -> PythonError {
    if let Some(traceback) = &e.traceback {
        tracing::warn!(
            pipeline = %pipeline,
            function = %function,
            "{}\n{traceback}",
            e.message
        );
    }
    PythonError::failed(e.message)
}

/// The schema a batch call of `changes` frames them with: the first change's (`None`: no
/// change). The frame is built with one schema: a change of another shape would be framed under
/// the wrong columns. The worker groups by shape; this fails closed if a group ever mixes.
pub(crate) fn batch_schema<'a>(
    name: &str,
    changes: &'a [Change],
) -> Result<Option<&'a Arc<TableSchema>>, PythonError> {
    let Some(first) = changes.first() else {
        return Ok(None);
    };
    let schema = first.schema.as_ref().ok_or_else(|| {
        PythonError::failed(format!("{name}: the changes have no resolved schema"))
    })?;
    if let Some(other) = changes
        .iter()
        .find(|c| !walle_core::same_shape(c.schema.as_ref(), Some(schema)))
    {
        fn columns(s: Option<&Arc<TableSchema>>) -> &[walle_core::schema::Column] {
            s.map_or(&[][..], |s| &s.columns[..])
        }
        // The columns only one of the two has (by name, type, nullability and key).
        let only = |a: &[walle_core::schema::Column], b: &[walle_core::schema::Column]| {
            a.iter()
                .filter(|c| !b.contains(c))
                .map(|c| format!("{} {}", c.name, c.type_name))
                .collect::<Vec<_>>()
                .join(", ")
        };
        let (first, theirs) = (columns(Some(schema)), columns(other.schema.as_ref()));
        let what = match other.schema.as_ref().map(|s| s.version) {
            Some(v) if v == schema.version => "same version, different columns".to_owned(),
            Some(v) => format!("versions {} and {v}", schema.version),
            None => "one has no schema".to_owned(),
        };
        return Err(PythonError::failed(format!(
            "{}: a batch call got changes of {}.{} with different schemas ({what}: \
                 [{}] in the first change's only, [{}] in another's only); refusing to \
                 frame them together",
            name,
            other.namespace,
            other.table,
            only(first, theirs),
            only(theirs, first)
        )));
    }
    Ok(Some(schema))
}

fn output(out: PyOut) -> PythonOutput {
    PythonOutput {
        change: out.change,
        route: out.route,
        key: out.key,
    }
}

impl PythonStep for PyStep {
    fn functions(&self) -> &[PythonFunction] {
        self.checks.functions()
    }

    fn declares(&self, function: usize, change: &Change) -> Declared {
        self.checks.declares(function, change, || {
            // The check thread runs it; it is gone only when the step is.
            let _ = self.wake.send(());
        })
    }

    fn degraded_reasons(&self) -> Vec<String> {
        self.checks.degraded_reasons()
    }

    fn call(
        &self,
        function: usize,
        change: &Change,
        route_fields: &[RouteField],
    ) -> Result<Vec<PythonOutput>, PythonError> {
        let (f, name) = (
            &self.calls.loaded[function],
            &self.functions()[function].name,
        );
        let schema = change.schema.as_ref().ok_or_else(|| {
            PythonError::failed(format!("{name}: the change has no resolved schema"))
        })?;
        f.call_change(change, schema, route_fields)
            .map(|outs| outs.into_iter().map(output).collect())
            .map_err(|e| python_error(self.checks.pipeline(), name, e))
    }

    fn call_batch(
        &self,
        function: usize,
        changes: &[Change],
        _route_fields: &[RouteField],
    ) -> Result<Vec<Result<Vec<PythonOutput>, PythonError>>, PythonError> {
        let (f, name) = (
            &self.calls.loaded[function],
            &self.functions()[function].name,
        );
        let Some(schema) = batch_schema(name, changes)? else {
            return Ok(Vec::new());
        };
        let specials = match self.functions()[function].kind {
            CallKind::Batch { specials } => specials,
            CallKind::Change => Specials::Reject,
        };
        let results = f
            .call_batch(changes, schema, specials)
            .map_err(|e| python_error(self.checks.pipeline(), name, e))?;
        Ok(results
            .into_iter()
            .map(|r| {
                r.map(|outs| outs.into_iter().map(output).collect())
                    .map_err(|e| python_error(self.checks.pipeline(), name, e))
            })
            .collect())
    }
}
